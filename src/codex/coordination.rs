//! One volatile recovery owner per OS user + canonical home, independent of store.
//! Windows kernel mutex ownership stays on a dedicated thread, not a Tokio worker.
//! No lease, lock, heartbeat or status files are created.
use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Mutex, MutexGuard},
    thread,
};

#[derive(Clone, Debug)]
pub(crate) struct HomeIdentity {
    pub(crate) canonical: PathBuf,
    pub(crate) fingerprint: String,
    selected: PathBuf,
    _pin: Arc<File>,
}
impl HomeIdentity {
    /// Metadata only: never opens a source database, history or credentials.
    pub(crate) fn open(home: &Path) -> Result<Self, String> {
        no_reparse(home)?;
        #[cfg(all(test, windows))]
        path_race_test::at_resolution(home);
        no_reparse(home)?;
        let file = platform::open_home_metadata(home)?;
        platform::validate_user_owner(&file)?;
        let key = platform::file_identity(&file)?;
        let canonical = platform::final_path(&file)?;
        no_reparse(home)?;
        no_reparse(&canonical)?;
        let resolved = platform::open_home_metadata(&canonical)?;
        if platform::file_identity(&resolved)? != key {
            return Err("resolved Codex home identity changed".into());
        }
        let user = platform::user_sid()?;
        Ok(Self {
            canonical,
            fingerprint: super::digest(format!("v1\0{user}\0{key}").as_bytes()),
            selected: home.to_owned(),
            _pin: Arc::new(file),
        })
    }
    /// Best-effort boundary recheck under local-account trust, not continuous
    /// binding of another process's later pathname opens.
    pub(crate) fn revalidate(&self) -> Result<(), String> {
        let current = Self::open(&self.selected)?;
        if current.fingerprint != self.fingerprint {
            return Err("selected Codex home identity changed".into());
        }
        Ok(())
    }
}

struct OwnerInner {
    home: String,
    _home_pin: HomeIdentity,
    bound_store: Mutex<Option<PathBuf>>,
    io: Mutex<()>,
    workers: Arc<tokio::sync::Semaphore>,
    pending: Arc<tokio::sync::Semaphore>,
    stop: Option<mpsc::Sender<()>>,
    join: Option<thread::JoinHandle<()>>,
}
impl Drop for OwnerInner {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}
#[derive(Clone)]
pub(crate) struct HomeOwner {
    inner: Arc<OwnerInner>,
    /// Abandonment requires read-only reconciliation; it is not retry authority.
    pub(crate) abandoned: bool,
}
/// Volatile admission only; the controller keeps incident payloads/lineage/rate
/// facts in RAM. Holding a slot also retains OS election through blocking jobs.
pub(crate) struct CapacityPermit {
    _owner: HomeOwner,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
impl HomeOwner {
    pub(crate) fn revalidate_home(&self) -> Result<(), String> {
        self.inner._home_pin.revalidate()
    }
    pub(crate) fn try_worker(&self) -> Option<CapacityPermit> {
        self.inner
            .workers
            .clone()
            .try_acquire_owned()
            .ok()
            .map(|permit| CapacityPermit {
                _owner: self.clone(),
                _permit: permit,
            })
    }
    pub(crate) fn try_pending(&self) -> Option<CapacityPermit> {
        self.inner
            .pending
            .clone()
            .try_acquire_owned()
            .ok()
            .map(|permit| CapacityPermit {
                _owner: self.clone(),
                _permit: permit,
            })
    }
    pub(crate) fn try_acquire(home: &HomeIdentity) -> Result<Option<Self>, String> {
        let name = format!("Global\\SouffleCodex-v1-{}", home.fingerprint);
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let (stop_tx, stop_rx) = mpsc::channel();
        let join = thread::Builder::new()
            .name("codex-home-owner".into())
            .spawn(move || {
                match platform::KernelOwner::acquire(&name) {
                    Ok(Some(owner)) => {
                        if ready_tx.send(Ok(Some(owner.abandoned))).is_ok() {
                            let _ = stop_rx.recv();
                        }
                        drop(owner); // ReleaseMutex on the same thread which waited.
                    }
                    Ok(None) => {
                        let _ = ready_tx.send(Ok(None));
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e));
                    }
                }
            })
            .map_err(err)?;
        let result = ready_rx.recv().map_err(err)?;
        match result {
            Ok(Some(abandoned)) => Ok(Some(Self {
                inner: Arc::new(OwnerInner {
                    home: home.fingerprint.clone(),
                    _home_pin: home.clone(),
                    bound_store: Mutex::new(None),
                    io: Mutex::new(()),
                    workers: Arc::new(tokio::sync::Semaphore::new(4)),
                    pending: Arc::new(tokio::sync::Semaphore::new(256)),
                    stop: Some(stop_tx),
                    join: Some(join),
                }),
                abandoned,
            })),
            other => {
                drop(stop_tx);
                let _ = join.join();
                other.map(|_| None)
            }
        }
    }
    pub(super) fn bind_store(&self, home: &HomeIdentity, path: &Path) -> Result<(), String> {
        if self.inner.home != home.fingerprint {
            return Err("owner/home mismatch".into());
        }
        let mut bound = self
            .inner
            .bound_store
            .lock()
            .map_err(|_| "owner poisoned")?;
        match bound.as_ref() {
            Some(old) if old != path => Err("one home cannot use independent active stores".into()),
            Some(_) => Ok(()),
            None => {
                *bound = Some(path.to_owned());
                Ok(())
            }
        }
    }
    pub(super) fn store_lock(&self) -> Result<MutexGuard<'_, ()>, String> {
        self.inner
            .io
            .lock()
            .map_err(|_| "owner store lock poisoned".into())
    }
}

pub(super) fn err(e: impl std::fmt::Display) -> String {
    format!("recovery storage: {e}")
}

/// Reject every existing path component which is a link/reparse point. Opened
/// directories are also pinned against rename/delete while sensitive I/O runs.
pub(super) fn no_reparse(path: &Path) -> Result<(), String> {
    if !path.is_absolute() {
        return Err("recovery path must be absolute".into());
    }
    let mut current = PathBuf::new();
    for component in path.components() {
        if matches!(component, std::path::Component::ParentDir) {
            return Err("parent path component forbidden".into());
        }
        if let std::path::Component::Normal(name) = component {
            #[cfg(windows)]
            {
                let name = name
                    .to_str()
                    .ok_or("non-Unicode recovery path unsupported")?;
                if name.contains(':')
                    || name.ends_with([' ', '.'])
                    || name.chars().any(char::is_control)
                {
                    return Err("ambiguous/alternate-stream recovery path forbidden".into());
                }
                let stem = name.split('.').next().unwrap_or("").to_ascii_uppercase();
                if matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
                    || ((stem.starts_with("COM") || stem.starts_with("LPT"))
                        && stem.len() == 4
                        && stem.as_bytes()[3].is_ascii_digit())
                {
                    return Err("device recovery path forbidden".into());
                }
            }
            #[cfg(not(windows))]
            let _ = name;
        }
        current.push(component);
        // A Windows Prefix alone (notably \\?\C:) is not an absolute
        // filesystem object; wait for RootDir before inspecting/opening it.
        if matches!(component, std::path::Component::Prefix(_)) {
            continue;
        }
        match std::fs::symlink_metadata(&current) {
            Ok(meta) => platform::check_metadata(&meta)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => {
                return Err(format!(
                    "inspect recovery component {}: {}",
                    current.display(),
                    err(e)
                ))
            }
        }
    }
    Ok(())
}
pub(super) fn pin_existing_dirs(path: &Path) -> Result<Vec<File>, String> {
    pin_dirs(path, false)
}
/// Freeze the selected home/store spelling, including in-place reparse changes.
/// Event I/O uses rename pins instead: MoveFileEx(WRITE_THROUGH) needs write
/// sharing on its direct parent, which is not a selected home/store component.
pub(super) fn pin_selected_dirs(path: &Path) -> Result<Vec<File>, String> {
    pin_dirs(path, true)
}
fn pin_dirs(path: &Path, selected: bool) -> Result<Vec<File>, String> {
    let mut pins = Vec::new();
    let mut current = PathBuf::new();
    no_reparse(path)?;
    for component in path.components() {
        current.push(component);
        // A Windows Prefix alone (notably \\?\C:) is not an absolute
        // filesystem object; wait for RootDir before inspecting/opening it.
        if matches!(component, std::path::Component::Prefix(_)) {
            continue;
        }
        match std::fs::symlink_metadata(&current) {
            Ok(_) => pins.push(
                if selected {
                    platform::open_path_pin(&current)
                } else {
                    platform::open_metadata(&current, true)
                }
                .map_err(|e| format!("pin directory {}: {e}", current.display()))?,
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
            Err(e) => return Err(err(e)),
        }
    }
    Ok(pins)
}
/// Resolve only from an original, top-down pinned handle, never an unpinned
/// caller spelling. Retain both spellings and prove the normalized path still
/// names the same volume/file identity before appending any nonexistent tail.
pub(super) fn resolve_pinned(path: &Path) -> Result<(PathBuf, Vec<File>), String> {
    no_reparse(path)?;
    #[cfg(all(test, windows))]
    path_race_test::at_resolution(path);
    let mut pins = pin_selected_dirs(path)?;
    let existing_count = pins.len();
    let existing = pins.last().ok_or("no existing recovery ancestor")?;
    let identity = platform::file_identity(existing)?;
    let mut canonical = platform::final_path(existing)?;
    let resolved_pins = pin_selected_dirs(&canonical)?;
    let resolved = resolved_pins
        .last()
        .ok_or("resolved recovery ancestor missing")?;
    if platform::file_identity(resolved)? != identity {
        return Err("resolved recovery directory identity mismatch".into());
    }
    // Prefix is a drive/UNC spelling, not an opened filesystem component.
    for component in path
        .components()
        .filter(|c| !matches!(c, std::path::Component::Prefix(_)))
        .skip(existing_count)
    {
        match component {
            std::path::Component::Normal(name) => canonical.push(name),
            _ => return Err("invalid missing recovery component".into()),
        }
    }
    pins.extend(resolved_pins);
    Ok((canonical, pins))
}
pub(super) fn create_private_dir(path: &Path) -> Result<File, String> {
    platform::create_private_dir(path)
}
pub(super) fn atomic_move(from: &Path, to: &Path, replace: bool) -> Result<(), String> {
    platform::atomic_move(from, to, replace)
}
pub(super) fn create_private_file(path: &Path) -> Result<File, String> {
    platform::create_private_file(path)
}
pub(super) fn ensure_private_dir(path: &Path) -> Result<File, String> {
    platform::ensure_private_dir(path)
}
pub(super) fn open_private(path: &Path, directory: bool) -> Result<File, String> {
    platform::open_private(path, directory)
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::{
        ffi::c_void,
        io, mem,
        os::windows::{
            ffi::{OsStrExt, OsStringExt},
            fs::{MetadataExt, OpenOptionsExt},
            io::{AsRawHandle, FromRawHandle},
        },
    };
    type Handle = *mut c_void;
    type Bool = i32;
    #[repr(C)]
    struct SecurityAttributes {
        length: u32,
        descriptor: Handle,
        inherit: Bool,
    }
    #[repr(C)]
    struct Acl {
        revision: u8,
        sbz1: u8,
        size: u16,
        count: u16,
        sbz2: u16,
    }
    #[repr(C)]
    struct Ace {
        kind: u8,
        flags: u8,
        size: u16,
        mask: u32,
        sid: u32,
    }
    #[repr(C)]
    struct FileInfo {
        attributes: u32,
        created: [u32; 2],
        accessed: [u32; 2],
        written: [u32; 2],
        volume: u32,
        high: u32,
        low: u32,
        links: u32,
        index_high: u32,
        index_low: u32,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> Handle;
        fn CloseHandle(h: Handle) -> Bool;
        fn LocalFree(h: Handle) -> Handle;
        fn WaitForSingleObject(h: Handle, ms: u32) -> u32;
        fn ReleaseMutex(h: Handle) -> Bool;
        fn CreateMutexW(sa: *const SecurityAttributes, owner: Bool, name: *const u16) -> Handle;
        fn CreateDirectoryW(path: *const u16, sa: *const SecurityAttributes) -> Bool;
        fn CreateFileW(
            path: *const u16,
            access: u32,
            share: u32,
            sa: *const c_void,
            disposition: u32,
            flags: u32,
            template: Handle,
        ) -> Handle;
        fn MoveFileExW(from: *const u16, to: *const u16, flags: u32) -> Bool;
        fn GetFileInformationByHandle(file: Handle, out: *mut FileInfo) -> Bool;
        fn GetFinalPathNameByHandleW(file: Handle, path: *mut u16, size: u32, flags: u32) -> u32;
        #[cfg(test)]
        fn DeviceIoControl(
            h: Handle,
            code: u32,
            input: *const u8,
            input_size: u32,
            output: Handle,
            output_size: u32,
            returned: *mut u32,
            overlapped: Handle,
        ) -> Bool;
    }
    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn OpenProcessToken(process: Handle, access: u32, token: *mut Handle) -> Bool;
        fn GetTokenInformation(
            token: Handle,
            class: u32,
            data: Handle,
            size: u32,
            needed: *mut u32,
        ) -> Bool;
        fn ConvertSidToStringSidW(sid: Handle, out: *mut *mut u16) -> Bool;
        fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
            s: *const u16,
            revision: u32,
            out: *mut Handle,
            size: *mut u32,
        ) -> Bool;
        fn GetSecurityInfo(
            h: Handle,
            kind: u32,
            info: u32,
            owner: *mut Handle,
            group: *mut Handle,
            dacl: *mut Handle,
            sacl: *mut Handle,
            sd: *mut Handle,
        ) -> u32;
        fn GetSecurityDescriptorControl(sd: Handle, control: *mut u16, revision: *mut u32) -> Bool;
        fn GetAce(acl: Handle, index: u32, ace: *mut Handle) -> Bool;
        fn EqualSid(a: Handle, b: Handle) -> Bool;
    }
    fn failure() -> String {
        err(io::Error::last_os_error())
    }
    fn wide(s: &std::ffi::OsStr) -> Result<Vec<u16>, String> {
        let mut v: Vec<u16> = s.encode_wide().collect();
        if v.contains(&0) {
            return Err("NUL path/name forbidden".into());
        }
        v.push(0);
        Ok(v)
    }
    struct Local(Handle);
    impl Drop for Local {
        fn drop(&mut self) {
            unsafe {
                LocalFree(self.0);
            }
        }
    }
    struct OwnedHandle(Handle);
    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
    fn token_user() -> Result<Vec<usize>, String> {
        unsafe {
            let mut h = std::ptr::null_mut();
            if OpenProcessToken(GetCurrentProcess(), 8, &mut h) == 0 {
                return Err(failure());
            }
            let _token = OwnedHandle(h);
            let mut needed = 0;
            GetTokenInformation(h, 1, std::ptr::null_mut(), 0, &mut needed);
            if needed == 0 || needed > 65536 {
                return Err("invalid user token size".into());
            }
            let mut data = vec![0usize; (needed as usize).div_ceil(mem::size_of::<usize>())];
            if GetTokenInformation(h, 1, data.as_mut_ptr().cast(), needed, &mut needed) == 0 {
                return Err(failure());
            }
            Ok(data)
        }
    }
    pub(super) fn user_sid() -> Result<String, String> {
        let data = token_user()?;
        unsafe {
            let sid = *(data.as_ptr() as *const Handle);
            let mut out = std::ptr::null_mut();
            if ConvertSidToStringSidW(sid, &mut out) == 0 {
                return Err(failure());
            }
            let _allocated = Local(out.cast());
            let mut len = 0;
            while len < 256 && *out.add(len) != 0 {
                len += 1;
            }
            if len == 256 {
                return Err("invalid user SID".into());
            }
            String::from_utf16(std::slice::from_raw_parts(out, len)).map_err(err)
        }
    }
    struct Security {
        _allocation: Local,
        attrs: SecurityAttributes,
    }
    impl Security {
        fn new() -> Result<Self, String> {
            let sid = user_sid()?;
            // Protected user-only DACL, not inherited from a possibly public parent.
            let sddl = wide(std::ffi::OsStr::new(&format!(
                "O:{sid}D:P(A;OICI;GA;;;{sid})"
            )))?;
            unsafe {
                let mut descriptor = std::ptr::null_mut();
                if ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    sddl.as_ptr(),
                    1,
                    &mut descriptor,
                    std::ptr::null_mut(),
                ) == 0
                {
                    return Err(failure());
                }
                Ok(Self {
                    _allocation: Local(descriptor),
                    attrs: SecurityAttributes {
                        length: mem::size_of::<SecurityAttributes>() as u32,
                        descriptor,
                        inherit: 0,
                    },
                })
            }
        }
    }
    fn private_acl(h: Handle, kind: u32) -> Result<(), String> {
        let data = token_user()?;
        unsafe {
            let sid = *(data.as_ptr() as *const Handle);
            let mut owner = std::ptr::null_mut();
            let mut dacl = std::ptr::null_mut();
            let mut sd = std::ptr::null_mut();
            let code = GetSecurityInfo(
                h,
                kind,
                1 | 4,
                &mut owner,
                std::ptr::null_mut(),
                &mut dacl,
                std::ptr::null_mut(),
                &mut sd,
            );
            if code != 0 {
                return Err(err(io::Error::from_raw_os_error(code as i32)));
            }
            let _sd = Local(sd);
            if owner.is_null() || EqualSid(owner, sid) == 0 || dacl.is_null() {
                return Err("recovery object not user-private".into());
            }
            let acl = dacl.cast::<Acl>();
            if (*acl).count == 0 {
                return Err("recovery object not user-private".into());
            }
            let mut control = 0;
            let mut revision = 0;
            if GetSecurityDescriptorControl(sd, &mut control, &mut revision) == 0 {
                return Err(failure());
            }
            if kind == 1 && control & 0x1000 == 0 {
                return Err("recovery DACL must be protected".into());
            }
            for i in 0..(*acl).count {
                let mut ace = std::ptr::null_mut();
                if GetAce(dacl, i as u32, &mut ace) == 0 {
                    return Err(failure());
                }
                let ace = ace as *const Ace;
                if (*ace).kind != 0
                    || (*ace).size < 12
                    || EqualSid(std::ptr::addr_of!((*ace).sid) as Handle, sid) == 0
                {
                    return Err("recovery DACL grants another principal".into());
                }
            }
        }
        Ok(())
    }
    pub(super) fn check_metadata(meta: &std::fs::Metadata) -> Result<(), String> {
        if meta.file_attributes() & 0x400 != 0 {
            return Err("reparse points forbidden in recovery path".into());
        }
        Ok(())
    }
    pub(super) fn open_home_metadata(path: &Path) -> Result<File, String> {
        // Identity/election only. Share read/write/delete so an unchanged native
        // client can publish config, rollouts and SQLite/WAL normally.
        let file = std::fs::OpenOptions::new()
            .access_mode(0x20080)
            .share_mode(7)
            .custom_flags(0x02200000)
            .open(path)
            .map_err(err)?;
        let metadata = file.metadata().map_err(err)?;
        check_metadata(&metadata)?;
        if !metadata.is_dir() {
            return Err("Codex home is not a directory".into());
        }
        Ok(file)
    }
    pub(super) fn open_path_pin(path: &Path) -> Result<File, String> {
        // Selected components must deny in-place FSCTL_SET_REPARSE_POINT too.
        open_metadata_shared(path, true, 1)
    }
    pub(super) fn open_metadata(path: &Path, directory: bool) -> Result<File, String> {
        open_metadata_shared(path, directory, 3)
    }
    fn open_metadata_shared(path: &Path, directory: bool, share: u32) -> Result<File, String> {
        // FILE_LIST_DIRECTORY is required for deny-delete sharing to pin an NTFS
        // directory: attribute-only handles do not participate in share checks.
        let file = std::fs::OpenOptions::new()
            .access_mode(0x20000 | 0x80 | 1)
            .share_mode(share)
            .custom_flags(0x0020_0000 | 0x0200_0000)
            .open(path)
            .map_err(err)?;
        let meta = file.metadata().map_err(err)?;
        check_metadata(&meta)?;
        if meta.is_dir() != directory {
            return Err("recovery object type mismatch".into());
        }
        Ok(file)
    }
    pub(super) fn final_path(file: &File) -> Result<PathBuf, String> {
        unsafe {
            // Normalized DOS/UNC name of this handle, not a second path lookup.
            let needed =
                GetFinalPathNameByHandleW(file.as_raw_handle(), std::ptr::null_mut(), 0, 0);
            if needed == 0 {
                return Err(failure());
            }
            if needed > 32768 {
                return Err("resolved recovery path limit".into());
            }
            let mut buffer = vec![0; needed as usize];
            let written =
                GetFinalPathNameByHandleW(file.as_raw_handle(), buffer.as_mut_ptr(), needed, 0);
            if written == 0 {
                return Err(failure());
            }
            if written >= needed {
                return Err("resolved recovery path changed".into());
            }
            Ok(PathBuf::from(std::ffi::OsString::from_wide(
                &buffer[..written as usize],
            )))
        }
    }
    pub(super) fn validate_user_owner(file: &File) -> Result<(), String> {
        let data = token_user()?;
        unsafe {
            let sid = *(data.as_ptr() as *const Handle);
            let mut owner = std::ptr::null_mut();
            let mut sd = std::ptr::null_mut();
            let code = GetSecurityInfo(
                file.as_raw_handle(),
                1,
                1,
                &mut owner,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut sd,
            );
            if code != 0 {
                return Err(err(io::Error::from_raw_os_error(code as i32)));
            }
            let _sd = Local(sd);
            if owner.is_null() || EqualSid(owner, sid) == 0 {
                return Err("Codex home not owned by current OS user".into());
            }
        }
        Ok(())
    }
    pub(super) fn file_identity(file: &File) -> Result<String, String> {
        unsafe {
            let mut info: FileInfo = mem::zeroed();
            if GetFileInformationByHandle(file.as_raw_handle(), &mut info) == 0 {
                return Err(failure());
            }
            if info.attributes & 0x400 != 0 {
                return Err("recovery reparse handle".into());
            }
            Ok(format!(
                "{:08x}:{:08x}{:08x}",
                info.volume, info.index_high, info.index_low
            ))
        }
    }
    pub(super) fn open_private(path: &Path, directory: bool) -> Result<File, String> {
        no_reparse(path)?;
        let file = if directory {
            open_metadata(path, true)?
        } else {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(1)
                .custom_flags(0x0020_0000)
                .open(path)
                .map_err(err)?;
            let meta = file.metadata().map_err(err)?;
            check_metadata(&meta)?;
            if !meta.is_file() {
                return Err("not a recovery file".into());
            }
            unsafe {
                let mut info: FileInfo = mem::zeroed();
                if GetFileInformationByHandle(file.as_raw_handle(), &mut info) == 0 {
                    return Err(failure());
                }
                if info.links != 1 {
                    return Err("linked recovery file forbidden".into());
                }
            }
            file
        };
        private_acl(file.as_raw_handle(), 1)?;
        Ok(file)
    }
    pub(super) fn create_private_dir(path: &Path) -> Result<File, String> {
        no_reparse(path)?;
        let parent = path.parent().ok_or("recovery directory has no parent")?;
        let _parent = open_metadata(parent, true)?;
        let security = Security::new()?;
        let name = wide(path.as_os_str())?;
        unsafe {
            if CreateDirectoryW(name.as_ptr(), &security.attrs) == 0 {
                return Err(failure());
            }
        }
        open_private(path, true)
    }
    pub(super) fn ensure_private_dir(path: &Path) -> Result<File, String> {
        no_reparse(path)?;
        if !path.try_exists().map_err(err)? {
            let parent = path.parent().ok_or("recovery directory has no parent")?;
            // Existing ancestors need not be private, but may not be swapped while creating.
            let _parent = if parent.try_exists().map_err(err)? {
                open_metadata(parent, true)?
            } else {
                ensure_private_dir(parent)?
            };
            let security = Security::new()?;
            let name = wide(path.as_os_str())?;
            unsafe {
                if CreateDirectoryW(name.as_ptr(), &security.attrs) == 0
                    && io::Error::last_os_error().raw_os_error() != Some(183)
                {
                    return Err(failure());
                }
            }
        }
        open_private(path, true)
    }
    pub(super) fn create_private_file(path: &Path) -> Result<File, String> {
        no_reparse(path)?;
        let security = Security::new()?;
        let name = wide(path.as_os_str())?;
        unsafe {
            let h = CreateFileW(
                name.as_ptr(),
                0x8000_0000 | 0x4000_0000 | 0x20000,
                0,
                (&security.attrs as *const SecurityAttributes).cast(),
                1,
                0x0020_0000 | 0x8000_0000,
                std::ptr::null_mut(),
            );
            if h == (-1isize) as Handle {
                return Err(failure());
            }
            let file = File::from_raw_handle(h);
            private_acl(h, 1)?;
            Ok(file)
        }
    }
    pub(super) fn atomic_move(from: &Path, to: &Path, replace: bool) -> Result<(), String> {
        no_reparse(from)?;
        no_reparse(to)?;
        let from = wide(from.as_os_str())?;
        let to = wide(to.as_os_str())?;
        unsafe {
            if MoveFileExW(from.as_ptr(), to.as_ptr(), 8 | u32::from(replace)) == 0 {
                return Err(failure());
            }
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn authored_junction(link: &Path, target: &Path) -> Result<(), String> {
        // Build an authored NTFS mount-point reparse buffer directly. No shell,
        // helper runtime, real source data or symlink privilege required.
        let name = wide(link.as_os_str())?;
        unsafe {
            let h = CreateFileW(
                name.as_ptr(),
                0x4000_0000,
                3, // Peer permits readers: only the pin's own write denial blocks conversion.
                std::ptr::null(),
                3,
                0x0020_0000 | 0x0200_0000,
                std::ptr::null_mut(),
            );
            if h == (-1isize) as Handle {
                return Err(failure());
            }
            let _h = OwnedHandle(h);
            let target = target.canonicalize().map_err(err)?;
            let text = target.to_string_lossy();
            let substitute = format!("\\??\\{}", text.trim_start_matches("\\\\?\\"));
            let substitute: Vec<u16> = substitute.encode_utf16().collect();
            let print: Vec<u16> = text.encode_utf16().collect();
            let sub_bytes = (substitute.len() * 2) as u16;
            let print_bytes = (print.len() * 2) as u16;
            let data_len = 8 + sub_bytes + 2 + print_bytes + 2;
            let mut data = Vec::new();
            data.extend_from_slice(&0xa000_0003u32.to_le_bytes());
            data.extend_from_slice(&data_len.to_le_bytes());
            data.extend_from_slice(&0u16.to_le_bytes());
            for v in [0, sub_bytes, sub_bytes + 2, print_bytes] {
                data.extend_from_slice(&v.to_le_bytes());
            }
            for c in substitute.into_iter().chain([0]).chain(print).chain([0]) {
                data.extend_from_slice(&c.to_le_bytes());
            }
            let mut returned = 0;
            if DeviceIoControl(
                h,
                0x0009_00a4,
                data.as_ptr(),
                data.len() as u32,
                std::ptr::null_mut(),
                0,
                &mut returned,
                std::ptr::null_mut(),
            ) == 0
            {
                return Err(failure());
            }
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) struct PeerHandle {
        _handle: OwnedHandle,
    }
    #[cfg(test)]
    pub(super) fn peer_handle(home: &HomeIdentity) -> Result<PeerHandle, String> {
        let name = wide(std::ffi::OsStr::new(&format!(
            "Global\\SouffleCodex-v1-{}",
            home.fingerprint
        )))?;
        unsafe {
            let h = CreateMutexW(std::ptr::null(), 0, name.as_ptr());
            if h.is_null() {
                return Err(failure());
            }
            Ok(PeerHandle {
                _handle: OwnedHandle(h),
            })
        }
    }
    pub(super) struct KernelOwner {
        handle: Handle,
        pub(super) abandoned: bool,
    }
    impl KernelOwner {
        pub(super) fn acquire(name: &str) -> Result<Option<Self>, String> {
            let name = wide(std::ffi::OsStr::new(name))?;
            let security = Security::new()?;
            unsafe {
                let h = CreateMutexW(&security.attrs, 0, name.as_ptr());
                if h.is_null() {
                    return Err(failure());
                }
                let handle = OwnedHandle(h);
                private_acl(h, 6)?;
                match WaitForSingleObject(h, 0) {
                    wait @ (0 | 0x80) => {
                        mem::forget(handle);
                        Ok(Some(Self {
                            handle: h,
                            abandoned: wait == 0x80,
                        }))
                    }
                    0x102 => Ok(None),
                    _ => Err(failure()),
                }
            }
        }
    }
    impl Drop for KernelOwner {
        fn drop(&mut self) {
            unsafe {
                ReleaseMutex(self.handle);
                CloseHandle(self.handle);
            }
        }
    }
}

#[cfg(not(windows))]
mod platform {
    use super::*;
    pub(super) fn user_sid() -> Result<String, String> {
        Err("recovery ownership currently verified only on Windows".into())
    }
    pub(super) fn validate_user_owner(_: &File) -> Result<(), String> {
        user_sid().map(|_| ())
    }
    pub(super) fn file_identity(_: &File) -> Result<String, String> {
        user_sid()
    }
    pub(super) fn check_metadata(_: &std::fs::Metadata) -> Result<(), String> {
        user_sid().map(|_| ())
    }
    pub(super) fn open_home_metadata(p: &Path) -> Result<File, String> {
        open_metadata(p, true)
    }
    pub(super) fn open_path_pin(p: &Path) -> Result<File, String> {
        open_metadata(p, true)
    }
    pub(super) fn open_metadata(_: &Path, _: bool) -> Result<File, String> {
        Err("recovery filesystem currently Windows-only".into())
    }
    pub(super) fn final_path(_: &File) -> Result<PathBuf, String> {
        Err("recovery filesystem currently Windows-only".into())
    }
    pub(super) fn open_private(p: &Path, d: bool) -> Result<File, String> {
        open_metadata(p, d)
    }
    pub(super) fn create_private_dir(p: &Path) -> Result<File, String> {
        open_metadata(p, true)
    }
    pub(super) fn ensure_private_dir(p: &Path) -> Result<File, String> {
        open_metadata(p, true)
    }
    pub(super) fn create_private_file(p: &Path) -> Result<File, String> {
        open_metadata(p, false)
    }
    pub(super) fn atomic_move(_: &Path, _: &Path, _: bool) -> Result<(), String> {
        user_sid().map(|_| ())
    }
    pub(super) struct KernelOwner {
        pub(super) abandoned: bool,
    }
    impl KernelOwner {
        pub(super) fn acquire(_: &str) -> Result<Option<Self>, String> {
            user_sid().map(|_| None)
        }
    }
}

#[cfg(all(test, windows))]
pub(super) mod path_race_test {
    use super::*;
    use std::{cell::RefCell, time::Duration};

    struct Seam {
        path: PathBuf,
        start: mpsc::SyncSender<()>,
        done: mpsc::Receiver<()>,
    }
    thread_local! {
        static SEAM: RefCell<Option<Seam>> = const { RefCell::new(None) };
    }
    pub(crate) fn at_resolution(path: &Path) {
        let seam = SEAM.with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot.as_ref().is_some_and(|s| s.path == path) {
                slot.take()
            } else {
                None
            }
        });
        if let Some(seam) = seam {
            seam.start.send(()).unwrap();
            seam.done.recv_timeout(Duration::from_secs(5)).unwrap();
        }
    }
    /// Only a test-local thread is paused; no process-global hook/environment.
    pub(crate) fn interleave<T>(
        path: &Path,
        peer: impl FnOnce() -> bool + Send + 'static,
        open: impl FnOnce() -> T,
    ) -> (T, bool) {
        let (start, ready) = mpsc::sync_channel(1);
        let (finished, done) = mpsc::sync_channel(1);
        let worker = thread::spawn(move || {
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            let substituted = peer();
            finished.send(()).unwrap();
            substituted
        });
        SEAM.with(|slot| {
            assert!(slot.borrow().is_none());
            *slot.borrow_mut() = Some(Seam {
                path: path.to_owned(),
                start,
                done,
            });
        });
        let result = open();
        assert!(
            SEAM.with(|slot| slot.borrow_mut().take()).is_none(),
            "resolution seam not reached"
        );
        (result, worker.join().unwrap())
    }
    pub(crate) fn replace_with_junction(selected: &Path, moved: &Path, target: &Path) -> bool {
        if std::fs::rename(selected, moved).is_err() {
            return false; // Original-component deny-delete pin must win.
        }
        std::fs::create_dir(selected).unwrap();
        platform::authored_junction(selected, target).unwrap();
        true
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    fn home() -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "codex-authored-owner-{}",
            super::super::random_id().unwrap()
        ));
        std::fs::create_dir(&p).unwrap();
        p
    }
    #[test]
    fn owner_child_fixture() {
        let Some(home) = std::env::var_os("SOUFFLE_AUTHORED_OWNER_CHILD") else {
            return;
        };
        let home = HomeIdentity::open(Path::new(&home)).unwrap();
        let _owner = HomeOwner::try_acquire(&home)
            .unwrap()
            .expect("child elected");
        use std::io::Write as _;
        println!("AUTHORED_OWNER_READY");
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
    }
    #[test]
    fn named_mutex_cross_process_abandonment_is_not_retry_authority() {
        use std::{
            io::{BufRead, BufReader},
            process::{Command, Stdio},
            time::Duration,
        };
        let p = home();
        let home = HomeIdentity::open(&p).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "codex::coordination::tests::owner_child_fixture",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("SOUFFLE_AUTHORED_OWNER_CHILD", &p)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let out = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::sync_channel(1);
        let reader = thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                if line.unwrap().contains("AUTHORED_OWNER_READY") {
                    let _ = tx.send(());
                    break;
                }
            }
        });
        let ready = rx.recv_timeout(Duration::from_secs(10));
        if ready.is_err() {
            let _ = child.kill();
            let _ = child.wait();
            panic!("authored owner child not ready: {ready:?}");
        }
        reader.join().unwrap();
        // Open handle without ownership keeps abandoned kernel state observable.
        let peer = platform::peer_handle(&home).unwrap();
        assert!(HomeOwner::try_acquire(&home).unwrap().is_none());
        child.kill().unwrap();
        child.wait().unwrap();
        let owner = HomeOwner::try_acquire(&home).unwrap().unwrap();
        assert!(
            owner.abandoned,
            "terminated affine thread must report WAIT_ABANDONED"
        );
        assert!(HomeOwner::try_acquire(&home).unwrap().is_none());
        drop(owner);
        drop(peer);
        assert!(!HomeOwner::try_acquire(&home).unwrap().unwrap().abandoned);
        drop(home);
        std::fs::remove_dir(p).unwrap();
    }
    #[test]
    fn one_home_even_different_stores_and_movable_guard() {
        let p = home();
        let home = HomeIdentity::open(&p).unwrap();
        let owner = HomeOwner::try_acquire(&home).unwrap().unwrap();
        assert!(!owner.abandoned);
        assert!(HomeOwner::try_acquire(&home).unwrap().is_none());
        owner.bind_store(&home, Path::new("C:/authored/a")).unwrap();
        assert!(owner.bind_store(&home, Path::new("C:/authored/b")).is_err());
        thread::spawn(move || drop(owner)).join().unwrap();
        assert!(HomeOwner::try_acquire(&home).unwrap().is_some());
        drop(home);
        std::fs::remove_dir(p).unwrap();
    }
    #[test]
    fn capacity_is_shared_per_home_and_retains_owner_until_jobs_exit() {
        let p = home();
        let identity = HomeIdentity::open(&p).unwrap();
        let owner = HomeOwner::try_acquire(&identity).unwrap().unwrap();
        let mut workers = Vec::new();
        for _ in 0..4 {
            workers.push(owner.clone().try_worker().unwrap());
        }
        assert!(owner.try_worker().is_none());
        let mut pending = Vec::new();
        for _ in 0..256 {
            pending.push(owner.clone().try_pending().unwrap());
        }
        assert!(owner.try_pending().is_none());
        workers.pop();
        assert!(owner.try_worker().is_some());
        pending.pop();
        assert!(owner.try_pending().is_some());
        drop(owner);
        assert!(HomeOwner::try_acquire(&identity).unwrap().is_none());
        drop(workers);
        assert!(HomeOwner::try_acquire(&identity).unwrap().is_none());
        drop(pending);
        assert!(HomeOwner::try_acquire(&identity).unwrap().is_some());
        drop(identity);
        std::fs::remove_dir(p).unwrap();
    }
    #[test]
    fn home_case_alias_and_independent_home() {
        let p = home();
        let q = home();
        let a = HomeIdentity::open(&p).unwrap();
        let b = HomeIdentity::open(&PathBuf::from(p.to_string_lossy().to_uppercase())).unwrap();
        assert_eq!(a.fingerprint, b.fingerprint);
        let c = HomeIdentity::open(&q).unwrap();
        let _a = HomeOwner::try_acquire(&a).unwrap().unwrap();
        assert!(HomeOwner::try_acquire(&b).unwrap().is_none());
        assert!(HomeOwner::try_acquire(&c).unwrap().is_some());
        drop(_a);
        drop(a);
        drop(b);
        drop(c);
        std::fs::remove_dir(p).unwrap();
        std::fs::remove_dir(q).unwrap();
    }
    #[test]
    fn selected_pin_activity_child() {
        let Some(home) = std::env::var_os("SOUFFLE_AUTHORED_PIN_ACTIVITY") else {
            return;
        };
        let home = PathBuf::from(home);
        assert!(home.starts_with(std::env::var_os("TMPDIR").expect("task scratch")));
        // Native authored client effects only, never real Codex/history/auth.
        let db = rusqlite::Connection::open(home.join("authored-client.sqlite")).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE authored(value TEXT); INSERT INTO authored VALUES('synthetic-one');").unwrap();
        let sessions = home.join("authored-sessions");
        std::fs::create_dir(&sessions).unwrap();
        std::fs::write(
            home.join("authored-current.stage"),
            b"synthetic-current-state",
        )
        .unwrap();
        if std::env::var_os("SOUFFLE_AUTHORED_DIRECT_RENAME").is_some() {
            std::fs::rename(
                home.join("authored-current.stage"),
                home.join("authored-current"),
            )
            .unwrap();
        } else {
            std::fs::write(home.join("authored-current"), b"synthetic-current-state").unwrap();
            std::fs::remove_file(home.join("authored-current.stage")).unwrap();
        }
        use std::io::Write as _;
        println!("AUTHORED_PIN_ACTIVITY_READY");
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "finish-authored-activity");
        db.execute("INSERT INTO authored VALUES('synthetic-two')", [])
            .unwrap();
        std::fs::write(sessions.join("authored.stage"), b"synthetic-session").unwrap();
        std::fs::rename(
            sessions.join("authored.stage"),
            sessions.join("authored-current"),
        )
        .unwrap();
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    #[test]
    fn selected_pins_allow_native_client_home_and_current_store_activity() {
        native_client_activity(true, true);
    }
    #[test]
    fn selected_pins_allow_native_wal_nested_rename_and_compressed_current_activity() {
        native_client_activity(false, true);
    }
    #[test]
    fn unpinned_native_client_direct_home_rename_control_succeeds() {
        native_client_activity(true, false);
    }
    struct ActivityChild(std::process::Child);
    impl Drop for ActivityChild {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill(); // exact task-owned process handle, never PID/name cleanup
            }
            let _ = self.0.wait();
        }
    }
    fn native_client_activity(direct_rename: bool, pins_before_activity: bool) {
        use super::super::capsule::{CapsuleStore, CleanupAuthority, CleanupDisposition};
        use std::{
            io::{BufRead, BufReader, Write as _},
            process::{Command, Stdio},
            time::Duration,
        };
        let base = home();
        let selected = base.join("authored-home");
        std::fs::create_dir(&selected).unwrap();
        let open_selected = || {
            let identity = HomeIdentity::open(&selected).unwrap();
            let store = CapsuleStore::open(&base.join("authored-store"), identity.clone()).unwrap();
            (identity, store)
        };
        let selected_pins = pins_before_activity.then(open_selected);
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "codex::coordination::tests::selected_pin_activity_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("SOUFFLE_AUTHORED_PIN_ACTIVITY", &selected)
            .env_remove("SOUFFLE_AUTHORED_DIRECT_RENAME")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        if direct_rename {
            command.env("SOUFFLE_AUTHORED_DIRECT_RENAME", "1");
        }
        let mut owned_child = ActivityChild(command.spawn().unwrap());
        let child = &mut owned_child.0;
        let out = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::sync_channel(1);
        let reader = thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                if line.unwrap().contains("AUTHORED_PIN_ACTIVITY_READY") {
                    let _ = tx.send(());
                }
                // Keep draining the child's libtest footer until its exact handle exits.
            }
        });
        if rx.recv_timeout(Duration::from_secs(10)).is_err() {
            let _ = child.kill();
            let _ = child.wait();
            reader.join().unwrap();
            panic!("owned native client could not perform activity under selected home pins");
        }
        // The unpinned control uses this identical peer first, then installs
        // lifetime pins before concurrent WAL/nested-rename/store activity.
        let (identity, store) = selected_pins.unwrap_or_else(open_selected);
        // Real current-only compressed publication runs while the native client
        // owns its writable WAL. No sharing relaxation on selected components.
        let current = store
            .create_if(
                "authored-native-pin-event",
                serde_json::json!({"requests":["synthetic handoff"]}),
                || true,
            )
            .unwrap();
        store
            .replace_receipt(
                &current.event,
                1,
                serde_json::json!({"phase":"create_reserved","known":"synthetic"}),
            )
            .unwrap();
        assert_eq!(store.load(&current.event).unwrap().receipt.generation, 2);
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"finish-authored-activity\n")
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("owned native client activity deadline");
            }
            thread::sleep(Duration::from_millis(10));
        };
        reader.join().unwrap();
        assert!(status.success());
        let db = rusqlite::Connection::open(selected.join("authored-client.sqlite")).unwrap();
        assert_eq!(
            db.query_row("SELECT COUNT(*) FROM authored", [], |row| row
                .get::<_, u64>(0))
                .unwrap(),
            2
        );
        assert_eq!(
            std::fs::read(selected.join("authored-current")).unwrap(),
            b"synthetic-current-state"
        );
        assert_eq!(
            std::fs::read(selected.join("authored-sessions/authored-current")).unwrap(),
            b"synthetic-session"
        );
        drop(db);
        store
            .cleanup(
                &current.event,
                CleanupAuthority {
                    disposition: CleanupDisposition::VerifiedTerminal,
                    no_active_dependencies: true,
                    evidence: "authored exact terminal readback".into(),
                },
            )
            .unwrap();
        assert!(store.enumerate_current().unwrap().is_empty());
        drop(store);
        drop(identity);
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn pinned_original_component_cannot_be_reparsed_in_place() {
        let base = home();
        let selected = base.join("selected");
        let target = base.join("authored-target");
        std::fs::create_dir(&selected).unwrap();
        std::fs::create_dir(&target).unwrap();
        let pins = pin_selected_dirs(&selected).unwrap();
        let converted = platform::authored_junction(&selected, &target).is_ok();
        drop(pins);
        if converted {
            std::fs::remove_dir(&selected).unwrap();
        }
        std::fs::remove_dir_all(base).unwrap();
        assert!(
            !converted,
            "pinned original component must deny in-place junction substitution"
        );
    }
    #[test]
    fn original_home_path_cannot_redirect_at_resolution_interleaving() {
        for ancestor in [false, true] {
            let base = home();
            let selected = base.join("selected");
            let target = base.join("authored-target");
            let moved = base.join("original-moved");
            std::fs::create_dir(&selected).unwrap();
            std::fs::create_dir(&target).unwrap();
            let path = if ancestor {
                std::fs::create_dir(selected.join("home")).unwrap();
                std::fs::create_dir(target.join("home")).unwrap();
                selected.join("home")
            } else {
                selected.clone()
            };
            let expected = path.canonicalize().unwrap();
            let (result, substituted) = path_race_test::interleave(
                &path,
                {
                    let selected = selected.clone();
                    let target = target.clone();
                    let moved = moved.clone();
                    move || path_race_test::replace_with_junction(&selected, &moved, &target)
                },
                || HomeIdentity::open(&path),
            );
            let redirected = result.as_ref().is_ok_and(|home| home.canonical != expected);
            let rejected = result.as_ref().is_err_and(|e| e.contains("reparse"));
            drop(result);
            if substituted {
                std::fs::remove_dir(&selected).unwrap();
            }
            std::fs::remove_dir_all(&base).unwrap();
            assert!(
                !redirected,
                "junction inserted after validation redirected selected home (ancestor={ancestor})"
            );
            assert!(
                substituted && rejected,
                "junction inserted between validation and pinning must be rejected as reparse"
            );
        }
    }
    #[test]
    fn local_trust_rejects_reparse_and_detects_home_replacement_on_recheck() {
        let p = home();
        let target = p.join("authored-target");
        let link = p.join("authored-link");
        std::fs::create_dir(&target).unwrap();
        std::fs::create_dir(&link).unwrap();
        platform::authored_junction(&link, &target).unwrap();
        assert!(no_reparse(&link).is_err());
        assert!(HomeIdentity::open(&link).is_err());
        assert!(ensure_private_dir(&link.join("unexpected")).is_err());
        assert!(!target.join("unexpected").exists());
        std::fs::remove_dir(&link).unwrap();
        let identity = HomeIdentity::open(&target).unwrap();
        identity.revalidate().unwrap();
        std::fs::rename(&target, p.join("replacement")).unwrap();
        assert!(identity.revalidate().is_err(), "missing selected home is unavailable");
        std::fs::create_dir(&target).unwrap();
        let replacement = HomeIdentity::open(&target).unwrap();
        assert_ne!(identity.fingerprint, replacement.fingerprint);
        assert!(identity.revalidate().is_err(), "same pathname is not the same home identity");
        drop(replacement);
        drop(identity);
        std::fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn local_trust_home_rechecks_do_not_lock_native_atomic_publication() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let p = home();
        let identity = HomeIdentity::open(&p).unwrap();
        let stopped = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(std::sync::Barrier::new(2));
        let checking = identity.clone();
        let stop = stopped.clone();
        let begin = ready.clone();
        let reader = thread::spawn(move || {
            begin.wait();
            let mut errors = 0;
            while !stop.load(Ordering::SeqCst) {
                if checking.revalidate().is_err() { errors += 1; }
            }
            errors
        });
        ready.wait();
        let stage = p.join("authored-native.stage");
        let current = p.join("authored-native.current");
        let mut publication_error = None;
        for _ in 0..500 {
            if let Err(error) = std::fs::write(&stage, b"authored-current")
                .and_then(|_| std::fs::rename(&stage, &current)) {
                publication_error = Some(error);
                break;
            }
        }
        stopped.store(true, Ordering::SeqCst);
        let check_errors = reader.join().unwrap();
        drop(identity);
        std::fs::remove_dir_all(p).unwrap();
        assert!(publication_error.is_none(), "home recheck blocked native publication: {publication_error:?}");
        assert_eq!(check_errors, 0, "native publication blocked metadata rechecks");
    }
    #[test]
    fn private_directory_and_file_acl_checked_on_handle() {
        let p = home();
        let d = p.join("private");
        let _dir = ensure_private_dir(&d).unwrap();
        let path = d.join("compressed.stage.zst");
        let file = create_private_file(&path).unwrap();
        drop(file);
        assert!(open_private(&path, false).is_ok());
        assert!(
            open_private(&p, true).is_err(),
            "ambient inherited ACL is not accepted"
        );
        drop(_dir);
        std::fs::remove_dir_all(p).unwrap();
    }
}
