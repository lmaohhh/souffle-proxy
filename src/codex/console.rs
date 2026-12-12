//! Fatal overlap display. Only explicit --headless suppresses console allocation.
//! Win32 console APIs, not captured ANSI, implement the ordinary CMD presentation.
use std::io::Write;
use std::time::Duration;
pub(crate) const CONFLICT_TEXT: &str = "turn off either the stripping or nayumi";
pub(crate) const DISPLAY_TIME: Duration = Duration::from_secs(10);

pub(crate) fn fatal_conflict(headless: bool) -> ! {
    if headless {
        let _ = writeln!(std::io::stderr().lock(), "[FATAL] {CONFLICT_TEXT}");
    } else if let Err(error) = show_conflict(DISPLAY_TIME) {
        let _ = writeln!(
            std::io::stderr().lock(),
            "[FATAL] {CONFLICT_TEXT} (console display unavailable: {error})"
        );
    }
    crate::process_exit::exit(1)
}
pub(crate) fn show_conflict(hold: Duration) -> Result<(), String> {
    #[cfg(windows)]
    {
        windows::show(hold)
    }
    #[cfg(not(windows))]
    {
        // No native visual-parity claim for platforms not exercised by this lane.
        let mut out = std::io::stderr().lock();
        writeln!(out, "\x1b[1;31m{CONFLICT_TEXT}\x1b[0m").map_err(|_| "stderr unavailable")?;
        out.flush().map_err(|_| "stderr flush failed")?;
        std::thread::sleep(hold);
        Ok(())
    }
}

#[cfg(windows)]
mod windows {
    use super::*;
    use std::ffi::c_void;
    type Handle = *mut c_void;
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct Coord {
        x: i16,
        y: i16,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Font {
        size: u32,
        index: u32,
        cell: Coord,
        family: u32,
        weight: u32,
        face: [u16; 32],
    }
    #[repr(C)]
    struct Rect {
        left: i16,
        top: i16,
        right: i16,
        bottom: i16,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn AllocConsole() -> i32;
        fn FreeConsole() -> i32;
        fn CreateFileW(
            name: *const u16,
            access: u32,
            share: u32,
            security: *const c_void,
            creation: u32,
            flags: u32,
            template: Handle,
        ) -> Handle;
        fn CreateConsoleScreenBuffer(
            access: u32,
            share: u32,
            security: *const c_void,
            flags: u32,
            data: *const c_void,
        ) -> Handle;
        fn SetConsoleActiveScreenBuffer(handle: Handle) -> i32;
        fn GetCurrentConsoleFontEx(handle: Handle, maximum: i32, font: *mut Font) -> i32;
        fn SetCurrentConsoleFontEx(handle: Handle, maximum: i32, font: *const Font) -> i32;
        fn SetConsoleTextAttribute(handle: Handle, attributes: u16) -> i32;
        fn SetConsoleScreenBufferSize(handle: Handle, size: Coord) -> i32;
        fn SetConsoleWindowInfo(handle: Handle, absolute: i32, rect: *const Rect) -> i32;
        fn WriteConsoleW(
            handle: Handle,
            text: *const u16,
            length: u32,
            written: *mut u32,
            reserved: *const c_void,
        ) -> i32;
        fn CloseHandle(handle: Handle) -> i32;
    }
    fn error(step: &str) -> String {
        format!("{step}: {}", std::io::Error::last_os_error())
    }
    fn valid(handle: Handle) -> bool {
        !handle.is_null() && handle as isize != -1
    }
    struct Console {
        original: Handle,
        owned: Handle,
        font: Option<Font>,
        allocated: bool,
        active: bool,
    }
    impl Drop for Console {
        fn drop(&mut self) {
            unsafe {
                // Always restore before close/exit; never leave a parent's font/colors changed.
                if self.active {
                    SetConsoleActiveScreenBuffer(self.original);
                }
                if let Some(font) = &self.font {
                    SetCurrentConsoleFontEx(self.original, 0, font);
                }
                if valid(self.owned) {
                    CloseHandle(self.owned);
                }
                if valid(self.original) {
                    CloseHandle(self.original);
                }
                if self.allocated {
                    FreeConsole();
                }
            }
        }
    }
    fn block_banner() -> String {
        // Solid 3x5 glyphs are large/bold even when the
        // terminal host refuses font APIs. Each phrase line fits 80 columns.
        let glyph = |c| match c {
            'a' => [2, 5, 7, 5, 5],
            'e' => [7, 4, 6, 4, 7],
            'f' => [7, 4, 6, 4, 4],
            'g' => [7, 4, 5, 5, 7],
            'h' => [5, 5, 7, 5, 5],
            'i' => [7, 2, 2, 2, 7],
            'l' => [4, 4, 4, 4, 7],
            'm' => [5, 7, 7, 5, 5],
            'n' => [5, 7, 7, 7, 5],
            'o' => [7, 5, 5, 5, 7],
            'p' => [6, 5, 6, 4, 4],
            'r' => [6, 5, 6, 5, 5],
            's' => [7, 4, 7, 1, 7],
            't' => [7, 2, 2, 2, 2],
            'u' => [5, 5, 5, 5, 7],
            'y' => [5, 5, 2, 2, 2],
            ' ' => [0, 0, 0, 0, 0],
            _ => [0, 0, 0, 0, 0],
        };
        let mut out = String::from("\r\n");
        for line in ["turn off either the", "stripping or nayumi"] {
            for row in 0..5 {
                for character in line.chars() {
                    for column in (0..3).rev() {
                        out.push_str(if glyph(character)[row] & (1 << column) != 0 {
                            "█"
                        } else {
                            " "
                        });
                    }
                    out.push(' ');
                }
                out.push_str("\r\n");
            }
            out.push_str("\r\n");
        }
        out
    }
    pub(super) fn show(hold: Duration) -> Result<(), String> {
        let name: Vec<u16> = "CONOUT$\0".encode_utf16().collect();
        let mut console = Console {
            original: std::ptr::null_mut(),
            owned: std::ptr::null_mut(),
            font: None,
            allocated: false,
            active: false,
        };
        unsafe {
            console.original = CreateFileW(
                name.as_ptr(),
                0xc0000000,
                3,
                std::ptr::null(),
                3,
                0,
                std::ptr::null_mut(),
            );
            if !valid(console.original) {
                if AllocConsole() == 0 {
                    return Err(error("AllocConsole"));
                }
                console.allocated = true;
                console.original = CreateFileW(
                    name.as_ptr(),
                    0xc0000000,
                    3,
                    std::ptr::null(),
                    3,
                    0,
                    std::ptr::null_mut(),
                );
            }
            if !valid(console.original) {
                return Err(error("open CONOUT$"));
            }
            let mut font = Font {
                size: std::mem::size_of::<Font>() as u32,
                index: 0,
                cell: Coord::default(),
                family: 0,
                weight: 0,
                face: [0; 32],
            };
            if GetCurrentConsoleFontEx(console.original, 0, &mut font) == 0 {
                return Err(error("read console font"));
            }
            console.font = Some(font);
            console.owned =
                CreateConsoleScreenBuffer(0xc0000000, 3, std::ptr::null(), 1, std::ptr::null());
            if !valid(console.owned) {
                return Err(error("create private console buffer"));
            }
            font.cell = Coord { x: 0, y: 28 };
            font.family = 54;
            font.weight = 700;
            font.face = [0; 32];
            for (index, unit) in "Consolas".encode_utf16().enumerate() {
                font.face[index] = unit;
            }
            // A host may reject font APIs outright; the solid native banner below
            // remains the presentation fallback, never an immediate headless exit.
            let _ = SetCurrentConsoleFontEx(console.owned, 0, &font);
            // A private buffer owns colors/content; no clearing or recoloring shared history.
            if SetConsoleTextAttribute(console.owned, 0x0c) == 0 {
                return Err(error("set red console text"));
            }
            let _ = SetConsoleScreenBufferSize(console.owned, Coord { x: 80, y: 30 });
            let _ = SetConsoleWindowInfo(
                console.owned,
                1,
                &Rect {
                    left: 0,
                    top: 0,
                    right: 69,
                    bottom: 11,
                },
            );
            let text: Vec<u16> = format!("\r\n  {CONFLICT_TEXT}\r\n")
                .encode_utf16()
                .collect();
            let mut written = 0;
            if WriteConsoleW(
                console.owned,
                text.as_ptr(),
                text.len() as u32,
                &mut written,
                std::ptr::null(),
            ) == 0
                || written != text.len() as u32
            {
                return Err(error("write fatal console text"));
            }
            if SetConsoleActiveScreenBuffer(console.owned) == 0 {
                return Err(error("show fatal console buffer"));
            }
            console.active = true;
            // Windows Terminal/ConPTY can report success for a font change while
            // ignoring its size/weight. Use a native red block-letter banner there,
            // not ANSI bytes or an unverified font claim. The literal exact line is
            // retained above it for accessibility/search/copy.
            let mut actual_font = font;
            if GetCurrentConsoleFontEx(console.owned, 0, &mut actual_font) == 0
                || actual_font.cell.y < 28
                || actual_font.weight < 700
            {
                let _ = SetConsoleScreenBufferSize(console.owned, Coord { x: 80, y: 40 });
                let _ = SetConsoleWindowInfo(
                    console.owned,
                    1,
                    &Rect {
                        left: 0,
                        top: 0,
                        right: 79,
                        bottom: 29,
                    },
                );
                let banner: Vec<u16> = block_banner().encode_utf16().collect();
                let mut count = 0;
                if WriteConsoleW(
                    console.owned,
                    banner.as_ptr(),
                    banner.len() as u32,
                    &mut count,
                    std::ptr::null(),
                ) == 0
                    || count != banner.len() as u32
                {
                    return Err(error("write large bold native banner"));
                }
            }
            // All synchronous native writes are complete and visible before the clock.
            std::thread::sleep(hold);
        }
        Ok(()) // Drop restores the original buffer/font before the caller exits.
    }
    #[cfg(test)]
    mod tests {
        use super::*;
        #[repr(C)]
        #[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
        struct WindowRect {
            left: i16,
            top: i16,
            right: i16,
            bottom: i16,
        }
        #[repr(C)]
        #[derive(Clone, Copy, Default)]
        struct Info {
            size: Coord,
            cursor: Coord,
            attributes: u16,
            window: WindowRect,
            maximum: Coord,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetConsoleScreenBufferInfo(handle: Handle, info: *mut Info) -> i32;
            fn GetCurrentProcess() -> Handle;
            fn GetProcessHandleCount(process: Handle, count: *mut u32) -> i32;
        }
        // Run only in an owned isolated test process. It deliberately uses a real
        // Win32 console for buffer/font/color ownership, never an ANSI screenshot.
        #[test]
        fn real_console_restores_shared_state_and_closes_owned_handles() {
            const OWNED_TEST:&str="SOUFFLE_CODEX_OWNED_CONSOLE_TEST";
            if std::env::var_os(OWNED_TEST).is_none() {
                // A process-wide handle count cannot be measured while unrelated
                // concurrent SQLite/transport tests are opening handles. Exercise
                // the same real Win32 assertions in an owned exact-test child.
                let output=std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["codex::console::windows::tests::real_console_restores_shared_state_and_closes_owned_handles","--exact","--test-threads=1"])
                    .env(OWNED_TEST,"1").output().unwrap();
                assert!(output.status.success(),"owned console test failed: {} {}",String::from_utf8_lossy(&output.stdout),String::from_utf8_lossy(&output.stderr));
                return;
            }
            let name: Vec<u16> = "CONOUT$\0".encode_utf16().collect();
            let mut original = unsafe {
                CreateFileW(
                    name.as_ptr(),
                    0xc0000000,
                    3,
                    std::ptr::null(),
                    3,
                    0,
                    std::ptr::null_mut(),
                )
            };
            let allocated = !valid(original);
            if allocated {
                assert_ne!(
                    unsafe { AllocConsole() },
                    0,
                    "{}",
                    error("AllocConsole in test")
                );
                original = unsafe {
                    CreateFileW(
                        name.as_ptr(),
                        0xc0000000,
                        3,
                        std::ptr::null(),
                        3,
                        0,
                        std::ptr::null_mut(),
                    )
                };
            }
            assert!(valid(original), "{}", error("open test console"));
            let mut before = Info::default();
            assert_ne!(
                unsafe { GetConsoleScreenBufferInfo(original, &mut before) },
                0
            );
            let mut font = Font {
                size: std::mem::size_of::<Font>() as u32,
                index: 0,
                cell: Coord::default(),
                family: 0,
                weight: 0,
                face: [0; 32],
            };
            assert_ne!(
                unsafe { GetCurrentConsoleFontEx(original, 0, &mut font) },
                0
            );
            let mut handles_before = 0;
            assert_ne!(
                unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut handles_before) },
                0
            );
            for _ in 0..3 {
                show(Duration::from_millis(5)).unwrap();
            }
            let mut after = Info::default();
            assert_ne!(
                unsafe { GetConsoleScreenBufferInfo(original, &mut after) },
                0
            );
            let mut restored = font;
            assert_ne!(
                unsafe { GetCurrentConsoleFontEx(original, 0, &mut restored) },
                0
            );
            let mut handles_after = 0;
            assert_ne!(
                unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut handles_after) },
                0
            );
            assert_eq!(before.attributes, after.attributes);
            assert_eq!(
                (font.cell.x, font.cell.y, font.weight, font.face),
                (
                    restored.cell.x,
                    restored.cell.y,
                    restored.weight,
                    restored.face
                )
            );
            assert_eq!(
                handles_before, handles_after,
                "owned screen buffers/CONOUT handles must close"
            );
            unsafe {
                CloseHandle(original);
                if allocated {
                    FreeConsole();
                }
            }
        }
    }
}
