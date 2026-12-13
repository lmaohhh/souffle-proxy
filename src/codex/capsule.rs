//! Current-session capsules only. No history, journal, status or plaintext files.
//! JSON payloads are lane-independent; the controller owns semantic send barriers.
use super::coordination::{self as os, HomeIdentity, HomeOwner};
use mzstd::{Compressor, Decompressor, EncoderConfig, Level};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};

const STORE_BYTES: u64 = 64 << 20;
const STORE_UNITS: usize = 1024;
const MAX_EVENT_BYTES: usize = 512;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    version: u8,
    home: String,
    event: String,
    payload_hash: String,
    payload: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Receipt {
    version: u8,
    home: String,
    event: String,
    checkpoint_hash: String,
    pub(crate) generation: u64,
    state_hash: String,
    pub(crate) state: Value,
}
#[derive(Debug)]
pub(crate) struct Current {
    pub(crate) event: String,
    pub(crate) checkpoint: Value,
    pub(crate) receipt: Receipt,
}
#[derive(Debug)]
pub(crate) struct CurrentSummary {
    pub(crate) event: String,
    pub(crate) generation: u64,
    pub(crate) phase: String,
}
#[derive(Debug)]
pub(crate) struct CurrentEntry {
    /// Hashed directory key, including for corrupt/partial current records.
    pub(crate) key: String,
    pub(crate) current: Result<CurrentSummary, String>,
    /// Independently validated read-only hint for partial cleanup/reconciliation.
    /// It never restores an automatically actionable session without checkpoint.
    pub(crate) receipt_hint: Option<CurrentSummary>,
}
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Publication {
    Published,
    Unchanged,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CleanupDisposition {
    VerifiedTerminal,
    Resolved,
    ExplicitAbandonment,
}
/// Supplied ONLY after controller/external readback reconciliation. Storage cannot
/// infer external completion from timeout, absence, lock abandonment or corruption.
pub(crate) struct CleanupAuthority {
    pub(crate) disposition: CleanupDisposition,
    pub(crate) no_active_dependencies: bool,
    pub(crate) evidence: String,
}

pub(crate) struct CapsuleStore {
    namespace: PathBuf,
    home: HomeIdentity,
    owner: HomeOwner,
    // Pin the entire existing path against reparse/rename races for this lifetime.
    _pins: Vec<File>,
    namespace_pins: std::sync::Mutex<Vec<File>>,
    #[cfg(test)]
    fault: std::sync::Mutex<Option<&'static str>>,
    #[cfg(test)]
    counts: std::sync::Mutex<WriteCounts>,
}
#[cfg(test)]
#[derive(Default, Clone, Debug, PartialEq, Eq)]
struct WriteCounts {
    checkpoint_encodes: u64,
    receipt_encodes: u64,
    bytes: u64,
    writes: u64,
    flushes: u64,
    publishes: u64,
    deletes: u64,
}
impl CapsuleStore {
    /// Read-only open: no directory is created until a new incident is sealed.
    /// Retains owner lifetime; callers cannot drop election and keep writing.
    #[cfg(test)]
    pub(crate) fn open(root: &Path, home: HomeIdentity) -> Result<Self, String> {
        let owner =
            HomeOwner::try_acquire(&home)?.ok_or("home recovery owner is already elected")?;
        Self::open_owned(root, home, owner)
    }
    pub(crate) fn open_owned(
        root: &Path,
        home: HomeIdentity,
        owner: HomeOwner,
    ) -> Result<Self, String> {
        let home_now = HomeIdentity::open(&home.canonical)?;
        if home_now.fingerprint != home.fingerprint {
            return Err("canonical home replaced".into());
        }
        let (root, mut pins) = os::resolve_pinned(root)?;
        if overlaps(&root, &home.canonical) {
            return Err("recovery store/source home overlap".into());
        }
        let namespace = root.join(&home.fingerprint);
        pins.extend(os::pin_selected_dirs(&namespace)?);
        if namespace.try_exists().map_err(os::err)? {
            os::open_private(&namespace, true)?;
        }
        owner.bind_store(&home, &namespace)?;
        Ok(Self {
            namespace,
            home,
            owner,
            _pins: pins,
            namespace_pins: std::sync::Mutex::new(Vec::new()),
            #[cfg(test)]
            fault: std::sync::Mutex::new(None),
            #[cfg(test)]
            counts: std::sync::Mutex::new(WriteCounts::default()),
        })
    }
    pub(crate) fn revalidate_home(&self) -> Result<(), String> {
        self.owner.revalidate_home()
    }
    /// Immutable snapshot + positively unclaimed current receipt. An existing
    /// orphan/conflict is review, never reset-to-new. Repeated create is read-only.
    #[cfg(test)]
    pub(crate) fn create(&self, event: &str, payload: Value) -> Result<Current, String> {
        self.create_if(event, payload, || true)
    }
    /// Cooperative cancellation at both admission and publication. Compression
    /// stays in RAM; a late canceled export cannot create a new current unit.
    pub(crate) fn create_if(
        &self,
        event: &str,
        payload: Value,
        may_publish: impl Fn() -> bool,
    ) -> Result<Current, String> {
        let _lock = self.owner.store_lock()?;
        if !may_publish() {
            return Err("checkpoint canceled before encoding".into());
        }
        self.revalidate_home()?;
        let key = event_key(event)?;
        let dir = self.namespace.join(&key);
        let payload_hash = json_hash(&payload)?;
        if dir.try_exists().map_err(os::err)? {
            let existing = self.load_key(&key, Some(event))?;
            if json_hash(&existing.checkpoint)? != payload_hash {
                return Err("immutable checkpoint conflict".into());
            }
            return Ok(existing);
        }
        validate_value(&payload, CHECKPOINT_DECODED, 0)?;
        let envelope = Checkpoint {
            version: 1,
            home: self.home.fingerprint.clone(),
            event: event.into(),
            payload_hash,
            payload,
        };
        let frame = self.encode_json(Kind::Checkpoint, &envelope)?;
        let state = serde_json::json!({"phase":"unclaimed"});
        let receipt = Receipt {
            version: 1,
            home: self.home.fingerprint.clone(),
            event: event.into(),
            checkpoint_hash: super::digest(&frame),
            generation: 1,
            state_hash: json_hash(&state)?,
            state,
        };
        let tiny = self.encode_json(Kind::Receipt, &receipt)?;
        let (bytes, units) = self.usage()?;
        capacity(bytes, units, (frame.len() + tiny.len()) as u64, true)?;
        if !may_publish() {
            return Err("checkpoint canceled before publication".into());
        }
        self.revalidate_home()?;
        let _pins = os::pin_existing_dirs(&self.namespace)?;
        let _namespace = os::ensure_private_dir(&self.namespace)?;
        let mut retained = self
            .namespace_pins
            .lock()
            .map_err(|_| "namespace pins poisoned")?;
        if retained.is_empty() {
            *retained = os::pin_selected_dirs(&self.namespace)?;
        }
        drop(retained);
        // Create-new with protected ACL from its first visible instant.
        let _event = os::create_private_dir(&dir)?;
        self.publish(&dir, "checkpoint.zst", &frame, false)?;
        self.hit("checkpoint_published")?;
        self.publish(&dir, "receipt.zst", &tiny, false)?;
        self.load_key(&key, Some(event))
    }
    /// Read-only reconciliation hint, including a surviving receipt after partial
    /// snapshot deletion. This alone is NEVER permission to send; load() requires
    /// the complete matching snapshot+receipt pair for restored current state.
    pub(crate) fn current_receipt(&self, event: &str) -> Result<Receipt, String> {
        let _lock = self.owner.store_lock()?;
        self.receipt_key(&event_key(event)?, Some(event))
    }
    pub(crate) fn current_receipt_key(&self, key: &str) -> Result<Receipt, String> {
        if !is_digest(key) {
            return Err("invalid receipt unit identity".into());
        }
        let _lock = self.owner.store_lock()?;
        self.receipt_key(key, None)
    }
    fn receipt_key(&self, key: &str, event: Option<&str>) -> Result<Receipt, String> {
        let dir = self.namespace.join(key);
        let _pins = os::pin_existing_dirs(&dir)?;
        let bytes = read_frame(&dir.join("receipt.zst"), Kind::Receipt)?;
        let receipt: Receipt = serde_json::from_slice(&decode(Kind::Receipt, &bytes)?)
            .map_err(|_| "invalid receipt JSON")?;
        if receipt.version != 1
            || receipt.home != self.home.fingerprint
            || event_key(&receipt.event)? != key
            || event.is_some_and(|e| e != receipt.event)
            || receipt.generation == 0
            || !is_digest(&receipt.checkpoint_hash)
            || receipt.state_hash != json_hash(&receipt.state)?
        {
            return Err("receipt identity/hash mismatch".into());
        }
        validate_state(&receipt.state)?;
        Ok(receipt)
    }
    #[cfg(test)]
    pub(crate) fn enumerate_unresolved(&self) -> Result<Vec<CurrentEntry>, String> {
        self.enumerate_current()
    }
    pub(crate) fn load(&self, event: &str) -> Result<Current, String> {
        let _lock = self.owner.store_lock()?;
        self.load_key(&event_key(event)?, Some(event))
    }
    /// Exact directory presence, including every partial/corrupt current unit.
    /// No payload read, repair or history scan; an error never means absence.
    pub(crate) fn has_current(&self, event: &str) -> Result<bool, String> {
        let _lock=self.owner.store_lock()?;
        let key=event_key(event)?;
        let _pins=os::pin_existing_dirs(&self.namespace)?;
        if !self.namespace.try_exists().map_err(os::err)? {return Ok(false);}
        os::open_private(&self.namespace,true)?;
        self.namespace.join(key).try_exists().map_err(os::err)
    }
    /// Compare-and-replace current state, no append/history API. Same state is a
    /// true zero-write/zero-recompress no-op. Parent owns semantic phase ordering.
    /// A lost successful publication may be retried with expected_generation-1
    /// only when the exact already-published state is identical.
    pub(crate) fn replace_receipt(
        &self,
        event: &str,
        expected_generation: u64,
        state: Value,
    ) -> Result<Publication, String> {
        validate_state(&state)?;
        validate_value(&state, RECEIPT_DECODED, 0)?;
        let _lock = self.owner.store_lock()?;
        let key = event_key(event)?;
        let current = self.load_key(&key, Some(event))?;
        if current.receipt.state == state
            && (current.receipt.generation == expected_generation
                || expected_generation.checked_add(1) == Some(current.receipt.generation))
        {
            return Ok(Publication::Unchanged);
        }
        if current.receipt.generation != expected_generation {
            return Err("receipt generation conflict".into());
        }
        let next = Receipt {
            generation: expected_generation
                .checked_add(1)
                .ok_or("receipt generation exhausted")?,
            state_hash: json_hash(&state)?,
            state,
            ..current.receipt
        };
        let frame = self.encode_json(Kind::Receipt, &next)?;
        let (bytes, units) = self.usage()?;
        // Include old receipt AND compressed staging peak, not only final delta.
        capacity(bytes, units, frame.len() as u64, false)?;
        let dir = self.namespace.join(key);
        let _pins = os::pin_existing_dirs(&dir)?;
        self.publish(&dir, "receipt.zst", &frame, true)?;
        let loaded = self.load_key(&event_key(event)?, Some(event))?;
        if loaded.receipt.generation != next.generation || loaded.receipt.state != next.state {
            return Err("receipt publication readback mismatch".into());
        }
        Ok(Publication::Published)
    }
    /// Includes every current event, including corrupt/partial records as review
    /// errors. Never repairs, deletes, replays or historical-rescans on read.
    pub(crate) fn enumerate_current(&self) -> Result<Vec<CurrentEntry>, String> {
        let _lock = self.owner.store_lock()?;
        let capacity_error = self.usage().err();
        self.keys()?
            .into_iter()
            .map(|key| {
                // Validate one complete snapshot directly into RAM then release
                // its payload before retaining this tiny index entry. Never
                // accumulate up to 1024 decoded 4MiB histories on startup.
                let current = match &capacity_error {
                    Some(reason) => Err(format!("active store requires review: {reason}")),
                    None => self.load_key(&key, None).map(|full| CurrentSummary {
                        event: full.event,
                        generation: full.receipt.generation,
                        phase: full.receipt.state["phase"]
                            .as_str()
                            .unwrap_or("")
                            .to_owned(),
                    }),
                };
                let receipt_hint =
                    self.receipt_key(&key, None)
                        .ok()
                        .map(|receipt| CurrentSummary {
                            event: receipt.event,
                            generation: receipt.generation,
                            phase: receipt.state["phase"].as_str().unwrap_or("").to_owned(),
                        });
                Ok(CurrentEntry {
                    key,
                    current,
                    receipt_hint,
                })
            })
            .collect()
    }
    pub(crate) fn cleanup(&self, event: &str, authority: CleanupAuthority) -> Result<(), String> {
        self.cleanup_current_key(&event_key(event)?, authority)
    }
    /// Exact enumerated hashed key supports explicit abandonment of a corrupt or
    /// partial current unit whose plaintext event is no longer recoverable.
    pub(crate) fn cleanup_current_key(
        &self,
        key: &str,
        authority: CleanupAuthority,
    ) -> Result<(), String> {
        if !is_digest(key) {
            return Err("invalid cleanup unit identity".into());
        }
        let accepted_disposition = [
            CleanupDisposition::VerifiedTerminal,
            CleanupDisposition::Resolved,
            CleanupDisposition::ExplicitAbandonment,
        ]
        .contains(&authority.disposition);
        if !accepted_disposition
            || !authority.no_active_dependencies
            || authority.evidence.trim().is_empty()
            || authority.evidence.len() > MAX_EVENT_BYTES
        {
            return Err(
                "cleanup needs explicit reconciled authority and no active dependency".into(),
            );
        }
        let _lock = self.owner.store_lock()?;
        let dir = self.namespace.join(key);
        if !dir.try_exists().map_err(os::err)? {
            return Ok(());
        }
        let pins = os::pin_existing_dirs(&dir)?;
        let files = self.checked_event_files(&dir, false)?;
        // Keep tiny known-ID receipt until the snapshot is gone. Any interruption
        // leaves a directory/partial pair which create() refuses to initialize.
        for file in files
            .iter()
            .filter(|p| p.file_name().is_none_or(|n| n != "receipt.zst"))
        {
            self.delete(file)?;
            self.hit("cleanup_partial")?;
        }
        if files
            .iter()
            .any(|p| p.file_name().is_some_and(|n| n == "receipt.zst"))
        {
            self.delete(&dir.join("receipt.zst"))?;
        }
        drop(pins); // release event-directory deny-delete handle before removal
        fs::remove_dir(&dir).map_err(os::err)?;
        Ok(())
    }
    fn load_key(&self, key: &str, event: Option<&str>) -> Result<Current, String> {
        let dir = self.namespace.join(key);
        let _pins = os::pin_existing_dirs(&dir)?;
        os::open_private(&dir, true)?;
        self.event_files(&dir)?;
        let checkpoint_frame = read_frame(&dir.join("checkpoint.zst"), Kind::Checkpoint)?;
        let bytes = decode(Kind::Checkpoint, &checkpoint_frame)?;
        let cp: Checkpoint =
            serde_json::from_slice(&bytes).map_err(|_| "invalid checkpoint JSON")?;
        if cp.version != 1
            || cp.home != self.home.fingerprint
            || event_key(&cp.event)? != key
            || event.is_some_and(|e| e != cp.event)
            || json_hash(&cp.payload)? != cp.payload_hash
        {
            return Err("checkpoint version/home/event/hash mismatch".into());
        }
        let receipt_frame = read_frame(&dir.join("receipt.zst"), Kind::Receipt)?;
        let receipt: Receipt = serde_json::from_slice(&decode(Kind::Receipt, &receipt_frame)?)
            .map_err(|_| "invalid receipt JSON")?;
        if receipt.version != 1
            || receipt.home != cp.home
            || receipt.event != cp.event
            || receipt.checkpoint_hash != super::digest(&checkpoint_frame)
            || receipt.generation == 0
            || receipt.state_hash != json_hash(&receipt.state)?
        {
            return Err("receipt version/home/event/checkpoint/generation/hash mismatch".into());
        }
        validate_state(&receipt.state)?;
        Ok(Current {
            event: cp.event,
            checkpoint: cp.payload,
            receipt,
        })
    }
    fn keys(&self) -> Result<Vec<String>, String> {
        if !self.namespace.try_exists().map_err(os::err)? {
            return Ok(Vec::new());
        }
        let _pins = os::pin_existing_dirs(&self.namespace)?;
        os::open_private(&self.namespace, true)?;
        let mut keys = Vec::new();
        for entry in fs::read_dir(&self.namespace).map_err(os::err)? {
            let entry = entry.map_err(os::err)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| "non-UTF8 recovery directory")?;
            if !is_digest(&name) {
                return Err("unexpected recovery namespace entry".into());
            }
            os::open_private(&entry.path(), true)?;
            keys.push(name);
            if keys.len() > STORE_UNITS {
                return Err("active recovery unit capacity".into());
            }
        }
        keys.sort();
        Ok(keys)
    }
    fn event_files(&self, dir: &Path) -> Result<Vec<PathBuf>, String> {
        self.checked_event_files(dir, true)
    }
    fn checked_event_files(&self, dir: &Path, enforce_size: bool) -> Result<Vec<PathBuf>, String> {
        let mut out = Vec::new();
        for entry in fs::read_dir(dir).map_err(os::err)? {
            let entry = entry.map_err(os::err)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| "non-UTF8 recovery file")?;
            if name != "checkpoint.zst" && name != "receipt.zst" && !is_stage(&name) {
                return Err("unexpected active recovery file".into());
            }
            let file = os::open_private(&entry.path(), false)?;
            let limit = if name == "receipt.zst" {
                RECEIPT_COMPRESSED
            } else {
                CHECKPOINT_COMPRESSED
            };
            if enforce_size && file.metadata().map_err(os::err)?.len() > limit as u64 {
                return Err("active recovery file capacity".into());
            }
            out.push(entry.path());
            if out.len() > 8 {
                return Err("active recovery staging capacity".into());
            }
        }
        out.sort();
        Ok(out)
    }
    fn usage(&self) -> Result<(u64, usize), String> {
        let keys = self.keys()?;
        let mut bytes = 0u64;
        for key in &keys {
            let dir = self.namespace.join(key);
            let _pin = os::pin_existing_dirs(&dir)?;
            for path in self.event_files(&dir)? {
                bytes = bytes
                    .checked_add(
                        os::open_private(&path, false)?
                            .metadata()
                            .map_err(os::err)?
                            .len(),
                    )
                    .ok_or("store byte overflow")?;
                if bytes > STORE_BYTES {
                    return Err("active recovery byte capacity".into());
                }
            }
        }
        Ok((bytes, keys.len()))
    }
    fn encode_json(&self, kind: Kind, value: &impl Serialize) -> Result<Vec<u8>, String> {
        // Serializer writes into bounded RAM, never a plaintext file or oversized Vec.
        let mut writer = BoundedVec {
            bytes: Vec::new(),
            limit: kind.bounds().1,
        };
        serde_json::to_writer(&mut writer, value)
            .map_err(|_| "decoded capsule serialization limit")?;
        #[cfg(test)]
        {
            let mut c = self.counts.lock().unwrap();
            match kind {
                Kind::Checkpoint => c.checkpoint_encodes += 1,
                Kind::Receipt => c.receipt_encodes += 1,
            }
        }
        encode(kind, &writer.bytes)
    }
    fn publish(&self, dir: &Path, name: &str, frame: &[u8], replace: bool) -> Result<(), String> {
        let _pins = os::pin_existing_dirs(dir)?;
        let target = dir.join(name);
        let stage = dir.join(format!("{}.stage.zst", super::random_id()?));
        let result = (|| {
            let mut file = os::create_private_file(&stage)?;
            self.hit("stage_opened")?;
            #[cfg(test)]
            if self.fault.lock().unwrap().as_ref() == Some(&"short_write") {
                let half = frame.len() / 2;
                file.write_all(&frame[..half]).map_err(os::err)?;
                let mut c = self.counts.lock().unwrap();
                c.bytes += half as u64;
                c.writes += 1;
                return Err("injected short write".into());
            }
            file.write_all(frame).map_err(os::err)?;
            #[cfg(test)]
            {
                let mut c = self.counts.lock().unwrap();
                c.bytes += frame.len() as u64;
                c.writes += 1;
            }
            self.hit("written")?;
            self.hit("flush")?;
            file.sync_all().map_err(os::err)?;
            #[cfg(test)]
            {
                self.counts.lock().unwrap().flushes += 1;
            }
            self.hit("flushed")?;
            drop(file);
            self.hit("rename")?;
            os::atomic_move(&stage, &target, replace)?;
            #[cfg(test)]
            {
                self.counts.lock().unwrap().publishes += 1;
            }
            self.hit("published")?;
            let kind = if name == "checkpoint.zst" {
                Kind::Checkpoint
            } else {
                Kind::Receipt
            };
            if read_frame(&target, kind)? != frame {
                return Err("compressed publication readback mismatch".into());
            }
            Ok(())
        })();
        // Best effort compressed-stage cleanup only; never rolls back published authority.
        if stage.exists() {
            let _ = self.delete(&stage);
        }
        result
    }
    fn delete(&self, path: &Path) -> Result<(), String> {
        let file = os::open_private(path, false)?;
        drop(file);
        fs::remove_file(path).map_err(os::err)?;
        #[cfg(test)]
        {
            self.counts.lock().unwrap().deletes += 1;
        }
        Ok(())
    }
    fn hit(&self, _point: &'static str) -> Result<(), String> {
        #[cfg(test)]
        {
            let fault = *self.fault.lock().unwrap();
            if fault.is_some_and(|f| f.strip_prefix("crash_") == Some(_point)) {
                std::process::exit(73);
            }
            if fault == Some(_point) {
                return Err(format!("injected {_point}"));
            }
        }
        Ok(())
    }
}
fn is_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn event_key(event: &str) -> Result<String, String> {
    if event.is_empty() || event.len() > MAX_EVENT_BYTES || event.chars().any(char::is_control) {
        return Err("invalid recovery event identity".into());
    }
    Ok(super::digest(event.as_bytes()))
}
fn is_stage(s: &str) -> bool {
    s.strip_suffix(".stage.zst").is_some_and(|id| {
        id.len() == 36
            && id.bytes().enumerate().all(|(i, b)| {
                if [8, 13, 18, 23].contains(&i) {
                    b == b'-'
                } else {
                    b.is_ascii_hexdigit()
                }
            })
    })
}
fn json_hash(v: &Value) -> Result<String, String> {
    validate_value(v, CHECKPOINT_DECODED, 0)?;
    let mut writer = BoundedVec {
        bytes: Vec::new(),
        limit: CHECKPOINT_DECODED,
    };
    serde_json::to_writer(&mut writer, v).map_err(|_| "capsule hash serialization limit")?;
    Ok(super::digest(&writer.bytes))
}
// Release-dependency A/B rejected the stream's CPU cost on escaped/many-node
// JSON. Keep the exact alternative only for bounded regression/probe coverage.
#[cfg(test)]
fn streamed_json_hash(v: &Value) -> Result<String, String> {
    validate_value(v, CHECKPOINT_DECODED, 0)?;
    serialized_hash(v, CHECKPOINT_DECODED)
}
#[cfg(test)]
fn serialized_hash(v: &impl Serialize, limit: usize) -> Result<String, String> {
    let mut writer = BoundedDigest::new(limit);
    serde_json::to_writer(&mut writer, v).map_err(|_| "capsule hash serialization limit")?;
    Ok(writer.finish())
}

/// Hash the serializer's exact byte stream without retaining the full JSON.
#[cfg(test)]
struct BoundedDigest {
    digest: ring::digest::Context,
    written: usize,
    limit: usize,
    buffer: [u8; 4096],
    buffered: usize,
}
#[cfg(test)]
impl BoundedDigest {
    fn new(limit: usize) -> Self {
        Self {
            digest: ring::digest::Context::new(&ring::digest::SHA256), written: 0, limit,
            buffer: [0; 4096], buffered: 0,
        }
    }
    fn drain(&mut self) {
        if self.buffered != 0 {
            self.digest.update(&self.buffer[..self.buffered]);
            self.buffered = 0;
        }
    }
    fn finish(mut self) -> String {
        self.drain();
        let digest = self.digest.finish();
        let mut out = String::with_capacity(64);
        for byte in digest.as_ref() {
            use std::fmt::Write as _;
            let _ = write!(out, "{byte:02x}");
        }
        out
    }
}
#[cfg(test)]
impl Write for BoundedDigest {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let next = self.written.checked_add(bytes.len())
            .filter(|n| *n <= self.limit)
            .ok_or_else(|| std::io::Error::other("decoded capsule limit"))?;
        // Serde emits punctuation/escapes as tiny writes. Coalesce them in a
        // fixed stack buffer; large slices still go directly to SHA256.
        if bytes.len() >= self.buffer.len() {
            self.drain();
            self.digest.update(bytes);
        } else {
            if bytes.len() > self.buffer.len() - self.buffered { self.drain(); }
            self.buffer[self.buffered..self.buffered + bytes.len()].copy_from_slice(bytes);
            self.buffered += bytes.len();
        }
        self.written = next;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> { self.drain(); Ok(()) }
}
// Stop oversized/deeply nested authored or restored JSON before serde recurses or
// hashing grows an unbounded temporary. Serialized-byte cap remains independent.
fn validate_value(v: &Value, remaining: usize, depth: usize) -> Result<usize, String> {
    if depth >= 120 || remaining == 0 {
        return Err("capsule JSON work/depth limit".into());
    }
    let mut left = remaining - 1;
    match v {
        Value::String(s) => {
            left = left.checked_sub(s.len()).ok_or("capsule JSON byte limit")?;
        }
        Value::Array(items) => {
            for item in items {
                left = validate_value(item, left, depth + 1)?;
            }
        }
        Value::Object(items) => {
            for (key, item) in items {
                left = left
                    .checked_sub(key.len())
                    .ok_or("capsule JSON byte limit")?;
                left = validate_value(item, left, depth + 1)?;
            }
        }
        _ => (),
    }
    Ok(left)
}
fn validate_state(state: &Value) -> Result<(), String> {
    let phase = state
        .get("phase")
        .and_then(Value::as_str)
        .ok_or("current receipt phase missing")?;
    if !matches!(
        phase,
        "unclaimed"
            | "create_reserved"
            | "created"
            | "preparation_reserved"
            | "preparation_accepted"
            | "continue_reserved"
            | "continue_accepted"
            | "review"
            | "uncertain"
    ) {
        return Err("unknown/terminal receipt phase forbidden".into());
    }
    Ok(())
}
fn capacity(bytes: u64, units: usize, addition: u64, new_unit: bool) -> Result<(), String> {
    if bytes.checked_add(addition).is_none_or(|v| v > STORE_BYTES)
        || units
            .checked_add(usize::from(new_unit))
            .is_none_or(|v| v > STORE_UNITS)
    {
        return Err("active recovery store full".into());
    }
    Ok(())
}
fn read_frame(path: &Path, kind: Kind) -> Result<Vec<u8>, String> {
    let mut file = os::open_private(path, false)?;
    let limit = kind.bounds().0;
    let size = file.metadata().map_err(os::err)?.len();
    if size > limit as u64 {
        return Err("compressed capsule limit".into());
    }
    let mut bytes = Vec::with_capacity(size as usize);
    Read::by_ref(&mut file)
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(os::err)?;
    if bytes.len() as u64 != size {
        return Err("capsule file changed/limit exceeded".into());
    }
    Ok(bytes)
}
struct BoundedVec {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for BoundedVec {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self
            .bytes
            .len()
            .checked_add(bytes.len())
            .is_none_or(|n| n > self.limit)
        {
            return Err(std::io::Error::other("decoded capsule limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn overlaps(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    let (a, b) = (
        PathBuf::from(a.as_os_str().to_string_lossy().to_lowercase()),
        PathBuf::from(b.as_os_str().to_string_lossy().to_lowercase()),
    );
    a.starts_with(&b) || b.starts_with(&a)
}

const CHECKPOINT_COMPRESSED: usize = 2 << 20;
const CHECKPOINT_DECODED: usize = 4 << 20;
const RECEIPT_COMPRESSED: usize = 16 << 10;
const RECEIPT_DECODED: usize = 64 << 10;
const WINDOW: u64 = 8 << 20;

#[derive(Clone, Copy)]
enum Kind {
    Checkpoint,
    Receipt,
}
impl Kind {
    fn bounds(self) -> (usize, usize) {
        match self {
            Self::Checkpoint => (CHECKPOINT_COMPRESSED, CHECKPOINT_DECODED),
            Self::Receipt => (RECEIPT_COMPRESSED, RECEIPT_DECODED),
        }
    }
    fn level(self) -> i32 {
        match self {
            Self::Checkpoint => 21,
            Self::Receipt => 10,
        }
    }
}

fn encode(kind: Kind, bytes: &[u8]) -> Result<Vec<u8>, String> {
    let (compressed, decoded) = kind.bounds();
    if bytes.len() > decoded {
        return Err("decoded capsule limit".into());
    }
    let config = EncoderConfig::default()
        .with_level(Level::try_from(kind.level()).map_err(|e| e.to_string())?)
        .with_checksum(true)
        .with_content_size(true)
        .with_params(mzstd::CompressionParams::default().with_window_log(23));
    let frame = Compressor::new(config)
        .map_err(|e| e.to_string())?
        .compress(bytes)
        .map_err(|e| e.to_string())?;
    if frame.len() > compressed {
        return Err("compressed capsule limit".into());
    }
    Ok(frame)
}
fn decode(kind: Kind, bytes: &[u8]) -> Result<Vec<u8>, String> {
    use mzstd::decompressor::{FrameHeaderInfo, FrameKind};
    use mzstd::{DecodeLimits, DecoderConfig, FrameFormat, FrameMode};
    let (compressed, decoded) = kind.bounds();
    if bytes.len() > compressed {
        return Err("compressed capsule limit".into());
    }
    // Inspect before allocating. Only our single checksummed, sized frame is valid.
    let h = FrameHeaderInfo::parse(bytes, FrameFormat::Standard).map_err(|e| e.to_string())?;
    if h.kind != FrameKind::Zstandard || !h.checksum || h.dictionary_id.is_some() {
        return Err("capsule frame policy".into());
    }
    let size = h.content_size.ok_or("capsule content size missing")?;
    if size > decoded as u64 {
        return Err("decoded capsule limit".into());
    }
    if h.window_size > WINDOW {
        return Err("capsule window limit".into());
    }
    let limits = DecodeLimits::default()
        .with_max_window_log(23)
        .map_err(|e| e.to_string())?
        .with_max_input_bytes(Some(compressed as u64))
        .with_max_output_bytes(Some(decoded as u64));
    let config = DecoderConfig::default()
        .with_frame_mode(FrameMode::Single)
        .with_limits(limits);
    let mut output = vec![0; size as usize];
    let written = Decompressor::new(config)
        .decompress_to_slice(bytes, &mut output)
        .map_err(|e| e.to_string())?;
    if written != output.len() {
        return Err("capsule content length mismatch".into());
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bounded_json_hash_reference(v: &Value) -> Result<String, String> {
        validate_value(v, CHECKPOINT_DECODED, 0)?;
        let mut writer = BoundedVec { bytes: Vec::new(), limit: CHECKPOINT_DECODED };
        serde_json::to_writer(&mut writer, v).map_err(|_| "capsule hash serialization limit")?;
        Ok(super::super::digest(&writer.bytes))
    }

    #[test]
    fn streamed_hash_aborts_without_partial_digest() {
        struct LateError;
        impl Serialize for LateError {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(Some(2))?;
                seq.serialize_element("authored prefix")?;
                Err(serde::ser::Error::custom("authored late error"))
            }
        }
        assert_eq!(serialized_hash(&LateError, 1024).unwrap_err(), "capsule hash serialization limit");
        let mut writer = BoundedDigest::new(4);
        writer.write_all(b"1234").unwrap();
        assert!(writer.write_all(b"5").is_err());
        assert_eq!(writer.written, 4);
        writer.flush().unwrap();
        assert_eq!(writer.finish(), super::super::digest(b"1234"));
        let mut writer = BoundedDigest::new(usize::MAX);
        writer.written = usize::MAX;
        assert!(writer.write_all(b"1").is_err(), "checked_add must refuse overflow");
        for length in [4095, 4096, 4097, 8193] {
            let bytes = vec![b'x'; length];
            let mut writer = BoundedDigest::new(length);
            for chunk in bytes.chunks(7) { writer.write_all(chunk).unwrap(); }
            assert_eq!(writer.finish(), super::super::digest(&bytes));
        }
    }

    #[test]
    fn streamed_capsule_hash_matches_bounded_vec_reference() {
        let values = [
            Value::Null, serde_json::json!([true, false, 0, -1, 1.25, 1e100]),
            serde_json::json!({"z":"\u{0000}\n\r\t\\\"", "a":"Authored 😃 中 é", "nested":[{"b":2,"a":1}]}),
            Value::String("escape\n😃\\".repeat(16384)),
        ];
        for value in values {
            let reference = bounded_json_hash_reference(&value);
            assert_eq!(json_hash(&value), reference);
            assert_eq!(streamed_json_hash(&value), reference);
        }
    }

    #[test]
    fn streamed_hash_enforces_exact_serialized_limit() {
        for length in [CHECKPOINT_DECODED - 3, CHECKPOINT_DECODED - 2, CHECKPOINT_DECODED - 1] {
            let value = Value::String("x".repeat(length));
            let actual = json_hash(&value);
            assert_eq!(actual, bounded_json_hash_reference(&value));
            assert_eq!(streamed_json_hash(&value), actual);
            assert_eq!(actual.is_ok(), length + 2 <= CHECKPOINT_DECODED);
        }
        let escaped = Value::String("\u{0000}".repeat(CHECKPOINT_DECODED / 6 + 1));
        assert_eq!(json_hash(&escaped).unwrap_err(), "capsule hash serialization limit");
        assert_eq!(streamed_json_hash(&escaped), json_hash(&escaped));
        let mut deep = Value::Null;
        for _ in 0..120 { deep = Value::Array(vec![deep]); }
        assert_eq!(json_hash(&deep).unwrap_err(), "capsule JSON work/depth limit");
        assert_eq!(streamed_json_hash(&deep), json_hash(&deep));
    }


    #[cfg(windows)]
    struct Fixture {
        base: PathBuf,
        home: HomeIdentity,
        store: CapsuleStore,
    }
    #[cfg(windows)]
    impl Fixture {
        fn new() -> Self {
            let base = std::env::temp_dir().join(format!(
                "codex-authored-store-{}",
                super::super::random_id().unwrap()
            ));
            let source = base.join("synthetic-home");
            fs::create_dir_all(&source).unwrap();
            let home = HomeIdentity::open(&source).unwrap();
            let owner = HomeOwner::try_acquire(&home).unwrap().unwrap();
            drop(owner);
            let store = CapsuleStore::open(&base.join("active"), home.clone()).unwrap();
            Self { base, home, store }
        }
        fn authority() -> CleanupAuthority {
            CleanupAuthority {
                disposition: CleanupDisposition::VerifiedTerminal,
                no_active_dependencies: true,
                evidence: "authored terminal turn readback".into(),
            }
        }
        fn event_dir(&self, event: &str) -> PathBuf {
            self.store.namespace.join(event_key(event).unwrap())
        }
        fn reopen(&self) -> CapsuleStore {
            CapsuleStore::open_owned(
                &self.base.join("active"),
                self.home.clone(),
                self.store.owner.clone(),
            )
            .unwrap()
        }
    }
    #[cfg(windows)]
    impl Drop for Fixture {
        fn drop(&mut self) { /* store pins drop after this; scoped cleanup below owns fixture root */
        }
    }
    #[cfg(windows)]
    fn dispose(f: Fixture) {
        let path = f.base.clone();
        drop(f);
        fs::remove_dir_all(path).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn cancellation_after_encoding_never_publishes_current_unit() {
        for late in [false, true] {
            let f = Fixture::new();
            let calls = std::cell::Cell::new(0);
            let result = f.store.create_if(
                "authored-cancel-event",
                serde_json::json!({"requests":["authored cancel handoff"]}),
                || {
                    calls.set(calls.get() + 1);
                    late && calls.get() == 1
                },
            );
            let error = result.unwrap_err();
            assert!(error.contains(if late {
                "before publication"
            } else {
                "before encoding"
            }));
            assert_eq!(calls.get(), if late { 2 } else { 1 });
            let counts = f.store.counts.lock().unwrap().clone();
            assert_eq!(counts.checkpoint_encodes, u64::from(late));
            assert_eq!(counts.receipt_encodes, u64::from(late));
            assert_eq!(
                (
                    counts.bytes,
                    counts.writes,
                    counts.flushes,
                    counts.publishes
                ),
                (0, 0, 0, 0)
            );
            assert!(!f.base.join("active").exists());
            dispose(f);
        }
    }

    #[cfg(windows)]
    #[test]
    fn actual_current_roundtrip_immutable_and_zero_write_steady_state() {
        let f = Fixture::new();
        assert!(!f.base.join("active").exists(), "open must be read-only");
        assert!(f.store.enumerate_current().unwrap().is_empty());
        let payload = serde_json::json!({"requests":["authored α recovery checkpoint with bounded quoted context"],"source_turn":"authored-turn"});
        let current = f.store.create("authored-event", payload.clone()).unwrap();
        assert_eq!(current.event, "authored-event");
        assert_eq!(current.receipt.generation, 1);
        assert_eq!(
            f.store
                .current_receipt("authored-event")
                .unwrap()
                .generation,
            1
        );
        assert_eq!(
            current.receipt.state,
            serde_json::json!({"phase":"unclaimed"})
        );
        let cp = f.event_dir("authored-event").join("checkpoint.zst");
        let frozen = fs::read(&cp).unwrap();
        let before = f.store.counts.lock().unwrap().clone();
        assert_eq!(before.checkpoint_encodes, 1);
        assert_eq!(before.receipt_encodes, 1);
        assert_eq!(before.writes, 2);
        assert_eq!(before.flushes, 2);
        assert_eq!(before.publishes, 2);
        for _ in 0..5 {
            assert_eq!(
                f.store
                    .create("authored-event", payload.clone())
                    .unwrap()
                    .checkpoint,
                payload
            );
            assert_eq!(f.store.load("authored-event").unwrap().checkpoint, payload);
            assert_eq!(
                f.store
                    .replace_receipt(
                        "authored-event",
                        1,
                        serde_json::json!({"phase":"unclaimed"})
                    )
                    .unwrap(),
                Publication::Unchanged
            );
            let entries = f.store.enumerate_unresolved().unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].key, event_key("authored-event").unwrap());
            assert!(entries[0].current.is_ok());
            assert!(entries[0].receipt_hint.is_some());
            assert_eq!(
                f.store
                    .current_receipt_key(&entries[0].key)
                    .unwrap()
                    .generation,
                1
            );
        }
        assert_eq!(
            *f.store.counts.lock().unwrap(),
            before,
            "steady-state reads/duplicate create must not write or recompress"
        );
        assert!(f
            .store
            .create("authored-event", serde_json::json!({"other":1}))
            .is_err());
        let state = serde_json::json!({"phase":"create_reserved","claim":"authored-claim"});
        assert_eq!(
            f.store
                .replace_receipt("authored-event", 1, state.clone())
                .unwrap(),
            Publication::Published
        );
        assert_eq!(
            f.store
                .replace_receipt("authored-event", 1, state.clone())
                .unwrap(),
            Publication::Unchanged
        );
        assert!(f
            .store
            .replace_receipt("authored-event", 1, serde_json::json!({"phase":"review"}))
            .is_err());
        assert_eq!(
            fs::read(&cp).unwrap(),
            frozen,
            "tiny receipt must not change checkpoint bytes"
        );
        assert_eq!(f.store.counts.lock().unwrap().checkpoint_encodes, 1);
        let reopened = f.reopen();
        assert_eq!(
            reopened.load("authored-event").unwrap().receipt.state,
            state
        );
        assert_eq!(*reopened.counts.lock().unwrap(), WriteCounts::default());
        drop(reopened);
        for p in f.store.event_files(&f.event_dir("authored-event")).unwrap() {
            let bytes = fs::read(&p).unwrap();
            assert_eq!(&bytes[..4], &[0x28, 0xb5, 0x2f, 0xfd]);
            // Zstd is not encryption; literal substrings may legitimately occur.
            // The policy is a valid compressed frame, never a plaintext spill.
            let kind = if p.file_name().unwrap() == "receipt.zst" {
                Kind::Receipt
            } else {
                Kind::Checkpoint
            };
            assert!(serde_json::from_slice::<Value>(&decode(kind, &bytes).unwrap()).is_ok());
        }
        f.store
            .cleanup("authored-event", Fixture::authority())
            .unwrap();
        assert!(!f.event_dir("authored-event").exists());
        assert!(f.store.enumerate_current().unwrap().is_empty());
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn publication_failure_matrix_retains_complete_old_or_new_authority() {
        for point in [
            "stage_opened",
            "short_write",
            "written",
            "flush",
            "flushed",
            "rename",
            "published",
        ] {
            let f = Fixture::new();
            f.store
                .create("event", serde_json::json!({"requests":["authored"]}))
                .unwrap();
            let old = fs::read(f.event_dir("event").join("receipt.zst")).unwrap();
            *f.store.fault.lock().unwrap() = Some(point);
            let state = serde_json::json!({"phase":"create_reserved","claim":"one"});
            assert!(
                f.store.replace_receipt("event", 1, state.clone()).is_err(),
                "must reach fault {point}"
            );
            *f.store.fault.lock().unwrap() = None;
            let reopened = f.reopen();
            let current = reopened.load("event").unwrap();
            if point == "published" {
                assert_eq!(current.receipt.generation, 2);
                assert_eq!(current.receipt.state, state);
                assert_eq!(
                    reopened.replace_receipt("event", 1, state).unwrap(),
                    Publication::Unchanged
                );
            } else {
                assert_eq!(current.receipt.generation, 1);
                assert_eq!(
                    fs::read(f.event_dir("event").join("receipt.zst")).unwrap(),
                    old
                );
            }
            assert_eq!(
                f.store.event_files(&f.event_dir("event")).unwrap().len(),
                2,
                "compressed staging cleaned after {point}"
            );
            drop(reopened);
            dispose(f);
        }
    }
    #[cfg(windows)]
    #[test]
    fn orphan_checkpoint_partial_cleanup_and_missing_receipt_never_reinitialize() {
        let f = Fixture::new();
        *f.store.fault.lock().unwrap() = Some("checkpoint_published");
        assert!(f
            .store
            .create("orphan", serde_json::json!({"requests":["authored"]}))
            .is_err());
        *f.store.fault.lock().unwrap() = None;
        assert!(f.store.load("orphan").is_err());
        assert!(f
            .store
            .create("orphan", serde_json::json!({"requests":["authored"]}))
            .is_err());
        assert!(f.store.enumerate_current().unwrap()[0].current.is_err());
        f.store.cleanup("orphan", Fixture::authority()).unwrap();
        f.store
            .create("partial", serde_json::json!({"requests":["authored"]}))
            .unwrap();
        *f.store.fault.lock().unwrap() = Some("cleanup_partial");
        assert!(f.store.cleanup("partial", Fixture::authority()).is_err());
        *f.store.fault.lock().unwrap() = None;
        assert!(!f.event_dir("partial").join("checkpoint.zst").exists());
        assert!(
            f.event_dir("partial").join("receipt.zst").exists(),
            "known IDs kept through partial deletion"
        );
        assert_eq!(
            f.store.current_receipt("partial").unwrap().generation,
            1,
            "read-only receipt hint survives missing checkpoint"
        );
        assert!(f.store.load("partial").is_err());
        assert!(f
            .store
            .create("partial", serde_json::json!({"requests":["authored"]}))
            .is_err());
        f.store.cleanup("partial", Fixture::authority()).unwrap();
        assert!(f.store.enumerate_current().unwrap().is_empty());
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn cleanup_requires_explicit_authority_and_no_dependency() {
        let f = Fixture::new();
        f.store.create("event", Value::Null).unwrap();
        assert!(f
            .store
            .cleanup(
                "event",
                CleanupAuthority {
                    no_active_dependencies: false,
                    ..Fixture::authority()
                }
            )
            .is_err());
        assert!(f
            .store
            .cleanup(
                "event",
                CleanupAuthority {
                    evidence: String::new(),
                    ..Fixture::authority()
                }
            )
            .is_err());
        assert!(f
            .store
            .replace_receipt("event", 1, serde_json::json!({"phase":"finished"}))
            .is_err());
        f.store
            .cleanup(
                "event",
                CleanupAuthority {
                    disposition: CleanupDisposition::Resolved,
                    ..Fixture::authority()
                },
            )
            .unwrap();
        f.store
            .cleanup(
                "event",
                CleanupAuthority {
                    disposition: CleanupDisposition::ExplicitAbandonment,
                    ..Fixture::authority()
                },
            )
            .unwrap();
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn explicit_abandon_can_clean_oversize_corruption_without_reading_it() {
        let f = Fixture::new();
        f.store.create("event", Value::Null).unwrap();
        let path = f.event_dir("event").join("checkpoint.zst");
        let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(CHECKPOINT_COMPRESSED as u64 + 1).unwrap();
        drop(file);
        assert!(f.store.load("event").is_err());
        assert!(f.store.create("event", Value::Null).is_err());
        f.store
            .cleanup(
                "event",
                CleanupAuthority {
                    disposition: CleanupDisposition::ExplicitAbandonment,
                    ..Fixture::authority()
                },
            )
            .expect("explicitly abandoned oversized current state must be removable");
        assert!(!f.event_dir("event").exists());
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn capsule_child_fixture() {
        let Some(base) = std::env::var_os("SOUFFLE_AUTHORED_CAPSULE_CHILD") else {
            return;
        };
        let base = PathBuf::from(base);
        let home = HomeIdentity::open(&base.join("synthetic-home")).unwrap();
        let store = CapsuleStore::open(&base.join("active"), home).unwrap();
        store
            .create(
                "crash-event",
                serde_json::json!({"requests":["authored crash recovery context"]}),
            )
            .unwrap();
        let point = std::env::var("SOUFFLE_AUTHORED_CAPSULE_POINT").unwrap();
        if point == "snapshot" {
            std::process::exit(73);
        }
        if point == "crash_partial_cleanup" {
            *store.fault.lock().unwrap() = Some("crash_cleanup_partial");
            store.cleanup("crash-event", Fixture::authority()).unwrap();
            panic!("crash point not reached");
        }
        let crash = match point.as_str() {
            "crash_stage_opened" => Some("crash_stage_opened"),
            "crash_written" => Some("crash_written"),
            "crash_flushed" => Some("crash_flushed"),
            "crash_published" => Some("crash_published"),
            _ => None,
        };
        if let Some(fault) = crash {
            *store.fault.lock().unwrap() = Some(fault);
            store
                .replace_receipt(
                    "crash-event",
                    1,
                    serde_json::json!({"phase":"create_reserved","claim":"authored-one-send"}),
                )
                .unwrap();
            panic!("crash point not reached");
        }
        if point == "partial_cleanup" {
            *store.fault.lock().unwrap() = Some("cleanup_partial");
            assert!(store.cleanup("crash-event", Fixture::authority()).is_err());
        } else {
            store
                .replace_receipt(
                    "crash-event",
                    1,
                    serde_json::json!({"phase":"create_reserved","claim":"authored-one-send"}),
                )
                .unwrap();
        }
        // Deliberate owned test-child death: no Rust destructors/election cleanup.
        std::process::exit(73);
    }
    #[cfg(windows)]
    #[test]
    fn actual_process_exit_restores_snapshot_reservation_and_partial_cleanup() {
        use std::process::{Command, Stdio};
        for point in [
            "snapshot",
            "reservation",
            "partial_cleanup",
            "crash_stage_opened",
            "crash_written",
            "crash_flushed",
            "crash_published",
            "crash_partial_cleanup",
        ] {
            let base = std::env::temp_dir().join(format!(
                "codex-authored-crash-{}",
                super::super::random_id().unwrap()
            ));
            fs::create_dir_all(base.join("synthetic-home")).unwrap();
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "codex::capsule::tests::capsule_child_fixture",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("SOUFFLE_AUTHORED_CAPSULE_CHILD", &base)
                .env("SOUFFLE_AUTHORED_CAPSULE_POINT", point)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let status = loop {
                if let Some(s) = child.try_wait().unwrap() {
                    break s;
                }
                if std::time::Instant::now() > deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("authored capsule child timeout");
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            };
            assert_eq!(status.code(), Some(73));
            let home = HomeIdentity::open(&base.join("synthetic-home")).unwrap();
            let store = CapsuleStore::open(&base.join("active"), home).unwrap();
            let entries = store.enumerate_current().unwrap();
            assert_eq!(entries.len(), 1);
            if point == "partial_cleanup" || point == "crash_partial_cleanup" {
                assert!(entries[0].current.is_err());
                assert!(entries[0].receipt_hint.is_some());
                assert!(store.create("crash-event", Value::Null).is_err());
            } else {
                let current = store.load("crash-event").unwrap();
                assert_eq!(
                    current.receipt.state["phase"],
                    if point == "snapshot"
                        || ["crash_stage_opened", "crash_written", "crash_flushed"].contains(&point)
                    {
                        "unclaimed"
                    } else {
                        "create_reserved"
                    }
                );
                assert_eq!(
                    current.receipt.generation,
                    if point == "snapshot"
                        || ["crash_stage_opened", "crash_written", "crash_flushed"].contains(&point)
                    {
                        1
                    } else {
                        2
                    }
                );
            }
            store
                .cleanup_current_key(&entries[0].key, Fixture::authority())
                .unwrap();
            assert!(store.enumerate_current().unwrap().is_empty());
            drop(store);
            fs::remove_dir_all(base).unwrap();
        }
    }
    #[cfg(windows)]
    #[test]
    fn active_store_capacity_is_enforced_for_actual_files_and_units() {
        let f = Fixture::new();
        let pin = os::ensure_private_dir(&f.store.namespace).unwrap();
        drop(pin);
        for i in 0..STORE_UNITS {
            let key = event_key(&format!("authored-unit-{i}")).unwrap();
            let pin = os::create_private_dir(&f.store.namespace.join(key)).unwrap();
            drop(pin);
        }
        assert_eq!(f.store.keys().unwrap().len(), STORE_UNITS);
        assert!(f.store.create("overflow", Value::Null).is_err());
        assert!(
            !f.event_dir("overflow").exists(),
            "full store cannot publish a new event"
        );
        // Drop this isolated fixture; a fresh one tests real bytes independently.
        dispose(f);
        let f = Fixture::new();
        let pin = os::ensure_private_dir(&f.store.namespace).unwrap();
        drop(pin);
        for i in 0..32 {
            let dir = f.event_dir(&format!("authored-byte-{i}"));
            let pin = os::create_private_dir(&dir).unwrap();
            drop(pin);
            let file = os::create_private_file(&dir.join("checkpoint.zst")).unwrap();
            file.set_len(CHECKPOINT_COMPRESSED as u64).unwrap();
            drop(file);
        }
        assert_eq!(f.store.usage().unwrap().0, STORE_BYTES);
        assert!(f.store.create("overflow", Value::Null).is_err());
        assert!(!f.event_dir("overflow").exists());
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn enumeration_releases_large_payload_before_retaining_index() {
        let f = Fixture::new();
        f.store
            .create(
                "index-event",
                serde_json::json!({"requests":["authored".repeat(128<<10)]}),
            )
            .unwrap();
        let entry = f.store.enumerate_current().unwrap().pop().unwrap();
        let current = entry.current.unwrap();
        assert!(
            current.event.len() + current.phase.len() + std::mem::size_of_val(&current.generation)
                < 1024,
            "enumeration must not retain every decoded checkpoint in RAM"
        );
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn newly_published_namespace_is_pinned_for_store_lifetime() {
        let f = Fixture::new();
        f.store.create("event", Value::Null).unwrap();
        let moved = f.base.join("active").join("replacement");
        assert!(
            fs::rename(&f.store.namespace, &moved).is_err(),
            "new namespace cannot be swapped between storage operations"
        );
        assert!(f.store.load("event").is_ok());
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn linked_capsule_is_not_adopted_as_private_current_authority() {
        let f = Fixture::new();
        f.store.create("event", Value::Null).unwrap();
        // Link into an unselected sibling directory. Creating a hardlink in a
        // directly pinned ancestor itself requires the write share now denied.
        let external_dir = f.base.join("authored-external");
        fs::create_dir(&external_dir).unwrap();
        let external = external_dir.join("authored-linked.zst");
        fs::hard_link(f.event_dir("event").join("checkpoint.zst"), &external).unwrap();
        assert!(
            f.store.load("event").is_err(),
            "externally linked capsule must fail closed"
        );
        fs::remove_file(external).unwrap();
        assert!(f.store.load("event").is_ok());
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn sharing_fault_and_concurrent_cas_keep_checkpoint_and_one_generation() {
        let f = Fixture::new();
        f.store.create("event", Value::Null).unwrap();
        let held = os::open_private(&f.event_dir("event").join("receipt.zst"), false).unwrap();
        assert!(
            f.store
                .replace_receipt("event", 1, serde_json::json!({"phase":"create_reserved"}))
                .is_err(),
            "deny-delete reader must block atomic replacement"
        );
        assert_eq!(f.store.load("event").unwrap().receipt.generation, 1);
        drop(held);
        let frozen = fs::read(f.event_dir("event").join("checkpoint.zst")).unwrap();
        let a = f.reopen();
        let b = f.reopen();
        let (left, right) = std::thread::scope(|s| {
            let left = s.spawn(|| {
                a.replace_receipt(
                    "event",
                    1,
                    serde_json::json!({"phase":"create_reserved","claim":"a"}),
                )
            });
            let right = s.spawn(|| {
                b.replace_receipt(
                    "event",
                    1,
                    serde_json::json!({"phase":"create_reserved","claim":"b"}),
                )
            });
            (left.join().unwrap(), right.join().unwrap())
        });
        assert_ne!(
            left.is_ok(),
            right.is_ok(),
            "CAS must select exactly one new current generation"
        );
        assert_eq!(f.store.load("event").unwrap().receipt.generation, 2);
        assert_eq!(
            fs::read(f.event_dir("event").join("checkpoint.zst")).unwrap(),
            frozen
        );
        assert_eq!(f.store.event_files(&f.event_dir("event")).unwrap().len(), 2);
        drop(a);
        drop(b);
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn store_retains_owner_and_rejects_different_store_for_home() {
        let f = Fixture::new();
        assert!(HomeOwner::try_acquire(&f.home).unwrap().is_none());
        assert!(CapsuleStore::open_owned(
            &f.base.join("other-store"),
            f.home.clone(),
            f.store.owner.clone()
        )
        .is_err());
        assert!(!f.base.join("other-store").exists());
        let home = f.home.clone();
        let path = f.base.clone();
        drop(f);
        assert!(HomeOwner::try_acquire(&home).unwrap().is_some());
        drop(home);
        fs::remove_dir_all(path).unwrap();
    }
    #[cfg(windows)]
    #[test]
    fn corrupted_and_conflicting_bindings_stay_review() {
        let f = Fixture::new();
        f.store
            .create("event", serde_json::json!({"requests":["authored"]}))
            .unwrap();
        let cp_path = f.event_dir("event").join("checkpoint.zst");
        let frame = fs::read(&cp_path).unwrap();
        let original: Value =
            serde_json::from_slice(&decode(Kind::Checkpoint, &frame).unwrap()).unwrap();
        for (key, bad) in [
            ("version", serde_json::json!(2)),
            ("home", serde_json::json!("wrong-home")),
            ("event", serde_json::json!("wrong-event")),
            ("payload_hash", serde_json::json!("wrong-hash")),
        ] {
            let mut forged = original.clone();
            forged[key] = bad;
            let bytes = encode(Kind::Checkpoint, &serde_json::to_vec(&forged).unwrap()).unwrap();
            fs::write(&cp_path, bytes).unwrap();
            assert!(f.store.load("event").is_err(), "binding {key}");
        }
        fs::write(&cp_path, &frame).unwrap();
        let rp = f.event_dir("event").join("receipt.zst");
        let rf = fs::read(&rp).unwrap();
        let original: Value = serde_json::from_slice(&decode(Kind::Receipt, &rf).unwrap()).unwrap();
        for (key, bad) in [
            ("generation", serde_json::json!(0)),
            ("checkpoint_hash", serde_json::json!("wrong")),
            ("state_hash", serde_json::json!("wrong")),
            ("state", serde_json::json!({"phase":"unknown"})),
        ] {
            let mut forged = original.clone();
            forged[key] = bad;
            fs::write(
                &rp,
                encode(Kind::Receipt, &serde_json::to_vec(&forged).unwrap()).unwrap(),
            )
            .unwrap();
            assert!(f.store.load("event").is_err(), "receipt binding {key}");
            assert!(f
                .store
                .create("event", serde_json::json!({"requests":["authored"]}))
                .is_err());
        }
        fs::write(&rp, &rf).unwrap();
        let mut corrupt = frame.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        fs::write(&cp_path, corrupt).unwrap();
        assert!(f.store.enumerate_current().unwrap()[0].current.is_err());
        dispose(f);
    }
    #[cfg(windows)]
    #[test]
    fn original_store_path_cannot_redirect_at_resolution_interleaving() {
        // Existing leaf, existing ancestor, and an ancestor of a missing root.
        for case in 0..3 {
            let base = std::env::temp_dir().join(format!(
                "codex-authored-root-race-{}",
                super::super::random_id().unwrap()
            ));
            let selected = base.join("selected");
            let target = base.join("authored-target");
            let moved = base.join("original-moved");
            // Home is a separate fixture root: its lifetime pins must not
            // accidentally prevent substitution of the store's direct parent.
            let source = std::env::temp_dir().join(format!(
                "codex-authored-root-home-{}",
                super::super::random_id().unwrap()
            ));
            fs::create_dir(&source).unwrap();
            fs::create_dir_all(&selected).unwrap();
            fs::create_dir(&target).unwrap();
            let home = HomeIdentity::open(&source).unwrap();
            let root = match case {
                0 => selected.clone(),
                1 => {
                    fs::create_dir(selected.join("root")).unwrap();
                    fs::create_dir(target.join("root")).unwrap();
                    selected.join("root")
                }
                _ => selected.join("missing").join("root"),
            };
            let expected = if case == 2 {
                selected
                    .canonicalize()
                    .unwrap()
                    .join("missing")
                    .join("root")
            } else {
                root.canonicalize().unwrap()
            }
            .join(&home.fingerprint);
            let (result, substituted) = os::path_race_test::interleave(
                &root,
                {
                    let selected = selected.clone();
                    let target = target.clone();
                    let moved = moved.clone();
                    move || os::path_race_test::replace_with_junction(&selected, &moved, &target)
                },
                || CapsuleStore::open(&root, home.clone()),
            );
            let redirected = result
                .as_ref()
                .is_ok_and(|store| store.namespace != expected);
            let untouched = fs::read_dir(&target).unwrap().count() == usize::from(case == 1);
            let rejected = result.as_ref().is_err_and(|e| e.contains("reparse"));
            drop(result);
            drop(home);
            if substituted {
                fs::remove_dir(&selected).unwrap();
            }
            fs::remove_dir_all(&base).unwrap();
            fs::remove_dir(&source).unwrap();
            assert!(
                !redirected,
                "junction inserted after validation redirected selected store (case={case})"
            );
            assert!(
                substituted && rejected,
                "junction inserted between validation and pinning must be rejected as reparse"
            );
            assert!(untouched, "opening may not write to the substitute target");
        }
    }
    #[cfg(windows)]
    #[test]
    fn source_and_namespace_paths_cannot_overlap_or_use_alternate_streams() {
        let f = Fixture::new();
        let owner = HomeOwner::try_acquire(&f.home).unwrap();
        assert!(owner.is_none());
        assert!(
            os::no_reparse(Path::new("C:/authored/file:stream")).is_err(),
            "alternate stream paths must be rejected before filesystem access"
        );
        assert!(
            os::no_reparse(Path::new("C:/authored/trailing. ")).is_err(),
            "ambiguous native normalized component"
        );
        let actual = f.home.canonical.clone();
        assert!(CapsuleStore::open_owned(
            &actual.join("child"),
            f.home.clone(),
            f.store.owner.clone()
        )
        .is_err());
        dispose(f);
    }
    #[test]
    fn hash_work_and_nesting_are_bounded_before_serde_allocation() {
        let oversized = Value::String("x".repeat(CHECKPOINT_DECODED + 1));
        assert!(
            json_hash(&oversized).is_err(),
            "hash cannot serialize arbitrary payload size before capsule cap"
        );
        let mut nested = Value::Null;
        for _ in 0..130 {
            nested = serde_json::json!([nested]);
        }
        assert!(
            json_hash(&nested).is_err(),
            "nested Value cannot bypass parse-depth safety in encoder/hash"
        );
    }
    #[test]
    fn capacity_independent_peak_and_overflow_limits() {
        assert!(capacity(STORE_BYTES - 16, STORE_UNITS, 16, false).is_ok());
        assert!(capacity(STORE_BYTES - 16, 1, 17, false).is_err());
        assert!(capacity(0, STORE_UNITS, 0, true).is_err());
        assert!(capacity(u64::MAX, 1, 1, false).is_err());
        assert!(capacity(0, usize::MAX, 0, true).is_err());
    }
    #[test]
    fn codec_boundaries_truncation_trailing_and_window() {
        // Independent raw RFC8878 frames keep boundary checks fast and avoid
        // trusting this lane's compressor to invent the decoder test oracle.
        fn checksum(bytes: &[u8]) -> u32 {
            // Independently authored XXH64, seed 0 (RFC8878 low32 checksum).
            const P1: u64 = 11400714785074694791;
            const P2: u64 = 14029467366897019727;
            const P3: u64 = 1609587929392839161;
            const P4: u64 = 9650029242287828579;
            const P5: u64 = 2870177450012600261;
            fn lane(acc: u64, n: u64) -> u64 {
                acc.wrapping_add(n.wrapping_mul(P2))
                    .rotate_left(31)
                    .wrapping_mul(P1)
            }
            fn u64le(b: &[u8]) -> u64 {
                u64::from_le_bytes(b[..8].try_into().unwrap())
            }
            let mut i = 0;
            let mut h;
            if bytes.len() >= 32 {
                let mut v = [P1.wrapping_add(P2), P2, 0, 0u64.wrapping_sub(P1)];
                while i + 32 <= bytes.len() {
                    for (j, a) in v.iter_mut().enumerate() {
                        *a = lane(*a, u64le(&bytes[i + j * 8..]));
                    }
                    i += 32;
                }
                h = v[0]
                    .rotate_left(1)
                    .wrapping_add(v[1].rotate_left(7))
                    .wrapping_add(v[2].rotate_left(12))
                    .wrapping_add(v[3].rotate_left(18));
                for a in v {
                    h ^= lane(0, a);
                    h = h.wrapping_mul(P1).wrapping_add(P4);
                }
            } else {
                h = P5;
            }
            h = h.wrapping_add(bytes.len() as u64);
            while i + 8 <= bytes.len() {
                h ^= lane(0, u64le(&bytes[i..]));
                h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
                i += 8;
            }
            if i + 4 <= bytes.len() {
                h ^= (u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap()) as u64)
                    .wrapping_mul(P1);
                h = h.rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
                i += 4;
            }
            while i < bytes.len() {
                h ^= (bytes[i] as u64).wrapping_mul(P5);
                h = h.rotate_left(11).wrapping_mul(P1);
                i += 1;
            }
            h ^= h >> 33;
            h = h.wrapping_mul(P2);
            h ^= h >> 29;
            h = h.wrapping_mul(P3);
            h ^= h >> 32;
            h as u32
        }
        fn raw_frame(n: usize) -> Vec<u8> {
            let mut out = vec![0x28, 0xb5, 0x2f, 0xfd, 0xa4]; // sized single-segment checksummed raw blocks
            out.extend_from_slice(&(n as u32).to_le_bytes());
            let mut remaining = n;
            while remaining > 0 {
                let len = remaining.min(128 << 10);
                let last = remaining == len;
                let h = ((len as u32) << 3) | u32::from(last);
                out.extend_from_slice(&h.to_le_bytes()[..3]);
                out.resize(out.len() + len, b'R');
                remaining -= len;
            }
            out.extend_from_slice(&checksum(&vec![b'R'; n]).to_le_bytes());
            out
        }
        assert_eq!(
            checksum(b""),
            0x51d8e999,
            "published XXH64 empty-string low32 vector"
        );
        for kind in [Kind::Checkpoint, Kind::Receipt] {
            let (compressed, decoded) = kind.bounds();
            let boundary = encode(kind, &vec![b'X'; decoded]).unwrap();
            assert_eq!(decode(kind, &boundary).unwrap().len(), decoded);
            assert!(encode(kind, &vec![b'X'; decoded + 1]).is_err());
            for target in [compressed - 1, compressed, compressed + 1] {
                let payload = (1usize..=33)
                    .find_map(|blocks| {
                        let n = target.checked_sub(13 + 3 * blocks)?;
                        (n.div_ceil(128 << 10) == blocks).then_some(n)
                    })
                    .unwrap();
                let frame = raw_frame(payload);
                assert_eq!(frame.len(), target);
                let result = decode(kind, &frame);
                if target > compressed {
                    assert_eq!(result.unwrap_err(), "compressed capsule limit");
                } else {
                    assert_eq!(
                        result.unwrap(),
                        vec![b'R'; payload],
                        "valid raw frame at independent compressed boundary"
                    );
                }
            }
            let good = encode(kind, b"{\"authored\":true}").unwrap();
            for end in 0..good.len() {
                assert!(decode(kind, &good[..end]).is_err(), "truncated {end}");
            }
            assert!(decode(kind, &[good.as_slice(), b"trailing"].concat()).is_err());
        }
        for descriptor in [0x67, 0x68, 0x69] {
            let mut frame = vec![
                0x28, 0xb5, 0x2f, 0xfd, 0x84, descriptor, 3, 0, 0, 0, 0x19, 0, 0, b'a', b'b', b'c',
            ];
            frame.extend_from_slice(&checksum(b"abc").to_le_bytes());
            if descriptor <= 0x68 {
                assert_eq!(decode(Kind::Receipt, &frame).unwrap(), b"abc");
            } else {
                assert_eq!(
                    decode(Kind::Receipt, &frame).unwrap_err(),
                    "capsule window limit"
                );
            }
        }
        // Forged 16MiB window with 3-byte sized content and checksum flag.
        let huge_window = [
            0x28, 0xb5, 0x2f, 0xfd, 0x84, 0x70, 3, 0, 0, 0, 0x19, 0, 0, b'a', b'b', b'c', 0, 0, 0,
            0,
        ];
        assert_eq!(
            decode(Kind::Receipt, &huge_window).unwrap_err(),
            "capsule window limit"
        );
        // Forged decoded size is rejected before block decode/allocation.
        let mut forged = vec![0x28, 0xb5, 0x2f, 0xfd, 0xa4];
        forged.extend_from_slice(&((CHECKPOINT_DECODED + 1) as u32).to_le_bytes());
        assert_eq!(
            decode(Kind::Checkpoint, &forged).unwrap_err(),
            "decoded capsule limit"
        );
        let skippable = [0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
        assert!(decode(Kind::Receipt, &skippable).is_err());
        let no_size = [0x28, 0xb5, 0x2f, 0xfd, 0x04, 0, 1, 0, 0, 0, 0, 0, 0];
        assert!(decode(Kind::Receipt, &no_size).is_err());
    }
    #[test]
    fn codec_compressed_limits_with_authored_entropy_and_exact_levels() {
        // Fixed xorshift seed: synthetic bytes, not user corpus or OS secrets.
        let mut seed = 0x1234_5678_9abc_def0u64;
        let entropy: Vec<u8> = (0..CHECKPOINT_COMPRESSED + 1)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        assert!(
            encode(Kind::Checkpoint, &entropy).is_err(),
            "compressed >2MiB independently of decoded <4MiB"
        );
        assert!(encode(Kind::Receipt, &entropy[..RECEIPT_COMPRESSED + 1]).is_err());
        for (kind, level) in [(Kind::Checkpoint, 21), (Kind::Receipt, 10)] {
            let input = b"authored repetitive abcabcabcabcabcabcabcabc".repeat(120);
            let expected = Compressor::new(
                EncoderConfig::default()
                    .with_level(Level::try_from(level).unwrap())
                    .with_checksum(true)
                    .with_content_size(true)
                    .with_params(mzstd::CompressionParams::default().with_window_log(23)),
            )
            .unwrap()
            .compress(&input)
            .unwrap();
            assert_eq!(
                encode(kind, &input).unwrap(),
                expected,
                "configured compression level must match independent encoder"
            );
        }
    }
    #[test]
    fn codec_roundtrip_and_checksum() {
        for kind in [Kind::Checkpoint, Kind::Receipt] {
            let input = "authored context: αβ☃\n".repeat(120);
            let frame = encode(kind, input.as_bytes()).unwrap();
            assert_eq!(decode(kind, &frame).unwrap(), input.as_bytes());
            let mut corrupt = frame.clone();
            *corrupt.last_mut().unwrap() ^= 1;
            assert!(decode(kind, &corrupt).is_err());
        }
    }
    #[test]
    fn codec_rejects_concatenated_frames() {
        let frame = encode(Kind::Receipt, b"{}").unwrap();
        assert!(
            decode(Kind::Receipt, &[frame.clone(), frame].concat()).is_err(),
            "capsule must consume exactly one frame, not concatenate authorities"
        );
    }
    #[test]
    fn codec_decoded_budget_is_independent() {
        let frame = encode(Kind::Checkpoint, &vec![b'x'; RECEIPT_DECODED + 1]).unwrap();
        assert!(frame.len() < RECEIPT_COMPRESSED);
        assert!(
            decode(Kind::Receipt, &frame).is_err(),
            "small compressed input must not bypass decoded limit"
        );
    }
}
