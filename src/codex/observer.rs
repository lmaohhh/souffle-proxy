//! Read-only Codex observer, derived from pinned Nayumi 1.2.1 monitor/controller/
//! checkpoint behavior (8ffd8d675dbab442bde46096a8ed9627f4bbacd8).
//! Modified for native SQLite, volatile cursors/policy, and bounded RAM exports.
//! Never opens auth/config, mutates source history, or launches a helper.
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub(crate) const TRIGGER: &str = "stream disconnected before completion: Encrypted function output content could not be decrypted or decoded";
pub(crate) const ERROR: &str =
    "Encrypted function output content could not be decrypted or decoded.";
const POLL_LIMIT: usize = 256;
const SEEN_LIMIT: usize = 4096;
const WEEK_MS: u64 = 7 * 24 * 60 * 60 * 1000;
type Result<T> = std::result::Result<T, ObserverError>;

/// Static diagnostic codes only: SQL/source text and paths never enter errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObserverError(pub(crate) &'static str);
impl std::fmt::Display for ObserverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for ObserverError {}
fn sql<T>(value: rusqlite::Result<T>) -> Result<T> {
    value.map_err(|_| ObserverError("source_schema_or_read_unavailable"))
}

struct ReadDb {
    conn: Connection,
    // Stable allocation outlives SQLite's instruction-budget callback.
    _budget: Box<std::cell::Cell<u32>>,
}
impl std::ops::Deref for ReadDb {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.conn
    }
}
impl ReadDb {
    fn open(path: &Path) -> Result<Self> {
        if !path.is_file() {
            return Err(ObserverError("source_database_unavailable"));
        }
        reject_reparse(
            path,
            path.parent()
                .ok_or(ObserverError("source_path_unavailable"))?,
        )?;
        let conn = sql(Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        ))?;
        sql(conn.busy_timeout(std::time::Duration::from_secs(2)))?;
        sql(conn.execute_batch(
            "PRAGMA temp_store=MEMORY; PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN",
        ))?;
        let budget = Box::new(std::cell::Cell::new(0u32));
        unsafe extern "C" fn progress(p: *mut std::ffi::c_void) -> std::ffi::c_int {
            let counter = unsafe { &*p.cast::<std::cell::Cell<u32>>() };
            let steps = counter.get().saturating_add(1);
            counter.set(steps);
            i32::from(steps > 20_000)
        }
        // Bounds apply before reading source-controlled rows; no immutable=1:
        // committed concurrent WAL frames must remain visible.
        unsafe {
            let handle = conn.handle();
            rusqlite::ffi::sqlite3_limit(handle, rusqlite::ffi::SQLITE_LIMIT_LENGTH, 1024 * 1024);
            rusqlite::ffi::sqlite3_limit(handle, rusqlite::ffi::SQLITE_LIMIT_SQL_LENGTH, 64 * 1024);
            rusqlite::ffi::sqlite3_progress_handler(
                handle,
                1000,
                Some(progress),
                std::ptr::from_ref(&*budget).cast_mut().cast(),
            );
        }
        conn.set_prepared_statement_cache_capacity(8);
        Ok(Self {
            conn,
            _budget: budget,
        })
    }
    fn query_cached<T>(
        &self, query: &str, params: impl rusqlite::Params,
        read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        self.conn.prepare_cached(query)?.query_row(params, read)
    }
    fn require(&self, table: &str, required: &[&str]) -> Result<()> {
        let kind: Option<String> = sql(self
            .query_row(
                "SELECT type FROM sqlite_master WHERE name=?1",
                [table],
                |r| r.get(0),
            )
            .optional())?;
        if kind.as_deref() != Some("table") {
            return Err(ObserverError("source_schema_unsupported"));
        }
        let available = self.columns(table)?;
        if required.iter().any(|v| !available.iter().any(|x| x == v)) {
            return Err(ObserverError("source_schema_unsupported"));
        }
        Ok(())
    }
    fn columns(&self, table: &str) -> Result<Vec<String>> {
        if ![
            "logs",
            "threads",
            "thread_spawn_edges",
            "thread_turns",
            "thread_items",
            "thread_goals",
        ]
        .contains(&table)
        {
            return Err(ObserverError("source_schema_unsupported"));
        }
        let mut stmt = sql(self.prepare(&format!("PRAGMA table_info({table})")))?;
        let rows = sql(stmt.query_map([], |r| r.get(1)))?;
        sql(rows.collect())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Incident {
    pub(crate) version: u32,
    pub(crate) home_id: String,
    pub(crate) event_id: String,
    pub(crate) log_id: i64,
    pub(crate) detected_at_ms: u64,
    pub(crate) logged_at_ms: Option<i64>,
    pub(crate) thread_id: Option<String>,
    pub(crate) turn_id: Option<String>,
    pub(crate) occurrences: u32,
}
impl Incident {
    #[cfg(test)]
    pub(crate) fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("infallible incident serialization")
    }
    #[cfg(test)]
    pub(crate) fn from_json(value: &Value) -> Result<Self> {
        let item: Self =
            serde_json::from_value(value.clone()).map_err(|_| ObserverError("incident_invalid"))?;
        item.validate()?;
        Ok(item)
    }
    fn validate(&self) -> Result<()> {
        let expected = format!(
            "{}:{}",
            self.thread_id.as_deref().unwrap_or("unknown"),
            self.turn_id
                .clone()
                .unwrap_or_else(|| self.log_id.to_string())
        );
        if self.version != 1
            || self.log_id <= 0
            || self.event_id != expected
            || self.occurrences == 0
            || self.home_id.len() != 64
        {
            return Err(ObserverError("incident_source_mismatch"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DbIdentity(u64, u64, u64);
#[cfg(windows)]
fn db_identity(path: &Path) -> Result<DbIdentity> {
    use std::os::windows::io::AsRawHandle;
    #[repr(C)]
    struct Info {
        attributes: u32,
        created: [u32; 2],
        accessed: [u32; 2],
        written: [u32; 2],
        volume: u32,
        size_high: u32,
        size_low: u32,
        links: u32,
        index_high: u32,
        index_low: u32,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFileInformationByHandle(h: *mut std::ffi::c_void, info: *mut Info) -> i32;
    }
    let file =
        std::fs::File::open(path).map_err(|_| ObserverError("source_database_unavailable"))?;
    let mut info: Info = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(ObserverError("source_identity_unavailable"));
    }
    Ok(DbIdentity(
        u64::from(info.volume),
        (u64::from(info.index_high) << 32) | u64::from(info.index_low),
        (u64::from(info.created[1]) << 32) | u64::from(info.created[0]),
    ))
}
#[cfg(unix)]
fn db_identity(path: &Path) -> Result<DbIdentity> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).map_err(|_| ObserverError("source_database_unavailable"))?;
    Ok(DbIdentity(meta.dev(), meta.ino(), 0))
}

#[derive(Clone)]
struct Seen {
    count: u32,
    alerted: bool,
    last_alert: u64,
    last_seen: u64,
}
/// One monitor per canonical home; owner election and claim/rate state belong to
/// the parent coordinator. All fields here are RAM only, including the cursor.
pub(crate) struct Monitor {
    home: PathBuf,
    home_id: String,
    identity: Option<DbIdentity>,
    cursor: Option<i64>,
    include_existing: bool,
    seen: BTreeMap<String, Seen>,
    policy: ObserverPolicy,
}
impl Monitor {
    pub(crate) fn new(home: impl AsRef<Path>) -> Result<Self> {
        Self::with_existing(home, false)
    }
    /// Explicit source include-existing behavior, never the startup default.
    pub(crate) fn with_existing(home: impl AsRef<Path>, include_existing: bool) -> Result<Self> {
        let home = std::fs::canonicalize(home).map_err(|_| ObserverError("home_unavailable"))?;
        if !home.is_dir() {
            return Err(ObserverError("home_unavailable"));
        }
        let home_id = super::digest(home.to_string_lossy().as_bytes());
        Ok(Self {
            home,
            home_id,
            identity: None,
            cursor: None,
            include_existing,
            seen: BTreeMap::new(),
            policy: ObserverPolicy::default(),
        })
    }
    #[cfg(test)]
    pub(crate) fn home_id(&self) -> &str {
        &self.home_id
    }
    pub(crate) fn poll(&mut self) -> Result<Vec<Incident>> {
        self.poll_at(super::now_ms())
    }
    fn poll_at(&mut self, now: u64) -> Result<Vec<Incident>> {
        self.poll_at_with_identity(now, db_identity)
    }
    fn poll_at_with_identity(
        &mut self, now: u64, mut identity_at: impl FnMut(&Path) -> Result<DbIdentity>,
    ) -> Result<Vec<Incident>> {
        let path = self.home.join("logs_2.sqlite");
        let identity = identity_at(&path)?;
        let db = ReadDb::open(&path)?;
        db.require(
            "logs",
            &[
                "id",
                "ts",
                "thread_id",
                "feedback_log_body",
                "level",
                "target",
            ],
        )?;
        let maximum: i64 =
            sql(db.query_row("SELECT COALESCE(MAX(id),0) FROM logs", [], |r| r.get(0)))?;
        let replaced = self.identity.as_ref().is_some_and(|v| v != &identity);
        let initialized =
            replaced || self.cursor.is_none() || self.cursor.is_some_and(|v| maximum < v);
        let last = if initialized {
            if self.include_existing {
                0
            } else {
                maximum
            }
        } else {
            self.cursor.unwrap_or(0)
        };
        // Stage only on the first processable row. No map mutation is visible
        // until all rows and the final file-identity fence have succeeded.
        let mut staged_seen = None;
        let mut stmt = sql(db.prepare("SELECT id,ts,thread_id,feedback_log_body FROM logs WHERE id > ?1 AND id <= ?2 AND level IN ('WARN','ERROR') AND (target LIKE 'codex_core::responses_retry%' OR target LIKE 'codex_core::session%') AND feedback_log_body LIKE ?3 ORDER BY id LIMIT 257"))?;
        let mut rows = sql(stmt.query(rusqlite::params![last, maximum, format!("%{TRIGGER}%")]))?;
        let mut incidents = Vec::new();
        let mut processed = 0;
        let mut cursor = maximum;
        let mut last_processed = last;
        while let Some(row) = sql(rows.next())? {
            if processed == POLL_LIMIT {
                cursor = last_processed;
                break;
            }
            let id: i64 = sql(row.get(0))?;
            let ts = log_timestamp_ms(sql(row.get_ref(1))?);
            let thread: Option<String> = sql(row.get(2))?;
            let body: String = sql(row.get(3))?;
            let turn = turn_id(&body);
            if thread.as_ref().is_some_and(|v| v.len() > 101)
                || turn.as_ref().is_some_and(|v| v.len() > 101)
            {
                return Err(ObserverError("incident_ids_too_large"));
            }
            let key = format!(
                "{}:{}",
                thread.as_deref().unwrap_or("unknown"),
                turn.as_deref().unwrap_or("unknown")
            );
            let seen = staged_seen.get_or_insert_with(|| {
                let mut seen = if replaced { BTreeMap::new() } else { self.seen.clone() };
                seen.retain(|_, v: &mut Seen| now.saturating_sub(v.last_seen) <= WEEK_MS);
                seen
            });
            if !seen.contains_key(&key) && seen.len() >= SEEN_LIMIT {
                return Err(ObserverError("observer_capacity"));
            }
            let item = seen.entry(key).or_insert(Seen {
                count: 0,
                alerted: false,
                last_alert: 0,
                last_seen: now,
            });
            item.count = item.count.saturating_add(1);
            item.last_seen = now;
            let can_alert = if turn.is_some() {
                !item.alerted
            } else {
                !item.alerted || now.saturating_sub(item.last_alert) >= 60_000
            };
            if can_alert {
                incidents.push(Incident {
                    version: 1,
                    home_id: self.home_id.clone(),
                    event_id: format!(
                        "{}:{}",
                        thread.as_deref().unwrap_or("unknown"),
                        turn.clone().unwrap_or_else(|| id.to_string())
                    ),
                    log_id: id,
                    detected_at_ms: now,
                    logged_at_ms: ts,
                    thread_id: thread,
                    turn_id: turn,
                    occurrences: item.count,
                });
                item.last_alert = now;
                item.alerted = true;
            }
            processed += 1;
            last_processed = id;
        }
        if identity_at(&path)? != identity {
            return Err(ObserverError("source_database_changed"));
        }
        self.identity = Some(identity);
        self.cursor = Some(cursor);
        if let Some(seen) = staged_seen {
            self.seen = seen;
        } else if replaced {
            self.seen.clear();
        } else {
            self.seen.retain(|_, v| now.saturating_sub(v.last_seen) <= WEEK_MS);
        }
        Ok(incidents)
    }
}

fn valid_id(value: &str) -> bool {
    let b = value.as_bytes();
    !b.is_empty()
        && b.len() <= 101
        && b[0].is_ascii_alphanumeric()
        && b.iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
}
fn turn_id(body: &str) -> Option<String> {
    for (start, _) in body.match_indices("turn") {
        if body[..start]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_alphanumeric() || c == '_')
        {
            continue;
        }
        let rest = &body[start..];
        let rest = rest
            .strip_prefix("turn_id=")
            .or_else(|| rest.strip_prefix("turn.id="));
        if let Some(rest) = rest {
            let rest = rest.trim_start_matches(|c: char| !c.is_alphanumeric() && c != '_');
            let id: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '-')
                .collect();
            if !id.is_empty() {
                return Some(id);
            }
        }
    }
    None
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Permissions {
    pub(crate) sandbox_mode: String,
    pub(crate) approval_policy: String,
    pub(crate) network_access: bool,
    pub(crate) writable_roots: Vec<String>,
    pub(crate) exclude_slash_tmp: bool,
    pub(crate) exclude_tmpdir_env_var: bool,
}
/// Source-supported normalized subset, shared by checkpoint/protocol JSON.
pub(crate) fn normalize_permissions(policy: &Value, approval: &str) -> Result<Permissions> {
    if !["never", "on-request", "untrusted"].contains(&approval) {
        return Err(ObserverError("source_permissions_unavailable"));
    }
    let obj = policy
        .as_object()
        .ok_or(ObserverError("source_permissions_unavailable"))?;
    let kind = obj
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace(['_', '-'], "")
        .to_ascii_lowercase();
    if kind == "managed" {
        let filesystem = obj
            .get("file_system")
            .and_then(Value::as_object)
            .ok_or(ObserverError("source_permissions_unsupported"))?;
        let entries = filesystem
            .get("entries")
            .and_then(Value::as_array)
            .ok_or(ObserverError("source_permissions_unsupported"))?;
        let root_read =
            serde_json::json!({"path":{"type":"special","value":{"kind":"root"}},"access":"read"});
        let network = obj.get("network").and_then(Value::as_str).unwrap_or("");
        if obj.len() != 3
            || filesystem.len() != 2
            || filesystem.get("type").and_then(Value::as_str) != Some("restricted")
            || !["restricted", "enabled"].contains(&network)
            || !entries.contains(&root_read)
            || entries.iter().any(|v| {
                v.as_object().is_none_or(|entry| {
                    !entry.contains_key("path")
                        || entry.get("access").and_then(Value::as_str) != Some("read")
                        || entry.keys().any(|k| {
                            !["path", "access", "missing_path_behavior"].contains(&k.as_str())
                        })
                        || entry
                            .get("missing_path_behavior")
                            .is_some_and(|v| v.as_str() != Some("skip"))
                })
            })
        {
            return Err(ObserverError("source_permissions_unsupported"));
        }
        return normalize_permissions(
            &serde_json::json!({"type":"read-only","network_access":network=="enabled"}),
            approval,
        );
    }
    let sandbox_mode = match kind.as_str() {
        "disabled" | "dangerfullaccess" => "danger-full-access",
        "readonly" => "read-only",
        "workspacewrite" => "workspace-write",
        _ => return Err(ObserverError("source_permissions_unsupported")),
    };
    const ALLOWED: &[&str] = &[
        "type",
        "writable_roots",
        "writableRoots",
        "network_access",
        "networkAccess",
        "exclude_slash_tmp",
        "excludeSlashTmp",
        "exclude_tmpdir_env_var",
        "excludeTmpdirEnvVar",
    ];
    if obj.keys().any(|k| !ALLOWED.contains(&k.as_str())) {
        return Err(ObserverError("source_permissions_unsupported"));
    }
    let field = |snake: &str, camel: &str| -> Result<Option<&Value>> {
        if obj.contains_key(snake) && obj.contains_key(camel) {
            return Err(ObserverError("source_permissions_ambiguous"));
        }
        Ok(obj.get(snake).or_else(|| obj.get(camel)))
    };
    let flag = |snake: &str, camel: &str| -> Result<bool> {
        match field(snake, camel)? {
            None => Ok(false),
            Some(v) => v
                .as_bool()
                .ok_or(ObserverError("source_permissions_unsupported")),
        }
    };
    let mut roots = Vec::new();
    if let Some(v) = field("writable_roots", "writableRoots")? {
        for root in v
            .as_array()
            .filter(|v| v.len() <= 256)
            .ok_or(ObserverError("source_permissions_unsupported"))?
        {
            roots.push(
                root.as_str()
                    .filter(|v| v.len() <= 32768)
                    .ok_or(ObserverError("source_permissions_unsupported"))?
                    .to_string(),
            );
        }
    }
    roots.sort();
    Ok(Permissions {
        sandbox_mode: sandbox_mode.into(),
        approval_policy: approval.into(),
        network_access: flag("network_access", "networkAccess")?,
        writable_roots: roots,
        exclude_slash_tmp: flag("exclude_slash_tmp", "excludeSlashTmp")?,
        exclude_tmpdir_env_var: flag("exclude_tmpdir_env_var", "excludeTmpdirEnvVar")?,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SourceSettings {
    pub(crate) thread_id: String,
    pub(crate) turn_id: String,
    pub(crate) turn_status: String,
    pub(crate) cwd: String,
    pub(crate) model: String,
    pub(crate) model_provider: String,
    pub(crate) reasoning_effort: String,
    pub(crate) project_id: Option<String>,
    pub(crate) goal_status: Option<String>,
    pub(crate) permissions: Permissions,
}
impl SourceSettings {
    pub(crate) fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("infallible settings serialization")
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Eligibility {
    Eligible,
    Disabled,
    Pending,
    Resolved,
    NeedsReview,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RecoveryCandidate {
    pub(crate) version: u32,
    pub(crate) event_id: String,
    pub(crate) event_key: String,
    pub(crate) incident: Incident,
    pub(crate) status: Eligibility,
    pub(crate) reason: Option<String>,
    pub(crate) source: Option<SourceSettings>,
    /// Evidence-first ancestry, resolved from state_5, never checkpoint claims.
    pub(crate) evidence_chain: Vec<String>,
    pub(crate) interrupted_authorized: bool,
    pub(crate) checkpoint: Option<Checkpoint>,
}
impl RecoveryCandidate {
    pub(crate) fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("infallible candidate serialization")
    }
    /// Deserialization validates bindings, NOT authorization. Re-assess current
    /// source/policy immediately before each parent's sealed send boundary.
    #[cfg_attr(not(test), expect(dead_code, reason = "borrowed compatibility parser; owning recovery callers move JSON"))]
    pub(crate) fn from_json(value: &Value) -> Result<Self> {
        Self::from_owned_json(value.clone())
    }
    pub(crate) fn from_owned_json(value: Value) -> Result<Self> {
        let item: Self = serde_json::from_value(value)
            .map_err(|_| ObserverError("candidate_invalid"))?;
        item.incident.validate()?;
        if item.version != 1
            || item.event_id != item.incident.event_id
            || item.event_key != super::digest(item.event_id.as_bytes())
            || item.evidence_chain.len() > 32
        {
            return Err(ObserverError("candidate_source_mismatch"));
        }
        if let Some(checkpoint) = &item.checkpoint {
            checkpoint.validate(&item)?;
        }
        Ok(item)
    }
}
/// Current run only. Proxy-managed initialization enables auto, while every
/// explicit disable wins. Interrupted grants bind to one exact evidence event.
#[derive(Debug, Clone)]
pub(crate) struct ObserverPolicy {
    pub(crate) enabled: bool,
    pub(crate) authorized_interrupted_events: std::collections::BTreeSet<String>,
}
impl Default for ObserverPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            authorized_interrupted_events: Default::default(),
        }
    }
}

const MAX_DESCENDANTS: usize = 1000;
const MAX_DESCENDANT_ID_BYTES: usize = 101;
const MAX_DESCENDANT_BYTES: usize = MAX_DESCENDANTS * MAX_DESCENDANT_ID_BYTES;
const DESCENDANT_PAGE: i64 = 256;
const MAX_DESCENDANT_EDGE_SCAN: usize = 20_000;

struct SourceDb {
    state: ReadDb,
    history: ReadDb,
    goals: Option<ReadDb>,
    edges: bool,
    // SQL shapes only: authoritative rows are queried on every call. Cells and
    // prepared statements die with this fresh read transaction, never a barrier.
    meta_query: std::cell::OnceCell<Result<String>>,
    latest_query: std::cell::OnceCell<Result<String>>,
}
#[derive(Clone)]
struct ThreadMeta {
    id: String,
    title: String,
    cwd: String,
    model: Option<String>,
    provider: String,
    effort: Option<String>,
    project: Option<String>,
    archived: bool,
    policy: String,
    approval: String,
    history_mode: Option<String>,
    rollout_path: Option<String>,
}
struct Turn {
    id: String,
    status: String,
    started: Option<f64>,
}
impl SourceDb {
    fn open(home: &Path) -> Result<Self> {
        let state = ReadDb::open(&home.join("state_5.sqlite"))?;
        state.require(
            "threads",
            &[
                "id",
                "cwd",
                "model_provider",
                "archived",
                "sandbox_policy",
                "approval_mode",
            ],
        )?;
        let edges = !state.columns("thread_spawn_edges")?.is_empty();
        if edges {
            state.require(
                "thread_spawn_edges",
                &["parent_thread_id", "child_thread_id"],
            )?;
        }
        let history = ReadDb::open(&home.join("thread_history_1.sqlite"))?;
        history.require(
            "thread_turns",
            &["thread_id", "turn_id", "status", "rollout_ordinal"],
        )?;
        let goals_path = home.join("goals_1.sqlite");
        let goals = if goals_path.exists() {
            let db = ReadDb::open(&goals_path)?;
            db.require("thread_goals", &["thread_id", "status"])?;
            Some(db)
        } else {
            None
        };
        Ok(Self {
            state,
            history,
            goals,
            edges,
            meta_query: std::cell::OnceCell::new(),
            latest_query: std::cell::OnceCell::new(),
        })
    }
    /// Walk direct edge pages in Rust instead of a recursive UNION. SQLite only
    /// returns byte-bounded child values; malformed/oversize rows fail closed,
    /// and the Rust set is capped before any further child query is prepared.
    fn descendants(&self, id: &str) -> Result<Option<Vec<String>>> {
        if !self.edges {
            return Ok(Some(Vec::new()));
        }
        let mut queue = std::collections::VecDeque::from([id.to_owned()]);
        let mut seen = std::collections::BTreeSet::from([id.to_owned()]);
        let mut descendants = Vec::new();
        let mut retained_bytes = 0usize;
        let mut scanned_edges = 0usize;
        while let Some(parent) = queue.pop_front() {
            let has_oversize: bool = sql(self.state.query_cached(
                "SELECT EXISTS(SELECT 1 FROM thread_spawn_edges WHERE parent_thread_id=?1 AND (child_thread_id IS NULL OR length(CAST(child_thread_id AS BLOB)) > ?2))",
                rusqlite::params![parent, MAX_DESCENDANT_ID_BYTES as i64],
                |r| r.get(0),
            ))?;
            if has_oversize {
                return Ok(None);
            }
            let mut offset = 0i64;
            loop {
                let mut stmt = sql(self.state.prepare_cached(
                    "SELECT child_thread_id FROM thread_spawn_edges WHERE parent_thread_id=?1 AND length(CAST(child_thread_id AS BLOB)) <= ?2 LIMIT ?3 OFFSET ?4",
                ))?;
                let mut rows = sql(stmt.query(rusqlite::params![
                    parent,
                    MAX_DESCENDANT_ID_BYTES as i64,
                    DESCENDANT_PAGE,
                    offset,
                ]))?;
                let mut page = 0i64;
                while let Some(row) = sql(rows.next())? {
                    page += 1;
                    scanned_edges = scanned_edges.saturating_add(1);
                    if scanned_edges > MAX_DESCENDANT_EDGE_SCAN {
                        return Ok(None);
                    }
                    let value = match sql(row.get_ref(0))? {
                        rusqlite::types::ValueRef::Text(bytes)
                            if bytes.len() <= MAX_DESCENDANT_ID_BYTES =>
                        {
                            std::str::from_utf8(bytes).ok()
                        }
                        _ => None,
                    };
                    let Some(value) = value.filter(|value| valid_id(value)) else {
                        return Ok(None);
                    };
                    if seen.insert(value.to_owned()) {
                        retained_bytes = retained_bytes.saturating_add(value.len());
                        if descendants.len() >= MAX_DESCENDANTS
                            || retained_bytes > MAX_DESCENDANT_BYTES
                        {
                            return Ok(None);
                        }
                        descendants.push(value.to_owned());
                        queue.push_back(value.to_owned());
                    }
                }
                if page < DESCENDANT_PAGE {
                    break;
                }
                offset = offset.saturating_add(page);
            }
        }
        Ok(Some(descendants))
    }

    fn meta(&self, id: &str) -> Result<Option<ThreadMeta>> {
        let query = self.meta_query.get_or_init(|| self.meta_sql());
        let query = query.as_ref().map_err(Clone::clone)?;
        sql(self.state.query_cached(query, [id], |r| Ok(ThreadMeta {
            id: r.get(0)?, cwd:r.get(1)?, provider:r.get(2)?, archived:r.get::<_,i64>(3)? != 0, policy:r.get(4)?, approval:r.get(5)?, title:r.get::<_,Option<String>>(6)?.unwrap_or_default(), model:r.get(7)?, effort:r.get(8)?, project:r.get(9)?, history_mode:r.get(10)?, rollout_path:r.get(11)?,
        })).optional())
    }
    fn meta_sql(&self) -> Result<String> {
        let cols = self.state.columns("threads")?;
        let optional = [
            "title",
            "model",
            "reasoning_effort",
            "project_id",
            "history_mode",
            "rollout_path",
        ];
        let fields = optional
            .iter()
            .map(|k| {
                if cols.iter().any(|v| v == k) {
                    *k
                } else {
                    "NULL"
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        Ok(format!("SELECT id,cwd,model_provider,archived,sandbox_policy,approval_mode,{fields} FROM threads WHERE id=?1"))
    }
    fn ancestry(&self, id: &str) -> Result<Vec<String>> {
        let mut chain = vec![id.to_string()];
        if !self.edges {
            return Ok(chain);
        }
        loop {
            let mut stmt = sql(self.state.prepare_cached("SELECT DISTINCT parent_thread_id FROM thread_spawn_edges WHERE child_thread_id=?1 LIMIT 2"))?;
            let rows =
                sql(stmt.query_map([chain.last().expect("nonempty")], |r| r.get::<_, String>(0)))?;
            let parents: Vec<String> = sql(rows.collect())?;
            if parents.is_empty() {
                return Ok(chain);
            }
            if parents.len() != 1 {
                return Err(ObserverError("ambiguous_source_ancestry"));
            }
            let parent = &parents[0];
            if !valid_id(parent) || chain.contains(parent) || chain.len() >= 32 {
                return Err(ObserverError("invalid_source_ancestry"));
            }
            if self.meta(parent)?.is_none() {
                return Err(ObserverError("source_parent_missing"));
            }
            chain.push(parent.clone());
        }
    }
    fn latest(&self, id: &str) -> Result<Option<Turn>> {
        let query = self.latest_query.get_or_init(|| {
            let has_started = self.history.columns("thread_turns")?.iter().any(|v| v == "started_at");
            let timestamp = if has_started { "started_at" } else { "NULL" };
            Ok(format!("SELECT turn_id,status,{timestamp} FROM thread_turns WHERE thread_id=?1 ORDER BY rollout_ordinal DESC LIMIT 1"))
        });
        let query = query.as_ref().map_err(Clone::clone)?;
        sql(self.history.query_cached(query, [id], |r| Ok(Turn { id: r.get(0)?, status: r.get(1)?, started: timestamp_seconds(r.get_ref(2)?) })).optional())
    }
    fn source(&self, id: &str, turn_id: &str) -> Result<SourceDecision> {
        let Some(meta) = self.meta(id)? else {
            return Ok(SourceDecision::no(Eligibility::Resolved, "source_missing"));
        };
        bounded_meta(&meta)?;
        if meta.archived {
            return Ok(SourceDecision::no(Eligibility::Resolved, "source_archived"));
        }
        let policy: Value = serde_json::from_str(&meta.policy)
            .map_err(|_| ObserverError("source_permissions_unavailable"))?;
        let permissions = normalize_permissions(&policy, &meta.approval)?;
        let Some(descendants) = self.descendants(id)? else {
            return Ok(SourceDecision::no(
                Eligibility::Pending,
                "source_children_unavailable",
            ));
        };
        let Some(latest) = self.latest(id)? else {
            return Ok(SourceDecision::no(
                Eligibility::Pending,
                "source_turn_missing",
            ));
        };
        if latest.id != turn_id {
            return Ok(SourceDecision::no(
                Eligibility::Resolved,
                "source_superseded",
            ));
        }
        let active: bool = sql(self.history.query_row(
            "SELECT EXISTS(SELECT 1 FROM thread_turns WHERE thread_id=?1 AND status='inProgress')",
            [id],
            |r| r.get(0),
        ))?;
        if active || latest.status == "inProgress" {
            return Ok(SourceDecision::no(Eligibility::Pending, "source_active"));
        }
        // At most1000 descendants; query bound to source's supported limit.
        if !descendants.is_empty() {
            let marks = vec!["?"; descendants.len()].join(",");
            let child_active: bool = sql(self.history.query_row(&format!("SELECT EXISTS(SELECT 1 FROM thread_turns WHERE thread_id IN ({marks}) AND status='inProgress')"), rusqlite::params_from_iter(&descendants), |r| r.get(0)))?;
            if child_active {
                return Ok(SourceDecision::no(
                    Eligibility::Pending,
                    "source_children_active",
                ));
            }
        }
        if latest.status == "completed" {
            return Ok(SourceDecision::no(
                Eligibility::Resolved,
                "source_completed",
            ));
        }
        if !["failed", "interrupted"].contains(&latest.status.as_str()) {
            return Ok(SourceDecision::no(
                Eligibility::Pending,
                "source_turn_unknown",
            ));
        }
        let goal: Option<String> = if let Some(db) = &self.goals {
            sql(db
                .query_row(
                    "SELECT status FROM thread_goals WHERE thread_id=?1",
                    [id],
                    |r| r.get(0),
                )
                .optional())?
        } else {
            None
        };
        if goal.as_deref().is_some_and(|v| {
            [
                "paused",
                "blocked",
                "usage_limited",
                "budget_limited",
                "complete",
                "canceled",
                "cancelled",
            ]
            .contains(&v)
        }) {
            return Ok(SourceDecision::no(
                Eligibility::Resolved,
                "source_goal_inactive",
            ));
        }
        if goal.as_deref().is_some_and(|v| v != "active") {
            return Ok(SourceDecision::no(
                Eligibility::Pending,
                "source_goal_unknown",
            ));
        }
        let model = meta
            .model
            .filter(|v| !v.is_empty())
            .ok_or(ObserverError("source_model_settings_unavailable"))?;
        let effort = meta
            .effort
            .filter(|v| {
                [
                    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
                ]
                .contains(&v.as_str())
            })
            .ok_or(ObserverError("source_reasoning_effort_unavailable"))?;
        if meta.provider.is_empty() {
            return Err(ObserverError("source_model_settings_unavailable"));
        }
        if !Path::new(&meta.cwd).is_absolute() || !Path::new(&meta.cwd).is_dir() {
            return Err(ObserverError("source_working_directory_unavailable"));
        }
        Ok(SourceDecision {
            status: Eligibility::Eligible,
            reason: None,
            source: Some(SourceSettings {
                thread_id: id.into(),
                turn_id: turn_id.into(),
                turn_status: latest.status,
                cwd: meta.cwd,
                model,
                model_provider: meta.provider,
                reasoning_effort: effort,
                project_id: meta.project,
                goal_status: goal,
                permissions,
            }),
        })
    }
}
pub(crate) struct SourceDecision {
    pub(crate) status: Eligibility,
    pub(crate) reason: Option<String>,
    pub(crate) source: Option<SourceSettings>,
}
impl SourceDecision {
    fn no(status: Eligibility, reason: &str) -> Self {
        Self {
            status,
            reason: Some(reason.into()),
            source: None,
        }
    }
}
fn log_timestamp_ms(value: rusqlite::types::ValueRef<'_>) -> Option<i64> {
    use rusqlite::types::ValueRef;
    let number = match value {
        ValueRef::Integer(n) => Some(n as f64),
        ValueRef::Real(n) => Some(n),
        ValueRef::Text(b) => std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.parse::<f64>().ok()),
        _ => None,
    }?;
    (number.is_finite() && (number * 1000.0).abs() < (i64::MAX as f64))
        .then_some((number * 1000.0) as i64)
}
fn timestamp_seconds(value: rusqlite::types::ValueRef<'_>) -> Option<f64> {
    use rusqlite::types::ValueRef;
    match value {
        ValueRef::Integer(n) => Some(if n.abs_diff(0) >= 100_000_000_000 {
            n as f64 / 1000.0
        } else {
            n as f64
        }),
        ValueRef::Real(n) if n.is_finite() => Some(if n.abs() >= 100_000_000_000.0 {
            n / 1000.0
        } else {
            n
        }),
        ValueRef::Text(b) => std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.parse::<jiff::Timestamp>().ok())
            .map(|t| t.as_millisecond() as f64 / 1000.0),
        _ => None,
    }
}
impl Monitor {
    /// Export a ready immutable handoff in RAM; only this method's Eligible
    /// result is ready for a parent's claim/capsule barrier. assess alone is not.
    pub(crate) fn export(&self, incident: &Incident) -> Result<RecoveryCandidate> {
        let mut candidate = self.assess(incident)?;
        if candidate.status != Eligibility::Eligible
            && candidate.reason.as_deref() != Some("interactive_approval_policy")
        {
            return Ok(candidate);
        }
        if candidate.evidence_chain.len() > 8 {
            candidate.status = Eligibility::NeedsReview;
            candidate.reason = Some("checkpoint_ancestry_depth".into());
            return Ok(candidate);
        }
        let db = SourceDb::open(&self.home)?;
        let evidence = incident
            .thread_id
            .as_deref()
            .ok_or(ObserverError("incident_ids_unavailable"))?;
        if db.ancestry(evidence)? != candidate.evidence_chain {
            return Err(ObserverError("source_ancestry_changed"));
        }
        let checkpoint = build_checkpoint(&self.home, &db, &candidate)?;
        // Recheck after bounded extraction to detect intervening source steering.
        // SQLite snapshots across files are not a transaction; parent must also
        // recheck immediately before sealed creation and continuation barriers.
        let latest = self.assess(incident)?;
        if latest.status != candidate.status
            || latest.source != candidate.source
            || latest.evidence_chain != candidate.evidence_chain
        {
            return Err(ObserverError("source_changed_during_export"));
        }
        if checkpoint.request_count == 0 {
            candidate.status = Eligibility::NeedsReview;
            candidate.reason = Some("plaintext_request_unavailable".into());
        }
        candidate.checkpoint = Some(checkpoint);
        Ok(candidate)
    }

    /// Retain the sealed snapshot unchanged while checking current policy,
    /// evidence and settings at a later capsule/RPC barrier. Never re-export
    /// merely to recheck; the caller owns immutable checkpoint publication.
    pub(crate) fn revalidate_source(&self, sealed: &RecoveryCandidate) -> Result<SourceDecision> {
        let current = self.revalidate_decision(sealed)?;
        Ok(SourceDecision { status: current.status, reason: current.reason, source: current.source })
    }
    #[cfg_attr(not(test), expect(dead_code, reason = "full compatibility projection; send barriers require only current source"))]
    pub(crate) fn revalidate(&self, sealed: &RecoveryCandidate) -> Result<RecoveryCandidate> {
        let mut current = self.revalidate_decision(sealed)?;
        if current.status == Eligibility::Eligible {
            current.checkpoint = sealed.checkpoint.clone();
        }
        Ok(current)
    }
    fn revalidate_decision(&self, sealed: &RecoveryCandidate) -> Result<RecoveryCandidate> {
        let mut current = self.assess(&sealed.incident)?;
        let checkpoint = sealed
            .checkpoint
            .as_ref()
            .ok_or(ObserverError("checkpoint_pending"))?;
        checkpoint.validate(sealed)?;
        if current.status != Eligibility::Eligible {
            return Ok(current);
        }
        if current.source != sealed.source || current.evidence_chain != sealed.evidence_chain {
            return Err(ObserverError("source_settings_changed"));
        }
        if checkpoint.request_count == 0 {
            current.status = Eligibility::NeedsReview;
            current.reason = Some("plaintext_request_unavailable".into());
            return Ok(current);
        }
        Ok(current)
    }

    /// Read-only destination projection for a supervisor's authoritative
    /// reconciliation. Missing destination is projection lag, not permission
    /// to create or resend work.
    pub(crate) fn destination(&self, id: &str) -> Result<Option<Value>> {
        if !valid_id(id) {
            return Err(ObserverError("destination_id_invalid"));
        }
        let db = SourceDb::open(&self.home)?;
        let Some(archived) = sql(db
            .state
            .query_row("SELECT archived FROM threads WHERE id=?1", [id], |r| {
                r.get::<_, i64>(0)
            })
            .optional())?
        else {
            return Ok(None);
        };
        // The exact destination turn alone is not dependency freedom. Use the
        // same bounded edge traversal as eligibility, but require positive known
        // terminal evidence for every descendant before cleanup or new work.
        if !db.edges { return Err(ObserverError("destination_dependencies_unavailable")); }
        let descendants = db.descendants(id)?.ok_or(ObserverError("destination_dependencies_unavailable"))?;
        for child in descendants {
            if db.meta(&child)?.is_none() { return Err(ObserverError("destination_child_missing")); }
            let latest = db.latest(&child)?.ok_or(ObserverError("destination_child_turn_missing"))?;
            if !matches!(latest.status.as_str(), "completed" | "failed" | "interrupted") {
                return Err(ObserverError("destination_child_active_or_unknown"));
            }
            let active: bool = sql(db.history.query_row(
                "SELECT EXISTS(SELECT 1 FROM thread_turns WHERE thread_id=?1 AND (status IS NULL OR status NOT IN ('completed','failed','interrupted')))",
                [&child], |r| r.get(0)))?;
            if active { return Err(ObserverError("destination_child_active_or_unknown")); }
            if let Some(goals) = &db.goals {
                let goal: Option<String> = sql(goals.query_row("SELECT status FROM thread_goals WHERE thread_id=?1", [&child], |r| r.get(0)).optional())?;
                if goal.as_deref().is_some_and(|v| !matches!(v,"complete"|"completed"|"canceled"|"cancelled")) {
                    return Err(ObserverError("destination_child_goal_active_or_unknown"));
                }
            }
        }
        let mut stmt = sql(db.history.prepare(
            "SELECT turn_id,status,rollout_ordinal FROM thread_turns WHERE thread_id=?1 ORDER BY rollout_ordinal ASC",
        ))?;
        let mut rows = sql(stmt.query([id]))?;
        let mut turns = Vec::new();
        let mut seen_ids = std::collections::BTreeSet::new();
        let mut seen_ordinals = std::collections::BTreeSet::new();
        while let Some(row) = sql(rows.next())? {
            if turns.len() >= 2 {
                return Err(ObserverError("destination_turns_too_many"));
            }
            let turn_id = match sql(row.get_ref(0))? {
                rusqlite::types::ValueRef::Text(bytes)
                    if bytes.len() <= MAX_DESCENDANT_ID_BYTES =>
                {
                    std::str::from_utf8(bytes).ok()
                }
                _ => None,
            }
            .filter(|value| valid_id(value))
            .ok_or(ObserverError("destination_turn_id_invalid"))?;
            let status = match sql(row.get_ref(1))? {
                rusqlite::types::ValueRef::Text(bytes) if bytes.len() <= 32 => {
                    std::str::from_utf8(bytes).ok()
                }
                _ => None,
            }
            .filter(|value| {
                matches!(
                    *value,
                    "inProgress" | "completed" | "failed" | "interrupted"
                )
            })
            .ok_or(ObserverError("destination_turn_status_unknown"))?;
            let ordinal = match sql(row.get_ref(2))? {
                rusqlite::types::ValueRef::Integer(value) => value,
                _ => return Err(ObserverError("destination_turn_ordinal_invalid")),
            };
            if !seen_ids.insert(turn_id.to_owned()) || !seen_ordinals.insert(ordinal) {
                return Err(ObserverError("destination_turn_duplicate"));
            }
            turns.push(serde_json::json!({
                "id": turn_id,
                "status": status,
            }));
        }
        Ok(Some(serde_json::json!({
            "threadId": id,
            "archived": archived != 0,
            "turns": turns,
        })))
    }

    #[cfg(test)]
    pub(crate) fn set_policy(&mut self, policy: ObserverPolicy) -> Result<()> {
        if policy.authorized_interrupted_events.len() > 1024
            || policy
                .authorized_interrupted_events
                .iter()
                .any(|event| !event_valid(event))
        {
            return Err(ObserverError("policy_invalid"));
        }
        self.policy = policy;
        Ok(())
    }
    fn verify_incident(&self, incident: &Incident) -> Result<()> {
        let db = ReadDb::open(&self.home.join("logs_2.sqlite"))?;
        db.require(
            "logs",
            &[
                "id",
                "ts",
                "thread_id",
                "feedback_log_body",
                "level",
                "target",
            ],
        )?;
        let row:Option<(Option<String>,Option<String>,Option<i64>)>=sql(db.query_row("SELECT thread_id,feedback_log_body,ts FROM logs WHERE id=?1 AND level IN ('WARN','ERROR') AND (target LIKE 'codex_core::responses_retry%' OR target LIKE 'codex_core::session%') AND feedback_log_body LIKE ?2",rusqlite::params![incident.log_id,format!("%{TRIGGER}%")],|r| Ok((r.get(0)?,r.get(1)?,log_timestamp_ms(r.get_ref(2)?)))).optional())?;
        let Some((thread, body, logged)) = row else {
            return Err(ObserverError("incident_evidence_unavailable"));
        };
        if thread != incident.thread_id
            || body.as_deref().and_then(turn_id) != incident.turn_id
            || logged != incident.logged_at_ms
        {
            return Err(ObserverError("incident_evidence_mismatch"));
        }
        Ok(())
    }

    /// Call on a blocking worker. This is a current read-only eligibility check,
    /// not a claim, seal, permission grant or external-send reservation.
    pub(crate) fn assess(&self, incident: &Incident) -> Result<RecoveryCandidate> {
        incident.validate()?;
        if incident.home_id != self.home_id {
            return Err(ObserverError("incident_home_mismatch"));
        }
        let mut result = RecoveryCandidate {
            version: 1,
            event_id: incident.event_id.clone(),
            event_key: super::digest(incident.event_id.as_bytes()),
            incident: incident.clone(),
            status: Eligibility::Pending,
            reason: None,
            source: None,
            evidence_chain: Vec::new(),
            interrupted_authorized: self
                .policy
                .authorized_interrupted_events
                .contains(&incident.event_id),
            checkpoint: None,
        };
        if !self.policy.enabled {
            result.status = Eligibility::Disabled;
            result.reason = Some("auto_disabled".into());
            return Ok(result);
        }
        let (Some(evidence), Some(turn)) = (&incident.thread_id, &incident.turn_id) else {
            result.status = Eligibility::NeedsReview;
            result.reason = Some("incident_ids_unavailable".into());
            return Ok(result);
        };
        if !valid_id(evidence) || !valid_id(turn) || !event_valid(&incident.event_id) {
            return Err(ObserverError("incident_ids_invalid"));
        }
        self.verify_incident(incident)?;
        let db = SourceDb::open(&self.home)?;
        let chain = db.ancestry(evidence)?;
        let mut state = db.source(evidence, turn)?;
        if state.status == Eligibility::Eligible
            && state
                .source
                .as_ref()
                .is_some_and(|s| s.turn_status == "interrupted")
            && !result.interrupted_authorized
        {
            state = SourceDecision::no(Eligibility::Pending, "interrupted_not_authorized");
        }
        if state.status == Eligibility::Eligible && chain.len() > 1 {
            let logged = incident.logged_at_ms.map(|n| n as f64 / 1000.0);
            let started = db.latest(evidence)?.and_then(|v| v.started);
            if let (Some(logged), Some(evidence_started)) = (logged, started) {
                for ancestor in &chain[1..] {
                    let Some(latest) = db.latest(ancestor)? else {
                        state = SourceDecision::no(Eligibility::Pending, "root_turn_missing");
                        break;
                    };
                    let Some(started) = latest.started else {
                        state = SourceDecision::no(
                            Eligibility::Pending,
                            "root_turn_timing_unavailable",
                        );
                        break;
                    };
                    if started > logged || started > evidence_started {
                        state = SourceDecision::no(Eligibility::Resolved, "root_superseded");
                        break;
                    }
                    state = db.source(ancestor, &latest.id)?;
                    if state.status != Eligibility::Eligible {
                        if let Some(reason) = &mut state.reason {
                            *reason = format!(
                                "root_{}",
                                reason.strip_prefix("source_").unwrap_or(reason)
                            );
                        }
                        break;
                    }
                    if state
                        .source
                        .as_ref()
                        .is_some_and(|s| s.turn_status == "interrupted")
                        && !result.interrupted_authorized
                    {
                        state = SourceDecision::no(
                            Eligibility::Pending,
                            "root_interrupted_not_authorized",
                        );
                        break;
                    }
                }
            } else {
                state =
                    SourceDecision::no(Eligibility::Pending, "child_incident_timing_unavailable");
            }
        }
        result.evidence_chain = chain;
        result.status = state.status;
        result.reason = state.reason;
        result.source = state.source;
        if result.status == Eligibility::Eligible
            && result
                .source
                .as_ref()
                .is_some_and(|s| s.permissions.approval_policy != "never")
        {
            result.status = Eligibility::NeedsReview;
            result.reason = Some("interactive_approval_policy".into());
        }
        Ok(result)
    }
}
fn bounded_meta(meta: &ThreadMeta) -> Result<()> {
    if !valid_id(&meta.id)
        || meta.cwd.len() > 32768
        || meta.model.as_ref().is_some_and(|v| v.len() > 4096)
        || meta.provider.len() > 4096
        || meta.project.as_ref().is_some_and(|v| v.len() > 4096)
        || meta.rollout_path.as_ref().is_some_and(|v| v.len() > 32768)
    {
        return Err(ObserverError("source_settings_too_large"));
    }
    Ok(())
}

fn event_valid(event: &str) -> bool {
    if event.len() > 250 {
        return false;
    }
    let mut pieces = event.split(':');
    pieces.next().is_some_and(valid_id)
        && pieces.next().is_some_and(valid_id)
        && pieces.next().is_none()
}

const MAX_ITEM_CHARS: usize = 6000;
const MAX_CONTEXT_CHARS: usize = 48000;
const TRUNCATED: &str = "\n[Text truncated for the recovery checkpoint.]";
const OMITTED: &str = "[Earlier context omitted to keep this checkpoint bounded.]";
const USER_TYPES: &[&str] = &["userMessage", "UserMessage"];
const AGENT_TYPES: &[&str] = &["agentMessage", "AgentMessage"];
const PLAN_TYPES: &[&str] = &["plan", "Plan", "planUpdate", "PlanUpdate"];
const ALLOWED_SQL: &str = "'userMessage','UserMessage','agentMessage','AgentMessage','plan','Plan','planUpdate','PlanUpdate'";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DisplayEntry {
    pub(crate) turn_id: String,
    pub(crate) item_id: String,
    pub(crate) text: String,
    pub(crate) ordinal: i64,
    pub(crate) created_at_ms: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DisplaySource {
    pub(crate) thread_id: String,
    pub(crate) title: String,
    pub(crate) requests: Vec<DisplayEntry>,
    pub(crate) progress: Vec<DisplayEntry>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Checkpoint {
    pub(crate) version: u32,
    pub(crate) home_id: String,
    pub(crate) event_id: String,
    pub(crate) thread_id: String,
    pub(crate) turn_id: String,
    pub(crate) root_thread_id: String,
    pub(crate) parent_thread_id: Option<String>,
    pub(crate) source_thread_ids: Vec<String>,
    pub(crate) error: String,
    pub(crate) error_timestamp_ms: Option<i64>,
    pub(crate) generated_at_ms: u64,
    pub(crate) source_settings: SourceSettings,
    pub(crate) request_count: usize,
    pub(crate) progress_count: usize,
    pub(crate) sources: Vec<DisplaySource>,
    pub(crate) markdown: String,
    pub(crate) markdown_sha256: String,
}
impl Checkpoint {
    #[cfg(test)]
    pub(crate) fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("infallible checkpoint serialization")
    }
    fn validate(&self, candidate: &RecoveryCandidate) -> Result<()> {
        let (Some(thread), Some(turn), Some(source)) = (
            &candidate.incident.thread_id,
            &candidate.incident.turn_id,
            &candidate.source,
        ) else {
            return Err(ObserverError("checkpoint_source_mismatch"));
        };
        let reversed = candidate
            .evidence_chain
            .iter()
            .rev()
            .cloned()
            .collect::<Vec<_>>();
        if self.version != 1
            || self.home_id != candidate.incident.home_id
            || self.event_id != candidate.event_id
            || &self.thread_id != thread
            || &self.turn_id != turn
            || self.error != ERROR
            || self.error_timestamp_ms != candidate.incident.logged_at_ms
            || &self.source_settings != source
            || self.source_thread_ids != reversed
            || self.sources.len() > 8
            || self.sources.len() != reversed.len()
            || Some(&self.root_thread_id) != candidate.evidence_chain.last()
            || self.parent_thread_id.as_ref() != candidate.evidence_chain.get(1)
            || self.markdown.len() > 4 * 1024 * 1024
            || super::digest(self.markdown.as_bytes()) != self.markdown_sha256
        {
            return Err(ObserverError("checkpoint_source_mismatch"));
        }
        let mut chars = 0;
        let mut requests = 0;
        let mut progress = 0;
        for (index, display) in self.sources.iter().enumerate() {
            if display.thread_id != reversed[index]
                || display.requests.len() > 9
                || display.progress.len() > 12
                || display.title.chars().count() > 500
            {
                return Err(ObserverError("checkpoint_invalid"));
            }
            requests += display.requests.len();
            progress += display.progress.len();
            for entry in display.requests.iter().chain(&display.progress) {
                let n = entry.text.chars().count();
                if n > MAX_ITEM_CHARS {
                    return Err(ObserverError("checkpoint_invalid"));
                }
                chars += n;
            }
        }
        if chars > MAX_CONTEXT_CHARS
            || requests != self.request_count
            || progress != self.progress_count
        {
            return Err(ObserverError("checkpoint_invalid"));
        }
        Ok(())
    }
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}
// Python's Unicode \s also includes the four C0 information separators.
fn source_whitespace(c: char) -> bool {
    c.is_whitespace() || ('\u{001c}'..='\u{001f}').contains(&c)
}
fn skip_source_whitespace(text: &str, mut at: usize) -> usize {
    for c in text[at..].chars() {
        if !source_whitespace(c) {
            break;
        }
        at += c.len_utf8();
    }
    at
}
fn token_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || b"._~+/=-".contains(&c)
}
fn key_token(c: u8) -> bool {
    c.is_ascii_alphanumeric() || b"_./+~-".contains(&c)
}
/// Equivalent selected obvious-secret patterns, without auth/config reads.
/// This is heuristic redaction, NOT exhaustive secret detection or encryption.
pub(super) fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let b = text.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let word_boundary = i == 0 || !text[..i].chars().next_back().is_some_and(is_word);
        let rest = &b[i..];
        if word_boundary && rest.len() >= 6 && rest[..6].eq_ignore_ascii_case(b"bearer") {
            let mut j = skip_source_whitespace(text, i + 6);
            let start = j;
            while j < b.len() && token_byte(b[j]) {
                j += 1;
            }
            if start > i + 6 && j > start {
                out.push_str("Bearer [REDACTED]");
                i = j;
                continue;
            }
        }
        if word_boundary && rest.starts_with(b"sk-") {
            let start = i + 3;
            let preferred = if b[start..].starts_with(b"proj-") {
                start + 5
            } else if b[start..].starts_with(b"svcacct-") {
                start + 8
            } else {
                start
            };
            let mut end = start;
            while end < b.len() && (b[end].is_ascii_alphanumeric() || b"_-".contains(&b[end])) {
                end += 1;
            }
            // The optional group can backtrack to empty: proj-/svcacct- then
            // count toward the twelve-byte body. The greedy body also backs
            // up to a Unicode word boundary, not simply past trailing '-'.
            let matched = [preferred, start].into_iter().find_map(|body| {
                let mut j = end;
                while j >= body + 12 {
                    let before_word = b[j - 1] != b'-';
                    let after_word = text[j..].chars().next().is_some_and(is_word);
                    if before_word != after_word {
                        return Some(j);
                    }
                    j -= 1;
                }
                None
            });
            if let Some(j) = matched {
                out.push_str("[REDACTED_API_KEY]");
                i = j;
                continue;
            }
        }
        if word_boundary && rest.starts_with(b"gAAAAA") {
            let mut j = i + 6;
            while j < b.len() && (b[j].is_ascii_alphanumeric() || b"_-".contains(&b[j])) {
                j += 1;
            }
            if j - (i + 6) >= 32 {
                for _ in 0..2 {
                    if b.get(j) == Some(&b'=') {
                        j += 1;
                    }
                }
                out.push_str("[encrypted content omitted]");
                i = j;
                continue;
            }
        }
        // Assignment keys may be quoted and have an environment-name prefix.
        let key_start = i + usize::from(matches!(b[i], b'\'' | b'"'));
        if key_start < b.len()
            && (word_boundary || key_start > i)
            && b[key_start].is_ascii_alphabetic()
        {
            let mut end = key_start;
            while end < b.len() && (b[end].is_ascii_alphanumeric() || b"_-".contains(&b[end])) {
                end += 1;
            }
            let key = String::from_utf8_lossy(&b[key_start..end]).to_ascii_lowercase();
            let valid = [
                "apikey",
                "api_key",
                "api-key",
                "accesstoken",
                "access_token",
                "access-token",
                "authtoken",
                "auth_token",
                "auth-token",
                "secretkey",
                "secret_key",
                "secret-key",
            ]
            .iter()
            .any(|suffix| {
                key == *suffix
                    || key.strip_suffix(suffix).is_some_and(|prefix| {
                        prefix.ends_with('_')
                            && prefix.len() <= 66
                            && prefix
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    })
            });
            let mut j = end;
            if matches!(b.get(j), Some(b'\'' | b'"')) {
                j += 1;
            }
            j = skip_source_whitespace(text, j);
            if valid && matches!(b.get(j), Some(b':' | b'=')) {
                j = skip_source_whitespace(text, j + 1);
                let prefix_end = j;
                let quote = b.get(j).copied().filter(|c| matches!(c, b'\'' | b'"'));
                if quote.is_some() {
                    j += 1;
                }
                let start = j;
                while j < b.len() && key_token(b[j]) {
                    j += 1;
                }
                if j - start >= 8 && quote.is_none_or(|q| b.get(j) == Some(&q)) {
                    if quote.is_some() {
                        j += 1;
                    }
                    out.push_str(&text[i..prefix_end]);
                    out.push_str("[REDACTED]");
                    i = j;
                    continue;
                }
            }
        }
        let c = text[i..].chars().next().expect("in bounds");
        out.push(c);
        i += c.len_utf8();
    }
    out
}
fn bounded(text: &str, limit: usize) -> String {
    let text = redact(text);
    let text = text.trim();
    if text.chars().count() <= limit {
        return text.into();
    }
    // Source's marker is retained INSIDE the hard character ceiling, rather
    // than letting its own marker silently overshoot the approved bound.
    let marker = TRUNCATED.chars().count();
    if limit < marker {
        return TRUNCATED.chars().take(limit).collect();
    }
    let prefix = text.chars().take(limit - marker).collect::<String>();
    format!("{}{TRUNCATED}", prefix.trim_end())
}
fn human(text: &str) -> bool {
    let s = text.trim_start();
    !s.is_empty()
        && !s.starts_with("<environment_context>")
        && !s.starts_with("[Environment context]")
}
fn text_parts(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(a)) => a
            .iter()
            .filter(|v| {
                matches!(
                    v.get("type").and_then(Value::as_str),
                    Some("text" | "Text" | "input_text" | "output_text")
                )
            })
            .filter_map(|v| v.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}
fn item_text(item: &Value) -> String {
    let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
    if USER_TYPES.contains(&kind) {
        return text_parts(item.get("content"));
    }
    if AGENT_TYPES.contains(&kind) {
        return item
            .get("text")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| text_parts(item.get("content")));
    }
    if PLAN_TYPES.contains(&kind) {
        let mut lines = Vec::new();
        if let Some(s) = item.get("explanation").and_then(Value::as_str) {
            lines.push(s.to_string());
        }
        if let Some(plan) = item.get("plan").and_then(Value::as_array) {
            for step in plan {
                if let Some(s) = step.get("step").and_then(Value::as_str) {
                    let status = step
                        .get("status")
                        .and_then(Value::as_str)
                        .filter(|v| ["pending", "in_progress", "completed"].contains(v))
                        .unwrap_or("pending");
                    lines.push(format!("[{status}] {s}"));
                }
            }
        }
        return lines.join("\n");
    }
    String::new()
}
#[derive(Clone)]
struct TypedEntry {
    entry: DisplayEntry,
    user: bool,
}
fn display_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Option<TypedEntry>> {
    let turn: String = row.get(0)?;
    let item_id: String = row.get(1)?;
    if turn.len() > 256 || item_id.len() > 256 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let raw: String = row.get(3)?;
    let Ok(item) = serde_json::from_str::<Value>(&raw) else {
        return Ok(None);
    };
    let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
    if !USER_TYPES.contains(&kind) && !AGENT_TYPES.contains(&kind) && !PLAN_TYPES.contains(&kind) {
        return Ok(None);
    }
    let text = bounded(&item_text(&item), MAX_ITEM_CHARS);
    let user = USER_TYPES.contains(&kind);
    if text.is_empty() || (user && !human(&text)) {
        return Ok(None);
    }
    Ok(Some(TypedEntry {
        entry: DisplayEntry {
            turn_id: turn,
            item_id,
            text,
            ordinal: row.get(4)?,
            created_at_ms: row.get(5)?,
        },
        user,
    }))
}
fn collect_projection(db: &ReadDb, id: &str) -> Result<(Vec<DisplayEntry>, Vec<DisplayEntry>)> {
    db.require(
        "thread_items",
        &[
            "thread_id",
            "turn_id",
            "item_id",
            "item_type",
            "item_json",
            "rollout_ordinal",
            "created_at_ms",
        ],
    )?;
    let mut retained = Vec::<TypedEntry>::new();
    let mut original = None;
    for (types, order, limit) in [
        (ALLOWED_SQL, "DESC", 120),
        ("'userMessage','UserMessage'", "DESC", 16),
        ("'userMessage','UserMessage'", "ASC", 64),
    ] {
        let mut stmt=sql(db.prepare(&format!("SELECT turn_id,item_id,item_type,item_json,rollout_ordinal,created_at_ms FROM thread_items WHERE thread_id=?1 AND item_type IN ({types}) ORDER BY rollout_ordinal {order} LIMIT {limit}")))?;
        let mut rows = sql(stmt.query([id]))?;
        while let Some(row) = sql(rows.next())? {
            if let Some(entry) = sql(display_row(row))? {
                if order == "ASC" {
                    original = Some(entry.entry.item_id.clone());
                }
                if !retained
                    .iter()
                    .any(|v| v.entry.item_id == entry.entry.item_id)
                {
                    retained.push(entry);
                }
                if order == "ASC" {
                    break;
                }
            }
        }
    }
    // Only the independently searched first64 human candidate gets the
    // original exception; never invent it from the recent display window.
    retained.sort_by_key(|v| std::cmp::Reverse(v.entry.ordinal));
    let mut requests = Vec::new();
    let mut progress = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for v in retained {
        if !seen.insert(v.entry.text.clone()) {
            continue;
        }
        if v.user && (requests.len() < 8 || Some(&v.entry.item_id) == original.as_ref()) {
            requests.push(v.entry);
        } else if !v.user && progress.len() < 12 {
            progress.push(v.entry);
        }
    }
    requests.sort_by_key(|v| v.ordinal);
    progress.sort_by_key(|v| v.ordinal);
    Ok((requests, progress))
}

fn rollout_record(record: &Value, current_turn: &mut String) -> Option<(bool, String)> {
    let payload = record.get("payload")?.as_object()?;
    if let Some(turn) = payload
        .get("turn_id")
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
    {
        *current_turn = turn.to_string();
    }
    if payload.get("channel").and_then(Value::as_str) == Some("analysis")
        || payload.get("phase").and_then(Value::as_str) == Some("analysis")
    {
        return None;
    }
    if record.get("type").and_then(Value::as_str) == Some("response_item")
        && payload.get("type").and_then(Value::as_str) == Some("message")
    {
        match payload.get("role").and_then(Value::as_str) {
            Some("user") => return Some((true, text_parts(payload.get("content")))),
            Some("assistant") => return Some((false, text_parts(payload.get("content")))),
            _ => return None,
        }
    }
    if record.get("type").and_then(Value::as_str) == Some("event_msg") {
        match payload.get("type").and_then(Value::as_str) {
            Some("user_message" | "agent_message") => {
                return payload.get("message").and_then(Value::as_str).map(|s| {
                    (
                        payload.get("type").and_then(Value::as_str) == Some("user_message"),
                        s.to_string(),
                    )
                })
            }
            Some("item_completed") => {
                let item = payload.get("item")?;
                let kind = item.get("type").and_then(Value::as_str)?;
                if USER_TYPES.contains(&kind) || AGENT_TYPES.contains(&kind) {
                    return Some((USER_TYPES.contains(&kind), item_text(item)));
                }
            }
            _ => {}
        }
    }
    None
}
fn collect_rollout(
    home: &Path,
    meta: &ThreadMeta,
) -> Result<(Vec<DisplayEntry>, Vec<DisplayEntry>)> {
    use std::io::{BufRead, Read, Seek, SeekFrom};
    let Some(path) = meta.rollout_path.as_deref().filter(|v| !v.is_empty()) else {
        return Ok((Vec::new(), Vec::new()));
    };
    let given = Path::new(path);
    if !given.is_absolute() {
        return Err(ObserverError("legacy_path_outside_session_storage"));
    }
    // No path can select auth/config or an arbitrary absolute file. Existing
    // canonical session roots plus canonical .jsonl path are mandatory.
    let path = match std::fs::canonicalize(given) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), Vec::new())),
        Err(_) => return Err(ObserverError("legacy_history_unavailable")),
    };
    let roots = [home.join("sessions"), home.join("archived_sessions")]
        .into_iter()
        .filter_map(|p| std::fs::canonicalize(p).ok())
        .collect::<Vec<_>>();
    if path
        .extension()
        .and_then(|v| v.to_str())
        .is_none_or(|v| !v.eq_ignore_ascii_case("jsonl"))
        || !roots.iter().any(|root| path.starts_with(root))
    {
        return Err(ObserverError("legacy_path_outside_session_storage"));
    }
    reject_reparse(&path, home)?;
    const MAX_BYTES: u64 = 48 * 1024 * 1024;
    const HEAD_BYTES: u64 = 8 * 1024 * 1024;
    const LINE_BYTES: u64 = 1024 * 1024;
    let file =
        std::fs::File::open(&path).map_err(|_| ObserverError("legacy_history_unavailable"))?;
    let size = file
        .metadata()
        .map_err(|_| ObserverError("legacy_history_unavailable"))?
        .len();
    let windows = if size <= MAX_BYTES {
        vec![(0, size)]
    } else {
        vec![(0, HEAD_BYTES), (size - (MAX_BYTES - HEAD_BYTES), size)]
    };
    let mut reader = std::io::BufReader::with_capacity(64 * 1024, file);
    let mut requests = Vec::<DisplayEntry>::new();
    let mut progress = Vec::<DisplayEntry>::new();
    let mut original = None;
    // Bounded byte windows are also bounded in record count/work, independent
    // of many pathological zero-content lines. Refuse rather than spill.
    let mut lines = 0u32;
    for (start, stop) in windows {
        reader
            .seek(SeekFrom::Start(start))
            .map_err(|_| ObserverError("legacy_history_unavailable"))?;
        let mut offset = start;
        let mut discard = start > 0;
        let mut current_turn = "unknown".to_string();
        while offset < stop {
            lines += 1;
            if lines > 200_000 {
                return Err(ObserverError("legacy_history_work_limit"));
            }
            let mut line = Vec::new();
            let count = (&mut reader)
                .take((LINE_BYTES + 1).min(stop - offset))
                .read_until(b'\n', &mut line)
                .map_err(|_| ObserverError("legacy_history_unavailable"))?;
            if count == 0 {
                break;
            }
            let at = offset;
            offset += count as u64;
            let complete = line.last() == Some(&b'\n');
            if discard {
                discard = !complete;
                continue;
            }
            if !complete || count as u64 > LINE_BYTES {
                discard = !complete;
                continue;
            }
            let Ok(record) = serde_json::from_slice::<Value>(&line) else {
                continue;
            };
            let Some((user, text)) = rollout_record(&record, &mut current_turn) else {
                continue;
            };
            let text = bounded(&text, MAX_ITEM_CHARS);
            if text.is_empty() || (user && !human(&text)) {
                continue;
            }
            let created = record
                .get("timestamp")
                .and_then(Value::as_str)
                .and_then(|v| v.parse::<jiff::Timestamp>().ok())
                .map(|t| t.as_millisecond())
                .unwrap_or(0);
            let entry = DisplayEntry {
                turn_id: current_turn.clone(),
                item_id: format!("legacy-{at}"),
                text,
                ordinal: at as i64,
                created_at_ms: created,
            };
            let bucket = if user { &mut requests } else { &mut progress };
            if bucket.iter().any(|e| e.text == entry.text) {
                continue;
            }
            if user && original.is_none() {
                original = Some(entry.clone());
            }
            bucket.push(entry);
            if bucket.len() > if user { 8 } else { 12 } {
                bucket.remove(0);
            }
        }
    }
    if let Some(original) = original {
        if !requests.iter().any(|e| e.text == original.text) {
            requests.insert(0, original);
        }
    }
    Ok((requests, progress))
}
fn reject_reparse(path: &Path, root: &Path) -> Result<()> {
    if !path.starts_with(root) {
        return Err(ObserverError("source_path_outside_home"));
    }
    for part in path.ancestors() {
        if part == root {
            break;
        }
        let meta = std::fs::symlink_metadata(part)
            .map_err(|_| ObserverError("source_path_unavailable"))?;
        if meta.file_type().is_symlink() {
            return Err(ObserverError("source_path_reparse"));
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            if meta.file_attributes() & 0x400 != 0 {
                return Err(ObserverError("source_path_reparse"));
            }
        }
    }
    Ok(())
}
fn merge_display(
    primary: Vec<DisplayEntry>,
    fallback: Vec<DisplayEntry>,
    limit: usize,
    keep_original: bool,
) -> Vec<DisplayEntry> {
    let mut by_text = BTreeMap::<String, DisplayEntry>::new();
    for entry in fallback.into_iter().chain(primary) {
        by_text.insert(entry.text.clone(), entry);
    }
    let mut entries = by_text.into_values().collect::<Vec<_>>();
    entries.sort_by_key(|v| (v.created_at_ms, v.ordinal));
    let original = entries.first().cloned();
    let mut selected = entries.split_off(entries.len().saturating_sub(limit));
    if let Some(original) = original {
        if keep_original && !selected.iter().any(|v| v.text == original.text) {
            selected.insert(0, original);
        }
    }
    selected
}
fn build_checkpoint(
    home: &Path,
    db: &SourceDb,
    candidate: &RecoveryCandidate,
) -> Result<Checkpoint> {
    let incident = &candidate.incident;
    let evidence = incident
        .thread_id
        .as_deref()
        .ok_or(ObserverError("incident_ids_unavailable"))?;
    let turn = incident
        .turn_id
        .as_deref()
        .ok_or(ObserverError("incident_ids_unavailable"))?;
    let settings = candidate
        .source
        .as_ref()
        .ok_or(ObserverError("source_settings_unavailable"))?;
    let ids = candidate
        .evidence_chain
        .iter()
        .rev()
        .cloned()
        .collect::<Vec<_>>();
    let mut sources = Vec::new();
    for id in &ids {
        let meta = db.meta(id)?.ok_or(ObserverError("source_parent_missing"))?;
        bounded_meta(&meta)?;
        let (mut requests, mut progress) = match collect_projection(&db.history, id) {
            Ok(items) => items,
            Err(error)
                if meta.history_mode.as_deref() == Some("legacy")
                    && error.0 == "source_schema_unsupported" =>
            {
                (Vec::new(), Vec::new())
            }
            Err(error) => return Err(error),
        };
        if meta.history_mode.as_deref() == Some("legacy") || requests.is_empty() {
            let (fallback_requests, fallback_progress) = collect_rollout(home, &meta)?;
            requests = merge_display(requests, fallback_requests, 8, true);
            progress = merge_display(progress, fallback_progress, 12, false);
        }
        sources.push(DisplaySource {
            thread_id: meta.id,
            title: bounded(&meta.title, 500),
            requests,
            progress,
        });
    }
    let mut selected = sources
        .iter()
        .map(|v| DisplaySource {
            thread_id: v.thread_id.clone(),
            title: v.title.clone(),
            requests: Vec::new(),
            progress: Vec::new(),
        })
        .collect::<Vec<_>>();
    let mut budget = MAX_CONTEXT_CHARS;
    for user in [true, false] {
        for index in (0..sources.len()).rev() {
            let mut per_thread = budget.min(if user { 12000 } else { 18000 });
            let bucket = if user {
                &sources[index].requests
            } else {
                &sources[index].progress
            };
            let output = if user {
                &mut selected[index].requests
            } else {
                &mut selected[index].progress
            };
            for entry in bucket.iter().rev() {
                if budget == 0 || per_thread == 0 {
                    break;
                }
                let text = bounded(&entry.text, MAX_ITEM_CHARS.min(budget).min(per_thread));
                let chars = text.chars().count();
                budget -= chars;
                per_thread -= chars;
                output.push(DisplayEntry {
                    text,
                    ..entry.clone()
                });
            }
            output.reverse();
        }
    }
    let target = db.meta(evidence)?.ok_or(ObserverError("source_missing"))?;
    let generated = super::now_ms();
    let root = ids
        .first()
        .cloned()
        .ok_or(ObserverError("source_ancestry_unavailable"))?;
    let parent = candidate.evidence_chain.get(1).cloned();
    let mut lines=vec!["# Codex recovery checkpoint".to_string(),String::new(),
        "Use the existing project files and this plaintext context to continue the user's work.".into(),
        "Check the current files and any running agents before repeating a command or edit. Previous progress is a report to verify.".into(),String::new(),
        format!("Event: {}",candidate.event_id),format!("Chat: {evidence}"),format!("Turn: {turn}"),format!("Parent chat: {}",parent.as_deref().unwrap_or("none")),format!("Root chat: {root}"),
        format!("Title: {}",bounded(&target.title,500)),format!("Working directory: {}",target.cwd),format!("Model: {}",target.model.as_deref().unwrap_or("unknown")),format!("Provider: {}",target.provider),format!("Reasoning effort: {}",target.effort.as_deref().unwrap_or("unknown")),
        format!("Error time (ms): {}",incident.logged_at_ms.map(|v| v.to_string()).unwrap_or_else(|| "not supplied".into())),format!("Snapshot exported at (ms): {generated}"),String::new(),
        "Latest saved plaintext context at export time, including steering after the error.".into(),String::new(),
        "Encrypted content, reasoning, and raw tool outputs are omitted. This checkpoint does not prove that the task is complete.".into()];
    let mut request_count = 0;
    let mut progress_count = 0;
    for source in &selected {
        lines.extend([
            String::new(),
            format!("## Context from chat {}", source.thread_id),
            String::new(),
            format!("Title: {}", source.title),
            String::new(),
            "### Human requests".into(),
            String::new(),
        ]);
        if source.requests.is_empty() {
            lines.extend([
                "No plaintext human request was available in this chat's saved display history."
                    .into(),
                String::new(),
            ]);
        }
        for entry in &source.requests {
            lines.extend([
                format!("Request in turn {}", entry.turn_id),
                String::new(),
                entry.text.clone(),
                String::new(),
            ]);
            request_count += 1;
        }
        lines.extend(["### Recent reported progress".into(), String::new()]);
        if source.progress.is_empty() {
            lines.extend(["No plaintext progress was available.".into(), String::new()]);
        }
        for entry in &source.progress {
            lines.extend([
                format!("Progress in turn {}", entry.turn_id),
                String::new(),
                entry.text.clone(),
                String::new(),
            ]);
            progress_count += 1;
        }
    }
    if budget == 0 {
        lines.extend([OMITTED.into(), String::new()]);
    }
    let markdown = redact(&(lines.join("\n").trim_end().to_string() + "\n"));
    let checkpoint = Checkpoint {
        version: 1,
        home_id: incident.home_id.clone(),
        event_id: candidate.event_id.clone(),
        thread_id: evidence.into(),
        turn_id: turn.into(),
        root_thread_id: root,
        parent_thread_id: parent,
        source_thread_ids: ids,
        error: ERROR.into(),
        error_timestamp_ms: incident.logged_at_ms,
        generated_at_ms: generated,
        source_settings: settings.clone(),
        request_count,
        progress_count,
        sources: selected,
        markdown_sha256: super::digest(markdown.as_bytes()),
        markdown,
    };
    checkpoint.validate(candidate)?;
    if serde_json::to_vec(&checkpoint)
        .map_err(|_| ObserverError("checkpoint_invalid"))?
        .len()
        > 4 * 1024 * 1024
    {
        return Err(ObserverError("checkpoint_too_large"));
    }
    Ok(checkpoint)
}

#[cfg(test)]
#[path = "observer_tests.rs"]
mod tests;
