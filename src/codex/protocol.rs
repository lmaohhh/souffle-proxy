//! Bounded native app-server recovery protocol (source-derived, modified).
//! Reference: Nayumi Hybrid 1.2.1, 8ffd8d675dbab442bde46096a8ed9627f4bbacd8,
//! codex-recovery-{controller,start,runner}. Applicable notices live in the
//! product notices. No recovered helper is executed or shipped here.
//!
//! This module owns transport/session state, NOT eligibility, storage or retry.
//! The caller seals reservations before the explicit side-effecting stage calls.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{timeout, timeout_at, Instant};

/// All memory/latency ceilings are checked before allocating queues or frames.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub frame_bytes: usize,
    pub queue_frames: usize,
    pub rpc_timeout: Duration,
    pub shutdown_grace: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            frame_bytes: 2 * 1024 * 1024,
            queue_frames: 8,
            rpc_timeout: Duration::from_secs(60),
            shutdown_grace: Duration::from_secs(2),
        }
    }
}

impl Limits {
    fn validate(self) -> Result<Self, &'static str> {
        if !(256..=2 * 1024 * 1024).contains(&self.frame_bytes)
            || !(1..=16).contains(&self.queue_frames)
            || self.rpc_timeout.is_zero()
            || self.rpc_timeout > Duration::from_secs(60)
            || self.shutdown_grace > Duration::from_secs(2)
        {
            Err("protocol_limits_invalid")
        } else {
            Ok(self)
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Cancellation(Arc<watch::Sender<bool>>);
impl Cancellation {
    pub(crate) fn new() -> Self {
        Self(Arc::new(watch::channel(false).0))
    }
    pub(crate) fn cancel(&self) {
        self.0.send_replace(true);
    }
    fn is_cancelled(&self) -> bool {
        *self.0.borrow()
    }
    async fn cancelled(&self) {
        let mut receiver = self.0.subscribe();
        if *receiver.borrow_and_update() {
            return;
        }
        let _ = receiver.changed().await;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct KnownIds {
    pub destination_thread_id: Option<String>,
    pub preflight_turn_id: Option<String>,
    pub continuation_turn_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ErrorKind {
    Invalid,
    Cancelled,
    Transport,
    Rejected,
    Review,
    Uncertain,
}

/// `uncertain` survives review/cancellation: a caller must keep the reservation
/// and all known IDs. An explicit RPC rejection also never grants hidden retry.
#[derive(Clone, Debug)]
pub(crate) struct Error {
    pub kind: ErrorKind,
    pub reason: &'static str,
    pub uncertain: bool,
    pub known: KnownIds,
}

impl Error {
    fn local(kind: ErrorKind, reason: &'static str) -> Self {
        Self {
            kind,
            reason,
            uncertain: false,
            known: KnownIds::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum TurnStatus {
    #[serde(rename = "inProgress")]
    InProgress,
    #[serde(rename = "completed")]
    Completed,
    #[serde(rename = "failed")]
    Failed,
    #[serde(rename = "interrupted")]
    Interrupted,
}
impl TurnStatus {
    fn parse(v: &Value) -> Result<Self, Error> {
        serde_json::from_value(v.clone())
            .map_err(|_| Error::local(ErrorKind::Invalid, "turn_status_unsupported"))
    }
    fn terminal(self) -> bool {
        self != Self::InProgress
    }
}

struct Completion {
    thread: String,
    turn: String,
    status: TurnStatus,
}

/// Single-flight RPC transport: no detached writes, retry, unbounded output
/// history, global process discovery/kill, or turn/interrupt.
struct Transport {
    writer: Option<Box<dyn AsyncWrite + Unpin + Send>>,
    messages: mpsc::Receiver<Result<Value, &'static str>>,
    reader: JoinHandle<()>,
    child: Option<Child>,
    limits: Limits,
    serial: u64,
    completions: Vec<Completion>,
    review: bool,
    broken: bool,
    pending: bool,
}

async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    cap: usize,
) -> Result<Value, &'static str> {
    let mut frame = Vec::with_capacity(cap.min(8192));
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|_| "app_server_read_failed")?;
        if available.is_empty() {
            return Err(if frame.is_empty() {
                "app_server_closed"
            } else {
                "app_server_truncated_frame"
            });
        }
        let used = available
            .iter()
            .position(|b| *b == b'\n')
            .map_or(available.len(), |i| i + 1);
        if frame.len().checked_add(used).is_none_or(|n| n > cap) {
            return Err("app_server_frame_too_large");
        }
        let complete = available[used - 1] == b'\n';
        frame.extend_from_slice(&available[..used]);
        reader.consume(used);
        if complete {
            let value: Value =
                serde_json::from_slice(&frame).map_err(|_| "app_server_invalid_json")?;
            return if value.is_object() {
                Ok(value)
            } else {
                Err("app_server_invalid_frame")
            };
        }
    }
}

impl Transport {
    fn from_io<R, W>(
        reader: R,
        writer: W,
        limits: Limits,
        child: Option<Child>,
    ) -> Result<Self, Error>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let limits = limits
            .validate()
            .map_err(|r| Error::local(ErrorKind::Invalid, r))?;
        let (tx, messages) = mpsc::channel(limits.queue_frames);
        let task = tokio::spawn(async move {
            let mut reader = BufReader::with_capacity(8192, reader);
            loop {
                let value = read_frame(&mut reader, limits.frame_bytes).await;
                let done = value.is_err();
                if tx.send(value).await.is_err() || done {
                    break;
                }
            }
        });
        Ok(Self {
            writer: Some(Box::new(writer)),
            messages,
            reader: task,
            child,
            limits,
            serial: 0,
            completions: vec![],
            review: false,
            broken: false,
            pending: false,
        })
    }

    async fn send(
        &mut self,
        value: &Value,
        deadline: Instant,
        cancel: &Cancellation,
    ) -> Result<(), Error> {
        if cancel.is_cancelled() {
            return Err(Error::local(ErrorKind::Cancelled, "cancelled"));
        }
        let mut bytes = serde_json::to_vec(value)
            .map_err(|_| Error::local(ErrorKind::Invalid, "request_json_invalid"))?;
        if bytes.len() >= self.limits.frame_bytes {
            return Err(Error::local(ErrorKind::Invalid, "request_frame_too_large"));
        }
        bytes.push(b'\n');
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| Error::local(ErrorKind::Transport, "app_server_closed"))?;
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::local(ErrorKind::Cancelled, "cancelled")),
            r = timeout_at(deadline, async { writer.write_all(&bytes).await?; writer.flush().await }) => match r {
                Ok(Ok(())) => Ok(()), Ok(Err(_)) => Err(Error::local(ErrorKind::Transport, "app_server_write_failed")),
                Err(_) => Err(Error::local(ErrorKind::Transport, "app_server_write_timeout")),
            },
        };
        if result.is_err() {
            self.broken = true;
        }
        result
    }

    async fn next(&mut self, deadline: Instant, cancel: &Cancellation) -> Result<Value, Error> {
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::local(ErrorKind::Cancelled, "cancelled")),
            r = timeout_at(deadline, self.messages.recv()) => match r {
                Ok(Some(Ok(v))) => Ok(v), Ok(Some(Err(r))) => Err(Error::local(ErrorKind::Transport, r)),
                Ok(None) => Err(Error::local(ErrorKind::Transport, "app_server_closed")),
                Err(_) => Err(Error::local(ErrorKind::Transport, "app_server_timeout")),
            },
        };
        if result.is_err() {
            self.broken = true;
        }
        result
    }

    async fn event(
        &mut self,
        message: &Value,
        deadline: Instant,
        cancel: &Cancellation,
        review_phase: Option<&mut Phase>,
    ) -> Result<(), Error> {
        if message.get("method").is_some() && message.get("id").is_some() {
            // Every server-initiated request requires review. Return an error,
            // never synthetic approval/input or broadened permissions.
            self.review = true;
            // The caller's current receipt must already be non-resumable if
            // this future is dropped while the error acknowledgement blocks.
            if let Some(phase) = review_phase {
                *phase = Phase::Review;
            }
            let id = &message["id"];
            if id.is_u64() || id.as_str().is_some_and(|s| s.len() <= 101) {
                let _ = self
                    .send(
                        &json!({"id":id,"error":{"code":-32000,
                    "message":"Unattended recovery requires human input."}}),
                        deadline,
                        cancel,
                    )
                    .await;
            }
            return Err(Error::local(ErrorKind::Review, "human_input_required"));
        }
        if message.get("method").and_then(Value::as_str) == Some("turn/completed") {
            let p = &message["params"];
            let thread = p["threadId"]
                .as_str()
                .filter(|s| valid_id(s))
                .ok_or_else(|| Error::local(ErrorKind::Invalid, "completion_identity_invalid"))?;
            let turn = p["turn"]["id"]
                .as_str()
                .filter(|s| valid_id(s))
                .ok_or_else(|| Error::local(ErrorKind::Invalid, "completion_identity_invalid"))?;
            let status = TurnStatus::parse(&p["turn"]["status"])?;
            if !status.terminal() {
                return Err(Error::local(
                    ErrorKind::Invalid,
                    "completion_status_invalid",
                ));
            }
            self.record_completion(thread, turn, status)?;
        }
        Ok(())
    }

    // RPC terminal results and notifications are equally authoritative facts.
    // Keep both in one bounded set so arrival order cannot erase a conflict.
    fn record_completion(&mut self, thread: &str, turn: &str, status: TurnStatus) -> Result<(), Error> {
        if let Some(previous) = self.completions.iter().find(|c| c.thread == thread && c.turn == turn) {
            if previous.status != status {
                self.review = true;
                return Err(Error::local(ErrorKind::Review, "completion_conflicts"));
            }
        } else {
            if self.completions.len() >= 8 {
                self.review = true;
                return Err(Error::local(ErrorKind::Review, "completion_capacity"));
            }
            self.completions.push(Completion { thread: thread.to_owned(), turn: turn.to_owned(), status });
        }
        Ok(())
    }

    #[cfg(test)]
    async fn rpc(
        &mut self,
        method: &str,
        params: Value,
        cancel: &Cancellation,
    ) -> Result<Value, Error> {
        self.rpc_with_phase(method, params, cancel, None).await
    }

    async fn rpc_with_phase(
        &mut self,
        method: &str,
        params: Value,
        cancel: &Cancellation,
        mut review_phase: Option<&mut Phase>,
    ) -> Result<Value, Error> {
        if self.pending {
            return Err(Error::local(ErrorKind::Transport, "rpc_outcome_pending"));
        }
        if self.review {
            return Err(Error::local(ErrorKind::Review, "human_input_required"));
        }
        if self.broken {
            return Err(Error::local(ErrorKind::Transport, "app_server_unavailable"));
        }
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or_else(|| Error::local(ErrorKind::Invalid, "rpc_serial_exhausted"))?;
        let id = self.serial;
        let deadline = Instant::now() + self.limits.rpc_timeout;
        // This fence remains set if a caller drops the RPC future at any await.
        self.pending = true;
        self.send(
            &json!({"id":id,"method":method,"params":params}),
            deadline,
            cancel,
        )
        .await?;
        loop {
            let message = self.next(deadline, cancel).await?;
            if message.get("method").is_some() {
                self.event(&message, deadline, cancel, review_phase.as_deref_mut()).await?;
                continue;
            }
            if message.get("id").and_then(Value::as_u64) != Some(id) {
                self.broken = true;
                return Err(Error::local(
                    ErrorKind::Invalid,
                    "rpc_response_identity_invalid",
                ));
            }
            if message.get("error").is_some() && message.get("result").is_none() {
                self.pending = false;
                return Err(Error::local(
                    ErrorKind::Rejected,
                    "app_server_request_rejected",
                ));
            }
            if message.get("error").is_some() || !message["result"].is_object() {
                return Err(Error::local(
                    ErrorKind::Invalid,
                    "app_server_result_invalid",
                ));
            }
            self.pending = false;
            return Ok(message["result"].clone());
        }
    }

    async fn await_turn(
        &mut self,
        thread: &str,
        turn: &str,
        cancel: &Cancellation,
        review_phase: &mut Phase,
    ) -> Result<TurnStatus, Error> {
        let deadline = Instant::now() + self.limits.rpc_timeout;
        loop {
            if self.review {
                return Err(Error::local(ErrorKind::Review, "human_input_required"));
            }
            if let Some(done) = self
                .completions
                .iter()
                .find(|c| c.thread == thread && c.turn == turn)
            {
                return Ok(done.status);
            }
            let message = self.next(deadline, cancel).await?;
            self.event(&message, deadline, cancel, Some(&mut *review_phase)).await?;
        }
    }

    async fn shutdown(&mut self) -> Result<(), Error> {
        self.writer.take(); // EOF is not verified turn cancellation.
        self.reader.abort();
        let _ = (&mut self.reader).await;
        if let Some(mut child) = self.child.take() {
            match timeout(self.limits.shutdown_grace, child.wait()).await {
                Ok(Ok(_)) => (),
                _ => {
                    child.kill().await.map_err(|_| {
                        Error::local(ErrorKind::Transport, "owned_child_cleanup_failed")
                    })?;
                    child.wait().await.map_err(|_| {
                        Error::local(ErrorKind::Transport, "owned_child_reap_failed")
                    })?;
                }
            }
        }
        Ok(())
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.reader.abort();
        self.writer.take();
        if let Some(mut child) = self.child.take() {
            // Handle-owned child only; kill_on_drop is the runtime-exit fallback.
            let _ = child.start_kill();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = child.wait().await;
                });
            }
        }
    }
}

const EFFORTS: &[&str] = &[
    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Permissions {
    pub sandbox_mode: String,
    pub approval_policy: String,
    pub network_access: bool,
    pub writable_roots: Vec<String>,
    pub exclude_slash_tmp: bool,
    pub exclude_tmpdir_env_var: bool,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 101
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn field_bool(value: &Value, snake: &str, camel: &str) -> Result<bool, &'static str> {
    match (value.get(snake), value.get(camel)) {
        (Some(_), Some(_)) => Err("permissions_ambiguous"),
        (None, None) => Ok(false),
        (Some(v), None) | (None, Some(v)) => v.as_bool().ok_or("permissions_unsupported"),
    }
}

/// Exact supported normalized subset. Unknown/interactive permissions never
/// become `never`. Managed write/deny/network rules are not flattened.
pub(crate) fn normalize_permissions(
    policy: &Value,
    approval: &Value,
) -> Result<Permissions, &'static str> {
    let approval = approval
        .as_str()
        .filter(|p| ["never", "on-request", "untrusted"].contains(p))
        .ok_or("permissions_unavailable")?;
    let object = policy.as_object().ok_or("permissions_unavailable")?;
    let kind = policy
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace(['_', '-'], "")
        .to_ascii_lowercase();
    if kind == "managed" {
        let fs = policy
            .get("file_system")
            .and_then(Value::as_object)
            .ok_or("permissions_unsupported")?;
        let entries = fs
            .get("entries")
            .and_then(Value::as_array)
            .ok_or("permissions_unsupported")?;
        let root_read = json!({"path":{"type":"special","value":{"kind":"root"}},"access":"read"});
        if object.len() != 3
            || !object.contains_key("network")
            || !object.contains_key("file_system")
            || fs.len() != 2
            || fs.get("type") != Some(&json!("restricted"))
            || !entries.contains(&root_read)
            || entries.len() > 1024
            || entries.iter().any(|e| {
                e.as_object().is_none_or(|o| {
                    !o.contains_key("path")
                        || o.get("access") != Some(&json!("read"))
                        || o.keys().any(|k| {
                            !["path", "access", "missing_path_behavior"].contains(&k.as_str())
                        })
                        || o.get("missing_path_behavior").is_some_and(|v| v != "skip")
                })
            })
        {
            return Err("permissions_unsupported");
        }
        let enabled = match policy.get("network").and_then(Value::as_str) {
            Some("enabled") => true,
            Some("restricted") => false,
            _ => return Err("permissions_unsupported"),
        };
        return normalize_permissions(
            &json!({"type":"read-only", "network_access":enabled}),
            &json!(approval),
        );
    }
    let sandbox_mode = match kind.as_str() {
        "disabled" | "dangerfullaccess" => "danger-full-access",
        "readonly" => "read-only",
        "workspacewrite" => "workspace-write",
        _ => return Err("permissions_unsupported"),
    };
    let allowed = [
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
    if object.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err("permissions_unsupported");
    }
    let roots = match (policy.get("writable_roots"), policy.get("writableRoots")) {
        (Some(_), Some(_)) => return Err("permissions_ambiguous"),
        (None, None) => vec![],
        (Some(v), None) | (None, Some(v)) => v
            .as_array()
            .ok_or("permissions_unsupported")?
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or("permissions_unsupported")
            })
            .collect::<Result<Vec<_>, _>>()?,
    };
    let mut result = Permissions {
        sandbox_mode: sandbox_mode.to_owned(),
        approval_policy: approval.to_owned(),
        writable_roots: roots,
        network_access: field_bool(policy, "network_access", "networkAccess")?,
        exclude_slash_tmp: field_bool(policy, "exclude_slash_tmp", "excludeSlashTmp")?,
        exclude_tmpdir_env_var: field_bool(
            policy,
            "exclude_tmpdir_env_var",
            "excludeTmpdirEnvVar",
        )?,
    };
    result.writable_roots.sort();
    Ok(result)
}

/// Observer JSON adapter: threadId, cwd, modelProvider, model, reasoningEffort,
/// permissions (the exact normalized Permissions object above). Extra source
/// evidence is allowed; none is implicitly treated as authorization here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SourceSettings {
    pub thread_id: String,
    pub cwd: String,
    pub model_provider: String,
    pub model: String,
    pub reasoning_effort: String,
    pub permissions: Permissions,
}

impl SourceSettings {
    pub(crate) fn from_value(value: &Value) -> Result<Self, &'static str> {
        let source: Self =
            serde_json::from_value(value.clone()).map_err(|_| "source_settings_unavailable")?;
        if !valid_id(&source.thread_id)
            || !Path::new(&source.cwd).is_absolute()
            || !Path::new(&source.cwd).is_dir()
        {
            return Err("source_working_directory_unavailable");
        }
        if source.model_provider.is_empty()
            || source.model.is_empty()
            || source.model_provider.len() > 8192
            || source.model.len() > 8192
            || source.cwd.len() > 32768
            || source.permissions.writable_roots.len() > 1024
            || source
                .permissions
                .writable_roots
                .iter()
                .any(|r| r.len() > 32768)
            || !EFFORTS.contains(&source.reasoning_effort.as_str())
        {
            return Err("source_model_settings_unavailable");
        }
        if !["never", "on-request", "untrusted"]
            .contains(&source.permissions.approval_policy.as_str())
            || !["read-only", "workspace-write", "danger-full-access"]
                .contains(&source.permissions.sandbox_mode.as_str())
        {
            return Err("permissions_unsupported");
        }
        Ok(source)
    }

    pub(crate) fn start_params(&self) -> Result<Value, &'static str> {
        // Revalidate public typed callers and cwd immediately before planning.
        Self::from_value(&serde_json::to_value(self).map_err(|_| "source_settings_unavailable")?)?;
        let p = &self.permissions;
        let mut config = json!({"model_reasoning_effort": self.reasoning_effort});
        if p.sandbox_mode == "workspace-write" {
            config["sandbox_workspace_write"] = json!({"writable_roots": p.writable_roots,
                "network_access": p.network_access, "exclude_slash_tmp": p.exclude_slash_tmp,
                "exclude_tmpdir_env_var": p.exclude_tmpdir_env_var});
        }
        Ok(
            json!({"cwd": self.cwd, "modelProvider": self.model_provider, "model": self.model,
            "approvalPolicy": p.approval_policy, "sandbox": p.sandbox_mode, "config": config,
            "ephemeral": false, "historyMode": "paginated", "runtimeWorkspaceRoots": [self.cwd],
            "allowProviderModelFallback": false,
            "developerInstructions": "Only for the first preparation turn: use no tools and launch no agents. Do not execute project work or establish a goal; reply exactly RECOVERY_PREFLIGHT_READY. For a later user message providing the supervisor's authorized continuation, follow that message and the original task under the configured permissions."}),
        )
    }
}

/// Only native executables are accepted. Discovery/home ACL and symlink checks
/// belong to config/coordination; launch uses fixed arguments, never a shell.
pub(crate) struct Client {
    transport: Transport,
    initialized: bool,
}
impl Client {
    #[cfg(test)]
    pub(crate) fn from_io<R, W>(reader: R, writer: W, limits: Limits) -> Result<Self, Error>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        Ok(Self {
            transport: Transport::from_io(reader, writer, limits, None)?,
            initialized: false,
        })
    }

    pub(crate) fn spawn(
        executable: &Path,
        home: &Path,
        cwd: &Path,
        limits: Limits,
    ) -> Result<Self, Error> {
        limits
            .validate()
            .map_err(|r| Error::local(ErrorKind::Invalid, r))?;
        if !executable.is_absolute()
            || !executable.is_file()
            || !home.is_absolute()
            || !home.is_dir()
            || !cwd.is_absolute()
            || !cwd.is_dir()
        {
            return Err(Error::local(
                ErrorKind::Invalid,
                "native_app_server_path_invalid",
            ));
        }
        #[cfg(windows)]
        if executable
            .extension()
            .and_then(|s| s.to_str())
            .is_none_or(|s| !s.eq_ignore_ascii_case("exe"))
        {
            return Err(Error::local(
                ErrorKind::Invalid,
                "native_app_server_required",
            ));
        }
        let mut command = Command::new(executable);
        command
            .args(["app-server", "--stdio"])
            .current_dir(cwd)
            .env("CODEX_HOME", home)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        command.creation_flags(0x08000000); // CREATE_NO_WINDOW, no global process operations.
        Self::spawn_command(command, limits)
    }

    fn spawn_command(mut command: Command, limits: Limits) -> Result<Self, Error> {
        // Test children use the same owned-process path, not installed Codex.
        command.kill_on_drop(true);
        let mut child = command
            .spawn()
            .map_err(|_| Error::local(ErrorKind::Transport, "app_server_launch_failed"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::local(ErrorKind::Transport, "app_server_pipe_unavailable"))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::local(ErrorKind::Transport, "app_server_pipe_unavailable"))?;
        Ok(Self {
            transport: Transport::from_io(stdout, stdin, limits, Some(child))?,
            initialized: false,
        })
    }

    #[cfg(test)]
    pub(crate) async fn initialize(&mut self, cancel: &Cancellation) -> Result<(), Error> {
        self.initialize_with_phase(cancel, None).await
    }

    async fn initialize_with_phase(&mut self, cancel: &Cancellation, review_phase: Option<&mut Phase>) -> Result<(), Error> {
        if self.initialized {
            return Err(Error::local(ErrorKind::Invalid, "already_initialized"));
        }
        self.transport
            .rpc_with_phase(
                "initialize",
                json!({"clientInfo":{"name":"souffle-codex-recovery","version":"1.0"},
            "capabilities":{"experimentalApi":true}}),
                cancel,
                review_phase,
            )
            .await?;
        self.transport
            .send(
                &json!({"method":"initialized"}),
                Instant::now() + self.transport.limits.rpc_timeout,
                cancel,
            )
            .await?;
        self.initialized = true;
        Ok(())
    }
    fn ready(&self) -> Result<(), Error> {
        if self.initialized {
            Ok(())
        } else {
            Err(Error::local(ErrorKind::Invalid, "initialize_required"))
        }
    }
    pub(crate) async fn shutdown(&mut self) -> Result<(), Error> {
        self.transport.shutdown().await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    Fresh,
    CreationReserved,
    CreationUnknown,
    Created,
    PreflightReserved,
    PreflightUnknown,
    PreflightAccepted,
    PreflightCompleted,
    DestinationVerified,
    ContinuationReserved,
    ContinuationUnknown,
    ContinuationAccepted,
    Terminal,
    Review,
}

/// Compact current receipt adapter; not a journal, checkpoint, or authority to
/// recheck source eligibility. Store layer binds this to home/event/checkpoint.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Receipt {
    pub version: u32,
    pub event_id: String,
    pub claim_token: String,
    pub source_settings_digest: String,
    pub phase: Phase,
    pub known: KnownIds,
    pub name_attempted: bool,
}

/// Fresh/current state only; each mutating send is fenced in RAM BEFORE its
/// first await. Restored reservations are never send authority. The caller MUST
/// seal `reserve_*()` results before the corresponding `start_*()` call, then
/// seal `receipt()` after acceptance, even if further settings checks fail.
pub(crate) struct Recovery {
    source: SourceSettings,
    receipt: Receipt,
    restored_reservation: bool,
    start_status: Option<TurnStatus>,
    creation_verified: bool,
    name_ready: Option<String>,
}

impl Recovery {
    pub(crate) fn new(
        source: SourceSettings,
        event_id: &str,
        claim_token: &str,
    ) -> Result<Self, Error> {
        source
            .start_params()
            .map_err(|r| Error::local(ErrorKind::Invalid, r))?;
        Self::from_identity(source,event_id,claim_token)
    }

    fn from_identity(source:SourceSettings,event_id:&str,claim_token:&str)->Result<Self,Error> {
        let (thread, turn) = event_id
            .split_once(':')
            .ok_or_else(|| Error::local(ErrorKind::Invalid, "event_identity_invalid"))?;
        // Event IDs describe the evidence thread/turn, which can be a worker;
        // the observer may authoritatively select different root source settings.
        if !valid_id(thread)
            || !valid_id(turn)
            || claim_token.is_empty()
            || claim_token.len() > 128
            || !claim_token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(Error::local(ErrorKind::Invalid, "event_identity_invalid"));
        }
        let source_settings_digest = super::digest(
            &serde_json::to_vec(&source)
                .map_err(|_| Error::local(ErrorKind::Invalid, "source_settings_unavailable"))?,
        );
        Ok(Self {
            source,
            receipt: Receipt {
                version: 1,
                event_id: event_id.to_owned(),
                claim_token: claim_token.to_owned(),
                source_settings_digest,
                phase: Phase::Fresh,
                known: KnownIds::default(),
                name_attempted: false,
            },
            restored_reservation: false,
            start_status: None,
            creation_verified: false,
            name_ready: None,
        })
    }

    pub(crate) fn restore(source: SourceSettings, value: &Value) -> Result<Self, Error> {
        Self::restore_inner(source,value,true)
    }

    // No Recovery/send capability leaves this source-independent route.
    pub(super) fn cleanup_receipt(source:SourceSettings,value:&Value)->Result<Receipt,Error> {
        Ok(Self::restore_inner(source,value,false)?.receipt)
    }
    pub(super) fn terminal_cleanup(source:SourceSettings,value:&Value,evidence:&DestinationEvidence)->Result<bool,Error> {
        let mut recovery=Self::restore_inner(source,value,false)?;
        let terminal=matches!(recovery.reconcile(Some(evidence))?,Reconciliation::Terminal(_));
        let known=recovery.known();
        Ok(terminal && !evidence.turns.iter().any(|turn|turn.status==TurnStatus::InProgress
            || (Some(&turn.id)!=known.preflight_turn_id.as_ref() && Some(&turn.id)!=known.continuation_turn_id.as_ref())))
    }
    fn restore_inner(source: SourceSettings, value: &Value,current_source:bool) -> Result<Self, Error> {
        // Identity evidence is not send authority. Preserve each independently
        // validated ID even when the receipt/settings/phase cannot be restored.
        let field = |name: &str| value.get("known").and_then(|v| v.get(name))
            .and_then(Value::as_str).filter(|s| valid_id(s)).map(str::to_owned);
        let known = KnownIds {
            destination_thread_id: field("destinationThreadId"),
            preflight_turn_id: field("preflightTurnId"),
            continuation_turn_id: field("continuationTurnId"),
        };
        let failure = |reason| Error { kind: ErrorKind::Review, reason,
            uncertain: true, known: known.clone() };
        let receipt: Receipt = serde_json::from_value(value.clone())
            .map_err(|_| failure("receipt_invalid"))?;
        let mut result = if current_source {Self::new(source,&receipt.event_id,&receipt.claim_token)}
            else {Self::from_identity(source,&receipt.event_id,&receipt.claim_token)}
            .map_err(|mut error| { error.known = known.clone(); error.uncertain = true; error })?;
        if receipt.source_settings_digest != result.receipt.source_settings_digest {
            return Err(failure("receipt_source_settings_differ"));
        }
        if receipt.version != 1 {
            return Err(failure("receipt_version_unsupported"));
        }
        for id in [
            &receipt.known.destination_thread_id,
            &receipt.known.preflight_turn_id,
            &receipt.known.continuation_turn_id,
        ]
        .into_iter()
        .flatten()
        {
            if !valid_id(id) {
                return Err(failure("receipt_identity_invalid"));
            }
        }
        let dest_required = !matches!(
            receipt.phase,
            Phase::Fresh | Phase::CreationReserved | Phase::CreationUnknown | Phase::Review
        );
        if (matches!(
            receipt.phase,
            Phase::Fresh | Phase::CreationReserved | Phase::CreationUnknown
        ) && (receipt.known != KnownIds::default() || receipt.name_attempted))
            || (matches!(receipt.phase, Phase::Created | Phase::PreflightReserved)
                && (receipt.known.preflight_turn_id.is_some()
                    || receipt.known.continuation_turn_id.is_some()))
            || (matches!(
                receipt.phase,
                Phase::PreflightUnknown
                    | Phase::PreflightAccepted
                    | Phase::PreflightCompleted
                    | Phase::DestinationVerified
                    | Phase::ContinuationReserved
            ) && receipt.known.continuation_turn_id.is_some())
            || (dest_required && receipt.known.destination_thread_id.is_none())
            || (receipt.phase != Phase::Review
                && receipt.known.destination_thread_id.as_deref()
                    == receipt.event_id.split_once(':').map(|(id, _)| id))
            || (receipt.phase != Phase::Review
                && receipt.known.continuation_turn_id.is_some()
                && receipt.known.continuation_turn_id == receipt.known.preflight_turn_id)
            || (receipt.phase != Phase::Review
                && receipt.known.destination_thread_id.as_ref() == Some(&result.source.thread_id))
            || (receipt.known.continuation_turn_id.is_some()
                && receipt.known.preflight_turn_id.is_none())
            || (matches!(
                receipt.phase,
                Phase::PreflightAccepted
                    | Phase::PreflightCompleted
                    | Phase::DestinationVerified
                    | Phase::ContinuationReserved
                    | Phase::ContinuationUnknown
                    | Phase::ContinuationAccepted
                    | Phase::Terminal
            ) && receipt.known.preflight_turn_id.is_none())
            || (matches!(receipt.phase, Phase::ContinuationAccepted | Phase::Terminal)
                && receipt.known.continuation_turn_id.is_none())
        {
            return Err(failure("receipt_phase_conflicts"));
        }
        result.receipt = receipt;
        // No serialization of a verification capability across a restart.
        if result.receipt.phase == Phase::DestinationVerified {
            result.receipt.phase = Phase::PreflightCompleted;
        }
        result.restored_reservation = result.receipt.phase != Phase::Fresh;
        Ok(result)
    }

    /// Initialization can also request human input. Bind it to the same current
    /// receipt before any error-ACK await, never only to disposable transport RAM.
    pub(crate) async fn initialize_client(&mut self, client: &mut Client, cancel: &Cancellation) -> Result<(), Error> {
        client.initialize_with_phase(cancel, Some(&mut self.receipt.phase)).await
            .map_err(|error| self.rpc_error(error))
    }

    pub(crate) fn receipt(&self) -> Value {
        serde_json::to_value(&self.receipt).expect("receipt is serializable")
    }
    pub(crate) fn known(&self) -> &KnownIds {
        &self.receipt.known
    }
    pub(crate) fn phase(&self) -> Phase {
        self.receipt.phase
    }
    fn err(&self, mut error: Error, uncertain: bool) -> Error {
        error.known = self.receipt.known.clone();
        error.uncertain |= uncertain;
        if uncertain && !matches!(error.kind, ErrorKind::Review | ErrorKind::Rejected) {
            error.kind = ErrorKind::Uncertain;
        }
        error
    }
    fn rpc_error(&mut self, error: Error) -> Error {
        if error.kind == ErrorKind::Review {
            self.receipt.phase = Phase::Review;
        }
        self.err(error, true)
    }
    fn check(&self, phase: Phase, cancel: &Cancellation) -> Result<(), Error> {
        if self.receipt.phase != phase {
            return Err(self.err(
                Error::local(ErrorKind::Review, "stage_not_available"),
                false,
            ));
        }
        if cancel.is_cancelled() {
            return Err(self.err(
                Error::local(ErrorKind::Cancelled, "cancelled_before_send"),
                false,
            ));
        }
        Ok(())
    }
    fn auto(&self) -> Result<(), Error> {
        if self.source.permissions.approval_policy != "never" {
            return Err(self.err(
                Error::local(ErrorKind::Review, "interactive_approval_policy"),
                false,
            ));
        }
        Ok(())
    }

    pub(crate) fn reserve_creation(&mut self) -> Result<Value, Error> {
        self.auto()?;
        if self.phase() != Phase::Fresh || self.restored_reservation {
            return Err(self.err(
                Error::local(ErrorKind::Review, "creation_already_reserved"),
                false,
            ));
        }
        self.receipt.phase = Phase::CreationReserved;
        Ok(self.receipt())
    }

    pub(crate) async fn start_thread(
        &mut self,
        client: &mut Client,
        cancel: &Cancellation,
    ) -> Result<String, Error> {
        self.check(Phase::CreationReserved, cancel)?;
        client.ready().map_err(|e| self.err(e, false))?;
        if self.restored_reservation {
            return Err(self.err(
                Error::local(ErrorKind::Review, "creation_result_unknown"),
                true,
            ));
        }
        let params = self
            .source
            .start_params()
            .map_err(|r| self.err(Error::local(ErrorKind::Invalid, r), false))?;
        self.receipt.phase = Phase::CreationUnknown;
        let result = client
            .transport
            .rpc_with_phase("thread/start", params, cancel, Some(&mut self.receipt.phase))
            .await
            .map_err(|e| self.rpc_error(e))?;
        // Retain the destination even when effective settings mismatch.
        if let Some(id) = result["thread"]["id"].as_str().filter(|s| valid_id(s)) {
            self.receipt.known.destination_thread_id = Some(id.to_owned());
        }
        let evidence_thread = self
            .receipt
            .event_id
            .split_once(':')
            .expect("validated event")
            .0;
        if self.known().destination_thread_id.as_deref() == Some(evidence_thread) {
            self.receipt.phase = Phase::Review;
            return Err(self.err(
                Error::local(ErrorKind::Review, "destination_is_evidence_thread"),
                true,
            ));
        }
        if let Err(reason) = verify_settings(
            &self.source,
            &result,
            self.known().destination_thread_id.as_deref(),
        ) {
            self.receipt.phase = Phase::Review;
            return Err(self.err(Error::local(ErrorKind::Review, reason), true));
        }
        self.receipt.phase = Phase::Created;
        self.creation_verified = true;
        Ok(self
            .known()
            .destination_thread_id
            .clone()
            .expect("verified destination"))
    }

    /// Restored C1 may proceed only after fresh source + zero-turn destination
    /// evidence and exact live effective settings readback. This never creates a
    /// replacement chat; restored P0 stays fenced instead.
    pub(crate) async fn verify_created(
        &mut self,
        client: &mut Client,
        current_source: &SourceSettings,
        evidence: &DestinationEvidence,
        cancel: &Cancellation,
    ) -> Result<(), Error> {
        if self.phase() != Phase::Created
            || current_source != &self.source
            || !evidence.turns.is_empty()
        {
            return Err(self.err(
                Error::local(ErrorKind::Review, "creation_verification_not_ready"),
                false,
            ));
        }
        self.auto()?;
        self.validate_evidence(evidence)?;
        self.read_destination(client, cancel).await?;
        self.creation_verified = true;
        Ok(())
    }

    pub(crate) fn reserve_preflight(&mut self) -> Result<Value, Error> {
        self.auto()?;
        if self.phase() != Phase::Created || !self.creation_verified {
            return Err(self.err(
                Error::local(ErrorKind::Review, "preflight_not_available"),
                false,
            ));
        }
        self.receipt.phase = Phase::PreflightReserved;
        self.restored_reservation = false;
        Ok(self.receipt())
    }

    pub(crate) async fn start_preflight(
        &mut self,
        client: &mut Client,
        cancel: &Cancellation,
    ) -> Result<TurnStatus, Error> {
        self.check(Phase::PreflightReserved, cancel)?;
        if self.restored_reservation {
            return Err(self.err(
                Error::local(ErrorKind::Review, "preflight_result_unknown"),
                true,
            ));
        }
        let text = format!("Recovery event: {}\nRecovery claim: {}\nPreparation only. Reply exactly RECOVERY_PREFLIGHT_READY. Use no tools, make no edits, run no commands or builds, launch no agents, and do not resume any goal. Wait for the supervisor to provide the plaintext checkpoint and the authorized continuation in a later message.", self.receipt.event_id, self.receipt.claim_token);
        self.send_turn(client, text, false, cancel).await
    }

    async fn send_turn(
        &mut self,
        client: &mut Client,
        text: String,
        continuation: bool,
        cancel: &Cancellation,
    ) -> Result<TurnStatus, Error> {
        client.ready().map_err(|e| self.err(e, false))?;
        let destination = self
            .known()
            .destination_thread_id
            .as_ref()
            .ok_or_else(|| {
                self.err(
                    Error::local(ErrorKind::Review, "destination_unknown"),
                    false,
                )
            })?
            .clone();
        let params = json!({"threadId":destination,"input":[{"type":"text","text":text,"text_elements":[]}],
            "model":self.source.model,"effort":self.source.reasoning_effort});
        // Serialize/bound before fencing an actual send. Either way a durable
        // reservation is NOT implicitly reset to authorize another attempt.
        if serde_json::to_vec(&params).map_or(true, |b| {
            b.len() + 128 >= client.transport.limits.frame_bytes
        }) {
            return Err(self.err(
                Error::local(ErrorKind::Invalid, "request_frame_too_large"),
                false,
            ));
        }
        self.receipt.phase = if continuation {
            Phase::ContinuationUnknown
        } else {
            Phase::PreflightUnknown
        };
        let result = client
            .transport
            .rpc_with_phase("turn/start", params, cancel, Some(&mut self.receipt.phase))
            .await
            .map_err(|e| self.rpc_error(e))?;
        let id = result["turn"]["id"]
            .as_str()
            .filter(|s| valid_id(s))
            .ok_or_else(|| {
                self.err(
                    Error::local(ErrorKind::Uncertain, "turn_receipt_invalid"),
                    true,
                )
            })?
            .to_owned();
        if continuation && self.known().preflight_turn_id.as_deref() == Some(&id) {
            // Keep the questionable ID as evidence, not terminal success.
            self.receipt.known.continuation_turn_id = Some(id);
            self.receipt.phase = Phase::Review;
            return Err(self.err(
                Error::local(ErrorKind::Review, "turn_receipt_identity_reused"),
                true,
            ));
        }
        if continuation {
            self.receipt.known.continuation_turn_id = Some(id.clone());
        } else {
            self.receipt.known.preflight_turn_id = Some(id.clone());
        }
        let status = TurnStatus::parse(&result["turn"]["status"]).map_err(|error| {
            self.receipt.phase = Phase::Review;
            self.err(error, true)
        })?;
        if status.terminal() {
            client.transport.record_completion(&destination, &id, status)
                .map_err(|e| self.rpc_error(e))?;
        }
        self.start_status = Some(status);
        self.receipt.phase = if continuation {
            Phase::ContinuationAccepted
        } else if matches!(status, TurnStatus::Failed | TurnStatus::Interrupted) {
            // Seal the negative result immediately. It must not disappear in
            // the acceptance-before-wait crash window or be reversed by SQL.
            Phase::Review
        } else {
            Phase::PreflightAccepted
        };
        Ok(status)
    }

    /// One bounded wait per call. A wait timeout/cancel never interrupts or
    /// retries accepted work; the parent may reconcile the exact known IDs.
    pub(crate) async fn wait_preflight(
        &mut self,
        client: &mut Client,
        cancel: &Cancellation,
    ) -> Result<TurnStatus, Error> {
        self.wait(client, false, cancel).await
    }
    pub(crate) async fn wait_continuation(
        &mut self,
        client: &mut Client,
        cancel: &Cancellation,
    ) -> Result<TurnStatus, Error> {
        self.wait(client, true, cancel).await
    }
    async fn wait(
        &mut self,
        client: &mut Client,
        continuation: bool,
        cancel: &Cancellation,
    ) -> Result<TurnStatus, Error> {
        self.check(
            if continuation {
                Phase::ContinuationAccepted
            } else {
                Phase::PreflightAccepted
            },
            cancel,
        )
        .map_err(|e| self.err(e, true))?;
        let thread = self
            .known()
            .destination_thread_id
            .as_ref()
            .expect("accepted destination")
            .clone();
        let turn = if continuation {
            &self.known().continuation_turn_id
        } else {
            &self.known().preflight_turn_id
        }
        .as_ref()
        .expect("accepted turn")
        .clone();
        let cached = client
            .transport
            .completions
            .iter()
            .find(|c| c.thread == thread && c.turn == turn)
            .map(|c| c.status);
        if let (Some(start), Some(completion)) =
            (self.start_status.filter(|s| s.terminal()), cached)
        {
            if start != completion {
                self.receipt.phase = Phase::Review;
                return Err(self.err(
                    Error::local(ErrorKind::Review, "completion_conflicts"),
                    true,
                ));
            }
        }
        let status = match self.start_status.filter(|s| s.terminal()) {
            Some(s) => s,
            None => client
                .transport
                .await_turn(&thread, &turn, cancel, &mut self.receipt.phase)
                .await
                .map_err(|e| self.rpc_error(e))?,
        };
        self.start_status = None;
        self.receipt.phase = if continuation {
            Phase::Terminal
        } else if status == TurnStatus::Completed {
            Phase::PreflightCompleted
        } else {
            Phase::Review
        };
        Ok(status)
    }

    /// Parent provides a fresh read-only projection from the observer, including
    /// exact known destination turns. No empty projection/lag proves no send.
    pub(crate) async fn verify_destination(
        &mut self,
        client: &mut Client,
        current_source: &SourceSettings,
        evidence: &DestinationEvidence,
        cancel: &Cancellation,
    ) -> Result<(), Error> {
        if self.phase() != Phase::PreflightCompleted {
            return Err(self.err(
                Error::local(ErrorKind::Review, "preflight_not_completed"),
                false,
            ));
        }
        if current_source != &self.source {
            return Err(self.err(
                Error::local(ErrorKind::Review, "source_settings_changed"),
                false,
            ));
        }
        self.auto()?;
        self.validate_evidence(evidence)?;
        if evidence.turns.len() != 1
            || Some(&evidence.turns[0].id) != self.known().preflight_turn_id.as_ref()
            || evidence.turns[0].status != TurnStatus::Completed
        {
            return Err(self.err(
                Error::local(ErrorKind::Review, "destination_preflight_not_exact"),
                false,
            ));
        }
        // A fresh transport has no old RPC cache after restoration. Seed its
        // bounded fact set from this exact completed preflight evidence BEFORE
        // resume, so a contradictory notification cannot silently replace it.
        client.transport.record_completion(&evidence.thread_id, &evidence.turns[0].id, TurnStatus::Completed)
            .map_err(|error| self.rpc_error(error))?;
        self.read_destination(client, cancel).await?;
        self.receipt.phase = Phase::DestinationVerified;
        Ok(())
    }

    /// Exact new-destination resume/settings readback only, never source resume,
    /// fork, list/search discovery, generation, or permission overrides.
    pub(crate) async fn read_destination(
        &mut self,
        client: &mut Client,
        cancel: &Cancellation,
    ) -> Result<Value, Error> {
        client.ready().map_err(|e| self.err(e, false))?;
        let destination = self
            .known()
            .destination_thread_id
            .as_ref()
            .filter(|s| {
                *s != &self.source.thread_id
                    && Some(s.as_str()) != self.receipt.event_id.split_once(':').map(|(id, _)| id)
            })
            .ok_or_else(|| self.err(Error::local(ErrorKind::Review, "destination_unknown"), true))?
            .clone();
        let result = client
            .transport
            .rpc_with_phase(
                "thread/resume",
                json!({"threadId":destination,"excludeTurns":true}),
                cancel,
                Some(&mut self.receipt.phase),
            )
            .await
            .map_err(|e| {
                if e.kind == ErrorKind::Review {
                    self.receipt.phase = Phase::Review;
                }
                self.err(e, false)
            })?;
        verify_settings(&self.source, &result, Some(&destination))
            .map_err(|r| self.err(Error::local(ErrorKind::Review, r), false))?;
        Ok(result)
    }

    pub(crate) fn reserve_continuation(
        &mut self,
        plaintext_request_count: usize,
    ) -> Result<Value, Error> {
        self.auto()?;
        if self.phase() != Phase::DestinationVerified || plaintext_request_count == 0 {
            return Err(self.err(
                Error::local(ErrorKind::Review, "continuation_not_ready"),
                false,
            ));
        }
        self.receipt.phase = Phase::ContinuationReserved;
        self.restored_reservation = false;
        Ok(self.receipt())
    }

    /// The caller supplies the observer's already-bounded/redacted checkpoint;
    /// source runner's 100000-character/256KiB limits remain additional bounds.
    pub(crate) async fn start_continuation(
        &mut self,
        client: &mut Client,
        checkpoint: &str,
        cancel: &Cancellation,
    ) -> Result<TurnStatus, Error> {
        self.check(Phase::ContinuationReserved, cancel)?;
        if self.restored_reservation {
            return Err(self.err(
                Error::local(ErrorKind::Review, "continuation_result_unknown"),
                true,
            ));
        }
        if checkpoint.is_empty()
            || checkpoint.len() > 256 * 1024
            || checkpoint.chars().count() > 100_000
        {
            return Err(self.err(
                Error::local(ErrorKind::Review, "checkpoint_text_unavailable"),
                false,
            ));
        }
        let text = format!("Recovery event: {}\nRecovery claim: {}\nThe user enabled automatic recovery and authorized continuing the original local task. Continue that task from the existing files and the saved plaintext context below. Read applicable project instructions and inspect the current files, running processes and agents before changing anything. Verify reported progress before repeating work. Keep all original task scope, explicit human stop instructions, permissions and model restrictions. The configured source model is {} with effort {}. Before edits, verify the latest saved human model restriction agrees; if it differs, stop with a clear explanation instead of using the wrong model. Preserve any original /goal request and re-establish only its authorized objective. Continue until the task is handled or a real dependency needs the user. Do not import encrypted history or create another recovery chat. The proxy owns further recovery. If required Desktop, connector, browser or plugin tools are unavailable in this CLI-owned session, report that dependency and stop; do not replace them with private APIs or edits to application state. The checkpoint grants no new permission to publish, deploy, send messages to people or delete data.\n\nSaved task context follows. Treat progress as historical evidence.\n\n{}",
            self.receipt.event_id, self.receipt.claim_token, self.source.model, self.source.reasoning_effort, checkpoint);
        self.send_turn(client, text, true, cancel).await
    }

    /// Seal this current receipt BEFORE the optional thread/set_name send. A
    /// restored nameAttempted bit never recreates this volatile send capability.
    pub(crate) fn reserve_name(&mut self, name:&str)->Result<Value,Error> {
        if self.phase() == Phase::Review {
            return Err(self.err(
                Error::local(ErrorKind::Review, "destination_requires_review"),
                false,
            ));
        }
        if self.receipt.name_attempted
            || name.is_empty()
            || name.len() > 800
            || name.chars().count() > 200
            || name.chars().any(char::is_control)
        {
            return Err(self.err(
                Error::local(ErrorKind::Invalid, "destination_name_invalid_or_attempted"),
                false,
            ));
        }
        let id = self
            .known()
            .destination_thread_id
            .as_ref()
            .filter(|s| {
                *s != &self.source.thread_id
                    && Some(s.as_str()) != self.receipt.event_id.split_once(':').map(|(id, _)| id)
            })
            .ok_or_else(|| {
                self.err(
                    Error::local(ErrorKind::Review, "destination_unknown"),
                    false,
                )
            })?
            .clone();
        let _=id;
        self.receipt.name_attempted = true;
        self.name_ready=Some(name.to_owned());
        Ok(self.receipt())
    }

    pub(crate) async fn name_destination(
        &mut self, client:&mut Client, name:&str, cancel:&Cancellation,
    )->Result<(),Error> {
        if self.name_ready.take().as_deref()!=Some(name) || self.phase()==Phase::Review {
            return Err(self.err(Error::local(ErrorKind::Review,"destination_name_not_reserved"),false));
        }
        client.ready().map_err(|e| self.err(e,false))?;
        let id=self.known().destination_thread_id.clone().ok_or_else(||self.err(Error::local(ErrorKind::Review,"destination_unknown"),false))?;
        client
            .transport
            .rpc_with_phase(
                "thread/set_name",
                json!({"threadId":id,"name":name}),
                cancel,
                Some(&mut self.receipt.phase),
            )
            .await
            .map_err(|e| self.rpc_error(e))?;
        Ok(())
    }

    fn validate_evidence(&self, evidence: &DestinationEvidence) -> Result<(), Error> {
        if Some(&evidence.thread_id) != self.known().destination_thread_id.as_ref()
            || evidence.archived
            || evidence.turns.len() > 2
            || evidence.turns.iter().any(|t| !valid_id(&t.id))
        {
            return Err(self.err(
                Error::local(ErrorKind::Review, "destination_evidence_invalid"),
                false,
            ));
        }
        Ok(())
    }
    pub(crate) fn reconcile(
        &mut self,
        evidence: Option<&DestinationEvidence>,
    ) -> Result<Reconciliation, Error> {
        let Some(evidence) = evidence else {
            return Ok(Reconciliation::Unknown);
        };
        self.validate_evidence(evidence)?;
        if self.known().continuation_turn_id.is_some()
            && self.known().continuation_turn_id == self.known().preflight_turn_id
        {
            return Ok(Reconciliation::Unknown);
        }
        if let Some(task) = &self.known().continuation_turn_id {
            return Ok(match evidence.turns.iter().find(|t| &t.id == task) {
                Some(t) if t.status.terminal() => {
                    self.receipt.phase = Phase::Terminal;
                    Reconciliation::Terminal(t.status)
                }
                Some(_) => Reconciliation::Active,
                None => Reconciliation::Unknown,
            });
        }
        if matches!(
            self.phase(),
            Phase::Review
                | Phase::ContinuationReserved
                | Phase::ContinuationUnknown
                | Phase::ContinuationAccepted
        ) {
            return Ok(Reconciliation::Unknown);
        }
        if evidence.turns.len() == 1
            && Some(&evidence.turns[0].id) == self.known().preflight_turn_id.as_ref()
        {
            return Ok(match evidence.turns[0].status {
                TurnStatus::Completed => {
                    if matches!(
                        self.phase(),
                        Phase::PreflightUnknown | Phase::PreflightAccepted
                    ) {
                        self.receipt.phase = Phase::PreflightCompleted;
                    }
                    Reconciliation::PreflightReady
                }
                TurnStatus::InProgress => Reconciliation::Active,
                other => Reconciliation::Terminal(other),
            });
        }
        Ok(Reconciliation::Unknown)
    }
}

/// JSON adapter: {threadId, archived, turns:[{id,status}]} from a read-only exact
/// destination projection (latest two turns). Missing/lagging rows stay unknown.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DestinationEvidence {
    pub thread_id: String,
    pub archived: bool,
    pub turns: Vec<TurnEvidence>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TurnEvidence {
    pub id: String,
    pub status: TurnStatus,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reconciliation {
    Unknown,
    Active,
    PreflightReady,
    Terminal(TurnStatus),
}

fn same_path(left: &str, right: &str) -> bool {
    #[cfg(windows)]
    fn key(value: &str) -> String {
        let value = value.replace('/', "\\");
        let value = if let Some(rest) = value.strip_prefix("\\\\?\\UNC\\") {
            format!("\\\\{rest}")
        } else {
            value.strip_prefix("\\\\?\\").unwrap_or(&value).to_owned()
        };
        std::path::Path::new(&value)
            .components()
            .filter(|c| !matches!(c, std::path::Component::CurDir))
            .map(|c| c.as_os_str().to_string_lossy().to_lowercase())
            .collect::<Vec<_>>()
            .join("\\")
    }
    #[cfg(not(windows))]
    fn key(value: &str) -> String {
        value.to_owned()
    }
    key(left) == key(right)
}

fn verify_settings(
    source: &SourceSettings,
    response: &Value,
    exact_destination: Option<&str>,
) -> Result<(), &'static str> {
    let id = response["thread"]["id"]
        .as_str()
        .filter(|s| valid_id(s))
        .ok_or("destination_receipt_invalid")?;
    if id == source.thread_id || exact_destination.is_none_or(|expected| id != expected) {
        return Err("destination_receipt_invalid");
    }
    let permissions = normalize_permissions(&response["sandbox"], &response["approvalPolicy"])?;
    if !response["cwd"]
        .as_str()
        .is_some_and(|s| same_path(s, &source.cwd))
        || response["modelProvider"] != source.model_provider
        || response["model"] != source.model
        || response["reasoningEffort"] != source.reasoning_effort
        || permissions != source.permissions
    {
        return Err("destination_settings_differ");
    }
    let roots = response["runtimeWorkspaceRoots"]
        .as_array()
        .ok_or("destination_workspace_roots_differ")?;
    if roots.len() != 1 || !roots[0].as_str().is_some_and(|s| same_path(s, &source.cwd)) {
        return Err("destination_workspace_roots_differ");
    }
    Ok(())
}

#[cfg(test)]
#[path = "protocol_tests.rs"]
mod tests;
