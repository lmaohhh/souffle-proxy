//! Enabled Responses Create controller. All other operations keep native dispatch.
use super::{
    controller::{self, Allowance, LimitKind},
    history,
    identity::{AliasState, Context, OriginalInput},
    preflight, RawMap,
};
use crate::{
    responses::{self, upstream_loop},
    upstream::{self, UpstreamError},
    ActiveRequestGuard, AppState, FirstTokenTiming, PresetRuntime, UpstreamPayload,
};
use axum::{
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::Response,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, LazyLock, Mutex,
};
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

static ALIASES: LazyLock<Mutex<AliasState>> =
    LazyLock::new(|| Mutex::new(AliasState::new(0).expect("fixed zero alias interval")));
static HISTORY: LazyLock<Mutex<history::History>> =
    LazyLock::new(|| Mutex::new(history::History::new()));
static CPU: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(4)));

// Synthetic integration tests skip wall-clock waits only; physical send/alias
// decisions, sockets, raw framing and upstream counts still use production code.
#[cfg(test)]
tokio::task_local! { static FAST_RETRIES: (); }
#[cfg(test)]
pub(crate) async fn fast_test_retries<F: std::future::Future>(future: F) -> F::Output {
    FAST_RETRIES.scope((), future).await
}
async fn wait_retry(delay: std::time::Duration) {
    #[cfg(test)]
    if FAST_RETRIES.try_with(|_| ()).is_ok() {
        tokio::task::yield_now().await;
        return;
    }
    crate::retry_wait::sleep(delay).await;
}

struct CancelOnDrop(Arc<AtomicBool>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn local_error(state: &AppState, status: StatusCode, message: &str) -> Response {
    state.stats.error_count.fetch_add(1, Ordering::Relaxed);
    crate::make_error_response(status, message)
}

pub(crate) fn effective_headers(
    preset: &PresetRuntime,
    options: &responses::RequestOptions,
    auth: HeaderValue,
    stream: bool,
) -> HeaderMap {
    let mut headers = options.headers.clone();
    headers
        .entry(header::USER_AGENT)
        .or_insert(HeaderValue::from_static("souffle_proxy"));
    for (name, value) in [
        ("content-type", "application/json"),
        ("accept-encoding", "identity"),
        ("x-accel-buffering", "no"),
        ("cache-control", "no-cache, no-store, must-revalidate"),
        ("cdn-cache-control", "no-store"),
        ("cloudflare-cdn-cache-control", "no-store"),
        ("pragma", "no-cache"),
        ("expires", "0"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    headers.insert(
        header::ACCEPT,
        HeaderValue::from_static(if stream {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    headers.insert(header::AUTHORIZATION, auth);
    preset.config.extra_headers.apply(&mut headers);
    headers
}

// The helper keeps the clone's executor/worker placement observable in tests.
fn clone_original(original: &RawMap) -> RawMap {
    #[cfg(test)]
    ORIGINAL_CLONES.with(|count| count.set(count.get() + 1));
    original.clone()
}

#[cfg(test)]
thread_local! { static ORIGINAL_CLONES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

async fn in_worker<T: Send + 'static>(
    cpu: Arc<Semaphore>,
    work: impl FnOnce(&AtomicBool) -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    let permit = cpu
        .acquire_owned()
        .await
        .map_err(|_| "Codex transform workers unavailable")?;
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel = CancelOnDrop(cancelled.clone());
    tokio::task::spawn_blocking(move || {
        let _permit = permit; // Cancellation of the await does not free a running worker.
        if cancelled.load(Ordering::Acquire) {
            return Err("Codex transform canceled".to_string());
        }
        work(&cancelled)
    })
    .await
    .map_err(|_| "Codex transform worker failed")?
}

#[derive(Clone)]
struct Discovery {
    context: Option<Context>,
    scope: String,
}

struct DiscoveryEntry {
    original: Arc<RawMap>,
    headers: HeaderMap,
    target: String,
    discovery: Discovery,
}

// One request-local pure result only: no epochs, preparations, folded bodies,
// cache decisions, serialized bytes or compressed output can live here.
#[derive(Default)]
struct DiscoveryMemo {
    entry: Option<DiscoveryEntry>,
    #[cfg(test)]
    discoveries: usize,
}
impl DiscoveryMemo {
    #[cfg(test)]
    fn discover(
        &mut self,
        original: &Arc<RawMap>,
        headers: &HeaderMap,
        target: &str,
    ) -> Result<Discovery, String> {
        self.discover_with_input(original, headers, target).map(|(discovery, _)| discovery)
    }
    fn discover_with_input<'a>(
        &mut self,
        original: &'a Arc<RawMap>,
        headers: &HeaderMap,
        target: &str,
    ) -> Result<(Discovery, Option<OriginalInput<'a>>), String> {
        if let Some(entry) = &self.entry {
            if Arc::ptr_eq(&entry.original, original)
                && entry.headers == *headers
                && entry.target == target
            {
                return Ok((entry.discovery.clone(), None));
            }
        }
        // Release the previous key/result before allocating a replacement. A
        // computed None context is a hit, unlike an absent memo entry.
        self.entry = None;
        #[cfg(test)]
        { self.discoveries += 1; }
        // Preserve alias-before-history scope admission/error order.
        let (context, input) = AliasState::context_with_input(original, headers, target)?;
        let scope = history::scope(original, headers, target)?;
        let discovery = Discovery { context, scope };
        self.entry = Some(DiscoveryEntry {
            original: original.clone(),
            headers: headers.clone(),
            target: target.to_owned(),
            discovery: discovery.clone(),
        });
        // The original-input view is consumed in this worker only; never memoized.
        Ok((discovery, Some(input)))
    }
}

fn plan_in_worker(
    original: &Arc<RawMap>,
    headers: HeaderMap,
    target: &str,
    mut memo: DiscoveryMemo,
    history: &Mutex<history::History>,
    cancelled: &AtomicBool,
) -> Result<(RawMap, HeaderMap, Option<Context>, DiscoveryMemo), String> {
    // Discovery reads the immutable request. Only the admitted worker may
    // clone the mutable attempt, after its first cancellation check.
    let (Discovery { context, scope }, input) = memo.discover_with_input(original, &headers, target)?;
    let mut body = clone_original(original);
    {
        let mut history = history.lock().map_err(|_| "Codex history state unavailable")?;
        let now = super::now_ms();
        match input {
            Some(input) => history.transform_guarded_with_input(&mut body, &scope, now, cancelled, input)?,
            None => history.transform_guarded(&mut body, &scope, now, cancelled)?,
        };
    }
    if cancelled.load(Ordering::Acquire) {
        return Err("Codex transform canceled".to_string());
    }
    Ok((body, headers, context, memo))
}

async fn plan(
    original: Arc<RawMap>,
    headers: HeaderMap,
    target: String,
    memo: DiscoveryMemo,
) -> Result<(RawMap, HeaderMap, Option<Context>, DiscoveryMemo), String> {
    in_worker(CPU.clone(), move |cancelled| {
        plan_in_worker(&original, headers, &target, memo, &HISTORY, cancelled)
    })
    .await
}

// The isolation controller owns aliases/retries. Preserve the independent,
// explicitly enabled history transform once, without constructing AliasState.
pub(crate) async fn fold_for_isolation(mut body: RawMap, headers: HeaderMap, target: String) -> Result<RawMap, String> {
    in_worker(CPU.clone(), move |cancelled| {
        let scope = history::scope(&body, &headers, &target)?;
        HISTORY.lock().map_err(|_| "Codex history state unavailable")?
            .transform_guarded(&mut body, &scope, super::now_ms(), cancelled)?;
        Ok(body)
    }).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch(
    state: Arc<AppState>,
    preset: Arc<PresetRuntime>,
    payload: UpstreamPayload,
    stream: bool,
    req_id: String,
    start: Instant,
    permit: OwnedSemaphorePermit,
    active_guard: ActiveRequestGuard,
    options: responses::RequestOptions,
) -> Response {
    let original = Arc::new(payload.map);
    let mut discovery = DiscoveryMemo::default();
    let limit = preset.config.retry_limit();
    let mut backoff = crate::retry_wait::Budget::new(limit);
    let mut allowance = Allowance::new(limit.unwrap_or(1));
    let mut rotations = 0usize;
    let mut loop_retries = 0;
    let mut force: Option<Context> = None;
    // Retain real preparations, including ordinary status/transport failures.
    // Discovery's None represents an observed inactive epoch; active observations
    // are bounded by the same live-entry ceiling as AliasState, not configured N.
    let mut observed = std::collections::HashMap::<String, Context>::new();
    let mut readiness_failures = 0usize;
    loop {
        if allowance.remaining() == 0 {
            return local_error(
                &state,
                StatusCode::BAD_GATEWAY,
                "Codex request submission allowance exhausted",
            );
        }
        let dispatch_start = Instant::now();
        let connected = match tokio::time::timeout(
            preset.config.read_timeout,
            preset.client.controlled_target(),
        )
        .await
        {
            Ok(Ok(base)) => base,
            result => {
                readiness_failures = readiness_failures.saturating_add(1);
                let Some(delay) = backoff.schedule(readiness_failures - 1, 1) else {
                    return local_error(
                        &state,
                        StatusCode::BAD_GATEWAY,
                        if result.is_err() {
                            "Codex upstream connection timed out"
                        } else {
                            "Codex upstream connection unavailable"
                        },
                    );
                };
                wait_retry(delay).await;
                continue;
            }
        };
        let target = match upstream::Target::parse(&connected) {
            Ok(target) => target,
            Err(_) => {
                return local_error(
                    &state,
                    StatusCode::BAD_GATEWAY,
                    "Codex connected target is invalid",
                )
            }
        };
        let uri = match options.uri(&target) {
            Ok(uri) => uri,
            Err(_) => {
                return local_error(
                    &state,
                    StatusCode::BAD_REQUEST,
                    "Codex request URI is invalid",
                )
            }
        };
        // No key/epoch/count is allocated after exhausted allowance or local admission failure.
        let (mut body, mut headers, mut context) = loop {
            // Preview a key without allocating it; pure bounded planning may fail
            // or be canceled. Commit only if concurrent requests did not advance it.
            let sequence = preset.key_index.load(Ordering::Relaxed);
            let key = sequence % preset.config.auth_headers.len();
            let headers = effective_headers(
                &preset,
                &options,
                preset.config.auth_headers[key].clone(),
                stream,
            );
            let (body, headers, context, memo) = match plan(
                original.clone(), headers, connected.clone(), std::mem::take(&mut discovery),
            ).await {
                Ok(result) => result,
                Err(_) => {
                    return local_error(
                        &state,
                        StatusCode::BAD_REQUEST,
                        "Codex history/identity preparation failed its bounded safety checks",
                    )
                }
            };
            // Pure discovery survives a CAS loss; mutable preparation does not.
            discovery = memo;
            if preset
                .key_index
                .compare_exchange(
                    sequence,
                    sequence.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                break (body, headers, context);
            }
        };
        if let Some(context) = &mut context {
            let prepared = ALIASES.lock().map_err(|_| ()).and_then(|mut aliases| {
                if let Some(mut previous) = force.take() {
                    // Same-scope stale errors coalesce. A different selected key
                    // must never rotate the old account and send another epoch.
                    let rotate_context = if previous.scope() == context.scope() {
                        &mut previous
                    } else {
                        observed.get_mut(context.scope()).unwrap_or(context)
                    };
                    if aliases
                        .rotate(rotate_context, super::now_ms())
                        .map_err(|_| ())?
                    {
                        rotations += 1;
                    }
                }
                aliases
                    .prepare_with_interval(
                        context,
                        &mut body,
                        &mut headers,
                        super::now_ms(),
                        preset.config.codex.rotate_after,
                    )
                    .map_err(|_| ())?;
                aliases.remember_preparation(context, &mut observed, super::now_ms());
                Ok(())
            });
            if prepared.is_err() {
                return local_error(
                    &state,
                    StatusCode::BAD_REQUEST,
                    "Codex alias preparation failed its bounded safety checks",
                );
            }
        }
        let serialized = match serde_json::to_vec(&body) {
            Ok(bytes) => bytes,
            Err(_) => {
                return local_error(
                    &state,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Codex attempt serialization failed",
                )
            }
        };
        drop(body);
        if serialized.len() > preset.config.max_body_bytes {
            return local_error(
                &state,
                StatusCode::PAYLOAD_TOO_LARGE,
                "Codex transformed request exceeds max_body_bytes",
            );
        }
        let outbound = crate::prep_outbound_body(&preset.config, serialized.into(), &req_id).await;
        headers.insert(
            header::CONTENT_LENGTH,
            HeaderValue::from(outbound.bytes.len() as u64),
        );
        if outbound.is_zstd {
            headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("zstd"));
        } else {
            headers.remove(header::CONTENT_ENCODING);
        }
        let mut request = http::Request::new(outbound.bytes);
        *request.method_mut() = Method::POST;
        *request.uri_mut() = uri;
        *request.headers_mut() = headers;
        let before = allowance.used();
        let sent = tokio::time::timeout(
            preset.config.read_timeout,
            preset
                .client
                .send_controlled(request, &mut allowance, &connected),
        )
        .await;
        match sent {
            Ok(Ok(mut response)) => {
                readiness_failures = 0;
                let content_length = crate::response_content_length_hint(&response.headers);
                let mut kind = None;
                let mut preview = None;
                let mut permanent = false;
                let loop_eligible = upstream_loop::eligible(response.status, &response.headers);
                let mut loop_error = false;
                let mut timed_out = false;
                let mut replay_closed = false;
                let identity = response
                    .headers
                    .get(header::CONTENT_ENCODING)
                    .is_none_or(|v| v.as_bytes() == b"identity");
                // The response media type, not the requested stream flag or
                // status, determines the diagnostic grammar. Error SSE may be
                // HTTP400; a stream request may receive an HTTP200 JSON error.
                let event_stream = responses::is_event_stream(&response.headers);
                if identity && event_stream {
                    let (decision, diagnostic) = preflight::peek_stream(
                        &mut response.body,
                        preset.config.max_body_bytes,
                        preset.config.read_timeout,
                        loop_eligible,
                    )
                    .await;
                    preview = diagnostic;
                    match decision {
                        preflight::Decision::Retry(limit) => kind = Some(limit),
                        // Even a matching error frame needs a clean, error-only EOF.
                        preflight::Decision::LoopOnly => loop_error = true,
                        preflight::Decision::ErrorOnly => {},
                        preflight::Decision::TimedOut => {
                            timed_out = true;
                            replay_closed = true;
                        }
                        // Substantive/unknown/malformed output and exhausted
                        // inspection ownership close ALL replay, not just alias retry.
                        _ => replay_closed = true,
                    }
                } else if identity {
                    let cap = if response.status.is_success() {
                        preset.config.max_body_bytes
                    } else {
                        crate::ERROR_BODY_CAP
                    };
                    let inspected = preflight::peek_buffered(
                        &mut response.body,
                        cap,
                        preset.config.read_timeout,
                    )
                    .await;
                    if inspected.complete {
                        preview = inspected.preview;
                        loop_error = loop_eligible && (inspected.plain_loop
                            || inspected.value.as_ref().is_some_and(upstream_loop::envelope));
                        if let Some(value) = inspected.value {
                            // A channel hostname may itself contain e.g. "session-expired".
                            // Exhaustion must not fall through to reactive rotation either.
                            if !loop_error {
                                kind = controller::limit_kind(&value);
                            }
                            permanent = controller::permanent(&value);
                        }
                    }
                    // Buffered forwarding owns its own error/timeout, with original chunks restored.
                    let _ = inspected.timed_out;
                }
                let rotate = !replay_closed
                    && rotations < 5
                    && matches!(kind, Some(LimitKind::Request | LimitKind::Session))
                    && context.is_some();
                let retryable = !replay_closed
                    && kind.is_none()
                    && !permanent
                    && ((loop_error && loop_retries < upstream_loop::MAX_RETRIES)
                        || crate::is_retryable_native_upstream_status(response.status.as_u16()));
                if let Some(delay) = allowance.schedule_retry(rotate || retryable, &mut backoff) {
                    if rotate {
                        force = context.take(); // Consumed only after the next pure plan.
                    }
                    if loop_error {
                        loop_retries += 1;
                    }
                    let status = response.status;
                    drop(response); // Release/reset the old body before local backoff.
                    let action = if rotate {
                        "rotate session alias"
                    } else if loop_error {
                        "upstream loop"
                    } else {
                        "retryable status"
                    };
                    crate::log(
                        &format!(
                            "Upstream HTTP {}: {}; Codex retry after physical submission {} ({action}); Auto-retry in {:.1}s (local backoff; Retry-After ignored)",
                            status.as_u16(),
                            preview.as_deref().unwrap_or("<unable to read error detail>"),
                            backoff.progress(allowance.used()), delay.as_secs_f64(),
                        ),
                        Some(&req_id),
                    );
                    wait_retry(delay).await;
                    continue;
                }
                return responses::forward(
                    response.status,
                    response.version,
                    response.headers,
                    response.body.with_content_length_hint(content_length),
                    state,
                    preset,
                    options.operation,
                    stream,
                    req_id,
                    dispatch_start.elapsed().as_secs_f64(),
                    Arc::new(FirstTokenTiming::new(start)),
                    start,
                    permit,
                    active_guard,
                    timed_out,
                )
                .await;
            }
            Ok(Err(error)) => {
                if let UpstreamError::TargetChanged { actual_base } = &error.error {
                    // No physical submission occurred; an already committed preparation
                    // remains committed, but never leaks aliases onto a different base.
                    let _ = actual_base;
                    readiness_failures = readiness_failures.saturating_add(1);
                    if readiness_failures < 8 {
                        continue;
                    }
                    return local_error(
                        &state,
                        StatusCode::BAD_GATEWAY,
                        "Codex connected target changed too often before submission",
                    );
                }
                if let Some(conn_id) = error.conn_id {
                    if !crate::is_terminal_upstream_error(&error.error) {
                        if error.error.is_stream_scoped() {
                            preset.client.invalidate_stream_if_same(conn_id).await;
                        } else {
                            preset.client.invalidate_if_same(conn_id).await;
                        }
                    }
                }
                let retryable = !crate::is_terminal_upstream_error(&error.error)
                    && allowance.used() != before;
                let Some(delay) = allowance.schedule_retry(retryable, &mut backoff) else {
                    return local_error(
                        &state,
                        StatusCode::BAD_GATEWAY,
                        "Codex upstream transport failed before a usable response",
                    );
                };
                wait_retry(delay).await;
            }
            Err(_) => {
                // A precommit timeout is potentially charged work, never an extra free send.
                preset.client.invalidate_response_header_timeout().await;
                let Some(delay) = allowance.schedule_retry(allowance.used() != before, &mut backoff) else {
                    return local_error(
                        &state,
                        StatusCode::GATEWAY_TIMEOUT,
                        "Codex upstream submission timed out",
                    );
                };
                wait_retry(delay).await;
            }
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    fn original() -> RawMap {
        serde_json::from_str(
            r#"{"model":"authored","input":[{"role":"user","content":"latest"}],"opaque":{"huge":900719925474099312345,"duplicate":1,"duplicate":2,"surrogate":"\ud800"}}"#,
        )
        .unwrap()
    }

    #[test]
    fn discovery_key_is_exact_bounded_and_errors_are_not_cached() {
        let original = Arc::new(original());
        let mut headers = HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("Bearer authored-A"));
        let target = "https://authored.invalid/v1";
        let mut memo = DiscoveryMemo::default();
        let first = memo.discover(&original, &headers, target).unwrap();
        assert_eq!(Arc::strong_count(&original), 2);
        for _ in 0..20 { memo.discover(&original, &headers, target).unwrap(); }
        assert_eq!(memo.discoveries, 1);
        assert_eq!(Arc::strong_count(&original), 2);

        // History uses a broader authentication projection than identity.
        headers.insert("x-project-synthetic", HeaderValue::from_static("project-a"));
        let history_only = memo.discover(&original, &headers, target).unwrap();
        assert_eq!(first.context.as_ref().unwrap().scope(), history_only.context.as_ref().unwrap().scope());
        assert_ne!(first.scope, history_only.scope);
        headers.insert("authorization", HeaderValue::from_static("Bearer authored-B"));
        let account = memo.discover(&original, &headers, target).unwrap();
        assert_ne!(account.context.as_ref().unwrap().scope(), first.context.as_ref().unwrap().scope());
        let moved = memo.discover(&original, &headers, "https://other-authored.invalid/v1").unwrap();
        assert_ne!(moved.scope, account.scope);
        assert_ne!(moved.context.as_ref().unwrap().scope(), account.context.as_ref().unwrap().scope());
        assert_eq!(memo.discoveries, 4);

        // Even irrelevant headers and ordered duplicate values are exact keys.
        headers.append("x-trace", HeaderValue::from_static("a"));
        headers.append("x-trace", HeaderValue::from_static("b"));
        memo.discover(&original, &headers, target).unwrap();
        headers.remove("x-trace");
        headers.append("x-trace", HeaderValue::from_static("b"));
        headers.append("x-trace", HeaderValue::from_static("a"));
        memo.discover(&original, &headers, target).unwrap();
        assert_eq!(memo.discoveries, 6);
        let other = Arc::new((*original).clone());
        memo.discover(&other, &headers, target).unwrap();
        assert_eq!(memo.discoveries, 7, "same bytes in a new immutable original are not the same key");
        assert_eq!(Arc::strong_count(&original), 1, "replaced key must be released");
        assert_eq!(Arc::strong_count(&other), 2);
        memo.discover(&original, &headers, target).unwrap();
        assert_eq!(Arc::strong_count(&other), 1);
        assert_eq!(memo.discoveries, 8, "single-entry memo must not retain an older key");

        headers.append("authorization", HeaderValue::from_static("Bearer authored-C"));
        for _ in 0..2 {
            let err = memo.discover(&original, &headers, &"x".repeat(4097)).err().unwrap();
            assert_eq!(err, "ambiguous effective authentication header", "alias discovery must still fail before history scope");
            assert!(memo.entry.is_none());
        }
        assert_eq!(Arc::strong_count(&original), 1);
        assert_eq!(memo.discoveries, 10, "discovery errors must not be retained");
    }

    #[test]
    fn memo_templates_never_capture_committed_epochs_or_skip_live_history() {
        let original: RawMap = serde_json::from_str(r#"{"model":"runtime-live","session_id":"authored-session","input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{ "role":"developer", "content":"old", "annotations":{"n":900719925474099312345,"x":1,"x":2,"s":"\ud800"}},{"role":"user","content":"latest"}]}"#).unwrap();
        let original = Arc::new(original);
        let before = serde_json::to_vec(&*original).unwrap();
        let headers = HeaderMap::new();
        let target = "https://live-authored.invalid";
        let mut memo = DiscoveryMemo::default();
        let mut aliases = AliasState::new(0).unwrap();
        let mut history = history::History::new();
        let first = memo.discover(&original, &headers, target).unwrap();
        let mut context = first.context.unwrap();
        aliases.prepare_with_interval(&mut context, &mut (*original).clone(), &mut headers.clone(), 1, 1).unwrap();
        assert!(context.active().is_none());
        let mut epochs = Vec::new();
        for now in [2, 3, 4] {
            let Discovery { context, scope } = memo.discover(&original, &headers, target).unwrap();
            let mut context = context.unwrap();
            assert!(context.active().is_none(), "memo must return never-prepared templates");
            assert!(!context.proactively_rotated());
            let mut body = (*original).clone();
            assert!(history.transform(&mut body, &scope, now).unwrap());
            let mut wire_headers = headers.clone();
            aliases.prepare_with_interval(&mut context, &mut body, &mut wire_headers, now, 1).unwrap();
            assert!(context.proactively_rotated(), "every real preparation must see live counts");
            let epoch = context.active().unwrap().to_owned();
            assert!(!epochs.contains(&epoch));
            assert_eq!(body["session_id"].get(), format!("\"{epoch}\""));
            for (name, raw) in original.iter().filter(|(name, _)| !matches!(name.as_str(), "input" | "session_id")) {
                assert_eq!(body[name].get(), raw.get());
            }
            assert!(body["input"].get().contains(r#""n":900719925474099312345,"x":1,"x":2,"s":"\ud800""#));
            epochs.push(epoch);
        }
        // Reactive rotation sees the current shared state; stale template is
        // not used as a committed failure snapshot.
        let mut current = memo.discover(&original, &headers, target).unwrap().context.unwrap();
        aliases.prepare_with_interval(&mut current, &mut (*original).clone(), &mut headers.clone(), 5, 0).unwrap();
        assert_eq!(current.active(), Some(epochs.last().unwrap().as_str()));
        aliases.rotate(&mut current, 6).unwrap();
        let active = current.active().unwrap().to_owned();
        let mut fresh = memo.discover(&original, &headers, target).unwrap().context.unwrap();
        assert!(fresh.active().is_none());
        aliases.prepare_with_interval(&mut fresh, &mut (*original).clone(), &mut headers.clone(), 7, 0).unwrap();
        assert_eq!(fresh.active(), Some(active.as_str()));

        // TTL expiry and a replaced cache are observed despite a pure memo hit.
        let expired = 24 * 60 * 60 * 1000 + 10;
        let Discovery { context, scope } = memo.discover(&original, &headers, target).unwrap();
        let mut context = context.unwrap();
        aliases.prepare_with_interval(&mut context, &mut (*original).clone(), &mut headers.clone(), expired, 0).unwrap();
        assert!(context.active().is_none());
        let mut warm = (*original).clone();
        history.transform(&mut warm, &scope, expired).unwrap();
        let mut cold = (*original).clone();
        history::History::new().transform(&mut cold, &scope, expired).unwrap();
        assert_eq!(serde_json::to_vec(&warm).unwrap(), serde_json::to_vec(&cold).unwrap());
        assert_eq!(memo.discoveries, 1);
        assert_eq!(serde_json::to_vec(&*original).unwrap(), before);
    }

    #[tokio::test]
    async fn cas_replans_use_effective_headers_without_speculative_preparations() {
        for keys in [1, 2] {
            for overridden in [false, true] {
                let original = Arc::new(original());
                let before = serde_json::to_vec(&*original).unwrap();
                let index = std::sync::atomic::AtomicUsize::new(0);
                let mut memo = DiscoveryMemo::default();
                let mut aliases = AliasState::new(0).unwrap();
                let mut allowance = Allowance::new(2);
                for ordinal in 0..3 {
                    let sequence = index.load(Ordering::Relaxed);
                    let key = sequence % keys;
                    let mut headers = HeaderMap::new();
                    headers.insert("authorization", HeaderValue::from_static(if overridden || key == 0 { "Bearer authored-A" } else { "Bearer authored-B" }));
                    let (mut body, mut headers, context, next) = plan(original.clone(), headers,
                        "https://cas-authored.invalid".into(), memo).await.unwrap();
                    memo = next;
                    if ordinal < 2 { index.fetch_add(1, Ordering::Relaxed); }
                    let committed = index.compare_exchange(sequence, sequence.wrapping_add(1), Ordering::Relaxed, Ordering::Relaxed).is_ok();
                    assert_eq!(committed, ordinal == 2);
                    assert_eq!(allowance.used(), 0);
                    if committed {
                        let mut context = context.unwrap();
                        aliases.prepare_with_interval(&mut context, &mut body, &mut headers, 1, 1).unwrap();
                        assert!(context.active().is_none(), "CAS losses must not allocate preparation counts");
                        aliases.prepare_with_interval(&mut context, &mut (*original).clone(), &mut HeaderMap::new(), 2, 1).unwrap();
                        assert!(context.proactively_rotated(), "first committed preparation must count exactly once");
                        allowance.submitted().unwrap();
                    }
                }
                assert_eq!(memo.discoveries, if keys == 1 || overridden { 1 } else { 3 });
                assert_eq!(index.load(Ordering::Relaxed), 3);
                assert_eq!(allowance.used(), 1);
                assert_eq!(serde_json::to_vec(&*original).unwrap(), before);
            }
        }
    }

    #[tokio::test]
    async fn memo_hit_still_runs_fresh_history_after_interleaved_cache_changes() {
        let original: RawMap = serde_json::from_str(r#"{"model":"runtime-interleaved","session_id":"authored-interleaved","input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{ "role":"developer", "content":"protected", "annotations":{"n":900719925474099312345,"x":1,"x":2}},{"role":"user","content":"latest"}],"opaque":{"same":1,"same":2,"utf16":"\ud800"}}"#).unwrap();
        let original = Arc::new(original);
        let before = serde_json::to_vec(&*original).unwrap();
        let target = "https://interleaved-authored.invalid";
        let history = Arc::new(Mutex::new(history::History::new()));
        let cancel = AtomicBool::new(false);
        let scope = history::scope(&original, &HeaderMap::new(), target).unwrap();
        let (first, _, _, memo) = plan_in_worker(&original, HeaderMap::new(), target, DiscoveryMemo::default(), &history, &cancel).unwrap();
        let expected = serde_json::to_vec(&first).unwrap();
        assert_ne!(expected, before, "fixture must exercise an actual fold");
        assert!(first["input"].get().contains(r#""n":900719925474099312345,"x":1,"x":2"#));

        // An independent worker publishes enough distinct real entries to
        // evict the prior prefix. The memo survives but no fold/output does.
        let interleaved_history = history.clone();
        let interleaver = tokio::task::spawn_blocking(move || {
            let mut history = interleaved_history.lock().unwrap();
            for n in 0..66 {
                let mut body: RawMap = serde_json::from_str(&format!(r#"{{"input":[{{"role":"assistant","content":"interleave-{n}"}},{{"role":"assistant","content":"b"}}]}}"#)).unwrap();
                assert!(history.transform(&mut body, &scope, super::super::now_ms()).unwrap());
            }
        });
        interleaver.await.unwrap();
        let (second, _, _, mut memo) = plan_in_worker(&original, HeaderMap::new(), target, memo, &history, &cancel).unwrap();
        assert_eq!(memo.discoveries, 1);
        assert_eq!(serde_json::to_vec(&second).unwrap(), expected);

        // Replacing the shared cache between plans is seen on the next memo
        // hit too; no prepared attempt can be carried by the pure entry.
        *history.lock().unwrap() = history::History::new();
        let (third, _, _, next) = plan_in_worker(&original, HeaderMap::new(), target, memo, &history, &cancel).unwrap();
        memo = next;
        assert_eq!(memo.discoveries, 1);
        assert_eq!(serde_json::to_vec(&third).unwrap(), expected);
        assert_eq!(serde_json::to_vec(&*original).unwrap(), before);
    }

    #[tokio::test]
    async fn canceled_history_lock_wait_never_publishes_attempt() {
        let original: RawMap = serde_json::from_str(r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"}]}"#).unwrap();
        let original = Arc::new(original);
        let before = serde_json::to_vec(&*original).unwrap();
        let history = Arc::new(Mutex::new(history::History::new()));
        let (unlock, wait_unlock) = std::sync::mpsc::channel();
        let (locked, wait_locked) = tokio::sync::oneshot::channel();
        let locked_history = history.clone();
        let holder = tokio::task::spawn_blocking(move || {
            let _lock = locked_history.lock().unwrap();
            locked.send(()).unwrap();
            wait_unlock.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        });
        wait_locked.await.unwrap();
        let cpu = Arc::new(Semaphore::new(1));
        let (ready, started) = tokio::sync::oneshot::channel();
        let (finished, result) = tokio::sync::oneshot::channel();
        let input = original.clone();
        let worker_history = history.clone();
        let work = tokio::spawn(in_worker(cpu.clone(), move |cancelled| {
            let mut body = clone_original(&input);
            ready.send(()).unwrap();
            let result = worker_history.lock().unwrap()
                .transform_guarded(&mut body, "runtime-cancel-lock", 1, cancelled);
            finished.send((result, body)).unwrap();
            Ok(())
        }));
        started.await.unwrap();
        work.abort();
        assert!(work.await.unwrap_err().is_cancelled());
        assert_eq!(cpu.available_permits(), 0, "cancel cannot free a blocked real worker");
        unlock.send(()).unwrap();
        holder.await.unwrap();
        let (result, body) = tokio::time::timeout(std::time::Duration::from_secs(5), result).await.unwrap().unwrap();
        assert_eq!(result.unwrap_err(), "history transform canceled");
        assert_eq!(serde_json::to_vec(&body).unwrap(), before);
        assert_eq!(serde_json::to_vec(&*original).unwrap(), before);
        // The uncanceled next attempt must still perform and publish its fold.
        let mut fresh = (*original).clone();
        assert!(history.lock().unwrap().transform(&mut fresh, "runtime-cancel-lock", 2).unwrap());
        assert_ne!(serde_json::to_vec(&fresh).unwrap(), before);
    }

    #[test]
    fn identical_discovery_is_computed_once_including_inactive_context() {
        for original in [original(), serde_json::from_str(r#"{"model":"authored","input":[]}"#).unwrap()] {
            let original = Arc::new(original);
            let mut memo = DiscoveryMemo::default();
            let mut headers = HeaderMap::new();
            headers.insert("authorization", HeaderValue::from_static("Bearer authored"));
            let first = memo.discover(&original, &headers, "https://authored.invalid").unwrap();
            let second = memo.discover(&original, &headers, "https://authored.invalid").unwrap();
            assert_eq!(first.scope, second.scope);
            assert_eq!(first.context.as_ref().map(Context::scope), second.context.as_ref().map(Context::scope));
            assert_eq!(memo.discoveries, 1, "repeat pure discovery, including None, must be memoized");
        }
    }

    #[tokio::test]
    async fn request_clone_runs_in_worker_and_original_raw_stays_exact() {
        let original = Arc::new(original());
        let before = serde_json::to_vec(&*original).unwrap();
        let clones = ORIGINAL_CLONES.with(std::cell::Cell::get);
        let (body, _, _, _) = plan(original.clone(), HeaderMap::new(), "https://authored.invalid".into(), DiscoveryMemo::default()).await.unwrap();
        assert_eq!(ORIGINAL_CLONES.with(std::cell::Cell::get), clones,
            "deep request clone must not run on the async executor");
        assert_eq!(serde_json::to_vec(&*original).unwrap(), before);
        assert_eq!(serde_json::to_vec(&body).unwrap(), before);
    }

    #[tokio::test]
    async fn detached_workers_keep_four_permits_and_observe_cancellation() {
        let cpu = Arc::new(Semaphore::new(4));
        let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
        let completed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut workers = Vec::new();
        let mut release = Vec::new();
        for _ in 0..4 {
            let (tx, rx) = std::sync::mpsc::channel();
            release.push(tx);
            let started = started.clone();
            let completed = completed.clone();
            let cpu = cpu.clone();
            workers.push(tokio::spawn(in_worker(cpu, move |cancelled| {
                started.send(()).unwrap();
                rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
                assert!(cancelled.load(Ordering::Acquire));
                completed.fetch_add(1, Ordering::AcqRel);
                Ok(())
            })));
        }
        for _ in 0..4 {
            tokio::time::timeout(std::time::Duration::from_secs(5), starts.recv()).await.unwrap().unwrap();
        }
        assert_eq!(cpu.available_permits(), 0);
        for worker in workers { worker.abort(); let _ = worker.await; }
        let fifth_started = Arc::new(AtomicBool::new(false));
        let flag = fifth_started.clone();
        let fifth = tokio::spawn(in_worker(cpu.clone(), move |_| {
            flag.store(true, Ordering::Release);
            Ok(())
        }));
        for _ in 0..8 { tokio::task::yield_now().await; }
        assert_eq!(cpu.available_permits(), 0, "aborted await must not release running workers");
        assert!(!fifth_started.load(Ordering::Acquire));
        for tx in release { tx.send(()).unwrap(); }
        tokio::time::timeout(std::time::Duration::from_secs(5), fifth).await.unwrap().unwrap().unwrap();
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        while completed.load(Ordering::Acquire) != 4 || cpu.available_permits() != 4 {
            assert!(Instant::now() < deadline);
            tokio::task::yield_now().await;
        }
    }

    #[test]
    fn queued_cancel_skips_work_and_deep_clone() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all().max_blocking_threads(1).build().unwrap();
        let original = Arc::new(original());
        let before = serde_json::to_vec(&*original).unwrap();
        runtime.block_on(async {
            let (tx, rx) = std::sync::mpsc::channel();
            let (ready, started) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                ready.send(()).unwrap();
                rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
            });
            started.await.unwrap();
            let cpu = Arc::new(Semaphore::new(1));
            let did_work = Arc::new(AtomicBool::new(false));
            let flag = did_work.clone();
            let input = original.clone();
            let mut planned = Box::pin(in_worker(cpu.clone(), move |_| {
                flag.store(true, Ordering::Release);
                Ok(clone_original(&input))
            }));
            assert!(futures_util::poll!(planned.as_mut()).is_pending());
            assert_eq!(cpu.available_permits(), 0);
            drop(planned);
            assert_eq!(cpu.available_permits(), 0, "queued job still owns its permit");
            tx.send(()).unwrap();
            blocker.await.unwrap();
            // A FIFO blocking sentinel runs after the canceled queued closure.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert!(!did_work.load(Ordering::Acquire));
            assert_eq!(cpu.available_permits(), 1);
        });
        assert_eq!(serde_json::to_vec(&*original).unwrap(), before);
    }

    #[test]
    fn plan_shares_only_miss_parse_and_keeps_hit_history_fresh() {
        let original: RawMap = serde_json::from_str(r#"{"model":"shared-plan","input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"latest"}]}"#).unwrap();
        let original = Arc::new(original);
        let before = serde_json::to_vec(&*original).unwrap();
        let history = Mutex::new(history::History::new());
        let cancel = AtomicBool::new(false);
        let target = "https://shared-plan.authored.invalid/v1";
        let mut memo = DiscoveryMemo::default();
        for (attempt, endpoint) in [target, target, "https://other-shared-plan.authored.invalid/v1"].into_iter().enumerate() {
            super::super::identity::ORIGINAL_PARSE_WORK.with(|work| work.set(0));
            let (body, _, context, next) = plan_in_worker(&original, HeaderMap::new(), endpoint, memo, &history, &cancel).unwrap();
            memo = next;
            assert!(context.is_some());
            assert_ne!(body["input"].get(), original["input"].get());
            assert_eq!(memo.discoveries, if attempt < 2 { 1 } else { 2 });
            super::super::identity::ORIGINAL_PARSE_WORK.with(|work| assert_eq!(work.get(), 1,
                "miss shares discovery input; hit still constructs fresh current-history view"));
            assert_eq!(serde_json::to_vec(&*original).unwrap(), before);
        }
    }

}
