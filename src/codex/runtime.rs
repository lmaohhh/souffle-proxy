//! Enabled Responses Create controller. All other operations keep native dispatch.
use super::{
    controller::{self, Allowance, LimitKind},
    history,
    identity::{AliasState, Context},
    preflight, RawMap,
};
use crate::{
    responses,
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
async fn wait_retry(ordinal: usize) {
    let delay = crate::retry_delay(ordinal);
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

fn effective_headers(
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
        .clone()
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

async fn plan(
    original: Arc<RawMap>,
    headers: HeaderMap,
    target: String,
) -> Result<(RawMap, HeaderMap, Option<Context>), String> {
    in_worker(CPU.clone(), move |cancelled| {
        // Discovery reads the immutable request. Only the admitted worker may
        // clone the mutable attempt, after its first cancellation check.
        let context = AliasState::context(&original, &headers, &target)?;
        let scope = history::scope(&original, &headers, &target)?;
        let mut body = clone_original(&original);
        HISTORY
            .lock()
            .map_err(|_| "Codex history state unavailable")?
            .transform_guarded(&mut body, &scope, super::now_ms(), cancelled)?;
        if cancelled.load(Ordering::Acquire) {
            return Err("Codex transform canceled".to_string());
        }
        Ok((body, headers, context))
    })
    .await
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
    let mut allowance = Allowance::new(preset.config.max_retry);
    let mut rotations = 0usize;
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
                if readiness_failures >= preset.config.max_retry {
                    return local_error(
                        &state,
                        StatusCode::BAD_GATEWAY,
                        if result.is_err() {
                            "Codex upstream connection timed out"
                        } else {
                            "Codex upstream connection unavailable"
                        },
                    );
                }
                wait_retry(readiness_failures - 1).await;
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
            let planned = match plan(original.clone(), headers, connected.clone()).await {
                Ok(result) => result,
                Err(_) => {
                    return local_error(
                        &state,
                        StatusCode::BAD_REQUEST,
                        "Codex history/identity preparation failed its bounded safety checks",
                    )
                }
            };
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
                break planned;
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
                let mut permanent = false;
                let mut timed_out = false;
                let mut replay_closed = false;
                let identity = response
                    .headers
                    .get(header::CONTENT_ENCODING)
                    .is_none_or(|v| v.as_bytes() == b"identity");
                // The response media type, not the requested stream flag or
                // status, determines the diagnostic grammar. Error SSE may be
                // HTTP400; a stream request may receive an HTTP200 JSON error.
                let event_stream = response
                    .headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| {
                        v.split(';')
                            .next()
                            .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/event-stream"))
                    });
                if identity && event_stream {
                    match preflight::peek_stream(
                        &mut response.body,
                        preset.config.max_body_bytes,
                        preset.config.read_timeout,
                    )
                    .await
                    {
                        preflight::Decision::Retry(limit) => kind = Some(limit),
                        // Complete recognized ordinary errors retain native
                        // status policy, without a new SSE error-code blacklist.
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
                        if let Some(value) = inspected.value {
                            kind = controller::limit_kind(&value);
                            permanent = controller::permanent(&value);
                        }
                    }
                    // Buffered forwarding owns its own error/timeout, with original chunks restored.
                    let _ = inspected.timed_out;
                }
                let can_retry = allowance.remaining() > 0 && !replay_closed;
                let rotate = can_retry
                    && rotations < 5
                    && matches!(kind, Some(LimitKind::Request | LimitKind::Session))
                    && context.is_some();
                let should_retry = if rotate {
                    force = context.take(); // Consumed once after next pure plan, never during backoff.
                    true
                } else {
                    can_retry
                        && kind.is_none()
                        && !permanent
                        && crate::is_retryable_native_upstream_status(response.status.as_u16())
                };
                if should_retry {
                    drop(response); // Release/reset the old body before local backoff.
                    crate::log(&format!("Codex retry after physical submission {}/{}; local backoff (Retry-After ignored)",allowance.used(),preset.config.max_retry),Some(&req_id));
                    wait_retry(allowance.used().saturating_sub(1)).await;
                    continue;
                }
                return responses::forward(
                    response.status,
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
                if crate::is_terminal_upstream_error(&error.error)
                    || allowance.remaining() == 0
                    || allowance.used() == before
                {
                    return local_error(
                        &state,
                        StatusCode::BAD_GATEWAY,
                        "Codex upstream transport failed before a usable response",
                    );
                }
                wait_retry(allowance.used().saturating_sub(1)).await;
            }
            Err(_) => {
                // A precommit timeout is potentially charged work, never an extra free send.
                preset.client.invalidate_response_header_timeout().await;
                if allowance.remaining() == 0 || allowance.used() == before {
                    return local_error(
                        &state,
                        StatusCode::GATEWAY_TIMEOUT,
                        "Codex upstream submission timed out",
                    );
                }
                wait_retry(allowance.used().saturating_sub(1)).await;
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

    #[tokio::test]
    async fn request_clone_runs_in_worker_and_original_raw_stays_exact() {
        let original = Arc::new(original());
        let before = serde_json::to_vec(&*original).unwrap();
        let clones = ORIGINAL_CLONES.with(std::cell::Cell::get);
        let (body, _, _) = plan(original.clone(), HeaderMap::new(), "https://authored.invalid".into()).await.unwrap();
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

}
