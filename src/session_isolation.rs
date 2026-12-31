//! Opt-in content-disambiguated Responses affinity. No provider traffic here.
use crate::responses::ApiMode;
use serde_json::{Map, Value};

pub(crate) const SWITCH: &str = "souffle_session_isolation";
pub(crate) fn parse_config(
    preset: &str,
    fields: &Map<String, Value>,
    api: ApiMode,
) -> Result<bool, String> {
    let enabled = match fields.get(SWITCH) {
        None => false,
        Some(Value::Bool(value)) => *value,
        _ => {
            return Err(format!(
                "preset '{preset}' field '{SWITCH}' must be a boolean"
            ))
        }
    };
    if enabled && api != ApiMode::Responses {
        return Err(format!(
            "preset '{preset}' field '{SWITCH}' requires api_mode 'responses'"
        ));
    }
    Ok(enabled)
}

use crate::{
    codex::{controller::Allowance, preflight, RawMap},
    responses::{self, Operation},
    ActiveRequestGuard, AppState, FirstTokenTiming, PresetRuntime, UpstreamPayload,
};
use axum::response::Response;
use bytes::{Bytes, BytesMut};
use http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use ring::{
    digest::{Context as Hasher, SHA256},
    rand::{SecureRandom, SystemRandom},
};
use std::{
    collections::HashMap,
    ops::Range,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::OwnedSemaphorePermit;

// Explicit native forwarding carriers, NOT the broad legacy blacklist and NOT
// per-request correlation IDs. Existing arbitrary metadata is left alone.
const HEADERS: [&str; 5] = [
    "session_id",
    "x-session-id",
    "session-id",
    "x-codex-session-id",
    "x-session-affinity",
];
const FIELDS: [&str; 3] = ["session_id", "conversation_id", "prompt_cache_key"];
const AUTH: [&str; 5] = [
    "authorization",
    "x-api-key",
    "api-key",
    "openai-organization",
    "openai-project",
];
const MAX_ENTRIES: usize = 2048;
const TTL: Duration = Duration::from_secs(24 * 60 * 60);

fn part(hash: &mut Hasher, bytes: &[u8]) {
    hash.update(&(bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}
fn finish(hash: Hasher) -> [u8; 32] {
    hash.finish().as_ref().try_into().expect("SHA256")
}
fn text(raw: &str) -> Option<std::borrow::Cow<'_, str>> {
    crate::decode_member_key(raw)
}
fn usable(value: &str) -> bool {
    !value.trim().is_empty() && value.encode_utf16().take(4097).count() <= 4096
}
fn controls(map: &RawMap, headers: &HeaderMap) -> bool {
    FIELDS.iter().all(|k| {
        map.get(*k)
            .is_none_or(|v| text(v.get()).is_some_and(|s| usable(&s)))
    }) && HEADERS.iter().chain(AUTH.iter()).all(|k| {
        headers.get_all(*k).iter().count() <= 1
            && headers.get(*k).is_none_or(|v| v.to_str().is_ok_and(usable))
    })
}

// Enabled-only duplicate admission shares the existing RawValue map parse.
// Unsupported controls BYPASS isolation, rather than tightening native protocol.
pub(crate) fn parse_ingress(bytes: &[u8]) -> Result<(RawMap, bool), serde_json::Error> {
    use serde::de::{MapAccess, Visitor};
    struct Ingress;
    impl<'de> Visitor<'de> for Ingress {
        type Value = (RawMap, bool);
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a native Responses object")
        }
        fn visit_map<M: MapAccess<'de>>(self, mut entries: M) -> Result<Self::Value, M::Error> {
            let mut map = RawMap::new();
            let mut ambiguous = false;
            while let Some(key) = entries.next_key::<String>()? {
                if matches!(
                    key.as_str(),
                    "model"
                        | "input"
                        | "stream"
                        | "previous_response_id"
                        | "conversation"
                        | "store"
                        | "background"
                        | "session_id"
                        | "conversation_id"
                        | "prompt_cache_key"
                ) && map.contains_key(&key)
                {
                    ambiguous = true;
                }
                map.insert(key, entries.next_value()?);
            }
            Ok((map, ambiguous))
        }
    }
    use serde::de::Deserializer;
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let result = de.deserialize_map(Ingress)?;
    de.end()?;
    Ok(result)
}

pub(crate) fn effective_supported(
    map: &RawMap,
    options: &responses::RequestOptions,
    preset: &PresetRuntime,
) -> bool {
    let mut headers = options.headers.clone();
    preset.config.extra_headers.apply(&mut headers);
    // Query affinities are not part of this mode's recognized header/body
    // grammar. Preserve their old behavior instead of leaving a higher-priority
    // unmanaged session handle next to our rewritten carriers.
    let query_affinity = options.query_mut_ref().is_some_and(|query| {
        query.split('&').any(|pair| {
            let key = pair.split('=').next().unwrap_or("");
            let decoded = crate::session_filter::decode_query(key);
            HEADERS
                .iter()
                .chain(FIELDS.iter())
                .any(|name| decoded.eq_ignore_ascii_case(name))
        })
    });
    controls(map, &headers) && !query_affinity
}

// A typed, length-framed semantic digest: serde's sorted object representation
// is used ONLY for the first user's content, never the history or opaque items.
// There is no JSON reserialization, JS/UTF16 tree or prefix-only digest.
fn canonical(value: &Value, hash: &mut Hasher) {
    match value {
        Value::Null => hash.update(b"n"),
        Value::Bool(b) => hash.update(if *b { b"t" } else { b"f" }),
        Value::Number(n) => {
            hash.update(b"#");
            part(hash, n.to_string().as_bytes());
        }
        Value::String(s) => {
            hash.update(b"s");
            part(hash, s.as_bytes());
        }
        Value::Array(items) => {
            hash.update(b"[");
            for item in items {
                canonical(item, hash);
            }
            hash.update(b"]");
        }
        Value::Object(fields) => {
            hash.update(b"{");
            for (key, value) in fields {
                part(hash, key.as_bytes());
                canonical(value, hash);
            }
            hash.update(b"}");
        }
    }
}
fn content_digest(raw: &str) -> Option<[u8; 32]> {
    let mut hash = Hasher::new(&SHA256);
    if let Some(value) = text(raw) {
        if value.trim().is_empty() {
            return None;
        }
        hash.update(b"s");
        part(&mut hash, value.as_bytes());
    } else {
        let value: Value = serde_json::from_str(raw).ok()?;
        let meaningful = value.as_array().is_some_and(|parts| {
            !parts.is_empty()
                && parts.iter().all(|p| {
                    let nonempty = |key| {
                        p.get(key)
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.trim().is_empty())
                    };
                    match p.get("type").and_then(Value::as_str) {
                        Some("input_text") => nonempty("text"),
                        Some("input_image") => nonempty("image_url") || nonempty("file_id"),
                        Some("input_file") => {
                            nonempty("file_id") || nonempty("file_data") || nonempty("file_url")
                        }
                        Some("input_audio") => nonempty("data"),
                        _ => false,
                    }
                })
        });
        if !meaningful {
            return None;
        }
        canonical(&value, &mut hash);
    }
    Some(finish(hash))
}

#[derive(Clone, Copy)]
pub(crate) struct Anchor {
    digest: [u8; 32],
    slot: usize,
}
impl Anchor {
    pub(crate) fn ingress(map: &RawMap, headers: &HeaderMap, slot: usize) -> Option<Self> {
        if !controls(map, headers)
            || ["previous_response_id", "conversation"]
                .iter()
                .any(|k| map.get(*k).is_some_and(|v| v.get() != "null"))
            || map
                .get("stream")
                .is_some_and(|v| !matches!(v.get(), "true" | "false" | "null"))
            || map
                .get("background")
                .is_some_and(|v| !matches!(v.get(), "false" | "null"))
        {
            return None;
        }
        let input = map.get("input")?.get();
        let mut first = None;
        let mut found_user = false;
        let mut supported = true;
        if input.starts_with('"') {
            first = content_digest(input);
        } else {
            crate::for_each_array_element(input, |start, end| {
                let item = &input[start..end];
                let (mut role, mut kind, mut content) = (None, None, None);
                let mut seen = 0u8;
                if crate::for_each_object_member(item, |key, a, b| {
                    let Some(key) = text(key) else {
                        supported = false;
                        return;
                    };
                    let (bit, dest) = match key.as_ref() {
                        "role" => (1, &mut role),
                        "type" => (2, &mut kind),
                        "content" => (4, &mut content),
                        _ => return,
                    };
                    if seen & bit != 0 {
                        supported = false;
                    }
                    seen |= bit;
                    *dest = Some(&item[a..b]);
                })
                .is_none()
                {
                    supported = false;
                }
                if kind.and_then(text).is_some_and(|s| s == "item_reference") {
                    supported = false;
                }
                if !found_user && role.and_then(text).is_some_and(|s| s == "user") {
                    found_user = true;
                    if kind.is_none_or(|s| text(s).is_some_and(|t| t == "message")) {
                        first = content.and_then(content_digest);
                    }
                }
            })?;
        }
        if !supported {
            return None;
        }
        let mut hash = Hasher::new(&SHA256);
        part(&mut hash, b"souffle-session-isolation-ingress-v1");
        part(&mut hash, &first?);
        let mut identity = None;
        for name in HEADERS {
            if let Some(value) = headers.get(name) {
                identity = Some((name, std::borrow::Cow::Borrowed(value.to_str().ok()?)));
                break;
            }
        }
        if identity.is_none() {
            for name in FIELDS {
                if let Some(value) = map.get(name) {
                    identity = Some((name, text(value.get())?));
                    break;
                }
            }
        }
        let (name, value) =
            identity.unwrap_or(("anonymous-first-user-v1", std::borrow::Cow::Borrowed("")));
        part(&mut hash, name.as_bytes());
        part(&mut hash, value.as_bytes());
        Some(Self {
            digest: finish(hash),
            slot,
        })
    }
    fn scope(self, preset: &PresetRuntime, headers: &HeaderMap, upstream: &str) -> [u8; 32] {
        let mut hash = Hasher::new(&SHA256);
        part(&mut hash, b"souffle-session-isolation-scope-v1");
        part(&mut hash, b"responses-create");
        part(&mut hash, &(self.slot as u64).to_le_bytes());
        part(&mut hash, preset.config.preset_name.as_bytes());
        part(&mut hash, upstream.as_bytes());
        part(&mut hash, preset.config.models[0].as_bytes());
        for name in AUTH {
            part(&mut hash, name.as_bytes());
            part(
                &mut hash,
                headers.get(name).map_or(&[][..], HeaderValue::as_bytes),
            );
        }
        part(&mut hash, &self.digest);
        finish(hash)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Snapshot {
    scope: [u8; 32],
    generation: Option<[u8; 16]>,
}
struct Entry {
    generation: [u8; 16],
    touched: Instant,
}
#[derive(Default)]
struct Generations {
    entries: HashMap<[u8; 32], Entry>,
}
impl Generations {
    fn current(&mut self, scope: [u8; 32], now: Instant) -> Snapshot {
        if self
            .entries
            .get(&scope)
            .is_some_and(|e| now.saturating_duration_since(e.touched) >= TTL)
        {
            self.entries.remove(&scope);
        }
        let generation = self.entries.get_mut(&scope).map(|e| {
            e.touched = now;
            e.generation
        });
        Snapshot { scope, generation }
    }
    fn rotate(&mut self, failed: Snapshot, now: Instant, fresh: [u8; 16]) -> Snapshot {
        let current = self.current(failed.scope, now);
        if current.generation.is_some() && current.generation != failed.generation {
            return current;
        }
        self.entries
            .retain(|_, e| now.saturating_duration_since(e.touched) < TTL);
        if self.entries.len() >= MAX_ENTRIES && !self.entries.contains_key(&failed.scope) {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.touched)
                .map(|(k, _)| *k)
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(
            failed.scope,
            Entry {
                generation: fresh,
                touched: now,
            },
        );
        Snapshot {
            scope: failed.scope,
            generation: Some(fresh),
        }
    }
}
static GENERATIONS: LazyLock<Mutex<Generations>> =
    LazyLock::new(|| Mutex::new(Generations::default()));

#[cfg(test)]
mod tests;
impl Snapshot {
    fn identity(self) -> String {
        let bytes = if let Some(generation) = self.generation {
            let mut hash = Hasher::new(&SHA256);
            part(&mut hash, &self.scope);
            part(&mut hash, &generation);
            finish(hash)
        } else {
            self.scope
        };
        let mut result = String::with_capacity(73);
        result.push_str("sp-si-v1-");
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for b in bytes {
            result.push(HEX[(b >> 4) as usize] as char);
            result.push(HEX[(b & 15) as usize] as char);
        }
        result
    }
}

// Serialize exactly once while recording only our three possible value spans.
// Rotation patches same-length ASCII identities on the cold path, not history.
struct Replay {
    bytes: Bytes,
    spans: Vec<Range<usize>>,
}
impl Replay {
    fn prepare(
        mut payload: UpstreamPayload,
        headers: &mut HeaderMap,
        id: &str,
    ) -> Result<Self, String> {
        let value = serde_json::value::RawValue::from_string(format!("\"{id}\""))
            .map_err(|_| "invalid isolation identity")?;
        for name in FIELDS {
            if name == "prompt_cache_key" || payload.map.contains_key(name) {
                payload.map.insert(name.into(), value.clone());
            }
        }
        rewrite_headers(headers, id);
        let mut bytes = Vec::with_capacity(payload.estimated_capacity(false));
        let mut spans = Vec::with_capacity(3);
        payload
            .serialize_with_spans(&mut bytes, |key, span| {
                if FIELDS.contains(&key) {
                    spans.push(span.start + 1..span.end - 1);
                }
            })
            .map_err(|_| "isolation serialization failed")?;
        Ok(Self {
            bytes: bytes.into(),
            spans,
        })
    }
    fn rekey(&mut self, id: &str) {
        let mut bytes = std::mem::take(&mut self.bytes)
            .try_into_mut()
            .unwrap_or_else(|b| BytesMut::from(b.as_ref()));
        for span in &self.spans {
            bytes[span.clone()].copy_from_slice(id.as_bytes());
        }
        self.bytes = bytes.freeze();
    }
}
fn rewrite_headers(headers: &mut HeaderMap, id: &str) {
    let value = HeaderValue::from_str(id).expect("fixed ASCII digest");
    for name in HEADERS {
        if headers.contains_key(name) {
            headers.insert(name, value.clone());
        }
    }
    // Introduce one recognized session carrier so an old provider-side default
    // cannot override an otherwise isolated prompt_cache_key.
    headers.insert("session_id", value);
}

pub(crate) const GUARD_ENGLISH: &str = "session history turn regression or sliding-window prefix rewrite detected; history-rewriting proxies are not supported, please use /new";
const GUARD_CHINESE: &str = "检测到会话历史回退或前缀滑窗篡改（会导致前缀缓存失效），不支持历史改写代理，请满轮后使用 /new 新开会话。";
pub(crate) fn guard_error(error: &Value) -> bool {
    error.as_object().is_some_and(guard_fields)
}
pub(crate) fn guard_fields(error: &Map<String, Value>) -> bool {
    error.get("code").and_then(Value::as_str) == Some("session_turn_limit_exceeded")
        && error
            .get("message")
            .and_then(Value::as_str)
            .is_some_and(|s| {
                s.trim_ascii()
                    .strip_suffix(GUARD_ENGLISH)
                    .is_some_and(|prefix| prefix.is_empty() || prefix == GUARD_CHINESE)
            })
        && error
            .keys()
            .all(|k| matches!(k.as_str(), "code" | "message" | "type" | "param"))
        && error.values().all(|v| v.is_null() || v.is_string())
}
pub(crate) fn precommit_empty(value: &Value) -> bool {
    fn no_output(v: &Value) -> bool {
        v.get("output")
            .is_none_or(|o| o.is_null() || o.as_array().is_some_and(Vec::is_empty))
            && [
                "delta",
                "output_text",
                "content",
                "choices",
                "item",
                "tool_calls",
            ]
            .iter()
            .all(|k| v.get(*k).is_none())
    }
    no_output(value) && value.get("response").is_none_or(no_output)
}
pub(crate) fn guard_envelope(value: &Value) -> bool {
    value.as_object().is_some_and(|o| {
        o.keys()
            .all(|k| matches!(k.as_str(), "type" | "error" | "response"))
    }) && precommit_empty(value)
        && value.get("response").is_none_or(|r| {
            r.as_object().is_some_and(|o| {
                o.keys().all(|k| {
                    matches!(
                        k.as_str(),
                        "id" | "object" | "status" | "error" | "output" | "created_at"
                    )
                })
            })
        })
        && value
            .get("type")
            .is_none_or(|t| matches!(t.as_str(), Some("error" | "response.failed")))
        && crate::codex::controller::error_object(value).is_some_and(guard_error)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch(
    state: Arc<AppState>,
    preset: Arc<PresetRuntime>,
    mut payload: UpstreamPayload,
    stream: bool,
    req_id: String,
    start: Instant,
    permit: OwnedSemaphorePermit,
    active_guard: ActiveRequestGuard,
    mut options: responses::RequestOptions,
    anchor: Anchor,
) -> Response {
    let fail = |status, message: &str| {
        state
            .stats
            .error_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        crate::make_error_response(status, message)
    };
    // One selected credential for this entire downstream request: a guard reset
    // cannot become provider/key/model fallback, even with legacy Codex enabled.
    let index = preset
        .key_index
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        % preset.config.auth_headers.len();
    let mut headers = crate::codex::runtime::effective_headers(
        &preset,
        &options,
        preset.config.auth_headers[index].clone(),
        stream,
    );
    let base = &preset.client.current_target().base_url;
    if !controls(&payload.map, &headers) {
        return fail(
            StatusCode::BAD_REQUEST,
            "Invalid effective isolation controls",
        );
    }
    let scope = anchor.scope(&preset, &headers, base);
    let mut snapshot = match GENERATIONS.lock() {
        Ok(mut table) => table.current(scope, Instant::now()),
        Err(_) => {
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Isolation state unavailable",
            )
        }
    };
    // Preserve explicitly enabled classic stripping, before the final single
    // affinity owner. Its scope was captured from original ingress, not overrides.
    if preset.config.session_filter.enabled() {
        match preset
            .session_filter
            .prepare(&mut payload.map, &headers, options.query_mut())
        {
            Ok(plan) => plan.apply_headers(&mut headers),
            Err(_) => return fail(StatusCode::BAD_REQUEST, "Session filter preparation failed"),
        }
    }
    // Codex folding is an independent explicit opt-in. Fold once, never re-plan
    // on a guard rejection, so every retry has the exact same prepared history.
    if preset.config.codex.enabled {
        payload.map = match crate::codex::runtime::fold_for_isolation(
            payload.map,
            headers.clone(),
            base.clone(),
        )
        .await
        {
            Ok(map) => map,
            Err(_) => return fail(StatusCode::BAD_REQUEST, "Codex history preparation failed"),
        };
    }
    let mut replay = match Replay::prepare(payload, &mut headers, &snapshot.identity()) {
        Ok(replay) => replay,
        Err(e) => return fail(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let mut outbound =
        crate::prep_outbound_body(&preset.config, replay.bytes.clone(), &req_id).await;
    let mut backoff = crate::retry_wait::Budget::new(preset.config.retry_limit());
    let mut allowance = Allowance::new(preset.config.retry_limit().unwrap_or(1));
    let mut recovered = false;
    let mut loop_retries = 0usize;
    loop {
        let dispatched = Instant::now();
        let mut request = http::Request::new(outbound.bytes.clone());
        *request.method_mut() = Method::POST;
        *request.uri_mut() = match options.uri(preset.client.current_target()) {
            Ok(uri) => uri,
            Err(e) => return fail(StatusCode::BAD_REQUEST, &e),
        };
        *request.headers_mut() = headers.clone();
        request.headers_mut().insert(
            header::CONTENT_LENGTH,
            HeaderValue::from(outbound.bytes.len() as u64),
        );
        if outbound.is_zstd {
            request
                .headers_mut()
                .insert(header::CONTENT_ENCODING, HeaderValue::from_static("zstd"));
        }
        let sent = tokio::time::timeout(
            preset.config.read_timeout,
            preset.client.send_controlled(request, &mut allowance, base),
        )
        .await;
        let mut response = match sent {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                if let Some(conn) = error.conn_id {
                    if error.error.is_stream_scoped() {
                        preset.client.invalidate_stream_if_same(conn).await;
                    } else if !crate::is_terminal_upstream_error(&error.error) {
                        preset.client.invalidate_if_same(conn).await;
                    }
                }
                // Ambiguous transport work is never this feature's recovery.
                return fail(
                    StatusCode::BAD_GATEWAY,
                    "Responses isolation transport failed; not replayed",
                );
            }
            Err(_) => {
                return fail(
                    StatusCode::GATEWAY_TIMEOUT,
                    "Responses isolation upstream timed out; not replayed",
                )
            }
        };
        let content_length = crate::response_content_length_hint(&response.headers);
        let identity = response
            .headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .all(|v| v == "identity");
        let eligible = response.status == StatusCode::BAD_REQUEST;
        let mut guard = false;
        let mut loop_error = false;
        let mut replay_closed = false;
        let mut timed_out = false;
        if identity && responses::is_event_stream(&response.headers) {
            let (decision, _) = preflight::peek_isolated(
                &mut response.body,
                preset.config.max_body_bytes,
                preset.config.read_timeout,
                eligible,
            )
            .await;
            match decision {
                preflight::Decision::HistoryGuardOnly => {
                    guard = eligible || response.status.is_success()
                }
                preflight::Decision::LoopOnly => loop_error = eligible,
                preflight::Decision::ErrorOnly => {}
                preflight::Decision::TimedOut => {
                    timed_out = true;
                    replay_closed = true;
                }
                _ => replay_closed = true,
            }
        } else if identity && eligible {
            let inspected = preflight::peek_buffered(
                &mut response.body,
                crate::ERROR_BODY_CAP.min(preset.config.max_body_bytes),
                preset.config.read_timeout,
            )
            .await;
            replay_closed = !inspected.complete;
            if inspected.complete {
                guard = inspected.value.as_ref().is_some_and(guard_envelope);
                loop_error = inspected.plain_loop
                    || inspected
                        .value
                        .as_ref()
                        .is_some_and(responses::upstream_loop::envelope);
            }
        }
        let recover = guard && !recovered && !replay_closed;
        let ordinary = !guard
            && !replay_closed
            && ((loop_error && loop_retries < responses::upstream_loop::MAX_RETRIES)
                || crate::is_retryable_native_upstream_status(response.status.as_u16()));
        if let Some(delay) = allowance.schedule_retry(recover || ordinary, &mut backoff) {
            if recover {
                recovered = true;
                let mut fresh = [0; 16];
                if SystemRandom::new().fill(&mut fresh).is_err() {
                    return fail(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Isolation generation unavailable",
                    );
                }
                snapshot = match GENERATIONS.lock() {
                    Ok(mut table) => table.rotate(snapshot, Instant::now(), fresh),
                    Err(_) => {
                        return fail(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Isolation state unavailable",
                        )
                    }
                };
                let id = snapshot.identity();
                drop(outbound);
                replay.rekey(&id);
                rewrite_headers(&mut headers, &id);
                outbound =
                    crate::prep_outbound_body(&preset.config, replay.bytes.clone(), &req_id).await;
            }
            if loop_error {
                loop_retries += 1;
            }
            drop(response);
            crate::log_args(
                format_args!(
                    "Responses isolation: {} after physical submission {}; retry in {:.2}s",
                    if recover {
                        "history-guard rekey (one allowance)"
                    } else {
                        "ordinary status"
                    },
                    allowance.used(),
                    delay.as_secs_f64()
                ),
                Some(&req_id),
            );
            crate::retry_wait::sleep(delay).await;
            continue;
        }
        return responses::forward(
            response.status,
            response.version,
            response.headers,
            response.body.with_content_length_hint(content_length),
            state,
            preset,
            Operation::Create,
            stream,
            req_id,
            dispatched.elapsed().as_secs_f64(),
            Arc::new(FirstTokenTiming::new(start)),
            start,
            permit,
            active_guard,
            timed_out,
        )
        .await;
    }
}
