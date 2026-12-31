//! Native stateless Responses. Wire items stay opaque; this module only applies
//! endpoint policy and observes lifecycle/usage without rebuilding response bytes.
use super::*;
use std::sync::atomic::{AtomicU8, Ordering};

pub(crate) mod upstream_loop;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ApiMode {
    #[default]
    ChatCompletions,
    Responses,
    Messages,
}

impl ApiMode {
    pub(crate) fn parse(value: Option<&Value>) -> Result<Self, &'static str> {
        match value {
            None => Ok(Self::ChatCompletions),
            Some(Value::String(s)) if s == "chat_completions" => Ok(Self::ChatCompletions),
            Some(Value::String(s)) if s == "responses" => Ok(Self::Responses),
            Some(Value::String(s)) if s == "messages" => Ok(Self::Messages),
            _ => Err("'api_mode' must be 'chat_completions', 'responses' or 'messages'"),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat_completions",
            Self::Responses => "responses",
            Self::Messages => "messages",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Operation {
    #[default]
    Chat,
    Create,
    Compact,
    InputTokens,
    Messages,
}

impl Operation {
    pub(crate) fn from_path(path: &str) -> Self {
        match path {
            "/v1/responses" | "/responses" => Self::Create,
            "/v1/responses/compact" | "/responses/compact" => Self::Compact,
            "/v1/responses/input_tokens" | "/responses/input_tokens" => Self::InputTokens,
            "/v1/messages" | "/messages" => Self::Messages,
            _ => Self::Chat,
        }
    }

    pub(crate) fn native(self) -> bool {
        self != Self::Chat
    }

    fn uri(self, target: &upstream::Target) -> http::Uri {
        match self {
            Self::Chat => target.chat_uri.clone(),
            Self::Create => target.responses_uri.clone(),
            Self::Compact => target.compact_uri.clone(),
            Self::InputTokens => target.input_tokens_uri.clone(),
            Self::Messages => target.messages_uri.clone(),
        }
    }
}

#[derive(Default)]
pub(crate) struct RequestOptions {
    pub(crate) operation: Operation,
    query: Option<String>,
    pub(crate) headers: HeaderMap,
    pub(crate) isolation: Option<crate::session_isolation::Anchor>,
}

impl RequestOptions {
    pub(crate) fn capture(request: &Request) -> Self {
        let operation = Operation::from_path(request.uri().path());
        if !operation.native() {
            return Self::default();
        }
        let nominated: HashSet<String> = request
            .headers()
            .get_all(header::CONNECTION)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .map(|v| v.trim().to_ascii_lowercase())
            .collect();
        let mut headers = HeaderMap::new();
        for (name, value) in request.headers() {
            if !matches!(
                name.as_str(),
                "host"
                    | "authorization"
                    | "proxy-authorization"
                    | "proxy-authenticate"
                    | "x-api-key"
                    | "api-key"
                    | "cookie"
                    | "content-length"
                    | "content-type"
                    | "content-encoding"
                    | "accept"
                    | "accept-encoding"
                    | "connection"
                    | "transfer-encoding"
                    | "keep-alive"
                    | "te"
                    | "trailer"
                    | "upgrade"
            ) && !nominated.contains(name.as_str())
            {
                headers.append(name.clone(), value.clone());
            }
        }
        Self {
            operation,
            query: request.uri().query().map(str::to_owned),
            headers,
            isolation: None,
        }
    }

    pub(crate) fn query_mut_ref(&self) -> Option<&str> { self.query.as_deref() }

    pub(crate) fn query_mut(&mut self) -> &mut Option<String> {
        &mut self.query
    }

    pub(crate) fn uri(&self, target: &upstream::Target) -> Result<http::Uri, String> {
        let uri = self.operation.uri(target);
        let Some(query) = &self.query else {
            return Ok(uri);
        };
        let mut parts = uri.clone().into_parts();
        parts.path_and_query = Some(
            format!("{}?{}", uri.path(), query)
                .parse()
                .map_err(|e: http::uri::InvalidUri| e.to_string())?,
        );
        http::Uri::from_parts(parts).map_err(|e| e.to_string())
    }
}

fn raw(value: Value) -> Box<RawValue> {
    RawValue::from_string(value.to_string()).expect("serialized JSON is valid")
}

fn local_error(state: &AppState, status: StatusCode, message: &str) -> Response {
    state.stats.error_count.fetch_add(1, Ordering::Relaxed);
    make_error_response(status, message)
}

fn object_field(
    map: &BTreeMap<String, Box<RawValue>>,
    key: &str,
) -> Result<serde_json::Map<String, Value>, String> {
    match map.get(key) {
        None => Ok(serde_json::Map::new()),
        Some(v) if v.get().trim() == "null" => Ok(serde_json::Map::new()),
        Some(v) => serde_json::from_str::<serde_json::Map<String, Value>>(v.get())
            .map_err(|_| format!("'{key}' must be a JSON object")),
    }
}

#[cfg(test)]
thread_local! {
    static TOP_LEVEL_VALIDATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static INPUT_VALIDATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PROBED_ITEM_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static NATIVE_IDLE_TIMERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static NATIVE_STREAM_INVALIDATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static NATIVE_CONNECTION_INVALIDATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn validation_counts() -> (usize, usize, usize) {
    (
        TOP_LEVEL_VALIDATIONS.get(),
        INPUT_VALIDATIONS.get(),
        PROBED_ITEM_FIELDS.get(),
    )
}

#[cfg(test)]
fn reset_validation_counts() {
    TOP_LEVEL_VALIDATIONS.set(0);
    INPUT_VALIDATIONS.set(0);
    PROBED_ITEM_FIELDS.set(0);
}

#[cfg(test)]
fn native_idle_timer_count() -> usize {
    NATIVE_IDLE_TIMERS.get()
}

#[cfg(test)]
fn reset_native_idle_timer_count() {
    NATIVE_IDLE_TIMERS.set(0);
}

#[cfg(test)]
fn native_invalidation_counts() -> (usize, usize) {
    (
        NATIVE_STREAM_INVALIDATIONS.get(),
        NATIVE_CONNECTION_INVALIDATIONS.get(),
    )
}

#[cfg(test)]
fn reset_native_invalidation_counts() {
    NATIVE_STREAM_INVALIDATIONS.set(0);
    NATIVE_CONNECTION_INVALIDATIONS.set(0);
}

#[derive(Default)]
struct ItemProbe {
    kind: Option<Value>,
    id: bool,
    role: bool,
    content: bool,
}

impl<'de> serde::Deserialize<'de> for ItemProbe {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ProbeVisitor;

        impl<'de> serde::de::Visitor<'de> for ProbeVisitor {
            type Value = ItemProbe;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a Responses input item")
            }

            fn visit_map<M>(self, mut map: M) -> Result<ItemProbe, M::Error>
            where
                M: serde::de::MapAccess<'de>,
            {
                let mut probe = ItemProbe::default();
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "type" => probe.kind = map.next_value()?,
                        "id" => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                            probe.id = true;
                        }
                        "role" => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                            probe.role = true;
                        }
                        "content" => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                            probe.content = true;
                        }
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(probe)
            }
        }

        deserializer.deserialize_map(ProbeVisitor)
    }
}

fn reject_top_level_context(map: &BTreeMap<String, Box<RawValue>>) -> Result<(), String> {
    #[cfg(test)]
    TOP_LEVEL_VALIDATIONS.set(TOP_LEVEL_VALIDATIONS.get() + 1);
    for key in ["previous_response_id", "conversation"] {
        if map.get(key).is_some_and(|v| v.get().trim() != "null") {
            return Err(format!("Stateless Responses does not support '{key}'; replay the complete input history instead"));
        }
    }
    if map
        .get("background")
        .is_some_and(|v| v.get().trim() != "false" && v.get().trim() != "null")
    {
        return Err("Stateless Responses does not support background execution".into());
    }
    Ok(())
}

impl ItemProbe {
    fn is_reference(&self) -> bool {
        #[cfg(test)]
        PROBED_ITEM_FIELDS.set(
            PROBED_ITEM_FIELDS.get()
                + usize::from(self.kind.is_some())
                + usize::from(self.id)
                + usize::from(self.role)
                + usize::from(self.content),
        );
        // ItemReference.type is optional. A complete implicit message may also
        // have an id, so retain role/content items.
        self.kind.as_ref().and_then(Value::as_str) == Some("item_reference")
            || (self.id && self.kind.is_none() && !(self.role && self.content))
    }
}

#[derive(Default)]
struct InputReferences {
    checked: usize,
}

impl<'de> serde::de::Visitor<'de> for &mut InputReferences {
    type Value = bool;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a Responses input array")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<bool, A::Error> {
        while let Some(item) = seq.next_element::<ItemProbe>()? {
            if item.is_reference() {
                // Consume the rest without probing: serde still expects the closing ']'.
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                return Ok(true);
            }
            self.checked += 1;
        }
        Ok(false)
    }
}

// The typed scan can fail on opaque items (including non-objects). Preserve the
// per-item policy: ignore only the unprobeable item, never the rest of the array.
#[cold]
fn opaque_input_has_reference(input: &str, checked: usize) -> Result<bool, String> {
    let items: Vec<&RawValue> =
        serde_json::from_str(input).map_err(|e| format!("Invalid input: {e}"))?;
    // The typed scan already ruled out references in this prefix.
    Ok(items.into_iter().skip(checked).any(|item| {
        serde_json::from_str::<ItemProbe>(item.get()).is_ok_and(|probe| probe.is_reference())
    }))
}

fn reject_input_references(map: &BTreeMap<String, Box<RawValue>>) -> Result<(), String> {
    use serde::Deserializer;

    let Some(input) = map.get("input") else {
        return Ok(());
    };
    let raw = input.get().trim_start();
    if !raw.starts_with('[') {
        return Ok(());
    }
    #[cfg(test)]
    INPUT_VALIDATIONS.set(INPUT_VALIDATIONS.get() + 1);
    // The outer payload already validated this RawValue. Probe object histories
    // in a single pass without indexing or reserializing their contents.
    let mut scan = InputReferences::default();
    let found = match serde_json::Deserializer::from_str(raw).deserialize_seq(&mut scan) {
        Ok(found) => found,
        Err(_) => opaque_input_has_reference(raw, scan.checked)?,
    };
    if found {
        return Err("Stateless Responses cannot resolve item_reference; send the complete item".into());
    }
    Ok(())
}

/// Anthropic Messages body policy. Deliberately minimal: the wire body is opaque to this
/// proxy (the caller's `system`, thinking, tool blocks and betas ride through untouched).
/// Only two things are imposed, mirroring what a Messages client always has:
///
/// * `max_tokens` is REQUIRED by the Anthropic schema. If the caller omitted it we must not
///   invent a value — but a preset `inject` may supply one, so we only reject when neither
///   is present. (Note: a flaky upstream may not enforce it; that is the upstream's business.)
/// * `model` is force-written from the preset, same as every other mode.
///
/// `inject` applies with the Messages structural exemptions (`messages`, `stream`, `model`)
/// only — matching chat-mode semantics. `system` is deliberately NOT exempt: if an operator
/// puts it in `inject` they are overriding the caller's system block on purpose (some relays
/// gate on a literal string there), and a whole-value overwrite is what `inject` means.
fn prepare_messages_payload(
    mut map: BTreeMap<String, Box<RawValue>>,
    config: &Config,
) -> Result<(UpstreamPayload, bool), String> {
    let stream = map.get("stream").is_some_and(|v| v.get().trim() == "true");
    for (key, value) in &config.inject_raw {
        if matches!(key.as_str(), "messages" | "stream" | "model") {
            continue;
        }
        map.insert(key.clone(), value.clone());
    }
    if !map.contains_key("max_tokens") {
        return Err("Anthropic Messages requires 'max_tokens'".into());
    }
    map.insert("model".into(), config.models_raw[0].clone());
    Ok((
        UpstreamPayload {
            map,
            spliced_messages: None,
        },
        stream,
    ))
}

fn prepare_payload(
    mut map: BTreeMap<String, Box<RawValue>>,
    config: &Config,
    operation: Operation,
) -> Result<(UpstreamPayload, bool), String> {
    let stream = map.get("stream").is_some_and(|v| v.get().trim() == "true");
    if operation != Operation::Create && stream {
        return Err("This Responses operation does not support streaming".into());
    }
    // Validate the caller before injection as well: never erase an unsupported
    // ID continuation and accidentally generate without its promised context.
    reject_top_level_context(&map)?;
    reject_input_references(&map)?;
    let mut reasoning = if operation == Operation::Create {
        object_field(&map, "reasoning")?
    } else {
        serde_json::Map::new()
    };
    let mut include = Vec::new();
    if operation == Operation::Create {
        for source in [map.get("include"), config.inject_raw.get("include")]
            .into_iter()
            .flatten()
        {
            if source.get().trim() == "null" {
                continue;
            }
            let values: Vec<String> = serde_json::from_str(source.get())
                .map_err(|_| "'include' must be an array of strings")?;
            for value in values {
                if !include.contains(&value) {
                    include.push(value);
                }
            }
        }
        if let Some(injected) = config
            .inject
            .get("reasoning")
            .filter(|value| !value.is_null())
        {
            let fields = injected
                .as_object()
                .ok_or("Injected 'reasoning' must be a JSON object")?;
            reasoning.extend(fields.clone());
        }
    }
    // Auxiliary endpoints have different schemas. Their requests are already
    // native and do not inherit generation-only preset parameters.
    if operation == Operation::Create {
        for (key, value) in &config.inject_raw {
            if !matches!(
                key.as_str(),
                "input" | "model" | "stream" | "store" | "include" | "reasoning"
            ) {
                map.insert(key.clone(), value.clone());
            }
        }
        reasoning.insert("summary".into(), json!("detailed"));
        include.push("reasoning.encrypted_content".into());
        let mut seen = HashSet::new();
        include.retain(|value| seen.insert(value.clone()));
        map.insert("reasoning".into(), raw(Value::Object(reasoning)));
        map.insert("include".into(), raw(json!(include)));
        map.insert("store".into(), raw(json!(false)));
    }
    if operation == Operation::Create {
        reject_top_level_context(&map)?;
    }
    map.insert("model".into(), config.models_raw[0].clone());
    Ok((
        UpstreamPayload {
            map,
            spliced_messages: None,
        },
        stream,
    ))
}

// Only model is a pre-routing authority shared with a selected Off slot.
// Keep unknown/control values raw so this check does not narrow native JSON.
fn validate_model_duplicates(bytes: &[u8]) -> Result<(), String> {
    use serde::de::{Deserializer, MapAccess, Visitor};
    struct Routing;
    impl<'de> Visitor<'de> for Routing {
        type Value = ();
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a native Responses object with one model")
        }
        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            let mut seen_model = false;
            while let Some(key) = map.next_key::<String>()? {
                if key == "model" && std::mem::replace(&mut seen_model, true) {
                    return Err(serde::de::Error::custom("duplicate native routing model"));
                }
                let _: &RawValue = map.next_value()?;
            }
            Ok(())
        }
    }
    let mut parser = serde_json::Deserializer::from_slice(bytes);
    parser.deserialize_map(Routing).map_err(|_| "Ambiguous or malformed native routing model".to_string())?;
    parser.end().map_err(|_| "Trailing native request data".to_string())
}

pub(crate) async fn raw_path(
    state: Arc<AppState>,
    bytes: Bytes,
    req_id: String,
    t_start: Instant,
    active_guard: ActiveRequestGuard,
    options: RequestOptions,
) -> Response {
    let mut options = options;
    let raw_len = bytes.len();
    // A duplicate model can hide which slot is selected. Feature-only controls
    // are checked after routing, preserving ordinary Off-slot admission.
    if options.operation==Operation::Create && state.slots.iter().any(|slot|slot.config.codex.enabled) {
        if let Err(message)=validate_model_duplicates(&bytes) {
            return local_error(&state,StatusCode::BAD_REQUEST,&message);
        }
    }
    let isolation_parse = options.operation == Operation::Create && state.slots.iter().any(|slot| slot.config.souffle_session_isolation);
    let (map, ambiguous) = match if isolation_parse {
        crate::session_isolation::parse_ingress(&bytes)
    } else { serde_json::from_slice(&bytes).map(|map| (map, false)) } {
        Ok(parsed) => parsed,
        Err(e) => {
            return local_error(
                &state,
                StatusCode::BAD_REQUEST,
                &format!("Request body must be a JSON object: {e}"),
            )
        }
    };
    let model = map
        .get("model")
        .and_then(|v| serde_json::from_str::<String>(v.get()).ok())
        .unwrap_or_default();
    let slot_index = if options.operation.native() {
        // Messages is its own wire family: never satisfy it from a Responses preset.
        let wanted = if options.operation == Operation::Messages {
            ApiMode::Messages
        } else {
            ApiMode::Responses
        };
        let mut candidates = state
            .slots
            .iter()
            .enumerate()
            .filter(|(_, slot)| slot.config.api_mode == wanted)
            .map(|(index, _)| index);
        match (candidates.next(), candidates.next()) {
            (Some(index), None) => index,
            (Some(first), Some(second)) if wanted == ApiMode::Responses => {
                // Multiple Responses presets need an explicit virtual slot ID;
                // never inherit chat's unknown-model fallback on this native path.
                let selected = match model.as_str() {
                    "deepseek-souffle" => Some(0),
                    "deepseek-sol" => Some(1),
                    _ => None,
                };
                match selected.filter(|index| *index == first || *index == second) {
                    Some(index) => index,
                    None => {
                        return local_error(
                            &state,
                            StatusCode::BAD_REQUEST,
                            "Native responses endpoint is ambiguous: with two responses presets, set model to 'deepseek-souffle' (slot 1) or 'deepseek-sol' (slot 2)",
                        );
                    }
                }
            }
            (Some(_), Some(_)) => {
                return local_error(
                    &state,
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "Native {} endpoint is ambiguous: configure only one {} preset",
                        wanted.as_str(),
                        wanted.as_str()
                    ),
                );
            }
            (None, _) => select_slot_index(&state, &model, wanted),
        }
    } else {
        select_slot_index(&state, &model, ApiMode::ChatCompletions)
    };
    let preset = state.slots[slot_index].clone();
    if options.operation==Operation::Create && preset.config.codex.enabled {
        if let Err(message)=crate::codex::controller::validate_control_duplicates(&bytes) {
            return local_error(&state,StatusCode::BAD_REQUEST,&message);
        }
    }
    if options.operation == Operation::Create && preset.config.souffle_session_isolation
        && !ambiguous
    {
        options.isolation = crate::session_isolation::Anchor::ingress(&map, &options.headers, slot_index);
    }
    drop(bytes);
    match preset.config.api_mode {
        ApiMode::Responses if options.operation != Operation::Messages => {}
        ApiMode::Messages if options.operation == Operation::Messages => {}
        ApiMode::ChatCompletions => {
            return local_error(
                &state,
                StatusCode::BAD_REQUEST,
                &format!(
                    "Selected preset uses chat_completions; configure api_mode: {} for native {} requests",
                    if options.operation == Operation::Messages { "messages" } else { "responses" },
                    if options.operation == Operation::Messages { "Messages" } else { "Responses" },
                ),
            );
        }
        other => {
            return local_error(
                &state,
                StatusCode::BAD_REQUEST,
                &format!(
                    "Selected preset uses {}; this request needs a {} preset",
                    other.as_str(),
                    if options.operation == Operation::Messages { "messages" } else { "responses" },
                ),
            );
        }
    }
    let (payload, stream) = if options.operation == Operation::Messages {
        // Anthropic Messages: the native build is the only extra policy. The body stays
        // opaque; the caller's `system` block, betas and thinking are forwarded untouched.
        match prepare_messages_payload(map, &preset.config) {
            Ok(result) => result,
            Err(message) => return local_error(&state, StatusCode::BAD_REQUEST, &message),
        }
    } else {
        match prepare_payload(map, &preset.config, options.operation) {
            Ok(result) => result,
            Err(message) => return local_error(&state, StatusCode::BAD_REQUEST, &message),
        }
    };
    if options.isolation.is_some() && !crate::session_isolation::effective_supported(&payload.map, &options, &preset) {
        options.isolation = None;
    }
    let permit = match state.semaphore.clone().acquire_owned().await {
        Ok(permit) => permit,
        Err(e) => return local_error(&state, StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
    };
    log_args(
        format_args!(
            "POST native Responses {:?} size={:.1}KB stream={stream}",
            options.operation,
            raw_len as f64 / 1024.0
        ),
        Some(&req_id),
    );
    dispatch_upstream(
        state,
        preset,
        payload,
        stream,
        req_id,
        t_start,
        permit,
        active_guard,
        options,
    )
    .await
}

pub(crate) fn stored_operation(path: &str, method: &Method) -> bool {
    let path = path
        .strip_prefix("/v1/responses/")
        .or_else(|| path.strip_prefix("/responses/"));
    let Some(path) = path else {
        return false;
    };
    let parts: Vec<_> = path.split('/').collect();
    (parts.len() == 1 && (*method == Method::GET || *method == Method::DELETE))
        || (parts.len() == 2
            && ((parts[1] == "input_items" && *method == Method::GET)
                || (parts[1] == "cancel" && *method == Method::POST)))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Terminal {
    #[default]
    Pending = 0,
    Completed = 1,
    Failed = 2,
}

#[derive(Default, serde::Deserialize)]
struct TokenDetails {
    cached_tokens: Option<u64>,
    reasoning_tokens: Option<u64>,
}

#[derive(serde::Deserialize)]
struct NativeUsage {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    #[serde(default)]
    input_tokens_details: Option<TokenDetails>,
    #[serde(default)]
    output_tokens_details: Option<TokenDetails>,
}

// Only observe metadata. In particular, deserialization skips the potentially
// multi-megabyte opaque output/encrypted-content fields without allocating them.
#[derive(serde::Deserialize)]
struct Metadata {
    #[serde(rename = "type")]
    kind: Option<String>,
    delta: Option<Value>,
    status: Option<String>,
    usage: Option<NativeUsage>,
    response: Option<Box<Metadata>>,
    // Observe non-null error presence without allocating opaque error payloads.
    error: Option<serde::de::IgnoredAny>,
}

fn has_generated_delta(value: &Value) -> bool {
    matches!(value, Value::String(text) if !text.is_empty())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetryBoundary {
    GeneratedDelta,
    ResponseFailed,
    Terminal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PreflightResult {
    ResponseFailedBeforeDelta,
    PrefixLimit,
    Continue,
    TimedOut,
}

const CREATE_RETRY_PREFIX_MAX_BYTES: usize = 32 * 1024;

#[derive(Default)]
struct Observation {
    terminal: Terminal,
    retry_boundary: Option<RetryBoundary>,
    usage: Option<UsageStats>,
    cached: u64,
    buffer: BytesMut,
    data: Vec<u8>,
    #[cfg(test)]
    copied_line_bytes: usize,
    #[cfg(test)]
    copied_data_bytes: usize,
    malformed: bool,
    skip_lf: bool,
    event_error: bool,
}

impl Observation {
    fn value(&mut self, value: &Metadata, event: bool) -> bool {
        let body = if event {
            value.response.as_deref().unwrap_or(value)
        } else {
            value
        };
        let generated_delta = event
            && value
                .kind
                .as_deref()
                .is_some_and(|kind| kind.starts_with("response.") && kind.ends_with(".delta"))
            && value.delta.as_ref().is_some_and(has_generated_delta);
        if self.retry_boundary.is_none() {
            self.retry_boundary = if generated_delta {
                Some(RetryBoundary::GeneratedDelta)
            } else if event && value.kind.as_deref() == Some("response.failed") {
                Some(RetryBoundary::ResponseFailed)
            } else if event
                && matches!(
                    value.kind.as_deref(),
                    Some(
                        "response.completed"
                            | "completed"
                            | "message_stop"
                            | "response.incomplete"
                            | "response.cancelled"
                            | "error"
                            | "failed"
                            | "incomplete"
                            | "cancelled"
                    )
                )
            {
                Some(RetryBoundary::Terminal)
            } else {
                None
            };
        }
        let terminal = if event {
            value.kind.as_deref()
        } else {
            body.status.as_deref()
        };
        match terminal {
            Some("response.completed" | "completed" | "message_stop") => {
                if self.terminal != Terminal::Failed { self.terminal = Terminal::Completed; }
            }
            Some(
                "response.failed"
                | "response.incomplete"
                | "response.cancelled"
                | "error"
                | "failed"
                | "incomplete"
                | "cancelled",
            ) => self.terminal = Terminal::Failed,
            _ => {}
        }
        if value.error.is_some() || body.error.is_some()
            || value.response.as_ref().is_some_and(|nested| nested.error.is_some()) {
            self.terminal = Terminal::Failed;
        }
        if let Some(usage) = &body.usage {
            self.usage = Some(UsageStats {
                prompt_tokens: usage.input_tokens,
                completion_tokens: usage.output_tokens,
                reasoning_tokens: usage
                    .output_tokens_details
                    .as_ref()
                    .and_then(|v| v.reasoning_tokens),
                completion_tokens_details: None,
            });
            self.cached = usage
                .input_tokens_details
                .as_ref()
                .and_then(|v| v.cached_tokens)
                .unwrap_or(0);
        }
        generated_delta
    }

    fn complete_line(&mut self, line: &[u8], terminator: u8, limit: usize) -> bool {
        if self.skip_lf && line.is_empty() && terminator == b'\n' {
            self.skip_lf = false;
            return false;
        }
        self.skip_lf = terminator == b'\r';
        if line.is_empty() {
            let event_error=std::mem::take(&mut self.event_error);
            if event_error { self.terminal=Terminal::Failed; }
            if self.data.is_empty() {
                return false;
            }
            let generated_delta = match serde_json::from_slice::<Metadata>(&self.data) {
                Ok(value) => self.value(&value, true),
                Err(_) => false,
            };
            // Metadata owns everything it needs; retain the event allocation after use.
            self.data.clear();
            return generated_delta;
        }
        if line.get(..6).is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"event:")) {
            self.event_error=line[6..].trim_ascii().eq_ignore_ascii_case(b"error");
        }
        if let Some(data) = line.strip_prefix(b"data:") {
            let data = data.strip_prefix(b" ").unwrap_or(data);
            if self.data.len().saturating_add(data.len()).saturating_add(1) > limit {
                core::hint::cold_path();
                self.malformed = true;
                self.data.clear();
                return false;
            }
            if !self.data.is_empty() {
                self.data.push(b'\n');
            }
            #[cfg(test)]
            {
                self.copied_data_bytes += data.len();
            }
            self.data.extend_from_slice(data);
        }
        false
    }

    fn feed(&mut self, mut chunk: &[u8], limit: usize) -> bool {
        if self.malformed {
            return false;
        }
        let mut generated_delta = false;
        while !chunk.is_empty() {
            // Bound unfinished lines and event data, not transport chunks:
            // one H2/H3 read can contain arbitrarily many complete events.
            let end = memchr::memchr2(b'\n', b'\r', chunk);
            if self.buffer.is_empty() {
                if let Some(end) = end {
                    let len = end + 1;
                    if len > limit {
                        core::hint::cold_path();
                        self.malformed = true;
                        self.data.clear();
                        return generated_delta;
                    }
                    generated_delta |= self.complete_line(&chunk[..end], chunk[end], limit);
                    chunk = &chunk[len..];
                    if self.malformed {
                        return generated_delta;
                    }
                    continue;
                }
            }

            // Only an unfinished line needs an owned buffer. Complete lines above
            // are borrowed synchronously from the transport chunk.
            let len = end.map_or(chunk.len(), |end| end + 1);
            if self.buffer.len().saturating_add(len) > limit {
                core::hint::cold_path();
                self.malformed = true;
                self.buffer.clear();
                self.data.clear();
                return generated_delta;
            }
            #[cfg(test)]
            {
                self.copied_line_bytes += len;
            }
            self.buffer.extend_from_slice(&chunk[..len]);
            chunk = &chunk[len..];
            if end.is_none() {
                return generated_delta;
            }
            let line = self.buffer.split_to(self.buffer.len());
            let terminator = line[line.len() - 1];
            generated_delta |= self.complete_line(&line[..line.len() - 1], terminator, limit);
            if self.malformed {
                return generated_delta;
            }
        }
        generated_delta
    }
}


fn observe_native_chunk(
    observation: &mut Observation,
    chunk: &[u8],
    max_body_bytes: usize,
    measure_ttft: bool,
    token_timing: &FirstTokenTiming,
    received_at: Instant,
) {
    let generated_delta = observation.feed(chunk, max_body_bytes);
    if measure_ttft && generated_delta {
        let _ = token_timing.record_at(received_at);
    }
}

/// Hold only the initial SSE prefix, capped at 32 KiB, until a generated
/// delta or terminal event decides whether retry is safe. No cutoff recovery.
pub(crate) async fn preflight_create_stream(
    upstream: &mut BodyStream,
    max_body_bytes: usize,
    read_timeout: Duration,
    token_timing: &FirstTokenTiming,
) -> PreflightResult {
    let prefix_limit = CREATE_RETRY_PREFIX_MAX_BYTES.min(max_body_bytes);
    let mut buffered = Vec::new();
    let mut buffered_bytes = 0usize;
    let mut observation = Observation::default();
    loop {
        match tokio::time::timeout(read_timeout, upstream.next()).await {
            Ok(Some(Ok(chunk))) => {
                if chunk.is_empty() {
                    continue;
                }
                buffered_bytes = buffered_bytes.saturating_add(chunk.len());
                let received_at = Instant::now();
                observation.feed(&chunk, max_body_bytes);
                if observation.retry_boundary == Some(RetryBoundary::GeneratedDelta) {
                    let _ = token_timing.record_at(received_at);
                }
                buffered.push(chunk);
                match observation.retry_boundary {
                    Some(RetryBoundary::ResponseFailed) => {
                        upstream.prepend_buffered(buffered, None);
                        return PreflightResult::ResponseFailedBeforeDelta;
                    }
                    Some(RetryBoundary::GeneratedDelta | RetryBoundary::Terminal) => {
                        upstream.prepend_buffered(buffered, None);
                        return PreflightResult::Continue;
                    }
                    None => {}
                }
                if observation.malformed {
                    upstream.prepend_buffered(buffered, None);
                    return PreflightResult::Continue;
                }
                if buffered_bytes >= prefix_limit {
                    upstream.prepend_buffered(buffered, None);
                    return PreflightResult::PrefixLimit;
                }
            }
            Ok(Some(Err(error))) => {
                upstream.prepend_buffered(buffered, Some(error));
                return PreflightResult::Continue;
            }
            Ok(None) => {
                upstream.prepend_buffered(buffered, None);
                return PreflightResult::Continue;
            }
            Err(_) => {
                upstream.prepend_buffered(buffered, None);
                return PreflightResult::TimedOut;
            }
        }
    }
}

#[cfg(test)]
mod failure_sticky_regression {
    use super::*;
    #[test]
    fn direct_error_event_stays_failed_across_every_split_and_completed_tail() {
        let text=b"event: error\ndata: {\"code\":\"session_expired\"}\n\ndata: {\"type\":\"response.completed\"}\n\n";
        for split in 0..=text.len() {
            let mut observer=Observation::default();
            observer.feed(&text[..split],1024);
            observer.feed(&text[split..],1024);

            assert_eq!(observer.terminal,Terminal::Failed,"split={split}");
        }
    }

    #[test]
    fn early_failure_is_not_erased_by_later_completed_tail() {
        let mut observer = Observation::default();
        let failed: Metadata = serde_json::from_str(r#"{"type":"response.failed","response":{"status":"failed"}}"#).unwrap();
        let complete: Metadata = serde_json::from_str(r#"{"type":"response.completed","response":{"status":"completed"}}"#).unwrap();
        observer.value(&failed,true);
        observer.value(&complete,true);
        assert_eq!(observer.terminal, Terminal::Failed);
    }
    #[test]
    fn buffered_top_and_nested_errors_are_failures_even_with_completed_status() {
        for text in [
            r#"{"status":"completed","error":{"code":"bad"}}"#,
            r#"{"status":"completed","response":{"error":{"code":"bad"}}}"#,
            r#"{"status":"incomplete"}"#,
            r#"{"status":"failed"}"#,
        ] {
            let mut observer=Observation::default();
            let metadata: Metadata=serde_json::from_str(text).unwrap();
            observer.value(&metadata,false);
            assert_eq!(observer.terminal,Terminal::Failed,"{text}");
        }
    }
}

struct NativeStreamGuard {
    state: Arc<AppState>,
    metrics: Arc<StreamMetrics>,
    terminal: Arc<AtomicU8>,
    req_id: String,
    token_timing: Arc<FirstTokenTiming>,
    start: Instant,
    cached: Arc<AtomicU64>,
    // Folded into the terminal DONE line (status/version/hdr/TTFT).
    header_latency: f64,
    status: StatusCode,
    version: http::Version,
}

impl Drop for NativeStreamGuard {
    fn drop(&mut self) {
        let stats = &self.state.stats;
        let terminal = self.terminal.load(Ordering::Relaxed);
        if terminal == 1 {
            self.token_timing.commit(&self.state.stats);
            stats.success_count.fetch_add(1, Ordering::Relaxed);
        }
        if terminal == 2 {
            stats.error_count.fetch_add(1, Ordering::Relaxed);
        }
        stats.total_chunks.fetch_add(
            self.metrics.chunks.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        stats.total_bytes.fetch_add(
            self.metrics.bytes.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        let usage = UsageStats {
            prompt_tokens: Some(self.metrics.prompt_tokens.load(Ordering::Relaxed)),
            completion_tokens: Some(self.metrics.completion_tokens.load(Ordering::Relaxed)),
            reasoning_tokens: Some(self.metrics.reasoning_tokens.load(Ordering::Relaxed)),
            completion_tokens_details: None,
        };
        let ttft = if terminal == 1 {
            self.token_timing.seconds()
        } else {
            0.0
        };
        let elapsed = self.start.elapsed().as_secs_f64();
        let token_info = apply_usage_stats(stats, &usage, elapsed, ttft, "completion");
        stats
            .total_tokens_cached
            .fetch_add(self.cached.load(Ordering::Relaxed), Ordering::Relaxed);
        let outcome = match terminal {
            1 => "OK",
            2 => "FAILED",
            _ => "CANCELLED",
        };
        log_args(
            format_args!(
                "Responses DONE [{outcome}]{} chunks={} bytes={:.1}KB elapsed={elapsed:.2}s{token_info}",
                stream_result_suffix(
                    self.header_latency,
                    self.status,
                    self.version,
                    &self.token_timing
                ),
                self.metrics.chunks.load(Ordering::Relaxed),
                self.metrics.bytes.load(Ordering::Relaxed) as f64 / 1024.0
            ),
            Some(&self.req_id),
        );
    }
}

fn response_headers(headers: &HeaderMap, state: &AppState) -> HeaderMap {
    let mut result = HeaderMap::new();
    let nominated: HashSet<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|v| v.trim().to_ascii_lowercase())
        .collect();
    for (name, value) in headers {
        if (!state.stripped_headers.contains(name) || name == header::CONTENT_ENCODING)
            && !matches!(
                name.as_str(),
                "connection"
                    | "keep-alive"
                    | "proxy-authenticate"
                    | "proxy-authorization"
                    | "te"
                    | "trailer"
                    | "upgrade"
                    | "transfer-encoding"
            )
            && !nominated.contains(name.as_str())
        {
            result.append(name.clone(), value.clone());
        }
    }
    apply_nocache_headers(&mut result);
    result
}

pub(crate) fn is_event_stream(headers: &HeaderMap) -> bool {
    headers.get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/event-stream"))
}

pub(crate) async fn read_error_body(upstream: BodyStream) -> Option<Bytes> {
    match tokio::time::timeout(
        ERROR_BODY_TIMEOUT,
        upstream.read_full_limited_checked(ERROR_BODY_CAP),
    )
    .await
    {
        Ok(Ok((body, false))) => Some(body),
        _ => None,
    }
}

pub(crate) fn forward_error(
    state: &AppState,
    status: StatusCode,
    headers: &HeaderMap,
    body: Option<Bytes>,
) -> Response {
    state.stats.error_count.fetch_add(1, Ordering::Relaxed);
    let Some(body) = body else {
        return make_error_response(
            StatusCode::BAD_GATEWAY,
            "Could not read bounded Responses upstream error body",
        );
    };
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    *response.headers_mut() = response_headers(headers, state);
    response
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn forward(
    status: StatusCode,
    version: http::Version,
    headers: HeaderMap,
    mut upstream: BodyStream,
    state: Arc<AppState>,
    preset: Arc<PresetRuntime>,
    operation: Operation,
    stream: bool,
    req_id: String,
    header_latency: f64,
    token_timing: Arc<FirstTokenTiming>,
    start: Instant,
    permit: OwnedSemaphorePermit,
    active_guard: ActiveRequestGuard,
    preflight_timed_out: bool,
) -> Response {
    if !status.is_success() {
        let _permit = permit;
        let _active_guard = active_guard;
        let operation_label = match operation {
            Operation::Create => "Responses",
            Operation::Compact => "Responses compact",
            Operation::InputTokens => "Responses input_tokens",
            Operation::Messages => "Messages",
            Operation::Chat => "Chat",
        };
        log(
            &format!(
                "Native {operation_label} upstream HTTP {} (final; forwarding error response).",
                status.as_u16()
            ),
            Some(&req_id),
        );
        return forward_error(&state, status, &headers, read_error_body(upstream).await);
    }
    // Transport does not decompress. Negotiate identity explicitly and reject an
    // upstream that violates it, rather than mislabeling compressed bytes as SSE.
    if headers
        .get(header::CONTENT_ENCODING)
        .is_some_and(|v| v.as_bytes() != b"identity")
    {
        state.stats.error_count.fetch_add(1, Ordering::Relaxed);
        return make_error_response(StatusCode::BAD_GATEWAY, "Responses upstream returned an unsupported Content-Encoding despite Accept-Encoding: identity");
    }
    let response_headers = response_headers(&headers, &state);
    if !stream {
        let _permit = permit;
        let _active_guard = active_guard;
        let body = match tokio::time::timeout(
            preset.config.read_timeout,
            upstream.read_full_limited_checked(preset.config.max_body_bytes),
        )
        .await
        {
            Ok(Ok((body, false))) => body,
            Ok(Ok((_, true))) => {
                return local_error(
                    &state,
                    StatusCode::BAD_GATEWAY,
                    "Responses upstream body exceeded max_body_bytes",
                )
            }
            Ok(Err(e)) => {
                return local_error(
                    &state,
                    StatusCode::BAD_GATEWAY,
                    &format!("Responses body read failed: {e}"),
                )
            }
            Err(_) => {
                return local_error(
                    &state,
                    StatusCode::GATEWAY_TIMEOUT,
                    "Responses body read timed out",
                )
            }
        };
        let mut observation = Observation::default();
        if let Ok(value) = serde_json::from_slice::<Metadata>(&body) {
            observation.value(&value, false);
        }
        if operation == Operation::Create && observation.terminal == Terminal::Pending {
            state.stats.error_count.fetch_add(1, Ordering::Relaxed);
            return make_error_response(
                StatusCode::BAD_GATEWAY,
                "Responses upstream did not return a terminal response object",
            );
        }
        if observation.terminal == Terminal::Failed {
            state.stats.error_count.fetch_add(1, Ordering::Relaxed);
        } else {
            state.stats.success_count.fetch_add(1, Ordering::Relaxed);
        }
        let elapsed = start.elapsed().as_secs_f64();
        let token_info = observation.usage.as_ref().map_or_else(String::new, |usage| {
            apply_usage_stats(&state.stats, usage, elapsed, 0.0, "completion")
        });
        state
            .stats
            .total_tokens_cached
            .fetch_add(observation.cached, Ordering::Relaxed);
        state
            .stats
            .total_bytes
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        let outcome = if observation.terminal == Terminal::Failed { "FAILED" } else { "OK" };
        log_args(
            format_args!(
                "Responses non-stream complete [{outcome}] {} {:?} \
                 hdr={header_latency:.2}s {:.1}KB elapsed={elapsed:.2}s{token_info}",
                status.as_u16(),
                version,
                body.len() as f64 / 1024.0
            ),
            Some(&req_id),
        );
        let mut response = Response::new(Body::from(body));
        *response.status_mut() = status;
        *response.headers_mut() = response_headers;
        return response;
    }
    let metrics = Arc::new(StreamMetrics::default());
    let terminal = Arc::new(AtomicU8::new(0));
    let cached = Arc::new(AtomicU64::new(0));
    let guard = NativeStreamGuard {
        state: state.clone(),
        metrics: metrics.clone(),
        terminal: terminal.clone(),
        cached: cached.clone(),
        req_id: req_id.clone(),
        token_timing: token_timing.clone(),
        start,
        header_latency,
        status,
        version,
    };
    let body = stream! {
        let _permit = permit; let _active_guard = active_guard; let _guard = guard;
        let mut observation = Observation::default();
        let measure_ttft = operation == Operation::Create;
        const COALESCE_MAX_BYTES: usize = 32 * 1024;
        let read_timeout = preset.config.read_timeout;
        let throttle_reset = read_timeout >= Duration::from_secs(2);
        let start_now = tokio::time::Instant::now();
        #[cfg(test)]
        NATIVE_IDLE_TIMERS.set(NATIVE_IDLE_TIMERS.get() + 1);
        let deadline_sleep = tokio::time::sleep_until(start_now + read_timeout);
        tokio::pin!(deadline_sleep);
        let mut last_deadline_reset = start_now;
        let mut last_chunk_at = start_now;
        let mut prefetched_chunks_remaining = if preflight_timed_out {
            upstream.prefetched_len()
        } else {
            0
        };
        if preflight_timed_out && prefetched_chunks_remaining == 0
            && operation == Operation::Create && preset.config.codex.enabled
        {
            // HTTP/1 buffers the head before polling this body. A synchronous
            // first-poll error discards it before poll_flush runs. Give the
            // server one Pending boundary, without DATA or a new idle timer;
            // the known timeout still fails the body and can never reopen retry.
            tokio::task::yield_now().await;
        }
        loop {
            if preflight_timed_out && prefetched_chunks_remaining == 0 {
                terminal.store(2, Ordering::Relaxed);
                yield Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "Responses stream idle timeout"));
                break;
            }
            let next_res = if preflight_timed_out {
                Some(upstream.next().await)
            } else {
                tokio::select! {
                    biased;
                    res = upstream.next() => Some(res),
                    () = &mut deadline_sleep => None,
                }
            };
            match next_res {
                Some(Some(Ok(first))) => {
                    if preflight_timed_out {
                        prefetched_chunks_remaining = prefetched_chunks_remaining.saturating_sub(1);
                    }
                    let now = tokio::time::Instant::now();
                    last_chunk_at = now;
                    if !throttle_reset
                        || now.duration_since(last_deadline_reset) >= Duration::from_secs(1)
                    {
                        deadline_sleep.as_mut().reset(now + read_timeout);
                        last_deadline_reset = now;
                    }
                    if first.is_empty() {
                        continue;
                    }

                    let mut coalesced: Option<BytesMut> = None;
                    let mut buffered_len = first.len();
                    let mut malformed_during_drain = false;
                    let mut post_drain_err = None;
                    let mut post_drain_eof = false;
                    observe_native_chunk(&mut observation, &first, preset.config.max_body_bytes, measure_ttft, &token_timing, now.into_std());
                    if observation.malformed {
                        terminal.store(2, Ordering::Relaxed);
                        yield Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "Responses SSE event exceeded max_body_bytes"));
                        break;
                    }

                    if !preflight_timed_out
                        && observation.terminal == Terminal::Pending
                        && buffered_len < COALESCE_MAX_BYTES
                    {
                        while buffered_len < COALESCE_MAX_BYTES {
                            // Drain only frames that are ready now. Pending ends the burst
                            // immediately; it never waits for another upstream read or timer.
                            let ready = futures_util::future::poll_fn(|cx| {
                                match upstream.poll_next_unpin(cx) {
                                    std::task::Poll::Ready(item) => std::task::Poll::Ready(Some(item)),
                                    std::task::Poll::Pending => std::task::Poll::Ready(None),
                                }
                            })
                            .await;
                            match ready {
                                Some(Some(Ok(extra))) => {
                                    let now = tokio::time::Instant::now();
                                    last_chunk_at = now;
                                    if !throttle_reset
                                        || now.duration_since(last_deadline_reset) >= Duration::from_secs(1)
                                    {
                                        deadline_sleep.as_mut().reset(now + read_timeout);
                                        last_deadline_reset = now;
                                    }
                                    if extra.is_empty() {
                                        continue;
                                    }
                                    observe_native_chunk(&mut observation, &extra, preset.config.max_body_bytes, measure_ttft, &token_timing, now.into_std());
                                    if observation.malformed {
                                        malformed_during_drain = true;
                                        break;
                                    }
                                    let buf = coalesced.get_or_insert_with(|| {
                                        let mut buf = BytesMut::with_capacity(buffered_len + extra.len());
                                        buf.extend_from_slice(&first);
                                        buf
                                    });
                                    buffered_len += extra.len();
                                    buf.extend_from_slice(&extra);
                                    if observation.terminal != Terminal::Pending {
                                        break;
                                    }
                                }
                                Some(Some(Err(e))) => {
                                    post_drain_err = Some(e);
                                    break;
                                }
                                Some(None) => {
                                    post_drain_eof = true;
                                    break;
                                }
                                None => break,
                            }
                        }
                    }

                    let out = coalesced.map(|buf| buf.freeze()).unwrap_or(first);
                    metrics.chunks.fetch_add(1, Ordering::Relaxed);
                    metrics.bytes.fetch_add(out.len() as u64, Ordering::Relaxed);
                    if let Some(usage) = &observation.usage {
                        publish_sse_usage(usage, &metrics);
                    }
                    cached.store(observation.cached, Ordering::Relaxed);
                    terminal.store(observation.terminal as u8, Ordering::Relaxed);
                    if malformed_during_drain
                        || post_drain_err.is_some()
                        || (post_drain_eof && observation.terminal == Terminal::Pending)
                    {
                        terminal.store(2, Ordering::Relaxed);
                    }
                    if let Some(e) = post_drain_err.as_ref() {
                        let conn_id = upstream.conn_id();
                        if e.is_stream_scoped() {
                            #[cfg(test)]
                            NATIVE_STREAM_INVALIDATIONS.set(NATIVE_STREAM_INVALIDATIONS.get() + 1);
                            preset.client.invalidate_stream_if_same(conn_id).await;
                        } else {
                            #[cfg(test)]
                            NATIVE_CONNECTION_INVALIDATIONS.set(NATIVE_CONNECTION_INVALIDATIONS.get() + 1);
                            preset.client.invalidate_if_same(conn_id).await;
                        }
                    }
                    yield Ok::<Bytes, std::io::Error>(out);

                    if malformed_during_drain {
                        terminal.store(2, Ordering::Relaxed);
                        yield Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "Responses SSE event exceeded max_body_bytes"));
                        break;
                    }
                    if let Some(e) = post_drain_err {
                        terminal.store(2, Ordering::Relaxed);
                        yield Err(std::io::Error::other(format!("Responses stream failed: {e}")));
                        break;
                    }
                    if post_drain_eof {
                        if observation.terminal == Terminal::Pending {
                            terminal.store(2, Ordering::Relaxed);
                            yield Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "Responses stream ended before a terminal event"));
                        }
                        break;
                    }
                    if observation.terminal != Terminal::Pending {
                        break;
                    }
                }
                Some(Some(Err(e))) => {
                    let conn_id = upstream.conn_id();
                    if e.is_stream_scoped() {
                        preset.client.invalidate_stream_if_same(conn_id).await;
                    } else {
                        preset.client.invalidate_if_same(conn_id).await;
                    }
                    terminal.store(2, Ordering::Relaxed);
                    yield Err(std::io::Error::other(format!("Responses stream failed: {e}")));
                    break;
                }
                Some(None) => {
                    if observation.terminal == Terminal::Pending {
                        terminal.store(2, Ordering::Relaxed);
                        yield Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "Responses stream ended before a terminal event"));
                    }
                    break;
                }
                None => {
                    let exact_deadline = last_chunk_at + read_timeout;
                    let now = tokio::time::Instant::now();
                    if now < exact_deadline {
                        // A throttled reset may leave the old deadline armed. Extend
                        // it to the exact activity deadline instead of firing early.
                        deadline_sleep.as_mut().reset(exact_deadline);
                        last_deadline_reset = now;
                        continue;
                    }
                    terminal.store(2, Ordering::Relaxed);
                    yield Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "Responses stream idle timeout"));
                    break;
                }
            }
        }
    };
    let mut response = Response::new(Body::from_stream(body));
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;
    response
}

#[cfg(test)]
mod acceptance;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Clone)]
    pub(super) struct Reply {
        pub(super) status: u16,
        pub(super) headers: Vec<(&'static str, &'static str)>,
        pub(super) chunks: Vec<Bytes>,
    }

    pub(super) struct Captured {
        pub(super) path: String,
        pub(super) headers: HeaderMap,
        pub(super) body: Vec<u8>,
    }

    pub(super) async fn server(reply: Reply) -> (std::net::SocketAddr, Arc<Mutex<Vec<Captured>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let records = captured.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let records = records.clone();
                let reply = reply.clone();
                tokio::spawn(async move {
                    let mut connection = h2::server::handshake(tcp).await.unwrap();
                    while let Some(Ok((request, mut respond))) = connection.accept().await {
                        let (parts, mut body) = request.into_parts();
                        let mut bytes = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            body.flow_control().release_capacity(chunk.len()).unwrap();
                            bytes.extend_from_slice(&chunk);
                        }
                        records.lock().unwrap().push(Captured {
                            path: parts.uri.path_and_query().unwrap().to_string(),
                            headers: parts.headers,
                            body: bytes,
                        });
                        if reply.status == 0 {
                            connection.abrupt_shutdown(h2::Reason::PROTOCOL_ERROR);
                            return;
                        }
                        let mut response = http::Response::builder().status(reply.status);
                        for (key, value) in &reply.headers {
                            response = response.header(*key, *value);
                        }
                        let mut send = respond
                            .send_response(response.body(()).unwrap(), reply.chunks.is_empty())
                            .unwrap();
                        for (i, chunk) in reply.chunks.iter().enumerate() {
                            if send
                                .send_data(chunk.clone(), i + 1 == reply.chunks.len())
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                });
            }
        });
        (addr, captured)
    }

    async fn resetting_server(chunks: Vec<Bytes>) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let Ok(mut connection) = h2::server::handshake(tcp).await else {
                return;
            };
            let Some(Ok((request, mut respond))) = connection.accept().await else {
                return;
            };
            let mut body = request.into_body();
            while let Some(Ok(chunk)) = body.data().await {
                let _ = body.flow_control().release_capacity(chunk.len());
            }
            let response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(())
                .unwrap();
            tokio::spawn(async move {
                let Ok(mut send) = respond.send_response(response, false) else {
                    return;
                };
                for chunk in chunks {
                    if send.send_data(chunk, false).is_err() {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                send.send_reset(h2::Reason::INTERNAL_ERROR);
            });
            // Drive the connection while the response task flushes data then resets.
            let _ = connection.accept().await;
        });
        addr
    }

    async fn goaway_server(chunks: Vec<Bytes>) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let Ok(mut connection) = h2::server::handshake(tcp).await else {
                return;
            };
            let Some(Ok((request, mut respond))) = connection.accept().await else {
                return;
            };
            let mut body = request.into_body();
            while let Some(Ok(chunk)) = body.data().await {
                let _ = body.flow_control().release_capacity(chunk.len());
            }
            let response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(())
                .unwrap();
            let Ok(mut send) = respond.send_response(response, false) else {
                return;
            };
            for chunk in chunks {
                if send.send_data(chunk, false).is_err() {
                    return;
                }
            }
            // Flush the response head and data before failing the whole connection.
            let _ = tokio::time::timeout(
                Duration::from_millis(20),
                connection.accept(),
            )
            .await;
            connection.abrupt_shutdown(h2::Reason::INTERNAL_ERROR);
            let _ = connection.accept().await;
        });
        addr
    }

    pub(super) fn native_state(base: &str) -> Arc<AppState> {
        let mut state = crate::tests::make_test_app_state(base, true, 15);
        let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
        let config = Arc::get_mut(&mut slot.config).unwrap();
        config.api_mode = ApiMode::Responses;
        config.models = vec!["Souffle-6.1".into()];
        config.models_raw = models_to_raw(&config.models).unwrap();
        config.souffle_pout = true;
        config.prepend_raw = Some(r#"{"role":"system","content":"must not be injected"}"#.into());
        state
    }

    fn set_read_timeout(state: &mut Arc<AppState>, read_timeout: Duration) {
        let slot = Arc::get_mut(&mut Arc::get_mut(state).unwrap().slots[0]).unwrap();
        Arc::get_mut(&mut slot.config).unwrap().read_timeout = read_timeout;
    }

    fn set_max_retry(state: &mut Arc<AppState>, max_retry: usize) {
        let slot = Arc::get_mut(&mut Arc::get_mut(state).unwrap().slots[0]).unwrap();
        Arc::get_mut(&mut slot.config).unwrap().max_retry = max_retry;
    }

    pub(super) fn request(path: &str, body: &str) -> Request {
        Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::USER_AGENT, "Hermes-local-verification")
            .header("openai-project", "project-local-fixture")
            .header(header::AUTHORIZATION, "Bearer caller-must-not-leak")
            .header(header::CONNECTION, "x-hop-fixture")
            .header("x-hop-fixture", "must-not-leak")
            .body(Body::from(body.to_owned()))
            .unwrap()
    }

    pub(super) fn completed() -> &'static str {
        "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":4,\"input_tokens_details\":{\"cached_tokens\":6},\"output_tokens_details\":{\"reasoning_tokens\":3}}}}\n\n"
    }

    #[tokio::test]
    async fn native_create_policy_preserves_raw_items_and_merges_small_fields() {
        let state = native_state("http://127.0.0.1:1/v1");
        let config = &state.slots[0].config;
        let source = r#"{"input":[ {"type":"reasoning","encrypted_content":"OPAQUE\\\u0041","summary":[]}, {"role":"user","content":"hello"} ],"reasoning":{"effort":"high","context":"all_turns","summary":"auto"},"include":["message.output_text.logprobs","reasoning.encrypted_content"],"store":true,"stream":true,"custom":{"a":1}}"#;
        let map: BTreeMap<String, Box<RawValue>> = serde_json::from_str(source).unwrap();
        let original_input = map["input"].get().to_owned();
        let (prepared, stream) = prepare_payload(map, config, Operation::Create).unwrap();
        assert!(stream);
        assert_eq!(prepared.map["input"].get(), original_input);
        assert_eq!(prepared.map["custom"].get(), r#"{"a":1}"#);
        assert_eq!(prepared.map["store"].get(), "false");
        let reasoning: Value = serde_json::from_str(prepared.map["reasoning"].get()).unwrap();
        assert_eq!(
            reasoning,
            json!({"effort":"high","context":"all_turns","summary":"detailed"})
        );
        let include: Value = serde_json::from_str(prepared.map["include"].get()).unwrap();
        assert_eq!(
            include,
            json!([
                "message.output_text.logprobs",
                "reasoning.encrypted_content"
            ])
        );
        assert!(prepared.spliced_messages.is_none());
        assert!(!prepared.map.contains_key("messages"));
    }

    #[tokio::test]
    async fn auxiliary_operations_do_not_inherit_create_policy_or_preset_injection() {
        let mut state = native_state("http://127.0.0.1:1/v1");
        let cfg = Arc::get_mut(
            &mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0])
                .unwrap()
                .config,
        )
        .unwrap();
        cfg.inject = json!({"reasoning":{"effort":"max"},"include":["reasoning.encrypted_content"],"store":true}).as_object().unwrap().clone();
        cfg.inject_raw = inject_to_raw(&cfg.inject).unwrap();
        for operation in [Operation::Compact, Operation::InputTokens] {
            let map = serde_json::from_str(r#"{"input":"hello","instructions":"rules"}"#).unwrap();
            let (prepared, stream) = prepare_payload(map, cfg, operation).unwrap();
            assert!(!stream);
            for key in ["reasoning", "store", "include"] {
                assert!(!prepared.map.contains_key(key));
            }
            assert_eq!(prepared.map["instructions"].get(), "\"rules\"");
        }
    }

    #[tokio::test]
    async fn stored_context_and_id_only_items_are_rejected_not_erased() {
        let state = native_state("http://127.0.0.1:1/v1");
        for body in [
            r#"{"previous_response_id":"resp_old"}"#,
            r#"{"conversation":"conv_old"}"#,
            r#"{"background":true}"#,
            r#"{"input":[{"type":"item_reference","id":"rs_old"}]}"#,
        ] {
            assert!(prepare_payload(
                serde_json::from_str(body).unwrap(),
                &state.slots[0].config,
                Operation::Create
            )
            .is_err());
        }
        assert!(prepare_payload(
            serde_json::from_str(r#"{"previous_response_id":null,"input":"full history"}"#)
                .unwrap(),
            &state.slots[0].config,
            Operation::Create
        )
        .is_ok());
    }

    #[test]
    fn native_input_is_validated_once_with_a_four_field_probe() {
        let state = native_state("http://127.0.0.1:1/v1");
        let source = r#"{"input":[{"type":"message","id":"msg_full","role":"assistant","content":[],"encrypted_content":"OPAQUE","summary":[]}]}"#;
        for (operation, top_level_passes) in [
            (Operation::Create, 2),
            (Operation::Compact, 1),
            (Operation::InputTokens, 1),
        ] {
            let map: BTreeMap<String, Box<RawValue>> = serde_json::from_str(source).unwrap();
            let original_input = map["input"].get().to_owned();
            reset_validation_counts();
            let (prepared, _) = prepare_payload(map, &state.slots[0].config, operation).unwrap();
            assert_eq!(prepared.map["input"].get(), original_input);
            assert_eq!(
                validation_counts(),
                (top_level_passes, 1, 4),
                "operation {operation:?}: unchanged input must be probed once, retaining only type/id/role/content"
            );
        }
    }

    #[test]
    fn native_item_probe_does_not_revisit_items_before_an_opaque_value() {
        let source = r#"{"input":[{"type":"message","id":"first"},null,{"id":"last"}]}"#;
        let map = serde_json::from_str(source).unwrap();
        reset_validation_counts();
        assert_eq!(
            reject_input_references(&map).unwrap_err(),
            "Stateless Responses cannot resolve item_reference; send the complete item"
        );
        assert_eq!(validation_counts(), (0, 1, 3));
    }

    #[test]
    fn native_item_probe_checks_every_item_without_rewriting_opaque_values() {
        // An array may contain values which can't be deserialized into a
        // typed probe. They must not mask references in other positions.
        let opaque = [
            r#"null"#,
            r#"[1,{"id":"nested"}]"#,
            r#"1e400"#,
            r#""\ud800""#,
            r#"{"type":1e400,"id":"opaque"}"#,
            r#"{"type":"item_reference","type":"message","id":"m"}"#,
            r#"{"content":{"id":"nested"},"role":null,"id":null}"#,
        ];
        let reference = r#"{"type":null,"i\u0064":"late"}"#;
        for raw in opaque {
            let complete = r#"{"id":"x","role":"assistant","content":[]}"#;
            let valid = format!("[ {complete}, {raw}, {complete} ]");
            let map = BTreeMap::from([("input".to_owned(), RawValue::from_string(valid.clone()).unwrap())]);
            assert_eq!(reject_input_references(&map), Ok(()), "{raw}");
            assert_eq!(map["input"].get(), valid);
            for items in [format!("[{raw},{reference}]"), format!("[{reference},{raw}]")] {
                let map = BTreeMap::from([("input".to_owned(), RawValue::from_string(items).unwrap())]);
                assert_eq!(
                    reject_input_references(&map).unwrap_err(),
                    "Stateless Responses cannot resolve item_reference; send the complete item",
                    "opaque sibling {raw}"
                );
            }
        }
    }

    #[test]
    fn native_item_probe_preserves_reference_policy_and_tolerates_opaque_items() {
        let state = native_state("http://127.0.0.1:1/v1");
        for body in [
            r#"{"input":[{"type":"item_reference","id":"rs_old"}]}"#,
            r#"{"input":[{"type":"item\u005freference","id":"rs_old"}]}"#,
            r#"{"input":[{"\u0074ype":"item_reference","i\u0064":"rs_old"}]}"#,
            r#"{"input":[{"id":"rs_old"}]}"#,
            r#"{"input":[{"id":"rs_old","type":null}]}"#,
        ] {
            assert!(
                prepare_payload(
                    serde_json::from_str(body).unwrap(),
                    &state.slots[0].config,
                    Operation::Create,
                )
                .is_err(),
                "reference must be rejected: {body}"
            );
        }
        for body in [
            r#"{"input":[null,7,true,"item_reference",[]]}"#,
            r#"{"input":[{"id":"msg_full","role":"assistant","content":"complete"}]}"#,
            r#"{"input":[{"id":"msg_full","type":null,"role":"assistant","content":[]}]}"#,
            r#"{"input":[{"id":"rs_opaque","type":7,"encrypted_content":"OPAQUE"}]}"#,
            r#"{"input":[{"id":"msg_full","r\u006fle":"assistant","con\u0074ent":[]}]}"#,
        ] {
            assert!(
                prepare_payload(
                    serde_json::from_str(body).unwrap(),
                    &state.slots[0].config,
                    Operation::Create,
                )
                .is_ok(),
                "opaque/complete item must remain accepted: {body}"
            );
        }
    }

    #[test]
    fn native_injected_stored_context_is_still_rejected() {
        for (key, value) in [
            ("previous_response_id", json!("resp_injected")),
            ("conversation", json!("conv_injected")),
            ("background", json!(true)),
        ] {
            let mut state = native_state("http://127.0.0.1:1/v1");
            let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
            let config = Arc::get_mut(&mut slot.config).unwrap();
            config.inject.insert(key.into(), value);
            config.inject_raw = inject_to_raw(&config.inject).unwrap();
            reset_validation_counts();
            assert!(prepare_payload(
                serde_json::from_str(r#"{"input":"complete history"}"#).unwrap(),
                config,
                Operation::Create,
            )
            .is_err());
            assert_eq!(validation_counts().0, 2);
        }
    }

    #[test]
    fn responses_preset_allows_key_round_robin_but_keeps_model_and_base_fixed() {
        let base = json!({"model":"gpt-fixture","key_env":"FIXTURE_KEY","upstream_bases":["https://example.test/v1"],"api_mode":"responses"});
        assert_eq!(
            Preset::from_value("native", &base).unwrap().api_mode,
            ApiMode::Responses
        );
        let mut rotating = base.clone();
        rotating["key_env"] = json!(["KEY_ONE", "KEY_TWO", "KEY_THREE"]);
        let preset = Preset::from_value("native", &rotating)
            .expect("Responses presets must accept multiple API keys");
        assert_eq!(preset.key_envs, ["KEY_ONE", "KEY_TWO", "KEY_THREE"]);
        rotating["api_mode"] = json!("messages");
        assert!(Preset::from_value("messages", &rotating)
            .unwrap_err()
            .contains("exactly one"));
        rotating["api_mode"] = json!("responses");
        rotating["key_env"] = json!([]);
        assert!(Preset::from_value("native", &rotating)
            .unwrap_err()
            .contains("key_env"));
        for (field, value) in [
            ("model", json!(["gpt-one", "gpt-two"])),
            (
                "upstream_bases",
                json!(["https://one.test/v1", "https://two.test/v1"]),
            ),
        ] {
            let mut changed = base.clone();
            changed[field] = value;
            assert!(Preset::from_value("native", &changed)
                .unwrap_err()
                .contains("exactly one"));
        }
        let mut default = base;
        default.as_object_mut().unwrap().remove("api_mode");
        assert_eq!(
            Preset::from_value("chat", &default).unwrap().api_mode,
            ApiMode::ChatCompletions
        );
    }

    #[test]
    fn responses_example_uses_exact_souffle_model() {
        let example: Value = serde_json::from_str(include_str!("../config.json.example")).unwrap();
        let preset = Preset::from_value("gpt-6.1-sol", &example["presets"]["gpt-6.1-sol"])
            .unwrap();
        assert_eq!(preset.api_mode, ApiMode::Responses);
        assert_eq!(preset.models, ["Souffle-6.1"]);
    }

    #[tokio::test]
    async fn native_endpoint_prefixes_and_queries_are_shared_by_h2_and_h3() {
        let base = "https://example.test/custom/v1/";
        let clients = [
            UpstreamClient::H2(
                H2Client::new(base, Duration::from_secs(1), Duration::ZERO, true).unwrap(),
            ),
            UpstreamClient::H3(H3Client::new(base, Duration::from_secs(1), true).unwrap()),
        ];
        for client in clients {
            for (incoming, expected) in [
                ("/v1/responses", "/custom/v1/responses"),
                ("/v1/responses/compact", "/custom/v1/responses/compact"),
                (
                    "/v1/responses/input_tokens",
                    "/custom/v1/responses/input_tokens",
                ),
            ] {
                let source = request(&format!("{incoming}?fixture=1"), "{}");
                let options = RequestOptions::capture(&source);
                let uri = options.uri(client.current_target()).unwrap();
                assert_eq!(uri.path(), expected);
                assert_eq!(uri.query(), Some("fixture=1"));
                assert_eq!(uri.host(), Some("example.test"));
            }
        }
    }

    #[test]
    fn native_sse_complete_lines_do_not_copy_transport_bytes() {
        let first = br#"{"type":"response.output_text.delta","#;
        let second = br#""delta":"token"}"#;
        for ending in ["\n", "\r", "\r\n"] {
            let event = format!(
                "data: {}{ending}data: {}{ending}{ending}",
                std::str::from_utf8(first).unwrap(),
                std::str::from_utf8(second).unwrap(),
            );
            let mut observation = Observation::default();
            assert!(observation.feed(event.as_bytes(), 4096));
            assert_eq!(
                observation.copied_line_bytes, 0,
                "complete {ending:?} lines must be observed directly from the input chunk"
            );
            assert_eq!(observation.copied_data_bytes, first.len() + second.len());
            assert!(!observation.malformed);
        }
    }

    #[test]
    fn native_sse_event_data_allocation_is_reused_after_synchronous_metadata_use() {
        let delta = br#"{"type":"response.output_text.delta","delta":"token","opaque":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}"#;
        let completed = br#"{"type":"response.completed","response":{"status":"completed"}}"#;
        for ending in ["\n", "\r", "\r\n"] {
            let first = format!("data: {}{ending}{ending}", std::str::from_utf8(delta).unwrap());
            let second = format!(
                "data: {}{ending}{ending}",
                std::str::from_utf8(completed).unwrap()
            );
            let mut observation = Observation::default();
            assert!(observation.feed(first.as_bytes(), 4096));
            let capacity = observation.data.capacity();
            let pointer = observation.data.as_ptr();
            assert!(capacity >= delta.len());
            assert!(observation.data.is_empty());
            assert!(!observation.feed(second.as_bytes(), 4096));
            assert_eq!(observation.terminal, Terminal::Completed);
            assert_eq!(observation.data.capacity(), capacity);
            assert_eq!(observation.data.as_ptr(), pointer);
            assert!(observation.data.is_empty());
            assert_eq!(observation.copied_data_bytes, delta.len() + completed.len());
        }
    }

    #[test]
    fn native_sse_every_two_chunk_split_preserves_multiline_events() {
        for ending in ["\n", "\r", "\r\n"] {
            let source = format!(
                "data: {{\"type\":\"response.output_text.delta\",{ending}data: \"delta\":\"token\"}}{ending}{ending}data: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\",\"usage\":{{\"input_tokens\":9,\"output_tokens\":2}}}}}}{ending}{ending}"
            );
            for split in 0..=source.len() {
                let mut observation = Observation::default();
                let generated = observation.feed(&source.as_bytes()[..split], 4096);
                let generated = observation.feed(&source.as_bytes()[split..], 4096) || generated;
                assert!(generated, "ending {ending:?}, split {split}");
                assert_eq!(observation.terminal, Terminal::Completed);
                assert_eq!(observation.usage.as_ref().unwrap().prompt_tokens, Some(9));
                assert!(!observation.malformed, "ending {ending:?}, split {split}");
                assert!(observation.buffer.is_empty());
                assert!(observation.data.is_empty());
            }
        }
    }

    #[test]
    fn native_sse_event_limit_is_independent_of_transport_chunks() {
        for ending in ["\n", "\r\n", "\r"] {
            let first = format!("data: {{\"type\":\"future.event\",{ending}data: \"text\":\"opaque\"}}{ending}{ending}");
            let last = format!("data: {{\"type\":\"response.completed\"}}{ending}{ending}");
            let source = format!("{first}{last}");
            let limit = first.len().max(last.len());
            for size in 1..=source.len() {
                let mut observation = Observation::default();
                for chunk in source.as_bytes().chunks(size) {
                    observation.feed(chunk, limit);
                }
                assert!(!observation.malformed, "ending {ending:?}, chunk size {size}");
                assert_eq!(observation.terminal, Terminal::Completed);
            }
            for size in 1..=source.len() {
                let mut observation = Observation::default();
                for chunk in source.as_bytes().chunks(size) {
                    observation.feed(chunk, 16);
                }
                assert!(observation.malformed);
            }
        }
    }

    #[test]
    fn native_sse_ttft_observes_only_nonempty_delta_after_fragment_completion() {
        let stats = ProxyStats::new();
        let start = Instant::now();
        let timing = FirstTokenTiming::new(start);
        let mut observation = Observation::default();
        assert!(!observation.feed(b"data: {\"type\":\"response.created\"}\n\n", 4096));
        assert!(!observation.feed(
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"\"}\n\n",
            4096
        ));
        let event = b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"token\"}\n\n";
        let split = event.len() / 2;
        assert!(!observation.feed(&event[..split], 4096));
        let received_at = start + Duration::from_millis(90);
        assert!(observation.feed(&event[split..], 4096));
        assert_eq!(timing.record_at(received_at), Some(0.09));
        assert!(!observation.feed(
            b"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n",
            4096
        ));
        assert_eq!(observation.terminal, Terminal::Completed);
        assert_eq!(stats.ttft_samples.load(Ordering::Relaxed), 0);
        timing.commit(&stats);
        assert_eq!(stats.ttft_samples.load(Ordering::Relaxed), 1);
        assert_eq!(stats.total_ttft_us.load(Ordering::Relaxed), 90_000);
    }

    #[tokio::test]
    async fn native_oversized_sse_chunk_is_rejected_before_forwarding() {
        let wire = format!(
            "data: {{\"type\":\"future.event\",\"text\":\"{}\"}}\n\n",
            "x".repeat(256)
        );
        let (addr, _) = server(Reply {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            chunks: vec![Bytes::from(wire)],
        })
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        Arc::get_mut(
            &mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0])
                .unwrap()
                .config,
        )
        .unwrap()
        .max_body_bytes = 64;
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        let mut body = response.into_body().into_data_stream();
        assert!(matches!(body.next().await, Some(Err(_))));
        drop(body);
        assert_eq!(state.stats.total_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.semaphore.available_permits(), 20);
    }

    #[tokio::test]
    async fn native_nullable_usage_details_preserve_terminal_and_wire_bytes() {
        let body = r#"{"status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":4,"input_tokens_details":null,"output_tokens_details":null}}"#;
        for stream in [false, true] {
            let wire = if stream {
                format!("data: {{\"type\":\"response.completed\",\"response\":{body}}}\n\n")
            } else {
                body.to_owned()
            };
            let (addr, _) = server(Reply {
                status: 200,
                headers: vec![(
                    "content-type",
                    if stream {
                        "text/event-stream"
                    } else {
                        "application/json"
                    },
                )],
                chunks: vec![Bytes::from(wire.clone())],
            })
            .await;
            let state = native_state(&format!("http://{addr}/v1"));
            let response = handle_chat_completions(
                State(state.clone()),
                request(
                    "/v1/responses",
                    &format!(r#"{{"input":"hello","stream":{stream}}}"#),
                ),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
                wire
            );
            assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 1);
            assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
            assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 0);
            assert_eq!(state.stats.total_tokens_prompt.load(Ordering::Relaxed), 10);
            assert_eq!(
                state.stats.total_tokens_completion.load(Ordering::Relaxed),
                4
            );
        }
    }

    #[tokio::test]
    async fn native_implicit_item_references_are_rejected_before_dispatch() {
        let (addr, captured) = server(Reply {
            status: 200,
            headers: vec![("content-type", "application/json")],
            chunks: vec![Bytes::from_static(br#"{"status":"completed"}"#)],
        })
        .await;
        let state = native_state(&format!("http://{addr}/v1"));
        for body in [
            r#"{"input":[{"id":"msg_old"}]}"#,
            r#"{"input":[{"id":"rs_old","type":null}]}"#,
        ] {
            let response =
                handle_chat_completions(State(state.clone()), request("/v1/responses", body)).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
        }
        assert!(captured.lock().unwrap().is_empty());
        let source = r#"{"input":[ {"id":"msg_full","role":"assistant","content":"hello"}, {"id":"rs_full","type":"reasoning","encrypted_content":"OPAQUE","summary":[]} ]}"#;
        let map: BTreeMap<String, Box<RawValue>> = serde_json::from_str(source).unwrap();
        let original = map["input"].get().to_owned();
        let (payload, _) = prepare_payload(map, &state.slots[0].config, Operation::Create).unwrap();
        assert_eq!(payload.map["input"].get(), original);
    }

    #[test]
    fn native_sse_observer_handles_fragmentation_crlf_multiline_and_unknown_events() {
        for ending in ["\n", "\r\n", "\r"] {
            let source = format!("event: unknown{ending}data: {{\"type\":\"new.future.event\",\"text\":\"response.completed [DONE]\"}}{ending}{ending}event: response.completed{ending}data: {{\"type\":\"response.completed\",{ending}data: \"response\":{{\"status\":\"completed\",\"usage\":{{\"input_tokens\":9,\"output_tokens\":2}}}}}}{ending}{ending}");
            let mut observation = Observation::default();
            for byte in source.bytes() {
                observation.feed(&[byte], 4096);
            }
            assert_eq!(observation.terminal, Terminal::Completed);
            assert_eq!(observation.usage.unwrap().prompt_tokens, Some(9));
            assert!(!observation.malformed);
        }
        let mut observation = Observation::default();
        observation.feed(
            b"data: {\"type\":\"future\",\"text\":\"response.completed\"}\n\n",
            1024,
        );
        assert_eq!(observation.terminal, Terminal::Pending);
        observation.feed(&[b'x'; 1025], 1024);
        assert!(observation.malformed);
    }

    #[tokio::test]
    async fn native_errors_preserve_final_envelope_and_obey_status_retry_budget() {
        for (status, code) in [
            (400, "invalid_encrypted_content"),
            (404, "not_found"),
            (429, "rate_limit_exceeded"),
            (500, "server_error"),
            (524, "provider_timeout"),
        ] {
            let body = format!(
                r#"{{"error":{{"message":"provider detail","type":"invalid_request_error","code":"{code}","param":"input[0].encrypted_content"}}}}"#
            );
            let (addr, captured) = server(Reply {
                status,
                headers: vec![
                    ("content-type", "application/json"),
                    ("retry-after", "17"),
                    ("x-request-id", "req-native-fixture"),
                ],
                chunks: vec![Bytes::from(body.clone())],
            })
            .await;
            let mut state = native_state(&format!("http://{addr}/v1"));
            let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
            Arc::get_mut(&mut slot.config).unwrap().max_retry = 2;
            let response = handle_chat_completions(
                State(state.clone()),
                request("/v1/responses", r#"{"input":"hello","stream":true}"#),
            )
            .await;
            assert_eq!(response.status().as_u16(), status);
            assert_eq!(response.headers()["retry-after"], "17");
            assert_eq!(response.headers()["x-request-id"], "req-native-fixture");
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
                body
            );
            let records = captured.lock().unwrap();
            let expected_attempts = if crate::is_retryable_native_upstream_status(status) { 2 } else { 1 };
            assert_eq!(records.len(), expected_attempts, "native status {status}");
            for record in records.iter() {
                assert_eq!(record.path, records[0].path);
                assert_eq!(record.body, records[0].body);
                assert_eq!(record.headers[header::AUTHORIZATION], records[0].headers[header::AUTHORIZATION]);
            }
            assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 0);
            assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
            assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 0);
            assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
            assert_eq!(state.semaphore.available_permits(), 20);
        }
    }

    #[tokio::test]
    async fn native_tool_only_stream_is_verbatim_and_does_not_run_chat_guards() {
        let unknown="event: future.event\ndata: {\"type\":\"future.event\",\"encrypted_content\":\"OPAQUE-consoleconsoleconsole\"}\n\n";
        let call = r#"{"id":"fc_fixture","type":"function_call","call_id":"call_fixture","name":"read_file","arguments":"{}","status":"completed"}"#;
        let tool_event = format!("event: response.output_item.done\ndata: {{\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{call}}}\n\n");
        let final_event = completed().replace("\"output\":[]", &format!("\"output\":[{call}]"));
        let wire = format!("{unknown}{tool_event}{final_event}");
        let chunks = wire
            .as_bytes()
            .chunks(7)
            .map(Bytes::copy_from_slice)
            .collect();
        let (addr, captured) = server(Reply {
            status: 200,
            headers: vec![
                ("content-type", "text/event-stream"),
                ("x-request-id", "req-native-fixture"),
            ],
            chunks,
        })
        .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response=handle_chat_completions(State(state.clone()),request("/v1/responses?fixture=1",r#"{"input":[ {"type":"reasoning","encrypted_content":"OPAQUE\\\u0041","summary":[]}, {"type":"function_call","call_id":"call_prior","name":"read_file","arguments":"{}"}, {"type":"function_call_output","call_id":"call_prior","output":"fixture result"} ],"stream":true}"#)).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap(),
            wire
        );
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].path, "/v1/responses?fixture=1");
        assert_eq!(
            records[0].headers[header::USER_AGENT],
            "Hermes-local-verification"
        );
        assert_eq!(
            records[0].headers["openai-project"],
            "project-local-fixture"
        );
        assert_eq!(records[0].headers[header::AUTHORIZATION], "Bearer sk-test");
        assert_eq!(records[0].headers[header::ACCEPT_ENCODING], "identity");
        assert!(!records[0].headers.contains_key("x-hop-fixture"));
        let body: Value = serde_json::from_slice(&records[0].body).unwrap();
        assert!(body.get("messages").is_none());
        assert_eq!(body["input"][0]["encrypted_content"], "OPAQUE\\A");
        assert_eq!(body["input"][1]["call_id"], "call_prior");
        assert_eq!(
            body["input"][2],
            json!({"type":"function_call_output","call_id":"call_prior","output":"fixture result"})
        );
        assert_eq!(body["store"], false);
        assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.stats.total_tokens_prompt.load(Ordering::Relaxed), 10);
        assert_eq!(
            state.stats.total_tokens_completion.load(Ordering::Relaxed),
            4
        );
        assert_eq!(
            state.stats.total_tokens_reasoning.load(Ordering::Relaxed),
            3
        );
        assert_eq!(state.stats.total_tokens_cached.load(Ordering::Relaxed), 6);
        assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_ready_burst_coalesces_stops_at_terminal_and_reuses_idle_timer() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};
        let mut steps: Vec<(Bytes, Duration)> = (0..24)
            .map(|index| {
                (
                    Bytes::from(format!(
                        "data: {{\"type\":\"future.event\",\"index\":{index}}}\n\n"
                    )),
                    Duration::ZERO,
                )
            })
            .collect();
        let mut expected: Vec<u8> = steps
            .iter()
            .flat_map(|(chunk, _)| chunk.iter().copied())
            .collect();
        let terminal = Bytes::from_static(completed().as_bytes());
        expected.extend_from_slice(&terminal);
        steps.push((terminal, Duration::ZERO));
        steps.push((
            Bytes::from_static(b"data: {\"type\":\"future.after_terminal\"}\n\n"),
            Duration::ZERO,
        ));
        let (addr, _, _, _) =
            spawn_mock_h2_server(vec![MockUpstreamReply::StreamDelayedSchedule { steps }]).await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        // Let every upstream frame become ready before the downstream polls.
        tokio::time::sleep(Duration::from_millis(50)).await;
        reset_native_idle_timer_count();
        let mut body = response.into_body().into_data_stream();
        let first = body.next().await.unwrap().unwrap();
        assert_eq!(first.as_ref(), expected.as_slice());
        assert!(body.next().await.is_none());
        drop(body);
        assert_eq!(native_idle_timer_count(), 1);
        assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
        assert_eq!(state.stats.total_bytes.load(Ordering::Relaxed), expected.len() as u64);
        assert_eq!(state.stats.total_chunks.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn native_ready_drain_does_not_wait_across_pending() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};
        let first = Bytes::from_static(
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"a\"}\n\n",
        );
        let second = Bytes::from_static(
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"b\"}\n\n",
        );
        let terminal = Bytes::from_static(completed().as_bytes());
        let (addr, _, _, _) = spawn_mock_h2_server(vec![
            MockUpstreamReply::StreamDelayedSchedule {
                steps: vec![
                    (first.clone(), Duration::ZERO),
                    (second.clone(), Duration::from_millis(80)),
                    (terminal.clone(), Duration::ZERO),
                ],
            },
        ])
        .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response = handle_chat_completions(
            State(state),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        let mut body = response.into_body().into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap(), first);
        let rest = axum::body::to_bytes(
            axum::body::Body::from_stream(body),
            4096,
        )
        .await
        .unwrap();
        let mut expected = second.to_vec();
        expected.extend_from_slice(&terminal);
        assert_eq!(rest.as_ref(), expected.as_slice());
    }

    #[tokio::test]
    async fn native_ready_drain_preserves_fragmented_ttft_after_delayed_downstream_polling() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};
        let first = Bytes::from_static(
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hel",
        );
        let second = Bytes::from_static(b"lo\"}\n\n");
        let terminal = Bytes::from_static(completed().as_bytes());
        let mut expected = first.to_vec();
        expected.extend_from_slice(&second);
        expected.extend_from_slice(&terminal);
        let (addr, _, _, _) = spawn_mock_h2_server(vec![
            MockUpstreamReply::StreamDelayedSchedule {
                steps: vec![
                    (first, Duration::ZERO),
                    (second, Duration::from_millis(60)),
                    (terminal, Duration::ZERO),
                ],
            },
        ])
        .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let started = Instant::now();
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        let response_ready_us = started.elapsed().as_micros() as u64;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut body = response.into_body().into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap().as_ref(), expected.as_slice());
        assert!(body.next().await.is_none());
        drop(body);
        assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 1);
        let measured_ttft_us = state.stats.total_ttft_us.load(Ordering::Relaxed);
        assert!(
            measured_ttft_us <= response_ready_us + 20_000,
            "TTFT {measured_ttft_us}us should precede response handoff at {response_ready_us}us"
        );
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_pinned_idle_timer_uses_exact_deadline_across_real_stalls() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};
        let first = Bytes::from_static(b"data: {\"type\":\"future.first\"}\n\n");
        let second = Bytes::from_static(b"data: {\"type\":\"future.second\"}\n\n");
        let terminal = Bytes::from_static(completed().as_bytes());
        let mut expected = first.to_vec();
        expected.extend_from_slice(&second);
        expected.extend_from_slice(&terminal);
        let (addr, _, _, _) = spawn_mock_h2_server(vec![
            MockUpstreamReply::StreamDelayedSchedule {
                steps: vec![
                    (first, Duration::ZERO),
                    (second, Duration::from_millis(700)),
                    (terminal, Duration::from_millis(1450)),
                ],
            },
        ])
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        set_read_timeout(&mut state, Duration::from_secs(2));
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        reset_native_idle_timer_count();
        let body = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        assert_eq!(body.as_ref(), expected.as_slice());
        assert_eq!(native_idle_timer_count(), 1);
        assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_pinned_idle_timer_times_out_a_real_stall() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};
        let first = Bytes::from_static(b"data: {\"type\":\"future.first\"}\n\n");
        let terminal = Bytes::from_static(completed().as_bytes());
        let (addr, _, _, _) = spawn_mock_h2_server(vec![
            MockUpstreamReply::StreamDelayedSchedule {
                steps: vec![
                    (first.clone(), Duration::ZERO),
                    (terminal, Duration::from_millis(150)),
                ],
            },
        ])
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        set_read_timeout(&mut state, Duration::from_millis(40));
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        reset_native_idle_timer_count();
        let mut body = response.into_body().into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap(), first);
        assert!(body.next().await.unwrap().is_err());
        assert!(body.next().await.is_none());
        drop(body);
        assert_eq!(native_idle_timer_count(), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.semaphore.available_permits(), 20);
    }

    #[tokio::test]
    async fn native_post_drain_eof_is_deferred_until_bytes_yield() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};
        let first = Bytes::from_static(b"data: {\"type\":\"future.first\"}\n\n");
        let (addr, _, _, _) = spawn_mock_h2_server(vec![MockUpstreamReply::StreamChunks {
            chunks: vec![first.clone()],
            delay_ms: 0,
        }])
        .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        reset_native_idle_timer_count();
        let mut body = response.into_body().into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap(), first);
        assert!(body.next().await.unwrap().is_err());
        assert!(body.next().await.is_none());
        drop(body);
        assert_eq!(native_idle_timer_count(), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.total_bytes.load(Ordering::Relaxed), first.len() as u64);
    }

    #[tokio::test]
    async fn native_post_drain_reset_is_deferred_until_bytes_yield() {
        let first = Bytes::from_static(b"data: {\"type\":\"future.first\"}\n\n");
        let addr = resetting_server(vec![first.clone()]).await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        reset_native_idle_timer_count();
        let mut body = response.into_body().into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap(), first);
        assert!(body.next().await.unwrap().is_err());
        assert!(body.next().await.is_none());
        drop(body);
        assert_eq!(native_idle_timer_count(), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.total_bytes.load(Ordering::Relaxed), first.len() as u64);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.semaphore.available_permits(), 20);
    }

    #[tokio::test]
    async fn native_post_drain_connection_error_invalidates_on_downstream_cancellation() {
        for drop_after_data in [false, true] {
            let first = Bytes::from_static(b"data: {\"type\":\"future.first\"}\n\n");
            let addr = goaway_server(vec![first.clone()]).await;
            let state = native_state(&format!("http://{addr}/v1"));
            let response = handle_chat_completions(
                State(state.clone()),
                request("/v1/responses", r#"{"input":"hello","stream":true}"#),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            tokio::time::sleep(Duration::from_millis(50)).await;
            reset_native_invalidation_counts();
            let mut body = response.into_body().into_data_stream();
            assert_eq!(body.next().await.unwrap().unwrap(), first);
            if drop_after_data {
                drop(body);
            } else {
                // The connection error remains deferred until after the data frame.
                assert!(body.next().await.unwrap().is_err());
                assert!(body.next().await.is_none());
                drop(body);
            }
            assert_eq!(
                native_invalidation_counts(),
                (0, 1),
                "drop_after_data={drop_after_data}: connection failure must evict exactly once"
            );
            assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
            assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
            assert_eq!(state.semaphore.available_permits(), 20);
        }
    }

    #[tokio::test]
    async fn native_ttft_counts_fragmented_generation_delta_once() {
        let wire = concat!(
            "data: {\"type\":\"response.created\"}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"\"}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
        );
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};
        let split = wire.find("hello").unwrap() + 2;
        let (addr, _, _, _) =
            spawn_mock_h2_server(vec![MockUpstreamReply::StreamDelayedSchedule {
                steps: vec![
                    (
                        Bytes::copy_from_slice(&wire.as_bytes()[..split]),
                        Duration::ZERO,
                    ),
                    (
                        Bytes::copy_from_slice(&wire.as_bytes()[split..]),
                        Duration::from_millis(100),
                    ),
                ],
            }])
            .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response = handle_chat_completions(
            State(state.clone()),
            request(
                "/v1/responses",
                r#"{"input":"hello","stream":true,"model":"not-the-provider-model"}"#,
            ),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
            wire
        );
        assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 1);
        assert!(state.stats.total_ttft_us.load(Ordering::Relaxed) >= 90_000);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_failed_before_first_generated_delta_retries_with_existing_budget() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};

        let failed = Bytes::from_static(
            b"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"provider_specific_unknown\",\"message\":\"transient failure\"}}}\n\n",
        );
        let completed = Bytes::from_static(completed().as_bytes());
        let (addr, attempts, _, _) = spawn_mock_h2_server(vec![
            MockUpstreamReply::StreamChunks {
                chunks: vec![failed],
                delay_ms: 0,
            },
            MockUpstreamReply::StreamChunks {
                chunks: vec![completed.clone()],
                delay_ms: 0,
            },
        ])
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        set_max_retry(&mut state, 2);

        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), completed.as_ref());
        assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_response_failed_is_forwarded_when_attempt_budget_is_exhausted() {
        let failed = Bytes::from_static(
            b"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\"}}\n\n",
        );
        let (addr, captured) = server(Reply {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            chunks: vec![failed.clone()],
        })
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        set_max_retry(&mut state, 1);

        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        assert_eq!(captured.lock().unwrap().len(), 1);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
            failed
        );
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn native_retry_prefix_limit_releases_stream_without_replaying() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};

        let mut prefix = Vec::new();
        while prefix.len() <= 32 * 1024 {
            prefix.extend_from_slice(b": pre-token metadata\n\n");
        }
        let prefix = Bytes::from(prefix);
        let failed = Bytes::from_static(
            b"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\"}}\n\n",
        );
        let (addr, attempts, _, _) = spawn_mock_h2_server(vec![
            MockUpstreamReply::StreamChunks {
                chunks: vec![prefix.clone(), failed.clone()],
                delay_ms: 0,
            },
            MockUpstreamReply::StreamChunks {
                chunks: vec![Bytes::from_static(completed().as_bytes())],
                delay_ms: 0,
            },
        ])
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        set_max_retry(&mut state, 2);

        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let mut expected = prefix.to_vec();
        expected.extend_from_slice(&failed);
        assert_eq!(body.as_ref(), expected.as_slice());
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn native_incomplete_before_first_generated_delta_is_not_retried() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};

        let incomplete = Bytes::from_static(
            b"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\"}}\n\n",
        );
        let (addr, attempts, _, _) = spawn_mock_h2_server(vec![
            MockUpstreamReply::StreamDelayedSchedule {
                steps: vec![(incomplete.clone(), Duration::from_millis(75))],
            },
            MockUpstreamReply::StreamChunks {
                chunks: vec![Bytes::from_static(completed().as_bytes())],
                delay_ms: 0,
            },
        ])
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        set_max_retry(&mut state, 2);
        let started = Instant::now();

        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        assert!(started.elapsed() >= Duration::from_millis(50));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
            incomplete
        );
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn native_stream_releases_prefix_at_first_generated_delta_before_completion() {
        use crate::tests::{spawn_mock_h2_server, MockUpstreamReply};

        let metadata = Bytes::from_static(b"data: {\"type\":\"response.created\"}\n\n");
        let delta = Bytes::from_static(
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"first\"}\n\n",
        );
        let terminal = Bytes::from_static(completed().as_bytes());
        let (addr, attempts, _, _) =
            spawn_mock_h2_server(vec![MockUpstreamReply::StreamDelayedSchedule {
                steps: vec![
                    (metadata.clone(), Duration::ZERO),
                    (delta.clone(), Duration::from_millis(75)),
                    (terminal.clone(), Duration::from_millis(350)),
                ],
            }])
            .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let started = Instant::now();

        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        let header_delay = started.elapsed();
        assert!(
            header_delay >= Duration::from_millis(50),
            "proxy returned before observing the first generated delta"
        );
        assert!(
            header_delay < Duration::from_millis(250),
            "proxy waited for terminal completion instead of releasing at first generated delta"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let mut expected = metadata.to_vec();
        expected.extend_from_slice(&delta);
        expected.extend_from_slice(&terminal);
        assert_eq!(body.as_ref(), expected.as_slice());
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_failed_incomplete_and_error_terminals_are_forwarded_but_not_successes() {
        for kind in ["response.failed", "response.incomplete", "error"] {
            let wire=format!("data: {{\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}}\n\nevent: {kind}\ndata: {{\"type\":\"{kind}\",\"response\":{{\"status\":\"failed\"}}}}\n\n");
            let (addr, captured) = server(Reply {
                status: 200,
                headers: vec![("content-type", "text/event-stream")],
                chunks: vec![Bytes::from(wire.clone())],
            })
            .await;
            let state = native_state(&format!("http://{addr}/v1"));
            let response = handle_chat_completions(
                State(state.clone()),
                request("/v1/responses", r#"{"input":"hello","stream":true}"#),
            )
            .await;
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
                wire
            );
            assert_eq!(captured.lock().unwrap().len(), 1, "do not replay after a generated delta");
            assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 0);
            assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
            assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn native_eof_without_a_complete_terminal_event_breaks_transfer() {
        for wire in [
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
            "data: {\"type\":\"response.completed\"}",
        ] {
            let (addr, _) = server(Reply {
                status: 200,
                headers: vec![("content-type", "text/event-stream")],
                chunks: vec![Bytes::copy_from_slice(wire.as_bytes())],
            })
            .await;
            let state = native_state(&format!("http://{addr}/v1"));
            let response = handle_chat_completions(
                State(state.clone()),
                request("/v1/responses", r#"{"input":"hello","stream":true}"#),
            )
            .await;
            assert!(axum::body::to_bytes(response.into_body(), 4096)
                .await
                .is_err());
            assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 0);
            assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
            assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
            assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn native_buffered_response_and_auxiliary_bodies_stay_opaque() {
        for (path, body) in [
            (
                "/responses",
                r#"{"status":"completed","output":[{"type":"reasoning","encrypted_content":"OPAQUE"}],"unknown":{"x":1}}"#,
            ),
            (
                "/responses/compact",
                r#"{"object":"response.compaction","output":[{"type":"compaction","encrypted_content":"OPAQUE"}]}"#,
            ),
            (
                "/responses/input_tokens",
                r#"{"object":"response.input_tokens","input_tokens":123}"#,
            ),
        ] {
            let (addr, captured) = server(Reply {
                status: 200,
                headers: vec![("content-type", "application/json")],
                chunks: vec![Bytes::from_static(body.as_bytes())],
            })
            .await;
            let state = native_state(&format!("http://{addr}/v1"));
            let response = handle_chat_completions(
                State(state.clone()),
                request(path, r#"{"input":"hello"}"#),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
                body
            );
            assert_eq!(state.stats.ttft_samples.load(Ordering::Relaxed), 0);
            let records = captured.lock().unwrap();
            assert_eq!(records[0].path, format!("/v1{path}"));
            let payload: Value = serde_json::from_slice(&records[0].body).unwrap();
            if path != "/responses" {
                assert!(payload.get("store").is_none());
                assert!(payload.get("include").is_none());
            }
        }
    }

    #[tokio::test]
    async fn native_mode_mismatch_and_stored_operations_are_explicit() {
        let chat = crate::tests::make_test_app_state("http://127.0.0.1:1/v1", false, 1);
        assert_eq!(
            handle_chat_completions(
                State(chat.clone()),
                request("/v1/responses", r#"{"input":"hello"}"#)
            )
            .await
            .status(),
            StatusCode::BAD_REQUEST
        );
        let native = native_state("http://127.0.0.1:1/v1");
        assert_eq!(
            handle_chat_completions(
                State(native.clone()),
                request("/v1/chat/completions", r#"{"messages":[]}"#)
            )
            .await
            .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(chat.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(native.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(chat.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(native.stats.active_requests.load(Ordering::Relaxed), 0);
        let stored = Request::builder()
            .uri("/v1/responses/resp_old")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            handle_fallback(stored).await.status(),
            StatusCode::BAD_REQUEST
        );
        let unknown = Request::builder()
            .method(Method::POST)
            .uri("/v1/responses/typo")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            handle_fallback(unknown).await.status(),
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn native_unpolled_body_drop_releases_permit_and_active_guard() {
        let (addr, _) = server(Reply {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            chunks: vec![Bytes::from_static(completed().as_bytes())],
        })
        .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 1);
        assert_eq!(state.semaphore.available_permits(), 19);
        drop(response);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.semaphore.available_permits(), 20);
        assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_local_failures_count_once_and_response_headers_strip_hops() {
        for body in ["[]", r#"{"previous_response_id":"resp_old"}"#] {
            let state = native_state("http://127.0.0.1:1/v1");
            let response =
                handle_chat_completions(State(state.clone()), request("/v1/responses", body)).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
            assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        }
        let state = native_state("http://127.0.0.1:1/v1");
        let mut headers = HeaderMap::new();
        headers.insert(header::CONNECTION, HeaderValue::from_static("x-hidden-hop"));
        headers.insert("x-hidden-hop", HeaderValue::from_static("remove"));
        headers.insert("keep-alive", HeaderValue::from_static("timeout=1"));
        headers.insert("trailer", HeaderValue::from_static("foo"));
        headers.insert("x-request-id", HeaderValue::from_static("keep"));
        headers.insert("retry-after", HeaderValue::from_static("12"));
        let filtered = response_headers(&headers, &state);
        for name in ["connection", "x-hidden-hop", "keep-alive", "trailer"] {
            assert!(!filtered.contains_key(name));
        }
        assert_eq!(filtered["x-request-id"], "keep");
        assert_eq!(filtered["retry-after"], "12");
    }

    #[tokio::test]
    async fn native_accepted_transport_failure_is_not_resubmitted() {
        let (addr, captured) = server(Reply {
            status: 0,
            headers: vec![],
            chunks: vec![],
        })
        .await;
        let state = native_state(&format!("http://{addr}/v1"));
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello","stream":true}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(captured.lock().unwrap().len(), 1);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_buffered_truncation_counts_one_failure() {
        let body = format!(
            r#"{{"status":"completed","output":[{{"type":"message","text":"{}"}}]}}"#,
            "x".repeat(256)
        );
        let (addr, _) = server(Reply {
            status: 200,
            headers: vec![("content-type", "application/json")],
            chunks: vec![Bytes::from(body)],
        })
        .await;
        let mut state = native_state(&format!("http://{addr}/v1"));
        Arc::get_mut(
            &mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0])
                .unwrap()
                .config,
        )
        .unwrap()
        .max_body_bytes = 64;
        let response = handle_chat_completions(
            State(state.clone()),
            request("/v1/responses", r#"{"input":"hello"}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
        assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 0);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn native_nullable_reasoning_and_include_get_defaults_without_losing_input() {
        let state = native_state("http://127.0.0.1:1/v1");
        let source = r#"{"input":[ {"type":"reasoning","encrypted_content":"OPAQUE\\\u0041","summary":[]} ],"reasoning":null,"include":null}"#;
        let map: BTreeMap<String, Box<RawValue>> = serde_json::from_str(source).unwrap();
        let input = map["input"].get().to_owned();
        let (prepared, _) =
            prepare_payload(map, &state.slots[0].config, Operation::Create).unwrap();
        assert_eq!(prepared.map["input"].get(), input);
        assert_eq!(
            serde_json::from_str::<Value>(prepared.map["reasoning"].get()).unwrap(),
            json!({"summary":"detailed"})
        );
        assert_eq!(
            serde_json::from_str::<Value>(prepared.map["include"].get()).unwrap(),
            json!(["reasoning.encrypted_content"])
        );
        for invalid in [
            r#"{"input":"hello","reasoning":7}"#,
            r#"{"input":"hello","include":[7]}"#,
        ] {
            assert!(prepare_payload(
                serde_json::from_str(invalid).unwrap(),
                &state.slots[0].config,
                Operation::Create
            )
            .is_err());
        }
    }
}
