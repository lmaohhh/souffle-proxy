//! Request-scoped session metadata filtering.
//!
//! Behavioral adaptation of Nayumi.DEV's XingChi-Session-Filter `server.js`,
//! pinned at e0670259fc9682ac69d506b447f7aad00f0346c9:
//! https://raw.githubusercontent.com/nayumiDEV/XingChi-Session-Filter/e0670259fc9682ac69d506b447f7aad00f0346c9/server.js
//! SHA-256: c594bf1d03b5c8542c48cca1e1164d81a70d467dff1ca39e7f0ad5d955334331.
//! Only the blacklist/normalization/protected-subtree behavior is adapted;
//! upstream's rotation implementation is deliberately not used.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use http::{HeaderMap, HeaderValue};
use serde_json::{value::RawValue, Value};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SessionFilterConfig {
    #[default]
    Off,
    Strip,
    /// A positive u64 interval; one reservation is one logical dispatch.
    Rotate {
        rotate_every: u64,
    },
}

impl SessionFilterConfig {
    pub fn startup_label(self) -> String {
        match self {
            Self::Off => "off".to_string(),
            Self::Strip => "strip".to_string(),
            Self::Rotate { rotate_every } => {
                format!("rotate (every {rotate_every} requests)")
            }
        }
    }

    pub fn parse(preset_name: &str, value: Option<&Value>) -> Result<Self, String> {
        let invalid = || {
            format!("preset '{preset_name}' field 'session_filter' must be false, true, or a strict strip/rotate object (rotate_every must be a positive u64 in rotate mode)")
        };
        match value {
            None | Some(Value::Bool(false)) => Ok(Self::Off),
            Some(Value::Bool(true)) => Ok(Self::Strip),
            Some(Value::Object(object)) => {
                if object
                    .keys()
                    .any(|key| key != "mode" && key != "rotate_every")
                {
                    return Err(invalid());
                }
                match object.get("mode").and_then(Value::as_str) {
                    Some("strip") if !object.contains_key("rotate_every") => Ok(Self::Strip),
                    Some("rotate") => {
                        let rotate_every = match object.get("rotate_every") {
                            None => 88,
                            Some(value) => {
                                value.as_u64().filter(|n| *n != 0).ok_or_else(invalid)?
                            }
                        };
                        Ok(Self::Rotate { rotate_every })
                    }
                    _ => Err(invalid()),
                }
            }
            _ => Err(invalid()),
        }
    }

    pub fn enabled(self) -> bool {
        !matches!(self, Self::Off)
    }
}

// Exact normalized default set from the pinned source (duplicates collapsed).
// Do not reduce this to a metadata-only subset: e.g. status/reasoning_effort are
// intentionally filtered outside the six exact, case-sensitive protected keys.
const BLACKLIST: &[&str] = &[
    "additionalcontext",
    "approvalpolicy",
    "approvalsreviewer",
    "attachedtothreadid",
    "canacceptdirectinput",
    "clientmetadata",
    "clientusermessageid",
    "cliversion",
    "codexsession",
    "codexsessionid",
    "collaborationmode",
    "contextwindowid",
    "conversationid",
    "createdat",
    "cyberaccessprogram",
    "disabledpluginids",
    "environments",
    "ephemeral",
    "expectedturnid",
    "extra",
    "forkedfromid",
    "forkedfromthreadid",
    "historymode",
    "installationid",
    "modelprovider",
    "multiagentmode",
    "openaiconversationid",
    "openaisessionid",
    "openaithreadid",
    "originator",
    "outputschema",
    "parentthreadid",
    "parentturnid",
    "permissions",
    "preview",
    "previousresponseid",
    "projectid",
    "promptcachekey",
    "reasoningeffort",
    "recencyat",
    "responseid",
    "responsesapiclientmetadata",
    "responsesapiclientmetadatapatch",
    "rootturnid",
    "runtimeworkspaceroots",
    "sandboxpolicy",
    "sectionenteredat",
    "servicetier",
    "servicetierforturn",
    "sessionid",
    "sessionidoverride",
    "status",
    "threadid",
    "threadidoverride",
    "tooloutput",
    "turnid",
    "turnidoverride",
    "turntrigger",
    "updatedat",
    "windowid",
    "xclientrequestid",
    "xcodexconversationid",
    "xcodexinstallationid",
    "xcodexparentid",
    "xcodexparentthreadid",
    "xcodexrootid",
    "xcodexroutinghint",
    "xcodexsessionid",
    "xcodexthreadid",
    "xcodexturnid",
    "xcodexturnmetadata",
    "xcodexturnstate",
    "xcodexwindowid",
    "xconversationid",
    "xopenaiconversationid",
    "xopenaisessionid",
    "xopenaithreadid",
    "xopencodesession",
    "xsessionaffinity",
    "xsessionid",
    "xthreadid",
];

fn normalize(name: &str) -> String {
    name.chars()
        .flat_map(char::to_lowercase)
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .collect()
}

fn blacklisted(normalized: &str) -> bool {
    BLACKLIST.binary_search(&normalized).is_ok()
        || (normalized.contains("codex")
            && (normalized.contains("session") || normalized.contains("requestid")))
}

fn protected(name: &str) -> bool {
    matches!(
        name,
        "input" | "messages" | "tools" | "functions" | "text" | "response_format"
    )
}

// Unlike a Value DOM, each child remains a RawValue. The vector also preserves
// object ordering and duplicate unrelated members when a sibling is removed.
struct RawObject(Vec<(String, Box<RawValue>)>);

impl<'de> serde::Deserialize<'de> for RawObject {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RawObject;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    entries.push(entry);
                }
                Ok(RawObject(entries))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

impl serde::Serialize for RawObject {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

const MAX_FILTER_DEPTH: usize = 128;

fn filter_raw(raw: &RawValue, depth: usize) -> Result<Option<Box<RawValue>>, String> {
    if depth > MAX_FILTER_DEPTH {
        return Err("session_filter metadata nesting exceeds the safe limit".into());
    }
    let invalid = |_| "session_filter could not process JSON metadata".to_string();
    match raw.get().trim_start().as_bytes().first() {
        Some(b'{') => {
            let object: RawObject = serde_json::from_str(raw.get()).map_err(invalid)?;
            let mut kept = Vec::with_capacity(object.0.len());
            let mut changed = false;
            for (key, mut value) in object.0 {
                if blacklisted(&normalize(&key)) {
                    changed = true;
                    continue;
                }
                if !protected(&key) {
                    if let Some(filtered) = filter_raw(&value, depth + 1)? {
                        value = filtered;
                        changed = true;
                    }
                }
                kept.push((key, value));
            }
            if changed {
                Ok(Some(
                    serde_json::value::to_raw_value(&RawObject(kept)).map_err(invalid)?,
                ))
            } else {
                Ok(None)
            }
        }
        Some(b'[') => {
            let mut values: Vec<Box<RawValue>> =
                serde_json::from_str(raw.get()).map_err(invalid)?;
            let mut changed = false;
            for value in &mut values {
                if let Some(filtered) = filter_raw(value, depth + 1)? {
                    *value = filtered;
                    changed = true;
                }
            }
            if changed {
                Ok(Some(
                    serde_json::value::to_raw_value(&values).map_err(invalid)?,
                ))
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

// Decode names like URLSearchParams (including '+' and forgiving malformed '%')
// without reserializing any unrelated query spelling, ordering or duplicates.
pub(crate) fn decode_query(raw: &str) -> String {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
    let bytes = raw.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(a), Some(b)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                decoded.push(a * 16 + b);
                i += 3;
                continue;
            }
        }
        decoded.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    // [1.99] Reuses the Vec's allocation in place when the bytes are valid
    // UTF-8 (the overwhelmingly common case) instead of always copying.
    String::from_utf8_lossy_owned(decoded)
}

// Fixed deterministic priority, independent of HeaderMap iteration or alias
// spelling. All aliases of a normalized name share a rank. Client request IDs
// are the final fallback, not a replacement for a session identity.
fn carrier_rank(normalized: &str) -> Option<u8> {
    Some(match normalized {
        "sessionid" => 0,
        "codexsession" => 1,
        "codexsessionid" => 2,
        "xsessionid" => 3,
        "xopencodesession" => 4,
        "xcodexsessionid" => 5,
        "xopenaisessionid" => 6,
        "xsessionaffinity" => 7,
        "xclientrequestid" => 8,
        _ => return None,
    })
}

// Retained state is per preset and memory-only: at most 4096 identities, each
// at most 1024 UTF-8 bytes, idle-expiring after 30 minutes. A restart, idle
// expiry or least-recently-used eviction starts a fresh block/ID. Unusable
// identities never enter this map or share an anonymous/global scope.
// Idle reclamation is lazy on scoped activity, with at most one periodic sweep
// per minute (and an immediate sweep on capacity pressure); no timer/task runs.
const MAX_SCOPES: usize = 4096;
const MAX_SOURCE_ID_BYTES: usize = 1024;
const IDLE_TTL: Duration = Duration::from_secs(30 * 60);
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

fn usable_scope(scope: &str) -> bool {
    scope.len() <= MAX_SOURCE_ID_BYTES && !scope.trim().is_empty()
}

fn body_scope(raw: &RawValue) -> Option<String> {
    // Bound transient decoded-string allocation as well as retained state.
    if raw.get().len() > MAX_SOURCE_ID_BYTES * 6 + 2 {
        return None;
    }
    serde_json::from_str::<String>(raw.get())
        .ok()
        .filter(|scope| usable_scope(scope))
}

fn query_scope(raw: &str) -> Option<String> {
    if raw.len() > MAX_SOURCE_ID_BYTES * 3 {
        return None;
    }
    let decoded = decode_query(raw);
    usable_scope(&decoded).then_some(decoded)
}

fn discover_scope(
    map: &BTreeMap<String, Box<RawValue>>,
    headers: &HeaderMap,
    query: Option<&str>,
) -> (bool, Option<String>) {
    let mut has_carriers = false;
    // Prefer the exact Hermes key, then deterministic BTreeMap alias order.
    let mut scope = map.get("prompt_cache_key").and_then(|raw| body_scope(raw));
    for (key, raw) in map {
        if normalize(key) == "promptcachekey" {
            has_carriers = true;
            if scope.is_none() {
                scope = body_scope(raw);
            }
        }
    }
    let mut header_scope: Option<(u8, &str)> = None;
    for (name, value) in headers {
        if let Some(rank) = carrier_rank(&normalize(name.as_str())) {
            has_carriers = true;
            if let Ok(value) = value.to_str() {
                if usable_scope(value) && header_scope.is_none_or(|best| (rank, value) < best) {
                    header_scope = Some((rank, value));
                }
            }
        }
    }
    let mut from_query: Option<(u8, String)> = None;
    if let Some(raw) = query {
        for part in raw.split('&') {
            let (name, value) = part.split_once('=').unwrap_or((part, ""));
            if let Some(rank) = carrier_rank(&normalize(&decode_query(name))) {
                has_carriers = true;
                if let Some(value) = query_scope(value) {
                    if from_query
                        .as_ref()
                        .is_none_or(|best| (rank, value.as_str()) < (best.0, best.1.as_str()))
                    {
                        from_query = Some((rank, value));
                    }
                }
            }
        }
    }
    let session_header_scope = header_scope
        .as_ref()
        .filter(|(rank, _)| *rank < 8)
        .map(|(_, value)| (*value).to_string());
    let session_query_scope = from_query
        .as_ref()
        .filter(|(rank, _)| *rank < 8)
        .map(|(_, value)| value.clone());
    let request_header_scope = header_scope.map(|(_, value)| value.to_string());
    let request_query_scope = from_query.map(|(_, value)| value);
    (
        has_carriers,
        scope
            .or(session_header_scope)
            .or(session_query_scope)
            .or(request_header_scope)
            .or(request_query_scope),
    )
}

struct ScopeEntry {
    replacement: String,
    remaining: u64,
    last_seen: Instant,
}

#[derive(Default)]
struct RotationState {
    scopes: HashMap<String, ScopeEntry>,
    last_sweep: Option<Instant>,
}

impl RotationState {
    // Only bounded lookup/eviction and reservation run under the synchronous
    // mutex. Traversal, decoding, RNG and request serialization stay outside.
    fn reserve(&mut self, scope: &str, every: u64, now: Instant, fresh: String) -> String {
        if self
            .last_sweep
            .is_none_or(|last| now.saturating_duration_since(last) >= SWEEP_INTERVAL)
        {
            self.scopes
                .retain(|_, entry| now.saturating_duration_since(entry.last_seen) < IDLE_TTL);
            self.last_sweep = Some(now);
        }
        if let Some(entry) = self.scopes.get_mut(scope) {
            if entry.remaining == 0 || now.saturating_duration_since(entry.last_seen) >= IDLE_TTL {
                entry.replacement = fresh;
                entry.remaining = every;
            }
            entry.remaining -= 1;
            entry.last_seen = now;
            return entry.replacement.clone();
        }
        if self.scopes.len() >= MAX_SCOPES {
            self.scopes
                .retain(|_, entry| now.saturating_duration_since(entry.last_seen) < IDLE_TTL);
            if self.scopes.len() >= MAX_SCOPES {
                let oldest = self
                    .scopes
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_seen)
                    .map(|(key, _)| key.clone());
                if let Some(oldest) = oldest {
                    self.scopes.remove(&oldest);
                }
            }
        }
        self.scopes.insert(
            scope.to_string(),
            ScopeEntry {
                replacement: fresh.clone(),
                remaining: every - 1,
                last_seen: now,
            },
        );
        fresh
    }
}

fn fresh_id() -> String {
    // Opaque, ASCII-safe 128-bit random correlation token, never logged. This
    // is an unlinking identifier, not an authentication/security credential.
    format!("{:032x}", fastrand::u128(..))
}

fn filter_query(query: &mut Option<String>, replacement: Option<&str>) {
    if let Some(raw) = query {
        let mut changed = false;
        let mut kept = Vec::new();
        for part in raw.split('&') {
            let name = part.split_once('=').map_or(part, |(name, _)| name);
            let normalized = normalize(&decode_query(name));
            if let Some(id) = replacement.filter(|_| carrier_rank(&normalized).is_some()) {
                kept.push(format!("{name}={id}"));
                changed = true;
            } else if blacklisted(&normalized) {
                changed = true;
            } else {
                kept.push(part.to_string());
            }
        }
        if changed {
            *query = if kept.is_empty() {
                None
            } else {
                Some(kept.join("&"))
            };
        }
    }
}

pub struct SessionFilter {
    config: SessionFilterConfig,
    // Off and strip allocate no rotation state.
    rotation: Option<Mutex<RotationState>>,
}

impl SessionFilter {
    pub fn new(config: SessionFilterConfig) -> Self {
        Self {
            config,
            rotation: matches!(config, SessionFilterConfig::Rotate { .. })
                .then(|| Mutex::new(RotationState::default())),
        }
    }

    pub fn prepare(
        &self,
        map: &mut BTreeMap<String, Box<RawValue>>,
        headers: &HeaderMap,
        query: &mut Option<String>,
    ) -> Result<PreparedSession, String> {
        if !self.config.enabled() {
            return Ok(PreparedSession {
                enabled: false,
                replacement: None,
            });
        }
        // Capture all correlation before touching any blacklisted metadata.
        let replacement = if let SessionFilterConfig::Rotate { rotate_every } = self.config {
            if rotate_every == 0 {
                return Err("session_filter rotate_every must be positive".into());
            }
            let (has_carriers, scope) = discover_scope(map, headers, query.as_deref());
            if has_carriers {
                let fresh = fresh_id();
                Some(if let Some(scope) = scope {
                    let mut state = self
                        .rotation
                        .as_ref()
                        .expect("rotate mode owns state")
                        .lock()
                        .map_err(|_| "session_filter rotation state unavailable".to_string())?;
                    state.reserve(&scope, rotate_every, Instant::now(), fresh)
                } else {
                    fresh
                })
            } else {
                None
            }
        } else {
            None
        };
        for key in map.keys().cloned().collect::<Vec<_>>() {
            let normalized = normalize(&key);
            if let Some(id) = replacement
                .as_ref()
                .filter(|_| normalized == "promptcachekey")
            {
                map.insert(
                    key,
                    serde_json::value::to_raw_value(id)
                        .map_err(|_| "session_filter could not encode replacement".to_string())?,
                );
            } else if blacklisted(&normalized) {
                map.remove(&key);
            } else if !protected(&key) {
                if let Some(filtered) = filter_raw(&map[&key], 0)? {
                    map.insert(key, filtered);
                }
            }
        }
        filter_query(query, replacement.as_deref());
        let replacement =
            replacement.map(|id| HeaderValue::from_str(&id).expect("generated ASCII identifier"));
        Ok(PreparedSession {
            enabled: true,
            replacement,
        })
    }
}

/// Immutable dispatch plan: prepare once, then apply after extra_headers on
/// every transport/status retry. Applying a plan never reserves another slot.
/// It contains neither the original source identity nor any request payload.
pub struct PreparedSession {
    enabled: bool,
    replacement: Option<HeaderValue>,
}

impl PreparedSession {
    pub fn apply_headers(&self, headers: &mut HeaderMap) {
        if self.enabled {
            let filtered: Vec<_> = headers
                .keys()
                .filter(|name| blacklisted(&normalize(name.as_str())))
                .cloned()
                .collect();
            for name in filtered {
                if let Some(id) = self
                    .replacement
                    .as_ref()
                    .filter(|_| carrier_rank(&normalize(name.as_str())).is_some())
                {
                    headers.insert(name, id.clone());
                } else {
                    headers.remove(name);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderName, HeaderValue};
    use serde_json::json;

    fn body(raw: &str) -> BTreeMap<String, Box<RawValue>> {
        serde_json::from_str(raw).unwrap()
    }

    fn strip() -> SessionFilter {
        SessionFilter::new(SessionFilterConfig::parse("synthetic", Some(&json!(true))).unwrap())
    }

    #[test]
    fn config_accepts_only_frozen_schema() {
        for (raw, expected) in [
            ("false", SessionFilterConfig::Off),
            ("true", SessionFilterConfig::Strip),
            (r#"{"mode":"strip"}"#, SessionFilterConfig::Strip),
            (
                r#"{"mode":"rotate"}"#,
                SessionFilterConfig::Rotate { rotate_every: 88 },
            ),
            (
                r#"{"mode":"rotate","rotate_every":1}"#,
                SessionFilterConfig::Rotate { rotate_every: 1 },
            ),
            (
                r#"{"mode":"rotate","rotate_every":18446744073709551615}"#,
                SessionFilterConfig::Rotate {
                    rotate_every: u64::MAX,
                },
            ),
        ] {
            let value: Value = serde_json::from_str(raw).unwrap();
            assert_eq!(
                SessionFilterConfig::parse("synthetic", Some(&value)).unwrap(),
                expected
            );
            assert_eq!(expected.enabled(), expected != SessionFilterConfig::Off);
        }
        assert_eq!(
            SessionFilterConfig::parse("synthetic", None).unwrap(),
            SessionFilterConfig::default()
        );
    }

    #[test]
    fn config_rejects_malformed_and_unknown_values_without_echoing_them() {
        for raw in [
            "null",
            "0",
            "88",
            "[]",
            "\"strip\"",
            "{}",
            r#"{"mode":"off"}"#,
            r#"{"mode":true}"#,
            r#"{"mode":"Strip"}"#,
            r#"{"mode":"strip","rotate_every":88}"#,
            r#"{"mode":"rotate","other":"sensitive-synthetic"}"#,
            r#"{"mode":"rotate","rotate_every":0}"#,
            r#"{"mode":"rotate","rotate_every":-1}"#,
            r#"{"mode":"rotate","rotate_every":1.0}"#,
            r#"{"mode":"rotate","rotate_every":1.5}"#,
            r#"{"mode":"rotate","rotate_every":null}"#,
            r#"{"mode":"rotate","rotate_every":"88"}"#,
            r#"{"mode":"rotate","rotate_every":18446744073709551616}"#,
        ] {
            let value: Value = serde_json::from_str(raw).unwrap();
            let error = SessionFilterConfig::parse("synthetic", Some(&value)).expect_err(raw);
            assert!(error.contains("synthetic") && error.contains("session_filter"));
            assert!(!error.contains("sensitive-synthetic"));
        }
    }

    #[test]
    fn default_off_is_exact_noop_for_body_headers_and_query() {
        let filter = SessionFilter::new(SessionFilterConfig::default());
        let mut map =
            body(r#"{"session_id":"original","input":[ {"status":"keep"} ],"number":1.2300e+04}"#);
        let before = serde_json::to_string(&map).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("session-id", HeaderValue::from_static("original"));
        let before_headers = headers.clone();
        let mut query = Some("%73ession_id=original&keep=a%20b&keep=a+b&&flag".into());
        let before_query = query.clone();
        let prepared = filter.prepare(&mut map, &headers, &mut query).unwrap();
        prepared.apply_headers(&mut headers);
        assert_eq!(serde_json::to_string(&map).unwrap(), before);
        assert_eq!(headers, before_headers);
        assert_eq!(query, before_query);
    }

    #[test]
    fn strip_uses_full_pinned_blacklist_across_body_headers_and_query() {
        // Independent pinned-source fixture, including entries easy to mistake for content.
        let names = "codex-session codex_session codexsession codex-session-id codex_session_id codexsessionid session-id session_id sessionid thread-id thread_id threadid x-client-request-id x-codex-window-id x-codex-turn-metadata prompt_cache_key client_metadata conversation_id x-conversation-id x-session-id x-session-affinity x-opencode-session x-thread-id x-codex-thread-id installation_id turn_id parent_turn_id root_turn_id parent_thread_id forked_from_thread_id window_id context_window_id x-codex-parent-thread-id x-codex-installation-id x-codex-turn-state x-codex-routing-hint previous_response_id response_id turn_id_override session_id_override thread_id_override x-codex-turn-id x-codex-session-id x-codex-thread-id x-codex-parent-id x-codex-root-id x-codex-conversation-id x-openai-session-id x-openai-thread-id x-openai-conversation-id openai_session_id openai_thread_id openai_conversation_id conversation_id thread_id session_id turn_trigger client_user_message_id expected_turn_id responsesapi_client_metadata responsesapi_client_metadata_patch additional_context forked_from_id attached_to_thread_id parent_thread_id project_id cli_version originator history_mode model_provider reasoning_effort created_at updated_at recency_at section_entered_at status environments extra preview ephemeral can_accept_direct_input tool_output disabled_plugin_ids runtime_workspace_roots approvals_reviewer collaboration_mode multi_agent_mode cyber_access_program output_schema service_tier service_tier_for_turn approval_policy sandbox_policy permissions";
        let mut map = BTreeMap::new();
        let mut headers = HeaderMap::new();
        let mut parts = Vec::new();
        for name in names.split_whitespace() {
            map.insert(
                name.to_string(),
                RawValue::from_string("123".into()).unwrap(),
            );
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_static("synthetic"),
            );
            parts.push(format!("{name}=synthetic"));
        }
        let mut query = Some(parts.join("&"));
        let prepared = strip().prepare(&mut map, &headers, &mut query).unwrap();
        prepared.apply_headers(&mut headers);
        assert!(map.is_empty());
        assert!(headers.is_empty());
        assert_eq!(query, None);
    }

    #[test]
    fn strip_normalizes_case_punctuation_and_codex_fallback() {
        let mut map = body(
            r#"{"SeSsIoN.ID":1,"coDEX-new-request_id":2,"codex-unknown-session":3,"prompt_cache_Key":4,"codex_safe":5,"request_id":6}"#,
        );
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-something-codex-session-meta",
            HeaderValue::from_static("drop"),
        );
        headers.insert(
            "authorization",
            HeaderValue::from_static("Bearer synthetic"),
        );
        headers.insert("user-agent", HeaderValue::from_static("synthetic-agent"));
        headers.insert("content-length", HeaderValue::from_static("123"));
        let mut query = Some("%73ession%2Did=drop&CoDeX_new_request_id=drop&keep=a%20b&keep=a+b&&flag&encoded=%2f%2F".into());
        let prepared = strip().prepare(&mut map, &headers, &mut query).unwrap();
        prepared.apply_headers(&mut headers);
        assert_eq!(
            map.keys().map(String::as_str).collect::<Vec<_>>(),
            ["codex_safe", "request_id"]
        );
        assert_eq!(headers.len(), 3);
        assert_eq!(headers["authorization"], "Bearer synthetic");
        assert_eq!(headers["user-agent"], "synthetic-agent");
        assert_eq!(headers["content-length"], "123");
        assert_eq!(
            query.as_deref(),
            Some("keep=a%20b&keep=a+b&&flag&encoded=%2f%2F")
        );
    }

    #[test]
    fn protected_subtrees_and_untouched_raw_values_remain_byte_exact() {
        let protected = r#"[ { "session_id" : "content", "encrypted_content":"opaque\\n==", "n":90071992547409931234567890e+09 } ]"#;
        let mut map = body(
            r#"{"model":"forced-model","stream":false,"include":["reasoning.encrypted_content"],"store":false,"number":1.2300e+04,"reasoning": { "effort" : "xhigh", "summary" : "detailed" }}"#,
        );
        for key in [
            "input",
            "messages",
            "tools",
            "functions",
            "text",
            "response_format",
        ] {
            map.insert(
                key.to_string(),
                RawValue::from_string(protected.to_string()).unwrap(),
            );
        }
        let before: BTreeMap<_, _> = map
            .iter()
            .map(|(k, v)| (k.clone(), v.get().to_string()))
            .collect();
        strip()
            .prepare(&mut map, &HeaderMap::new(), &mut None)
            .unwrap();
        for (key, expected) in before {
            assert_eq!(map[&key].get(), expected, "{key}");
        }
    }

    #[test]
    fn nested_metadata_filters_arrays_but_preserves_raw_children_and_duplicates() {
        let mut map = body(
            r#"{"metadata":{"session_id":"drop","keep":[ {"originator":1,"n":1.2300e+04,"input": { "session_id": "keep" }} ],"same":1,"same":2},"reasoning":{"effort":"xhigh","summary":"detailed","session_id":"drop"},"Input":{"session_id":"drop","ok":true}}"#,
        );
        strip()
            .prepare(&mut map, &HeaderMap::new(), &mut None)
            .unwrap();
        assert_eq!(
            map["metadata"].get(),
            r#"{"keep":[{"n":1.2300e+04,"input":{ "session_id": "keep" }}],"same":1,"same":2}"#
        );
        assert_eq!(
            map["reasoning"].get(),
            r#"{"effort":"xhigh","summary":"detailed"}"#
        );
        // Protected subtree matching is case-sensitive, unlike the blacklist.
        assert_eq!(map["Input"].get(), r#"{"ok":true}"#);
    }

    fn rotating(every: u64) -> SessionFilter {
        SessionFilter::new(
            SessionFilterConfig::parse(
                "synthetic",
                Some(&json!({"mode":"rotate","rotate_every":every})),
            )
            .unwrap(),
        )
    }

    fn rotate_body(filter: &SessionFilter, scope: &str) -> String {
        let mut map = body(&json!({"prompt_cache_key":scope}).to_string());
        filter
            .prepare(&mut map, &HeaderMap::new(), &mut None)
            .unwrap();
        serde_json::from_str(
            map.get("prompt_cache_key")
                .expect("rotation must retain the existing carrier")
                .get(),
        )
        .unwrap()
    }

    #[test]
    fn rotation_exact_88_89_176_177_boundaries() {
        let filter = SessionFilter::new(
            SessionFilterConfig::parse("synthetic", Some(&json!({"mode":"rotate"}))).unwrap(),
        );
        let ids: Vec<_> = (0..177)
            .map(|_| rotate_body(&filter, "synthetic-scope"))
            .collect();
        assert!(ids[..88].iter().all(|id| id == &ids[0]));
        assert!(ids[88..176].iter().all(|id| id == &ids[88]));
        assert_ne!(ids[0], ids[88]);
        assert_ne!(ids[88], ids[176]);
        assert_ne!(ids[0], "synthetic-scope");
    }

    #[test]
    fn interleaved_scopes_rotate_independently_and_are_per_preset() {
        let filter = rotating(88);
        let mut a = Vec::new();
        let mut b = Vec::new();
        for i in 0..177 {
            a.push(rotate_body(&filter, "scope-a"));
            if i % 2 == 0 {
                b.push(rotate_body(&filter, "scope-b"));
            }
        }
        assert!(a[..88].iter().all(|id| id == &a[0]));
        assert!(a[88..176].iter().all(|id| id == &a[88]));
        assert_ne!(a[176], a[88]);
        assert!(b[..88].iter().all(|id| id == &b[0]));
        assert_ne!(b[88], b[0]);
        assert_ne!(a[0], b[0]);
        assert_ne!(rotate_body(&rotating(88), "scope-a"), a[0]);
    }

    #[test]
    fn body_header_query_aliases_share_one_replacement_and_keep_raw_query_spelling() {
        let filter = rotating(88);
        let mut map = body(
            r#"{"prompt_cache_key":"body-scope","Prompt.Cache.Key":"other-body","session_id":"strip","metadata":{"session_id":"strip","prompt_cache_key":"strip"},"input":[ {"session_id":"content"} ]}"#,
        );
        let original_input = map["input"].get().to_string();
        let names = [
            "session-id",
            "session_id",
            "codex-session",
            "codex-session-id",
            "x-session-id",
            "x-opencode-session",
            "x-codex-session-id",
            "x-openai-session-id",
            "x-session-affinity",
            "x-client-request-id",
        ];
        let mut headers = HeaderMap::new();
        for name in names {
            headers.append(
                HeaderName::from_static(name),
                HeaderValue::from_static("header-scope"),
            );
        }
        headers.append(
            "x-client-request-id",
            HeaderValue::from_static("second-value"),
        );
        headers.insert("originator", HeaderValue::from_static("strip"));
        headers.insert("prompt_cache_key", HeaderValue::from_static("strip"));
        headers.insert(
            "authorization",
            HeaderValue::from_static("Bearer synthetic"),
        );
        let mut query = Some("keep=a%20b&%73ession_id=query-scope&CODex%2DSESSION=other&x-openai-session-id=other&x-client-request-id=other&session_id=duplicate&originator=strip&keep=a+b&&flag".into());
        let prepared = filter.prepare(&mut map, &headers, &mut query).unwrap();
        prepared.apply_headers(&mut headers);
        let id: String = serde_json::from_str(
            map.get("prompt_cache_key")
                .expect("body carrier missing")
                .get(),
        )
        .unwrap();
        assert_ne!(id, "body-scope");
        assert_eq!(
            serde_json::from_str::<String>(map["Prompt.Cache.Key"].get()).unwrap(),
            id
        );
        assert!(!map.contains_key("session_id"));
        assert_eq!(map["metadata"].get(), "{}");
        assert_eq!(map["input"].get(), original_input);
        for name in names {
            assert_eq!(headers.get_all(name).iter().count(), 1);
            assert_eq!(headers[name], id);
        }
        assert_eq!(headers.len(), 11);
        assert_eq!(headers["authorization"], "Bearer synthetic");
        assert_eq!(query, Some(format!("keep=a%20b&%73ession_id={id}&CODex%2DSESSION={id}&x-openai-session-id={id}&x-client-request-id={id}&session_id={id}&keep=a+b&&flag")));
    }

    #[test]
    fn correlation_prefers_body_then_deterministic_session_headers_then_query() {
        let filter = rotating(88);
        let first = rotate_body(&filter, "body-priority");
        let mut headers = HeaderMap::new();
        headers.insert("session-id", HeaderValue::from_static("header-priority"));
        headers.insert(
            "x-client-request-id",
            HeaderValue::from_static("request-one"),
        );
        let mut map = body(r#"{"prompt_cache_key":"body-priority"}"#);
        let plan = filter
            .prepare(&mut map, &headers, &mut Some("session_id=query".into()))
            .unwrap();
        plan.apply_headers(&mut headers);
        assert_eq!(headers["session-id"], first);

        let mut selected = Vec::new();
        for reverse in [false, true] {
            let mut headers = HeaderMap::new();
            let mut pairs = vec![
                ("session-id", "header-priority"),
                (
                    "x-client-request-id",
                    if reverse {
                        "request-two"
                    } else {
                        "request-one"
                    },
                ),
                (
                    "x-session-affinity",
                    if reverse {
                        "affinity-two"
                    } else {
                        "affinity-one"
                    },
                ),
            ];
            if reverse {
                pairs.reverse();
            }
            for (name, value) in pairs {
                headers.insert(
                    HeaderName::from_static(name),
                    HeaderValue::from_static(value),
                );
            }
            let plan = filter
                .prepare(
                    &mut BTreeMap::new(),
                    &headers,
                    &mut Some(format!("session_id=query-{reverse}")),
                )
                .unwrap();
            plan.apply_headers(&mut headers);
            selected.push(
                headers
                    .get("session-id")
                    .expect("session header missing")
                    .to_str()
                    .unwrap()
                    .to_string(),
            );
        }
        assert_eq!(selected[0], selected[1]);
        assert_ne!(selected[0], first);
    }

    #[test]
    fn stable_query_scope_wins_over_changing_request_id_fallback() {
        let filter = rotating(2);
        let mut ids = Vec::new();
        for request_id in ["request-one", "request-two"] {
            let mut headers = HeaderMap::new();
            headers.insert("x-client-request-id", HeaderValue::from_static(request_id));
            let mut query = Some("session_id=stable-query".to_string());
            let plan = filter
                .prepare(&mut BTreeMap::new(), &headers, &mut query)
                .unwrap();
            plan.apply_headers(&mut headers);
            ids.push(headers["x-client-request-id"].clone());
        }
        assert_eq!(ids[0], ids[1]);
    }

    #[test]
    fn header_alias_duplicates_have_deterministic_identity_priority() {
        let filter = rotating(88);
        let mut ids = Vec::new();
        for reverse in [false, true] {
            let mut headers = HeaderMap::new();
            let values = if reverse {
                ["z-scope", "a-scope"]
            } else {
                ["a-scope", "z-scope"]
            };
            for value in values {
                headers.append("session_id", HeaderValue::from_static(value));
            }
            headers.insert("session-id", HeaderValue::from_static("z-scope"));
            let plan = filter
                .prepare(&mut BTreeMap::new(), &headers, &mut None)
                .unwrap();
            plan.apply_headers(&mut headers);
            ids.push(headers.get("session_id").expect("alias missing").clone());
        }
        assert_eq!(ids[0], ids[1]);
    }

    #[test]
    fn decoded_query_identity_and_body_header_aliases_reuse_scope() {
        let filter = rotating(88);
        let mut headers = HeaderMap::new();
        headers.insert("session_id", HeaderValue::from_static("scope /+"));
        let plan = filter
            .prepare(&mut BTreeMap::new(), &headers, &mut None)
            .unwrap();
        plan.apply_headers(&mut headers);
        let id = headers
            .get("session_id")
            .expect("header missing")
            .to_str()
            .unwrap()
            .to_string();
        let mut query = Some("%73ession%2Did=scope+%2F%2B&k=%2f&k=/".into());
        filter
            .prepare(&mut BTreeMap::new(), &HeaderMap::new(), &mut query)
            .unwrap();
        assert_eq!(query, Some(format!("%73ession%2Did={id}&k=%2f&k=/")));
        assert_eq!(rotate_body(&filter, "scope /+"), id);
    }

    #[test]
    fn reused_retry_plan_is_immutable_and_does_not_consume_reservations() {
        let filter = rotating(88);
        let mut map = body(r#"{"prompt_cache_key":"retry-scope"}"#);
        let mut originals = HeaderMap::new();
        originals.insert("session-id", HeaderValue::from_static("retry-scope"));
        let prepared = filter.prepare(&mut map, &originals, &mut None).unwrap();
        let id: String =
            serde_json::from_str(map.get("prompt_cache_key").expect("carrier missing").get())
                .unwrap();
        for _ in 0..200 {
            let mut retry_headers = originals.clone();
            prepared.apply_headers(&mut retry_headers);
            prepared.apply_headers(&mut retry_headers);
            assert_eq!(retry_headers["session-id"], id);
        }
        for _ in 2..=88 {
            assert_eq!(rotate_body(&filter, "retry-scope"), id);
        }
        assert_ne!(rotate_body(&filter, "retry-scope"), id);
        // A late retry of the old logical request still uses its original plan.
        prepared.apply_headers(&mut originals);
        assert_eq!(originals["session-id"], id);
    }

    #[test]
    fn empty_invalid_or_oversized_scope_uses_fresh_unlinked_carriers() {
        let filter = rotating(88);
        for scope in ["".to_string(), " \t ".to_string(), "s".repeat(1025)] {
            let a = rotate_body(&filter, &scope);
            let b = rotate_body(&filter, &scope);
            assert_ne!(a, b);
            assert_ne!(a, scope);
        }
        for value in ["null", "42", "{}", "[]"] {
            let mut ids = Vec::new();
            for _ in 0..2 {
                let mut map = body(&format!(r#"{{"prompt_cache_key":{value}}}"#));
                filter
                    .prepare(&mut map, &HeaderMap::new(), &mut None)
                    .unwrap();
                ids.push(
                    map.get("prompt_cache_key")
                        .expect("carrier missing")
                        .get()
                        .to_string(),
                );
            }
            assert_ne!(ids[0], ids[1]);
        }
    }

    #[test]
    fn no_carriers_introduces_nothing_and_only_request_header_can_scope() {
        let filter = rotating(88);
        let mut map = body(r#"{"session_id":"not-a-body-rotation-carrier","input":[]}"#);
        let mut headers = HeaderMap::new();
        headers.insert("originator", HeaderValue::from_static("strip"));
        let mut query = Some("thread_id=strip&keep=ok".into());
        let prepared = filter.prepare(&mut map, &headers, &mut query).unwrap();
        prepared.apply_headers(&mut headers);
        assert_eq!(serde_json::to_string(&map).unwrap(), r#"{"input":[]}"#);
        assert!(headers.is_empty());
        assert_eq!(query.as_deref(), Some("keep=ok"));

        headers.insert(
            "x-client-request-id",
            HeaderValue::from_static("request-only"),
        );
        let plan = filter
            .prepare(&mut BTreeMap::new(), &headers, &mut None)
            .unwrap();
        plan.apply_headers(&mut headers);
        assert_eq!(headers.len(), 1);
        assert_ne!(
            headers
                .get("x-client-request-id")
                .expect("request carrier missing"),
            "request-only"
        );
    }

    #[test]
    fn concurrent_scopes_reserve_atomic_88_request_blocks() {
        use std::sync::{Arc, Barrier};
        let filter = Arc::new(rotating(88));
        let barrier = Arc::new(Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let filter = Arc::clone(&filter);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    (0..44)
                        .map(|_| {
                            (
                                rotate_body(&filter, "concurrent-a"),
                                rotate_body(&filter, "concurrent-b"),
                            )
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut a = BTreeMap::<String, usize>::new();
        let mut b = BTreeMap::<String, usize>::new();
        for thread in threads {
            for (left, right) in thread.join().unwrap() {
                *a.entry(left).or_default() += 1;
                *b.entry(right).or_default() += 1;
            }
        }
        assert_eq!(a.values().copied().collect::<Vec<_>>(), [88, 88, 88, 88]);
        assert_eq!(b.values().copied().collect::<Vec<_>>(), [88, 88, 88, 88]);
        assert!(a.keys().all(|key| !b.contains_key(key)));
    }

    #[test]
    fn scope_retention_evicts_oldest_without_disturbing_recent_scope() {
        let filter = rotating(88);
        let old = rotate_body(&filter, "oldest");
        let mut recent = String::new();
        // The documented retention bound is 4096 scopes per preset.
        for i in 0..4096 {
            recent = rotate_body(&filter, &format!("retained-{i}"));
        }
        assert_eq!(rotate_body(&filter, "retained-4095"), recent);
        assert_ne!(rotate_body(&filter, "oldest"), old);
    }

    #[test]
    fn idle_scopes_expire_on_activity_before_capacity_is_reached() {
        let mut state = RotationState::default();
        let start = Instant::now();
        assert_eq!(
            state.reserve("idle", 88, start, "replacement-a".into()),
            "replacement-a"
        );
        assert_eq!(
            state.reserve(
                "active",
                88,
                start + Duration::from_secs(900),
                "replacement-b".into()
            ),
            "replacement-b"
        );
        assert_eq!(
            state.reserve(
                "active",
                88,
                start + Duration::from_secs(1800),
                "unused".into()
            ),
            "replacement-b"
        );
        assert!(
            !state.scopes.contains_key("idle"),
            "expired identities must be reclaimed on activity even below capacity"
        );
        assert_eq!(
            state.reserve(
                "idle",
                88,
                start + Duration::from_secs(1801),
                "replacement-c".into()
            ),
            "replacement-c"
        );
    }

    #[test]
    fn absent_and_unusable_scope_never_allocate_retained_entries() {
        assert!(SessionFilter::new(SessionFilterConfig::default())
            .rotation
            .is_none());
        assert!(strip().rotation.is_none());
        let filter = rotating(88);
        for _ in 0..100 {
            filter
                .prepare(&mut BTreeMap::new(), &HeaderMap::new(), &mut None)
                .unwrap();
            rotate_body(&filter, "");
            rotate_body(&filter, &"s".repeat(1025));
            let mut headers = HeaderMap::new();
            headers.insert("session-id", HeaderValue::from_bytes(&[0xff]).unwrap());
            let mut query = Some("session_id=&x-client-request-id".into());
            let plan = filter
                .prepare(&mut BTreeMap::new(), &headers, &mut query)
                .unwrap();
            plan.apply_headers(&mut headers);
            assert_ne!(headers["session-id"].as_bytes(), &[0xff]);
            let query = query.unwrap();
            let id = headers["session-id"].to_str().unwrap();
            assert_eq!(query, format!("session_id={id}&x-client-request-id={id}"));
        }
        assert!(filter
            .rotation
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .scopes
            .is_empty());
    }

    #[test]
    fn maximum_length_scope_is_retained_but_no_longer_scope_is_retained() {
        let filter = rotating(88);
        let max = "s".repeat(1024);
        assert_eq!(rotate_body(&filter, &max), rotate_body(&filter, &max));
        let longer = "s".repeat(1025);
        assert_ne!(rotate_body(&filter, &longer), rotate_body(&filter, &longer));
        let multibyte = "é".repeat(512);
        assert_eq!(
            rotate_body(&filter, &multibyte),
            rotate_body(&filter, &multibyte)
        );
        let too_many_bytes = "é".repeat(513);
        assert_ne!(
            rotate_body(&filter, &too_many_bytes),
            rotate_body(&filter, &too_many_bytes)
        );
        let state = filter.rotation.as_ref().unwrap().lock().unwrap();
        assert_eq!(state.scopes.len(), 2);
        assert!(state.scopes.keys().all(|key| key.len() <= 1024));
    }

    #[test]
    fn intervals_one_and_u64_max_have_no_off_by_one_or_overflow() {
        let one = rotating(1);
        assert_ne!(rotate_body(&one, "scope"), rotate_body(&one, "scope"));
        let huge = rotating(u64::MAX);
        let first = rotate_body(&huge, "scope");
        for _ in 0..100 {
            assert_eq!(rotate_body(&huge, "scope"), first);
        }
        let zero = SessionFilter::new(SessionFilterConfig::Rotate { rotate_every: 0 });
        assert!(zero
            .prepare(&mut BTreeMap::new(), &HeaderMap::new(), &mut None)
            .is_err());
    }

    #[test]
    fn metadata_nesting_is_bounded_without_inspecting_deep_protected_content() {
        let deep = format!("{}0{}", "[".repeat(256), "]".repeat(256));
        let mut metadata = BTreeMap::new();
        metadata.insert(
            "metadata".to_string(),
            RawValue::from_string(deep.clone()).unwrap(),
        );
        assert!(strip()
            .prepare(&mut metadata, &HeaderMap::new(), &mut None)
            .is_err());
        let mut protected = BTreeMap::new();
        protected.insert(
            "input".to_string(),
            RawValue::from_string(deep.clone()).unwrap(),
        );
        strip()
            .prepare(&mut protected, &HeaderMap::new(), &mut None)
            .unwrap();
        assert_eq!(protected["input"].get(), deep);
    }

    #[test]
    fn query_aliases_without_values_rotate_without_adding_other_carriers() {
        let filter = rotating(88);
        let mut query = Some("flag&SESSION%5fID&keep=%2f&&session-id=&codex_session_id&x_session_affinity=&x_client_request_id".into());
        let mut map = body(r#"{"input":[]}"#);
        let mut headers = HeaderMap::new();
        let plan = filter.prepare(&mut map, &headers, &mut query).unwrap();
        plan.apply_headers(&mut headers);
        assert!(headers.is_empty());
        assert_eq!(
            map.keys().map(String::as_str).collect::<Vec<_>>(),
            ["input"]
        );
        let query = query.unwrap();
        let id = query
            .split('&')
            .nth(1)
            .unwrap()
            .split_once('=')
            .expect("empty carrier must get an ID")
            .1;
        assert!(!id.is_empty());
        assert_eq!(query, format!("flag&SESSION%5fID={id}&keep=%2f&&session-id={id}&codex_session_id={id}&x_session_affinity={id}&x_client_request_id={id}"));
    }

    #[test]
    fn unrelated_query_is_not_reserialized_and_empty_query_stays_present() {
        for raw in ["", "flag&k=a+b&k=a%20b&k=%2f%2F&&odd=%ZZ", "&&"] {
            let mut query = Some(raw.to_string());
            strip()
                .prepare(&mut BTreeMap::new(), &HeaderMap::new(), &mut query)
                .unwrap();
            assert_eq!(query.as_deref(), Some(raw));
        }
        let mut query = None;
        strip()
            .prepare(&mut BTreeMap::new(), &HeaderMap::new(), &mut query)
            .unwrap();
        assert_eq!(query, None);
    }
}
