//! Request-scoped session metadata filtering.
//!
//! Behavioral adaptation of Nayumi.DEV's XingChi-Session-Filter `server.js`,
//! pinned at e0670259fc9682ac69d506b447f7aad00f0346c9:
//! https://raw.githubusercontent.com/nayumiDEV/XingChi-Session-Filter/e0670259fc9682ac69d506b447f7aad00f0346c9/server.js
//! SHA-256: c594bf1d03b5c8542c48cca1e1164d81a70d467dff1ca39e7f0ad5d955334331.
//! Only the blacklist/normalization/protected-subtree behavior is adapted;
//! upstream's rotation implementation is deliberately not used.

use std::collections::BTreeMap;

use http::HeaderMap;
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
fn decode_query(raw: &str) -> String {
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
    String::from_utf8_lossy(&decoded).into_owned()
}

pub struct SessionFilter {
    config: SessionFilterConfig,
}

impl SessionFilter {
    pub fn new(config: SessionFilterConfig) -> Self {
        Self { config }
    }

    pub fn prepare(
        &self,
        map: &mut BTreeMap<String, Box<RawValue>>,
        _headers: &HeaderMap,
        query: &mut Option<String>,
    ) -> Result<PreparedSession, String> {
        if !self.config.enabled() {
            return Ok(PreparedSession { enabled: false });
        }
        for key in map.keys().cloned().collect::<Vec<_>>() {
            if blacklisted(&normalize(&key)) {
                map.remove(&key);
            } else if !protected(&key) {
                if let Some(filtered) = filter_raw(&map[&key], 0)? {
                    map.insert(key, filtered);
                }
            }
        }
        if let Some(raw) = query {
            let kept: Vec<_> = raw
                .split('&')
                .filter(|part| {
                    let name = part.split_once('=').map_or(*part, |(name, _)| name);
                    !blacklisted(&normalize(&decode_query(name)))
                })
                .collect();
            if kept.len() != raw.split('&').count() {
                *query = if kept.is_empty() {
                    None
                } else {
                    Some(kept.join("&"))
                };
            }
        }
        Ok(PreparedSession { enabled: true })
    }
}

/// Immutable dispatch plan: prepare once, then apply after extra_headers on
/// every transport/status retry. Applying a plan never reserves another slot.
pub struct PreparedSession {
    enabled: bool,
}

impl PreparedSession {
    pub fn apply_headers(&self, headers: &mut HeaderMap) {
        if self.enabled {
            let remove: Vec<_> = headers
                .keys()
                .filter(|name| blacklisted(&normalize(name.as_str())))
                .cloned()
                .collect();
            for name in remove {
                headers.remove(name);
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
