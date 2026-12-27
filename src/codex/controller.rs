//! Request recovery decisions. No telemetry or independent retry pools.
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LimitKind { Request, Session, Turn, Context }

#[derive(Debug)]
pub(crate) struct Allowance { limit: usize, used: usize }
impl Allowance {
    pub(crate) fn new(limit: usize) -> Self { Self { limit: limit.max(1), used: 0 } }
    pub(crate) fn remaining(&self) -> usize { self.limit.saturating_sub(self.used) }
    pub(crate) fn submitted(&mut self) -> Result<(), &'static str> {
        if self.remaining() == 0 { return Err("request submission allowance exhausted"); }
        self.used += 1;
        Ok(())
    }
    pub(crate) fn used(&self) -> usize { self.used }
    /// Keep the physical send fence even without a configured count: in long
    /// mode each admitted delay authorizes exactly one more H2/H3 submission.
    pub(crate) fn schedule_retry(
        &mut self,
        eligible: bool,
        budget: &mut crate::retry_wait::Budget,
    ) -> Option<std::time::Duration> {
        let delay = budget.schedule_if(eligible, self.used.checked_sub(1)?)?;
        if matches!(budget, crate::retry_wait::Budget::Long { .. }) {
            self.limit = self.used.checked_add(1)?;
        }
        Some(delay)
    }
    /// Only a positively known-unsent scoped reservation may refund. Never
    /// refund a rejected/ambiguous HEADERS handoff or a lost response.
    pub(crate) fn refund_known_unsent(&mut self) { self.used=self.used.saturating_sub(1); }
}

pub(crate) fn error_object(value: &Value) -> Option<&Value> {
    // JS source truthiness: null/false/zero/empty string fall through; objects do not.
    fn truthy(v: &Value) -> bool {
        match v { Value::Null => false, Value::Bool(b) => *b, Value::Number(n) => n.as_f64() != Some(0.0), Value::String(s) => !s.is_empty(), _ => true }
    }
    let error = value.get("error").filter(|v| truthy(v))
        .or_else(|| value.get("response").and_then(|r| r.get("error")).filter(|v| truthy(v)))
        .or_else(|| (value.get("type").and_then(Value::as_str) == Some("error")).then_some(value))?;
    error.is_object().then_some(error)
}

pub(crate) fn limit_kind(value: &Value) -> Option<LimitKind> {
    let error = error_object(value)?;
    let code = error.get("code").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
    match code.as_str() {
        "session_turn_limit_exceeded" | "session_turn_limit" => return Some(LimitKind::Turn),
        "session_request_limit_exceeded" | "session_request_limit" | "session_limit_exceeded" | "too_many_session_requests" => return Some(LimitKind::Request),
        "session_expired" | "session_not_found" | "invalid_session" | "invalid_session_id" | "session_closed" => return Some(LimitKind::Session),
        "context_length_exceeded" | "max_context_length_exceeded" | "context_window_exceeded" | "input_too_long" => return Some(LimitKind::Context),
        _ => {}
    }
    // Regexes operate on UTF-16 code-unit positions like the source JS, and only
    // ASCII keywords matter. Preserve line terminators because JS dot excludes them.
    let message = error.get("message").and_then(Value::as_str).unwrap_or("");
    let units: String = message.encode_utf16().map(|u| match u { 0x000d|0x2028|0x2029 => '\n', 0..=127 => char::from_u32(u as u32).unwrap_or('#'), _ => '#' }).collect();
    static PATTERNS: std::sync::LazyLock<[regex::bytes::Regex;3]> = std::sync::LazyLock::new(|| {
        [
            r"(?:maximum|max|exceed|too.{0,12}long|too.{0,12}large).{0,45}(?:context.{0,12}(?:length|window)|input.{0,12}tokens)|(?:context.{0,12}(?:length|window)).{0,45}(?:exceed|maximum|too.{0,12}long)",
            r"session.{0,40}turn.{0,40}(limit|cap|exceed)|(?:reached|exceeded).{0,15}[0-9]+.{0,10}model turns",
            r"session.{0,35}(?:request.{0,20}(?:limit|cap|exceed)|expired|not found|closed)|request.{0,20}(?:limit|cap).{0,30}(?:per|for this) session",
        ].map(|s| regex::bytes::RegexBuilder::new(s).case_insensitive(true).unicode(false).build().expect("fixed ASCII recovery regex"))
    });
    for (pattern,kind) in PATTERNS.iter().zip([LimitKind::Context,LimitKind::Turn,LimitKind::Session]) {
        if pattern.is_match(units.as_bytes()) { return Some(kind); }
    }
    None
}

pub(crate) fn permanent(value: &Value) -> bool {
    let Some(error) = value.get("error").filter(|v| v.is_object()) else { return false; };
    let code = error.get("code").and_then(Value::as_str).filter(|s| !s.is_empty())
        .or_else(|| error.get("type").and_then(Value::as_str)).unwrap_or("").to_ascii_lowercase();
    matches!(code.as_str(),"insufficient_quota"|"quota_exceeded"|"billing_hard_limit_reached"|"invalid_api_key"|"authentication_error"|"permission_denied"|"content_policy_violation"|"account_deactivated")
}


/// Check only transform/routing authorities; unrelated values remain opaque.
/// Do this against ingress bytes before its BTreeMap can hide a repeated key.
pub(crate) fn validate_control_duplicates(bytes: &[u8]) -> Result<(), String> {
    use serde::de::{MapAccess, Visitor};
    struct Controls;
    impl<'de> Visitor<'de> for Controls {
        type Value = ();
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("a native Responses object") }
        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            let mut seen = std::collections::HashSet::new();
            while let Some(key) = map.next_key::<String>()? {
                if matches!(key.as_str(),"model"|"input"|"stream"|"previous_response_id"|"conversation"|"store"|"background"|"session_id"|"conversation_id"|"prompt_cache_key") && !seen.insert(key) {
                    return Err(serde::de::Error::custom("duplicate Codex routing/transform control"));
                }
                let _: &serde_json::value::RawValue = map.next_value()?;
            }
            Ok(())
        }
    }
    use serde::de::Deserializer;
    let mut deserializer=serde_json::Deserializer::from_slice(bytes);
    deserializer.deserialize_map(Controls).map_err(|_| "Ambiguous or malformed Codex routing/transform controls".to_string())?;
    deserializer.end().map_err(|_| "Trailing native request data".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn duplicate_control_detection_keeps_opaque_native_numbers_and_unknown_fields() {
        assert!(validate_control_duplicates(br#"{"model":"a","mo\u0064el":"b","input":[]}"#).is_err());
        assert!(validate_control_duplicates(br#"{"input":[],"input":[]}"#).is_err());
        assert!(validate_control_duplicates(br#"{"unknown":1,"unknown":2,"input":[{"opaque":123456789012345678901234567890123456789012345678901234567890}]}"#).is_ok());
    }
    #[test]
    fn error_message_fallback_is_bounded_and_envelope_only() {
        assert_eq!(limit_kind(&json!({"error":{"message":"Session expired"}})),Some(LimitKind::Session));
        assert_eq!(limit_kind(&json!({"error":{"message":"You reached 105 model turns"}})),Some(LimitKind::Turn));
        assert_eq!(limit_kind(&json!({"error":{"message":"Maximum context window exceeded"}})),Some(LimitKind::Context));
        assert_eq!(limit_kind(&json!({"error":{"message":format!("session{}expired", "x".repeat(36))}})),None);
        assert!(permanent(&json!({"error":{"code":"invalid_api_key"}})));
        assert!(!permanent(&json!({"error":{"code":"upstream_error"}})));
    }

    #[test]
    fn source_message_dot_never_crosses_any_js_line_terminator() {
        for separator in ["\r","\n","\u{2028}","\u{2029}"] {
            assert_eq!(limit_kind(&json!({"error":{"message":format!("session{separator}expired")}})),None,"{separator:?}");
        }
        assert_eq!(limit_kind(&json!({"error":{"message":format!("session{}expired","😀".repeat(17))}})),Some(LimitKind::Session));
        assert_eq!(limit_kind(&json!({"error":{"message":format!("session{}expired","😀".repeat(18))}})),None);
    }

    #[test]
    fn souffle_stubborn_one_physical_grant_per_admitted_sleep() {
        use crate::retry_wait::Budget;
        use std::time::Duration;
        let mut allowance = Allowance::new(1);
        let mut budget = Budget::new(None);
        allowance.submitted().unwrap();
        assert!(allowance.schedule_retry(false, &mut budget).is_none());
        assert!(allowance.submitted().is_err());
        let mut sum = Duration::ZERO;
        while let Some(delay) = allowance.schedule_retry(true, &mut budget) {
            sum += delay;
            assert!(sum <= Duration::from_secs(1_800));
            allowance.submitted().unwrap();
            assert!(allowance.submitted().is_err());
        }
        assert!((410..=938).contains(&allowance.used()));
        assert!(sum + Duration::from_micros(4_427_500) > Duration::from_secs(1_800));
        assert_eq!(allowance.remaining(), 0);
        assert!(allowance.submitted().is_err());
    }

    #[test]
    fn physical_allowance_accepts_above_fifteen_and_has_no_free_branch() {
        for limit in [1,15,20,37] {
            let mut allowance = Allowance::new(limit);
            for _ in 0..limit { allowance.submitted().unwrap(); }
            assert_eq!(allowance.used(),limit);
            assert_eq!(allowance.remaining(),0);
            assert!(allowance.submitted().is_err());
            assert_eq!(allowance.used(),limit);
        }
    }
    #[test]
    fn submission_boundary_replans_without_charge_and_never_overruns() {
        let mut allowance = Allowance::new(20);
        // Actual network entry uses the same pure boundary on H2 and H3.
        assert!(crate::upstream::controlled_submission_for_test("actual", Some("old"), &mut allowance).is_err());
        assert_eq!(allowance.used(), 0);
        for _ in 0..20 { crate::upstream::controlled_submission_for_test("actual", Some("actual"), &mut allowance).unwrap(); }
        assert!(crate::upstream::controlled_submission_for_test("actual", Some("actual"), &mut allowance).is_err());
        assert_eq!(allowance.used(), 20);
    }

    #[test]
    fn structured_session_errors_only_not_generated_prose() {
        assert_eq!(limit_kind(&json!({"error":{"code":"session_expired"}})),Some(LimitKind::Session));
        assert_eq!(limit_kind(&json!({"response":{"error":{"code":"session_request_limit_exceeded"}}})),Some(LimitKind::Request));
        assert_eq!(limit_kind(&json!({"error":{"code":"session_turn_limit_exceeded"}})),Some(LimitKind::Turn));
        assert_eq!(limit_kind(&json!({"error":{"code":"context_length_exceeded"}})),Some(LimitKind::Context));
        assert_eq!(limit_kind(&json!({"output":[{"text":"session expired: too many requests"}]})),None);
    }
}
