//! Narrow exception to terminal HTTP 400 for Responses Create only.
use http::{header, HeaderMap, StatusCode};
use serde_json::Value;

pub(crate) const MAX_RETRIES: usize = 2;

pub(crate) fn eligible(status: StatusCode, headers: &HeaderMap) -> bool {
    status == StatusCode::BAD_REQUEST
        && headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .all(|v| v == "identity")
}

// Match the whole diagnostic, not a substring of arbitrary error or model text.
pub(crate) fn diagnostic(text: &str) -> bool {
    if text.len() > 384 {
        return false;
    }
    let text = text.trim_ascii();
    let text = text.strip_prefix("HTTP 400: ").unwrap_or(text);
    let Some((channel, host)) = text
        .strip_prefix("loop detected: request looped back from upstream ext-channel#")
        .and_then(|tail| tail.strip_suffix(')'))
        .and_then(|tail| tail.split_once('('))
    else {
        return false;
    };
    (1..=10).contains(&channel.len())
        && channel.bytes().all(|b| b.is_ascii_digit())
        && host.len() <= 253
        && host
            .rsplit_once('.')
            .is_some_and(|(_, tld)| tld.bytes().any(|b| b.is_ascii_alphabetic()))
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

fn has_output(value: &Value) -> bool {
    value
        .get("output")
        .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
        || [
            "delta",
            "output_text",
            "content",
            "choices",
            "item",
            "tool_calls",
        ]
        .iter()
        .any(|field| value.get(field).is_some())
}

pub(crate) fn envelope(value: &Value) -> bool {
    if has_output(value)
        || value.get("response").is_some_and(has_output)
        || value
            .get("type")
            .is_some_and(|t| !matches!(t.as_str(), Some("error" | "response.failed")))
    {
        return false;
    }
    crate::codex::controller::error_object(value)
        .filter(|error| !has_output(error))
        .and_then(|error| error.get("message"))
        .and_then(Value::as_str)
        .is_some_and(diagnostic)
}

pub(crate) fn plain(bytes: &[u8]) -> bool {
    bytes.len() <= 384 && std::str::from_utf8(bytes).is_ok_and(diagnostic)
}

pub(crate) fn matches_body(headers: &HeaderMap, bytes: &[u8]) -> bool {
    if super::is_event_stream(headers) {
        // Ordinary Create already owns the complete bounded error body here.
        use crate::codex::preflight::{Decision, Inspector};
        let mut inspector = Inspector::new(true);
        return inspector.feed(bytes, crate::ERROR_BODY_CAP).is_none()
            && inspector.finish() == Decision::LoopOnly;
    }
    plain(bytes) || serde_json::from_slice(bytes).is_ok_and(|value| envelope(&value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const MSG: &str =
        "loop detected: request looped back from upstream ext-channel#26(zoowyoo.xyz)";

    #[test]
    fn only_complete_bounded_diagnostics_and_supported_envelopes() {
        let headers = HeaderMap::new();
        assert!(plain(MSG.as_bytes()));
        assert!(diagnostic("HTTP 400: loop detected: request looped back from upstream ext-channel#1(edge-2.RELAY.test)"));
        for tail in [
            "(relay.test)",
            "-1(relay.test)",
            "2a(relay.test)",
            "12345678901(relay.test)",
            "1()",
            "1(test)",
            "1(-bad.test)",
            "1(a..test)",
            "1(host.test/path)",
            "1(host.test:443)",
            "1(host.test) extra",
            "1(127.0.0.1)",
        ] {
            assert!(!diagnostic(&MSG.replace("26(zoowyoo.xyz)", tail)), "{tail}");
        }
        assert!(!diagnostic(&MSG.replace("zoowyoo", &"x".repeat(64))));
        assert!(!diagnostic(&format!("HTTP 429: {MSG}")));
        assert!(!diagnostic(&format!("{}{}", " ".repeat(400), MSG)));
        assert!(!plain(&[MSG.as_bytes(), &[0xff]].concat()));
        for value in [
            json!({"error":{"message":MSG}}),
            json!({"type":"error","message":MSG}),
            json!({"type":"response.failed","response":{"error":{"message":MSG}}}),
        ] {
            assert!(envelope(&value));
            assert!(!matches_body(
                &headers,
                format!("{value} trailing").as_bytes()
            ));
        }
        for value in [
            json!(MSG),
            json!({"message":MSG}),
            json!({"error":MSG}),
            json!({"error":{"code":MSG}}),
            json!({"error":{"message":format!("quoted: {MSG}")}}),
            json!({"type":"response.output_text.delta","delta":MSG}),
            json!({"output":[{"text":MSG}]}),
        ] {
            assert!(!envelope(&value), "{value}");
        }
    }
}
