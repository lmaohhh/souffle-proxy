//! Complete-event, precommit inspection. All received raw chunks are restored
//! for final forwarding; an HTTP fragment is never mistaken for an SSE event.
use super::controller::{limit_kind, LimitKind};
use crate::upstream::BodyStream;
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::Value;
use std::time::Duration;

pub(crate) const PREFIX_CAP: usize = 256 * 1024;

// Match the Chat error preview limit. Never format a whole Responses object:
// it can contain prompts, tool arguments, generated output or session IDs.
fn log_preview(text: &str) -> String {
    // Bound the redactor's work too, with lookahead past the displayed prefix.
    let prefix = &text[..text.floor_char_boundary(1024)];
    super::observer::redact(prefix)
        .chars()
        .take(200)
        .map(|c| if c.is_control() || c.is_whitespace() { ' ' } else { c })
        .collect()
}

fn error_preview(error: &Value) -> Option<String> {
    let field = |key: &str| error.get(key).and_then(Value::as_str).filter(|s| !s.is_empty());
    let code = field("code").or_else(|| field("type").filter(|&t| t != "error"));
    let message = field("message").or_else(|| field("detail")).or_else(|| error.as_str());
    match (code, message) {
        (Some(code), Some(message)) => Some(log_preview(&format!(
            "{}: {}", &code[..code.floor_char_boundary(256)],
            &message[..message.floor_char_boundary(1024)]
        ))),
        (Some(text), None) | (None, Some(text)) => Some(log_preview(text)),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decision { Continue, Retry(LimitKind), ErrorOnly, LoopOnly, HistoryGuardOnly, PrefixLimit, TimedOut }

#[derive(Default)]
pub(crate) struct Inspector {
    pending: Vec<u8>,
    scan: usize,
    decision: Option<Decision>,
    inspect_loop: bool,
    inspect_history: bool,
    ordinary_error: Option<Decision>,
    ordinary_closed: bool,
    preview: Option<String>,
    #[cfg(test)]
    scanned_bytes: usize,
}
impl Inspector {
    pub(crate) fn new(inspect_loop: bool) -> Self {
        Self { inspect_loop, ..Self::default() }
    }
    pub(crate) fn feed(&mut self, bytes: &[u8], cap: usize) -> Option<Decision> {
        if self.decision.is_some() { return self.decision; }
        self.pending.extend_from_slice(bytes);
        let mut consumed = 0;
        loop {
            // Exact selected grammar: optional CR, LF, optional CR, LF, including mixed endings.
            // Leave only an unfinished delimiter's first LF unexamined. Other
            // bytes cannot become a delimiter when a later fragment arrives.
            let end = loop {
                if self.scan == self.pending.len() { break None; }
                let pos = self.scan;
                #[cfg(test)]
                { self.scanned_bytes += 1; }
                if self.pending[pos] == b'\n' {
                    match (self.pending.get(pos + 1), self.pending.get(pos + 2)) {
                        (Some(b'\n'), _) => break Some(pos + 2),
                        (Some(13), Some(b'\n')) => break Some(pos + 3),
                        (None, _) | (Some(13), None) => break None,
                        _ => {}
                    }
                }
                self.scan += 1;
            };
            let Some(end) = end else { break; };
            let decision = frame_decision(
                &self.pending[consumed..end], &mut self.ordinary_closed,
                self.inspect_loop, self.inspect_history, &mut self.preview,
            );
            consumed = end;
            self.scan = end;
            match decision {
                Some(Decision::ErrorOnly | Decision::LoopOnly | Decision::HistoryGuardOnly) if self.ordinary_closed => {
                    self.decision = Some(Decision::Continue);
                }
                Some(error @ (Decision::ErrorOnly | Decision::LoopOnly | Decision::HistoryGuardOnly)) => {
                    // Mixed diagnostics can still prove ordinary HTTP errors, but
                    // never the narrow upstream-loop exception for HTTP 400.
                    self.ordinary_error = Some(match self.ordinary_error {
                        None => error,
                        Some(previous) if previous == error => previous,
                        Some(Decision::LoopOnly) if !self.inspect_history => error,
                        _ => Decision::ErrorOnly,
                    });
                }
                Some(decision) => {
                    // Once an ordinary error starts EOF inspection, a later
                    // different failure is not a proven error-only envelope.
                    self.decision = Some(if self.ordinary_error.is_some() { Decision::Continue } else { decision });
                }
                None if self.ordinary_error.is_some() && self.ordinary_closed => {
                    self.decision = Some(Decision::Continue);
                }
                None => {}
            }
            if self.decision.is_some() { break; }
        }
        // Borrow complete frames in place, then shift the incomplete tail just
        // once per feed, not once per frame in a coalesced transport chunk.
        if consumed != 0 {
            self.pending.drain(..consumed);
            self.scan -= consumed;
        }
        if self.decision.is_none() && self.pending.len() >= cap { self.decision = Some(Decision::PrefixLimit); }
        self.decision
    }
    pub(crate) fn finish(&self) -> Decision {
        // A complete frame is not a complete body. EOF is necessary: a later
        // substantive/unknown/malformed event must still be able to close replay.
        if self.pending.is_empty() && !self.ordinary_closed && self.decision.is_none() {
            return self.ordinary_error.unwrap_or(Decision::Continue);
        }
        Decision::Continue
    }
}

/// Only the explicit SSE error grammar with a known error-descriptor shape is
/// eligible for ordinary status retry. Unknown fields/types never become safe
/// merely because they contain an error key. No error-code allow/deny list here.
fn ordinary_error(event: &Value, direct_error: bool) -> Option<&serde_json::Map<String, Value>> {
    let fields = event.as_object()?;
    if !direct_error && fields.get("type").and_then(Value::as_str) != Some("error") { return None; }
    let descriptor = if let Some(error) = fields.get("error") {
        if fields.keys().any(|key| !matches!(key.as_str(), "type" | "error"))
            || fields.get("type").is_some_and(|typ| typ.as_str() != Some("error"))
        { return None; }
        error.as_object()?
    } else { fields };
    if descriptor.keys().any(|key| !matches!(key.as_str(), "type" | "code" | "message" | "param"))
        || descriptor.values().any(|value| !value.is_null() && !value.is_string())
        || !["code", "message"].iter().any(|key| descriptor.get(*key).and_then(Value::as_str).is_some_and(|s| !s.is_empty()))
    { return None; }
    Some(descriptor)
}

fn frame_decision(
    frame: &[u8], ordinary_closed: &mut bool, inspect_loop: bool, inspect_history: bool, preview: &mut Option<String>,
) -> Option<Decision> {
    let Ok(text) = std::str::from_utf8(frame) else { return Some(Decision::Continue); };
    let mut data = String::new();
    let mut direct_error = false;
    let mut named_event = None;
    for line in text.split('\n').map(|line| line.strip_suffix('\r').unwrap_or(line)) {
        if let Some(value) = line.strip_prefix("data:") {
            if !data.is_empty() { data.push('\n'); }
            data.push_str(value.trim_start());
        }
        if line.get(..6).is_some_and(|prefix| prefix.eq_ignore_ascii_case("event:")) {
            let name = line[6..].trim();
            named_event = Some(name);
            if name.eq_ignore_ascii_case("error") { direct_error = true; }
        }
    }
    if data.is_empty() { return None; }
    let Ok(event) = serde_json::from_str::<Value>(&data) else { return Some(Decision::Continue); };
    if inspect_history && !crate::session_isolation::precommit_empty(&event) {
        return Some(Decision::Continue);
    }
    let error_event = named_event.is_none_or(|name| name.is_empty() || name.eq_ignore_ascii_case("error") || name == "message");
    // In a 400, words in a channel hostname are not a session diagnostic.
    // Establish the exact error shape before the broader reactive fallback;
    // the Inspector still requires a clean EOF for this decision.
    let descriptor = if direct_error {
        Some(event.get("error").unwrap_or(&event))
    } else {
        super::controller::error_object(&event)
    };
    if preview.is_none() {
        *preview = descriptor.and_then(error_preview);
    }
    if inspect_loop && error_event && ordinary_error(&event, direct_error)
        .and_then(|error| error.get("message")).and_then(Value::as_str)
        .is_some_and(crate::responses::upstream_loop::diagnostic)
    { return Some(Decision::LoopOnly); }
    if inspect_history && ((error_event && ordinary_error(&event, direct_error)
        .is_some_and(crate::session_isolation::guard_fields))
        || (event.get("type").and_then(Value::as_str) == Some("response.failed")
            && named_event.is_none_or(|name| matches!(name, ""|"message"|"response.failed"))
            && crate::session_isolation::guard_envelope(&event)))
    { return Some(Decision::HistoryGuardOnly); }
    let kind = if inspect_history { None } else if direct_error {
        limit_kind(&serde_json::json!({"error": event.get("error").unwrap_or(&event)}))
    } else { limit_kind(&event) };
    if let Some(kind) = kind { return Some(Decision::Retry(kind)); }
    // Existing reactive source grammar is unchanged. The new ordinary-error
    // permission additionally requires a recognized SSE event name (or the
    // default message event), not an unknown named carrier with error-like data.
    if error_event && ordinary_error(&event, direct_error).is_some() {
        return Some(Decision::ErrorOnly);
    }
    let typ = event.get("type").and_then(Value::as_str).unwrap_or("");
    let empty_text = |v: &Value| v.get("type").and_then(Value::as_str) == Some("output_text")
        && v.get("text").is_none_or(|t| t.is_null() || t == "" || t == false || t == 0);
    let empty_message = event.get("item").is_some_and(|item| {
        item.get("type").and_then(Value::as_str)==Some("message")
        && item.get("role").and_then(Value::as_str)==Some("assistant")
        && item.get("content").and_then(Value::as_array).is_some_and(|parts| parts.iter().all(empty_text))
        && item.get("tool_calls").and_then(Value::as_array).is_none_or(|calls| calls.is_empty())
    });
    let safe = matches!(typ,"response.created"|"response.in_progress"|"response.queued")
        || (matches!(typ,"response.output_item.added"|"response.output_item.done") && empty_message)
        || (typ=="response.content_part.added" && event.get("part").is_some_and(empty_text));
    // An unfamiliar carrier must not inherit ordinary-error EOF permission
    // from its JSON payload type. Preserve the preexisting reactive grammar:
    // remember this distinction until an ordinary error is seen, without
    // changing how a later selected request/session limit is classified.
    if safe && named_event.is_some_and(|name| !name.is_empty() && name!="message" && name!=typ) {
        *ordinary_closed=true;
    }
    (!safe).then_some(Decision::Continue)
}

pub(crate) async fn peek_stream(
    upstream: &mut BodyStream, max_body: usize, timeout: Duration, inspect_loop: bool,
) -> (Decision, Option<String>) {
    peek_mode(upstream, max_body, timeout, inspect_loop, false).await
}

pub(crate) async fn peek_isolated(upstream: &mut BodyStream, max_body: usize, timeout: Duration, inspect_loop: bool) -> (Decision, Option<String>) {
    peek_mode(upstream, max_body, timeout, inspect_loop, true).await
}

async fn peek_mode(upstream: &mut BodyStream, max_body: usize, timeout: Duration, inspect_loop: bool, inspect_history: bool) -> (Decision, Option<String>) {
    let cap = PREFIX_CAP.min(max_body);
    let mut inspector = Inspector { inspect_history, ..Inspector::new(inspect_loop) };
    let mut buffered: Vec<Bytes> = Vec::new();
    let mut size = 0usize;
    let deadline = tokio::time::Instant::now() + timeout;
    let outcome = loop {
        let until = if inspect_history { deadline } else { tokio::time::Instant::now() + timeout };
        match tokio::time::timeout_at(until, upstream.next()).await {
            Ok(Some(Ok(chunk))) => {
                let room = cap.saturating_sub(size);
                size = size.saturating_add(chunk.len());
                let inspect = chunk.len().min(room);
                let decision = inspector.feed(&chunk[..inspect], cap);
                buffered.push(chunk);
                if let Some(decision) = decision { break decision; }
                if size >= cap { break Decision::PrefixLimit; }
            }
            Ok(Some(Err(error))) => {
                upstream.prepend_buffered(buffered, Some(error));
                return (Decision::Continue, None);
            }
            Ok(None) => break inspector.finish(),
            Err(_) => break Decision::TimedOut,
        }
    };
    upstream.prepend_buffered(buffered, None);
    (outcome, inspector.preview)
}

pub(crate) struct BufferedInspection {
    pub(crate) preview: Option<String>,
    pub(crate) value: Option<Value>,
    pub(crate) plain_loop: bool,
    pub(crate) complete: bool,
    pub(crate) timed_out: bool,
}

pub(crate) async fn peek_buffered(upstream: &mut BodyStream, cap: usize, timeout: Duration) -> BufferedInspection {
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut first: Option<usize> = None;
    let mut aggregate: Option<Vec<u8>> = None;
    let mut size = 0usize;
    let deadline=tokio::time::Instant::now()+timeout;
    let mut complete=false;
    let mut timed_out=false;
    loop {
        match tokio::time::timeout_at(deadline,upstream.next()).await {
            Ok(Some(Ok(chunk))) => {
                let over = chunk.len() > cap.saturating_sub(size);
                chunks.push(chunk);
                if over { break; }
                let chunk = chunks.last().expect("received chunk was retained");
                if chunk.is_empty() { continue; }
                if let Some(buffer) = &mut aggregate {
                    buffer.extend_from_slice(chunk);
                } else if let Some(index) = first {
                    let mut buffer = Vec::with_capacity(size + chunk.len());
                    buffer.extend_from_slice(&chunks[index]);
                    buffer.extend_from_slice(chunk);
                    aggregate = Some(buffer);
                } else {
                    // The raw replay queue already owns this chunk. Borrow it
                    // at EOF, without copying bytes or cloning a Bytes handle.
                    first = Some(chunks.len() - 1);
                }
                size += chunk.len();
            }
            Ok(Some(Err(error))) => {
                upstream.prepend_buffered(chunks,Some(error));
                return BufferedInspection { preview: None, value: None, plain_loop: false, complete:false, timed_out:false };
            }
            Ok(None) => { complete=true; break; }
            Err(_) => { timed_out=true; break; }
        }
    }
    let inspection = aggregate.as_deref().unwrap_or_else(|| first.map_or(&[][..], |index| chunks[index].as_ref()));
    let value = complete.then(|| serde_json::from_slice(inspection).ok()).flatten();
    let plain_loop = complete && value.is_none() && crate::responses::upstream_loop::plain(inspection);
    let preview = if let Some(value) = &value {
        super::controller::error_object(value)
            .or_else(|| value.get("error"))
            .and_then(error_preview)
    } else if complete {
        // Don't dump malformed JSON, partially read bodies or binary data.
        std::str::from_utf8(inspection).ok().map(str::trim)
            .filter(|s| !s.is_empty() && !s.starts_with(['{', '[']) && !s.contains('\0'))
            .map(log_preview)
    } else { None };
    upstream.prepend_buffered(chunks,None);
    BufferedInspection { value, plain_loop, complete, timed_out, preview }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolation_sse_guard_is_eof_only_and_never_post_output() {
        let guard = serde_json::json!({"type":"error","error":{"code":"session_turn_limit_exceeded","message":crate::session_isolation::GUARD_ENGLISH}});
        let frame = format!("event: error\ndata: {guard}\n\n");
        for split in 0..=frame.len() {
            let mut inspector=Inspector {inspect_history:true,..Inspector::new(false)};
            assert_eq!(inspector.feed(&frame.as_bytes()[..split],4096),None);
            assert_eq!(inspector.feed(&frame.as_bytes()[split..],4096),None);
            assert_eq!(inspector.finish(),Decision::HistoryGuardOnly);
        }
        for prefix in [
            "data: {\"type\":\"response.created\",\"response\":{\"output\":[{\"type\":\"reasoning\",\"content\":\"visible\"}]}}\n\n",
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"visible\"}\n\n",
            "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"reasoning\"}\n\n",
            "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n",
            "event: unknown\ndata: {}\n\n",
            "data: invalid-json\n\n",
        ] {
            let mut inspector=Inspector {inspect_history:true,..Inspector::new(false)};
            assert_eq!(inspector.feed(format!("{prefix}{frame}").as_bytes(),4096),Some(Decision::Continue));
            assert_eq!(inspector.finish(),Decision::Continue);
        }
        for suffix in ["data: incomplete", "data: invalid\n\n", "event: unfamiliar\ndata: {}\n\n"] {
            let mut inspector=Inspector {inspect_history:true,..Inspector::new(false)};
            let _=inspector.feed(format!("{frame}{suffix}").as_bytes(),4096);
            assert_eq!(inspector.finish(),Decision::Continue);
        }
    }

    #[test]
    fn mixed_line_endings_match_source_at_every_split() {
        for ending in ["\n\n","\r\n\r\n","\n\r\n","\r\n\n"] {
            let frame=format!("data: {{\"type\":\"response.failed\",\"response\":{{\"error\":{{\"code\":\"session_expired\"}}}}}}{ending}");
            for split in 0..=frame.len() {
                let mut inspector=Inspector::default();
                let decision=inspector.feed(&frame.as_bytes()[..split],1024).or_else(|| inspector.feed(&frame.as_bytes()[split..],1024));
                assert_eq!(decision,Some(Decision::Retry(LimitKind::Session)),"{ending:?} split={split}");
            }
        }
    }

    #[test]
    fn complete_events_distinguish_safe_prelude_from_visible_output_before_limit() {
        let safe = b"data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"session_expired\"}}}\n\n";
        let mut inspector = Inspector::default();
        assert_eq!(inspector.feed(safe,1024),Some(Decision::Retry(LimitKind::Session)));
        let visible = b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"session_expired\"}}}\n\n";
        assert_eq!(Inspector::default().feed(visible,1024),Some(Decision::Continue));
    }
    #[test]
    fn empty_message_prelude_and_fragmented_crlf_error_match_coalesced() {
        let frames = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\r\n\r\nevent: error\r\ndata: {\"code\":\"invalid_session\"}\r\n\r\n";
        let mut inspector=Inspector::default();
        let mut decision=None;
        for byte in frames { decision=inspector.feed(&[*byte],1024).or(decision); }
        assert_eq!(decision,Some(Decision::Retry(LimitKind::Session)));
    }
    #[test]
    fn split_boundaries_unknown_frames_and_native_payloads_close_replay() {
        let error=b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"session_expired\"}}}\r\n\r\n";
        for split in 0..=error.len() {
            let mut inspector=Inspector::default();
            let first=inspector.feed(&error[..split],1024);
            let decision=first.or_else(|| inspector.feed(&error[split..],1024));
            assert_eq!(decision,Some(Decision::Retry(LimitKind::Session)),"split={split}");
        }
        for prefix in [
            "data: not-json\n\n",
            "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"arguments\":\"{}\"}}\n\n",
            "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"x\"}\n\n",
            "data: {\"type\":\"unknown.provider.event\"}\n\n",
        ] {
            let mut inspector=Inspector::default();
            assert_eq!(inspector.feed(prefix.as_bytes(),1024),Some(Decision::Continue));
            assert_eq!(inspector.feed(error,1024),Some(Decision::Continue));
        }
    }

    #[tokio::test]
    async fn ordinary_error_only_requires_eof_at_every_split_and_exact_raw_restoration() {
        for frame in [
            "event: error\r\ndata: {\"code\":\"rate_limit_exceeded\"}\r\n\r\n",
            "data: {\"type\":\"error\",\"code\":\"upstream_error\",\"message\":\"authored\",\"param\":null}\n\n",
            "event: error\ndata: {\"code\":\"authored_arbitrary_provider_code\"}\n\n",
            "event: error\ndata: {\"error\":{\"type\":\"server_error\",\"message\":\"authored\"}}\n\n",
        ] {
            for split in 0..=frame.len() {
                let mut inspector = Inspector::default();
                assert_eq!(inspector.feed(&frame.as_bytes()[..split], 1024), None);
                assert_eq!(inspector.feed(&frame.as_bytes()[split..], 1024), None, "complete frame cannot prove EOF");
                assert_eq!(inspector.finish(), Decision::ErrorOnly);
                let chunks = vec![Bytes::copy_from_slice(&frame.as_bytes()[..split]), Bytes::copy_from_slice(&frame.as_bytes()[split..])];
                let mut body = BodyStream::from_test_chunks(chunks);
                assert_eq!(peek_stream(&mut body, 1024, Duration::from_secs(1), false).await.0, Decision::ErrorOnly);
                let mut wire = Vec::new();
                while let Some(chunk) = body.next().await { wire.extend_from_slice(&chunk.unwrap()); }
                assert_eq!(wire, frame.as_bytes());
            }
        }
    }

    #[test]
    fn ordinary_error_tail_and_unknown_shapes_never_gain_status_retry() {
        let error = b"event: error\ndata: {\"code\":\"rate_limit_exceeded\"}\n\n";
        for tail in [
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"authored\"}\n\n",
            "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"authored\"}\n\n",
            "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\"}}\n\n",
            "data: {\"type\":\"future.provider.event\"}\n\n",
            "data: not-json\n\n",
            "data: {\"type\":\"response.completed\"}\n\n",
        ] {
            let wire = [error.as_slice(), tail.as_bytes()].concat();
            for split in 0..=wire.len() {
                let mut inspector = Inspector::default();
                let decision = inspector.feed(&wire[..split], 1024).or_else(|| inspector.feed(&wire[split..], 1024));
                assert_eq!(decision, Some(Decision::Continue), "tail={tail} split={split}");
            }
        }
        for unknown in [
            "data: {\"type\":\"future.provider.event\",\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\n",
            "data: {\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\n",
            "event: future.provider.event\ndata: {\"type\":\"error\",\"code\":\"upstream_error\"}\n\n",
            "event: error\ndata: {\"type\":\"future.provider.event\",\"error\":{\"code\":\"upstream_error\"}}\n\n",
            "event: error\ndata: {}\n\n",
            "event: error\ndata: {\"code\":17}\n\n",
            "event: error\ndata: {\"code\":\"rate_limit_exceeded\",\"output\":[\"substantive\"]}\n\n",
            "event: error\ndata: {\"error\":{\"code\":\"rate_limit_exceeded\"},\"output\":[\"substantive\"]}\n\n",
        ] {
            assert_eq!(Inspector::default().feed(unknown.as_bytes(), 1024), Some(Decision::Continue), "unknown={unknown}");
        }
        for suffix in ["data: {", "data: not-complete\n"] {
            let mut inspector = Inspector::default();
            assert_eq!(inspector.feed(error, 1024), None);
            assert_eq!(inspector.feed(suffix.as_bytes(), 1024), None);
            assert_eq!(inspector.finish(), Decision::Continue, "incomplete trailing frame");
        }
    }

    #[test]
    fn unfamiliar_named_prelude_closes_ordinary_proof_without_altering_reactive_source_grammar() {
        let error="event: error\ndata: {\"code\":\"upstream_error\"}\n\n";
        let limit="event: error\ndata: {\"code\":\"session_expired\"}\n\n";
        for payload in [
            r#"{"type":"response.created"}"#,
            r#"{"type":"response.in_progress"}"#,
            r#"{"type":"response.queued"}"#,
            r#"{"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[]}}"#,
            r#"{"type":"response.output_item.done","item":{"type":"message","role":"assistant","content":[]}}"#,
            r#"{"type":"response.content_part.added","part":{"type":"output_text","text":""}}"#,
        ] {
            for name in ["future.provider.event","response.completed"] {
                let unfamiliar=format!("event: {name}\ndata: {payload}\n\n");
                for wire in [format!("{error}{unfamiliar}"),format!("{unfamiliar}{error}")] {
                    for split in 0..=wire.len() {
                        let mut inspector=Inspector::default();
                        let decision=inspector.feed(&wire.as_bytes()[..split],4096)
                            .or_else(||inspector.feed(&wire.as_bytes()[split..],4096));
                        assert_eq!(decision,Some(Decision::Continue),"unfamiliar named carrier cannot authorize ordinary replay split={split} wire={wire}");
                        assert_eq!(inspector.finish(),Decision::Continue);
                    }
                }
                let reactive=format!("{unfamiliar}{limit}");
                assert_eq!(Inspector::default().feed(reactive.as_bytes(),4096),Some(Decision::Retry(LimitKind::Session)),"preexisting reactive classification remains unchanged");
            }
            let typ=serde_json::from_str::<Value>(payload).unwrap()["type"].as_str().unwrap().to_owned();
            for name in ["", "message",typ.as_str()] {
                let recognized=format!("event: {name}\ndata: {payload}\n\n");
                for wire in [format!("{error}{recognized}"),format!("{recognized}{error}")] {
                    let mut inspector=Inspector::default();
                    assert_eq!(inspector.feed(wire.as_bytes(),4096),None);
                    assert_eq!(inspector.finish(),Decision::ErrorOnly,"recognized prelude remains eligible only at EOF");
                }
            }
        }
    }

    #[tokio::test]
    async fn buffered_exact_cap_requires_eof_and_overflow_is_restored() {
        let source=Bytes::from_static(br#"{"error":{"code":"session_expired"}}"#);
        let mut body=BodyStream::from_test_chunks(vec![source.clone()]);
        let result=peek_buffered(&mut body,source.len(),Duration::from_secs(1)).await;
        assert!(result.complete && !result.timed_out);
        assert_eq!(limit_kind(result.value.as_ref().unwrap()),Some(LimitKind::Session));
        assert_eq!(body.next().await.unwrap().unwrap(),source);
        let mut body=BodyStream::from_test_chunks(vec![source.clone(),Bytes::from_static(b"x")]);
        let result=peek_buffered(&mut body,source.len(),Duration::from_secs(1)).await;
        assert!(!result.complete && result.value.is_none());
        assert_eq!(body.next().await.unwrap().unwrap(),source);
        assert_eq!(body.next().await.unwrap().unwrap(),Bytes::from_static(b"x"));
    }

    #[tokio::test]
    async fn final_forwarding_keeps_prefix_overflow_and_remainder_identical() {
        let chunks=vec![Bytes::from_static(b"data: {}\n\n"),Bytes::from(vec![b'x';32]),Bytes::from_static(b"remainder")];
        let mut body=BodyStream::from_test_chunks(chunks.clone());
        let _=peek_stream(&mut body,8,Duration::from_secs(1), false).await;
        let mut got=Vec::new();
        while let Some(chunk)=body.next().await { got.extend_from_slice(&chunk.unwrap()); }
        assert_eq!(got,chunks.concat());
    }

    #[test]
    fn fragmented_delimiter_search_visits_each_byte_a_bounded_number_of_times() {
        let frame = [b"data: ".as_slice(), &vec![b'x'; PREFIX_CAP - 10], b"\r\n\r\n"].concat();
        let mut inspector = Inspector::default();
        for byte in &frame { inspector.feed(std::slice::from_ref(byte), PREFIX_CAP); }
        assert_eq!(inspector.decision, Some(Decision::Continue));
        assert!(inspector.scanned_bytes <= frame.len() * 3,
            "fragmented scan revisited {} bytes for {} input bytes", inspector.scanned_bytes, frame.len());
    }

    #[test]
    fn coalesced_safe_frames_keep_mixed_delimiters_and_incomplete_eof_exact() {
        let mut wire = Vec::new();
        for ending in ["\n\n", "\r\n\r\n", "\n\r\n", "\r\n\n"].into_iter().cycle().take(256) {
            wire.extend_from_slice(format!("data: {{\"type\":\"response.created\"}}{ending}").as_bytes());
        }
        wire.extend_from_slice(b"event: error\ndata: {\"code\":\"upstream_error\"}\n\n");
        for width in [1, 2, 3, 31, wire.len()] {
            let mut inspector = Inspector::default();
            for chunk in wire.chunks(width) { assert_eq!(inspector.feed(chunk, PREFIX_CAP), None); }
            assert_eq!(inspector.finish(), Decision::ErrorOnly, "width={width}");
            assert_eq!(inspector.feed(b"\r", PREFIX_CAP), None);
            assert_eq!(inspector.finish(), Decision::Continue, "incomplete tail width={width}");
        }
    }

    #[tokio::test]
    async fn streaming_replay_preserves_chunks_and_errors_not_just_concatenated_bytes() {
        use crate::upstream::UpstreamError;
        let prefix = vec![Bytes::new(), Bytes::from_static(b"data: {\"type\":\"response.created\"}\n\n"), Bytes::new()];
        let tail = Bytes::from_static(b"untouched-tail");
        let mut body = BodyStream::from_test_chunks(vec![tail.clone()]);
        body.prepend_buffered(prefix.clone(), Some(UpstreamError::Connect(std::io::Error::other("authored preflight error"))));
        assert_eq!(peek_stream(&mut body, PREFIX_CAP, Duration::from_secs(1), false).await.0, Decision::Continue);
        for expected in prefix { assert_eq!(body.next().await.unwrap().unwrap(), expected); }
        assert!(matches!(body.next().await, Some(Err(UpstreamError::Connect(message))) if message.to_string() == "authored preflight error"));
        assert_eq!(body.next().await.unwrap().unwrap(), tail);
        assert!(body.next().await.is_none());
    }

    #[tokio::test]
    async fn buffered_replay_keeps_empty_chunks_json_shapes_caps_and_errors_exact() {
        use crate::upstream::UpstreamError;
        for source in [br#"{"error":{"code":"session_expired"}}"#.as_slice(), b"null", b"", b"{", br#"{"n":1e999}"#, br#"{"s":"\ud800"}"#] {
            for width in [1, 7, source.len().max(1)] {
                let mut chunks = vec![Bytes::new()];
                chunks.extend(source.chunks(width).map(Bytes::copy_from_slice));
                chunks.push(Bytes::new());
                for cap in [0, source.len().saturating_sub(1), source.len(), source.len() + 1] {
                    let mut body = BodyStream::from_test_chunks(chunks.clone());
                    let result = peek_buffered(&mut body, cap, Duration::from_secs(1)).await;
                    let complete = source.len() <= cap;
                    assert_eq!((result.complete, result.timed_out), (complete, false));
                    assert_eq!(result.value, complete.then(|| serde_json::from_slice::<Value>(source).ok()).flatten());
                    for expected in &chunks { assert_eq!(&body.next().await.unwrap().unwrap(), expected); }
                    assert!(body.next().await.is_none());
                }
            }
        }
        let chunks = vec![Bytes::new(), Bytes::from_static(b"{\"error\":"), Bytes::new()];
        let tail = Bytes::from_static(b"remaining");
        let mut body = BodyStream::from_test_chunks(vec![tail.clone()]);
        body.prepend_buffered(chunks.clone(), Some(UpstreamError::Connect(std::io::Error::other("authored buffered error"))));
        let result = peek_buffered(&mut body, 1024, Duration::from_secs(1)).await;
        assert!(!result.complete && !result.timed_out && result.value.is_none());
        for expected in chunks { assert_eq!(body.next().await.unwrap().unwrap(), expected); }
        assert!(matches!(body.next().await, Some(Err(UpstreamError::Connect(message))) if message.to_string() == "authored buffered error"));
        assert_eq!(body.next().await.unwrap().unwrap(), tail);
    }

    #[tokio::test]
    async fn streaming_cap_ownership_restores_overshooting_chunks_and_unread_tail() {
        let ordinary = Bytes::from_static(b"event: error\ndata: {\"code\":\"upstream_error\"}\n\n");
        for cap in [0, 1, ordinary.len() - 1, ordinary.len(), ordinary.len() + 1] {
            let chunks = vec![Bytes::new(), ordinary.clone(), Bytes::new()];
            let mut body = BodyStream::from_test_chunks(chunks.clone());
            let result = peek_stream(&mut body, cap, Duration::from_secs(1), false).await.0;
            assert_eq!(result, if cap <= ordinary.len() { Decision::PrefixLimit } else { Decision::ErrorOnly });
            for expected in chunks { assert_eq!(body.next().await.unwrap().unwrap(), expected); }
            assert!(body.next().await.is_none());
        }
        let over = Bytes::from(vec![b'x'; PREFIX_CAP + 64]);
        let chunks = vec![over, Bytes::from_static(b"unread-tail")];
        let mut body = BodyStream::from_test_chunks(chunks.clone());
        assert_eq!(peek_stream(&mut body, usize::MAX, Duration::from_secs(1), false).await.0, Decision::PrefixLimit);
        for expected in chunks { assert_eq!(body.next().await.unwrap().unwrap(), expected); }
    }


    // In-memory H2 only: exercise real BodyStream Pending/EOF behavior without
    // sockets, ambient homes, provider traffic, or transport test overrides.
    async fn pending_h2_body(chunks: Vec<Bytes>) -> (BodyStream, tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
        let (client_io, server_io) = tokio::io::duplex(65536);
        let (finish, finished) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut connection = h2::server::handshake(server_io).await.unwrap();
            let (_, mut respond) = connection.accept().await.unwrap().unwrap();
            let mut send = respond.send_response(http::Response::new(()), false).unwrap();
            for chunk in chunks { send.send_data(chunk, false).unwrap(); }
            // Keep polling the H2 connection so headers/data actually progress.
            tokio::select! {
                _ = finished => {},
                request = connection.accept() => panic!("unexpected authored H2 request: {}", request.is_some()),
            }
            send.send_trailers(http::HeaderMap::new()).unwrap();
            while connection.accept().await.is_some() {}
        });
        let (mut client, connection) = h2::client::handshake(client_io).await.unwrap();
        let driver = tokio::spawn(async move { let _ = connection.await; });
        let (response, _) = client.send_request(http::Request::new(()), true).unwrap();
        let response = response.await.unwrap();
        drop(client);
        let body = BodyStream::new(response.into_body(), std::sync::Arc::new(std::sync::atomic::AtomicI64::new(-1)), 0);
        (body, finish, driver)
    }

    #[tokio::test]
    async fn timeout_never_proves_error_only_or_loses_received_chunks() {
        let chunks = vec![Bytes::from_static(b"event: error\ndata: {\"code\":\"upstream_error\"}\n\n")];
        let (mut body, finish, driver) = pending_h2_body(chunks.clone()).await;
        assert_eq!(peek_stream(&mut body, PREFIX_CAP, Duration::from_millis(10), false).await.0, Decision::TimedOut);
        finish.send(()).unwrap();
        for expected in chunks { assert_eq!(body.next().await.unwrap().unwrap(), expected); }
        assert!(body.next().await.is_none());
        drop(body);
        driver.await.unwrap();

        let chunks = vec![Bytes::from_static(b"{\"error\":"), Bytes::from_static(b"{\"code\":\"session_expired\"}}")];
        let (mut body, finish, driver) = pending_h2_body(chunks.clone()).await;
        let result = peek_buffered(&mut body, 1024, Duration::from_millis(10)).await;
        assert!(!result.complete && result.timed_out && result.value.is_none());
        finish.send(()).unwrap();
        for expected in chunks { assert_eq!(body.next().await.unwrap().unwrap(), expected); }
        assert!(body.next().await.is_none());
        drop(body);
        driver.await.unwrap();
    }

}
