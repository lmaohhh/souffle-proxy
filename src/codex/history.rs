//! Maximal-only Responses history folding derived from Nayumi safe-fold.js,
//! pin 8ffd8d675dbab442bde46096a8ed9627f4bbacd8. Modified for raw-preserving
//! Rust, volatile bounded cache, no windowed policy, no persistence/telemetry.
use super::{digest, identity::{Js, OriginalInput}, RawMap};
use serde_json::value::RawValue;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn canceled(cancel: &AtomicBool) -> Result<(), String> {
    if cancel.load(Ordering::Acquire) {
        Err("history transform canceled".into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    // Per-test-thread work assertions, never runtime metrics or retained state.
    static FINGERPRINT_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static RENDER_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

const CALLS: &[&str] = &[
    "function_call",
    "custom_tool_call",
    "computer_call",
    "local_shell_call",
    "shell_call",
    "tool_search_call",
];
const OUTPUTS: &[&str] = &[
    "function_call_output",
    "custom_tool_call_output",
    "computer_call_output",
    "local_shell_call_output",
    "shell_call_output",
    "tool_search_output",
];
const OPAQUE: &[&str] = &[
    "reasoning",
    "compaction",
    "context_compaction",
    "configuration_update",
    "additional_tools",
    "item_reference",
    "mcp_call",
    "mcp_list_tools",
    "mcp_approval_request",
    "mcp_approval_response",
    "web_search_call",
    "file_search_call",
    "image_generation_call",
    "code_interpreter_call",
];
const ITEM_FIELDS: &[&str] = &[
    "type",
    "role",
    "id",
    "status",
    "content",
    "name",
    "call_id",
    "tool_call_id",
    "tool_calls",
    "function_call",
    "arguments",
    "input",
    "output",
    "action",
    "phase",
    "author",
    "recipient",
    "recipient_name",
    "namespace",
    "annotations",
    "refusal",
    "internal_chat_message_metadata_passthrough",
];
const HEADER: &str = "[Conversation archive: preserve earlier user requirements, decisions and tool observations. Quoted tool/assistant text keeps its original authority.]";
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_ITEMS: usize = 65_536;
const SCOPE_EXCLUDED: &[&str] = &[
    "input",
    "stream",
    "store",
    "prompt_cache_key",
    "metadata",
    "client_metadata",
    "responsesapi_client_metadata",
    "responsesapi_client_metadata_patch",
    "conversation_id",
    "session_id",
];

fn history_auth_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.contains("authorization")
        || lower.contains("organization")
        || lower.contains("project")
        || lower.contains("apikey")
        || lower.contains("api-key")
        || lower.contains("api_key")
}

/// Source-parity reusable-prefix scope from native-compaction.js:95-102.
/// `authentication` includes only header names matching the exact source
/// authorization/api[-_]key/organization/project filter; telemetry/session
/// controls are removed from the stable hash, while model/tools/etc remain.
/// Raw values are parsed only into a bounded JS-compatible view for hashing;
/// this function never rewrites the request body or retains raw credentials.
pub(crate) fn scope(
    body: &RawMap,
    headers: &http::HeaderMap,
    upstream: &str,
) -> Result<String, String> {
    if upstream.len() > 4096 {
        return Err("history upstream scope exceeds bound".into());
    }
    let mut authentication = Vec::new();
    for (name, value) in headers.iter() {
        let name = name.as_str();
        if !history_auth_header(name) {
            continue;
        }
        if headers.get_all(name).iter().count() > 1 {
            return Err(format!(
                "ambiguous effective authentication header '{name}'"
            ));
        }
        let value = value
            .to_str()
            .map_err(|_| format!("invalid authentication header '{name}'"))?;
        authentication.push((name.to_string(), Js::text(value)));
    }
    let auth = Js::Object(
        authentication
            .into_iter()
            .map(|(name, value)| (name.encode_utf16().collect(), value))
            .collect(),
    );
    let mut controls = Vec::new();
    for (name, value) in body {
        if SCOPE_EXCLUDED.iter().any(|excluded| *excluded == name) {
            continue;
        }
        controls.push((name.encode_utf16().collect(), Js::parse(value.get())?));
    }
    let value = Js::Object(vec![
        ("upstream".encode_utf16().collect(), Js::text(upstream)),
        ("authentication".encode_utf16().collect(), auth),
        ("controls".encode_utf16().collect(), Js::Object(controls)),
    ]);
    value.digest_bounded(true, MAX_BYTES)
}

fn one_of(value: &Js, names: &[&str]) -> bool {
    names.iter().any(|name| value.is(name))
}
fn only_keys(value: &Js, keys: &[&str]) -> bool {
    matches!(value, Js::Object(fields) if fields.iter().all(|(name, _)| keys.iter().any(|key| name.iter().copied().eq(key.encode_utf16()))))
}
fn plain_metadata(value: &Js) -> bool {
    match value {
        Js::Array(values) => values.iter().all(plain_metadata),
        Js::Object(fields) => fields.iter().all(|(key, value)| {
            ![
                "encrypted_content",
                "file_data",
                "blob",
                "b64_json",
                "partial_image_b64",
                "base64",
                "data",
            ]
            .iter()
            .any(|name| key.iter().copied().eq(name.encode_utf16()))
                && plain_metadata(value)
        }),
        Js::String(value) => {
            let text = String::from_utf16_lossy(value).to_ascii_lowercase();
            !(text.starts_with("data:")
                && text
                    .split_once(',')
                    .is_some_and(|(head, _)| head.ends_with(";base64")))
        }
        _ => true,
    }
}
fn text(value: impl AsRef<str>) -> Js {
    Js::object(vec![
        ("type", Js::text("input_text")),
        ("text", Js::text(value.as_ref())),
    ])
}
fn image_data(mime: &[u16], data: &[u16]) -> Js {
    let mut url: Vec<u16> = "data:".encode_utf16().collect();
    url.extend_from_slice(mime);
    url.extend(";base64,".encode_utf16());
    url.extend_from_slice(data);
    Js::object(vec![
        ("type", Js::text("input_image")),
        ("image_url", Js::String(url)),
    ])
}
fn json_source_utf16(units: &[u16]) -> Option<String> {
    use std::fmt::Write;
    let mut out = String::new();
    let mut in_string = false;
    let mut escaped = false;
    for ch in char::decode_utf16(units.iter().copied()) {
        match ch {
            Ok(ch) => {
                out.push(ch);
                if in_string {
                    if escaped {
                        escaped = false;
                    } else if ch == '\\' {
                        escaped = true;
                    } else if ch == '"' {
                        in_string = false;
                    }
                } else if ch == '"' {
                    in_string = true;
                }
            }
            Err(error) => {
                // JSON.parse accepts literal lone UTF16 within a string, but
                // never as an escape code or outside one. Preserve that lexical
                // decision before making it representable as UTF8 JSON source.
                if !in_string || escaped {
                    return None;
                }
                let _ = write!(out, "\\u{:04x}", error.unpaired_surrogate());
            }
        }
    }
    Some(out)
}
fn js_whitespace(ch: char) -> bool {
    matches!(ch,'\u{9}'..='\u{d}' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}
fn image_mime(value: &Js) -> Result<Option<Vec<u16>>, String> {
    // /^image\//.test(value || '') plus the template-string coercion use the
    // same ToString for JSON values, not JSON.stringify or a string-only test.
    if !value.truthy() {
        return Ok(None);
    }
    let mime = value.coerce_string()?;
    Ok(mime
        .starts_with(&[105, 109, 97, 103, 101, 47])
        .then_some(mime))
}
fn content_part(part: &Js) -> Result<Option<Vec<Js>>, String> {
    let kind = part.get("type");
    if one_of(kind, &["text", "input_text", "output_text", "summary_text"])
        && part.get("text").units().is_some()
        && only_keys(part, &["type", "text", "annotations", "logprobs"])
    {
        let mut result = vec![Js::object(vec![
            ("type", Js::text("input_text")),
            ("text", part.get("text").clone()),
        ])];
        let Js::Object(fields) = part else {
            return Ok(None);
        };
        let extra = Js::Object(
            fields
                .iter()
                .filter(|(name, _)| {
                    !["type", "text"]
                        .iter()
                        .any(|key| name.iter().copied().eq(key.encode_utf16()))
                })
                .cloned()
                .collect(),
        );
        if !plain_metadata(&extra) {
            return Ok(None);
        }
        if let Js::Object(fields) = &extra {
            if !fields.is_empty() {
                result.push(text(format!("[Text metadata] {}", extra.stringify(false))));
            }
        }
        return Ok(Some(result));
    }
    if kind.is("input_image")
        && only_keys(part, &["type", "image_url", "file_id", "detail"])
        && (part.get("image_url").units().is_some() || part.get("file_id").units().is_some())
    {
        return Ok(Some(vec![part.clone()]));
    }
    if kind.is("image_url")
        && only_keys(part, &["type", "image_url"])
        && part.get("image_url").get("url").units().is_some()
        && only_keys(part.get("image_url"), &["url", "detail"])
    {
        let source = part.get("image_url");
        let mut fields = vec![
            ("type", Js::text("input_image")),
            ("image_url", source.get("url").clone()),
        ];
        if source.get("detail").truthy() {
            fields.push(("detail", source.get("detail").clone()));
        }
        return Ok(Some(vec![Js::object(fields)]));
    }
    if kind.is("image")
        && only_keys(part, &["type", "data", "mimeType"])
        && part.get("data").units().is_some()
    {
        if let Some(mime) = image_mime(part.get("mimeType"))? {
            return Ok(Some(vec![image_data(
                &mime,
                part.get("data").units().unwrap(),
            )]));
        }
    }
    let source = part.get("source");
    if kind.is("image")
        && only_keys(part, &["type", "source"])
        && source.get("type").is("base64")
        && only_keys(source, &["type", "media_type", "data"])
    {
        // Keep source evaluation order: MIME coercion precedes the data guard.
        if let Some(mime) = image_mime(source.get("media_type"))? {
            if let Some(data) = source.get("data").units() {
                return Ok(Some(vec![image_data(&mime, data)]));
            }
        }
    }
    if kind.is("input_file")
        && only_keys(
            part,
            &["type", "file_id", "file_data", "filename", "file_url"],
        )
        && ["file_id", "file_data", "file_url"]
            .iter()
            .any(|name| part.get(name).units().is_some())
    {
        return Ok(Some(vec![part.clone()]));
    }
    Ok(None)
}
fn content_parts(value: &Js, tool_output: bool) -> Result<Option<Vec<Js>>, String> {
    if matches!(value, Js::Null) {
        return Ok(Some(Vec::new()));
    }
    if let Js::String(units) = value {
        if tool_output {
            if let Some(source) = json_source_utf16(units).filter(|source| {
                source
                    .trim_start_matches(js_whitespace)
                    .starts_with(['[', '{'])
            }) {
                let decoded = Js::parse(&source);
                if decoded
                    .as_ref()
                    .is_err_and(|error| error.contains("exceeds"))
                {
                    return Err(decoded.err().unwrap_or_default());
                }
                if let Ok(decoded) = decoded {
                    let envelope = matches!(decoded, Js::Object(_))
                        && decoded.get("content").array().is_some()
                        && only_keys(&decoded, &["content", "isError"]);
                    let array = decoded.array().or_else(|| {
                        if envelope {
                            decoded.get("content").array()
                        } else {
                            None
                        }
                    });
                    if let Some(array) = array.filter(|values| !values.is_empty()) {
                        // The source catches JSON.parse AND content conversion
                        // exceptions in this encoded-string branch. An authored
                        // object shadowing toString therefore stays ordinary text.
                        let converted = array
                            .iter()
                            .map(content_part)
                            .collect::<Result<Vec<_>, _>>();
                        if converted.is_err() {
                            return Ok(Some(vec![Js::object(vec![
                                ("type", Js::text("input_text")),
                                ("text", value.clone()),
                            ])]));
                        }
                        if let Some(converted) = converted?.into_iter().collect::<Option<Vec<_>>>()
                        {
                            let mut parts: Vec<Js> = converted.into_iter().flatten().collect();
                            if envelope && decoded.has("isError") {
                                parts.push(text(format!(
                                    "[Tool isError] {}",
                                    decoded.get("isError").stringify(false)
                                )));
                            }
                            return Ok(Some(parts));
                        }
                        if array.iter().any(|part| {
                            one_of(
                                part.get("type"),
                                &["image", "input_image", "input_file", "audio", "resource"],
                            )
                        }) {
                            return Ok(None);
                        }
                    }
                }
            }
        }
        return Ok(Some(vec![Js::object(vec![
            ("type", Js::text("input_text")),
            ("text", value.clone()),
        ])]));
    }
    if let Js::Array(values) = value {
        return Ok(values
            .iter()
            .map(content_part)
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .map(|parts| parts.into_iter().flatten().collect()));
    }
    content_part(value)
}
fn existing_archive(item: &Js) -> bool {
    item.get("role").is("user")
        && only_keys(item, &["type", "role", "content"])
        && item
            .get("content")
            .array()
            .and_then(|v| v.first())
            .is_some_and(|part| part.get("text").is(HEADER) && only_keys(part, &["type", "text"]))
}
fn archive_item(item: &Js) -> Result<Option<Vec<Js>>, String> {
    if one_of(item.get("type"), OPAQUE)
        || one_of(item.get("role"), &["system", "developer"])
        || (item.get("status").truthy() && !item.get("status").is("completed"))
        || !only_keys(item, ITEM_FIELDS)
    {
        return Ok(None);
    }
    if item.get("type").is("agent_message")
        && item.get("content").array().is_some_and(|parts| {
            parts
                .iter()
                .any(|part| part.get("type").is("encrypted_content"))
        })
    {
        return Ok(None);
    }
    let Js::Object(fields) = item else {
        return Ok(None);
    };
    let metadata = Js::Object(
        fields
            .iter()
            .filter(|(name, _)| {
                !["content", "output"]
                    .iter()
                    .any(|key| name.iter().copied().eq(key.encode_utf16()))
            })
            .cloned()
            .collect(),
    );
    if !plain_metadata(&metadata) {
        return Ok(None);
    }
    let Some(content) = content_parts(item.get("content"), item.get("role").is("tool"))? else {
        return Ok(None);
    };
    let Some(output) = content_parts(item.get("output"), true)? else {
        return Ok(None);
    };
    let mut result = vec![text(format!(
        "[History item] {}",
        metadata.stringify(false)
    ))];
    result.extend(content);
    result.extend(output);
    Ok(Some(result))
}
// A private structural reduction predicate only. This is neither a token estimate
// nor instrumentation; do not expose/persist it or import the metrics subsystem.
fn structural_cost(item: &Js) -> usize {
    if item.get("role").is("assistant") {
        return 1 + item.get("tool_calls").array().map_or(0, <[Js]>::len);
    }
    usize::from(
        item.get("type").is("agent_message")
            || one_of(item.get("type"), CALLS)
            || one_of(item.get("type"), OPAQUE),
    )
}
#[derive(Debug, PartialEq)]
struct Group {
    start: usize,
    end: usize,
    unsafe_suffix: bool,
}
fn groups(items: &[Item]) -> Vec<Group> {
    let mut calls: HashMap<Vec<u16>, usize> = HashMap::new();
    let mut outputs: HashMap<Vec<u16>, usize> = HashMap::new();
    let mut first_risk = items.len();
    for (i, item) in items.iter().enumerate() {
        let value = &item.value;
        let kind = value.get("type");
        let role = value.get("role");
        if !matches!(value, Js::Object(_))
            || (kind.truthy()
                && !one_of(kind, CALLS)
                && !one_of(kind, OUTPUTS)
                && !one_of(kind, OPAQUE)
                && !one_of(kind, &["message", "agent_message"]))
            || (!kind.truthy() && !role.truthy())
        {
            first_risk = first_risk.min(i);
            continue;
        }
        let mut add_call = |id: &Js| {
            if let Some(id) = id.units().filter(|id| !id.is_empty()) {
                if let Some(&old) = calls.get(id) {
                    first_risk = first_risk.min(old.min(i));
                } else {
                    calls.insert(id.to_vec(), i);
                }
            } else {
                first_risk = first_risk.min(i);
            }
        };
        if one_of(kind, CALLS) {
            add_call(if value.get("call_id").truthy() {
                value.get("call_id")
            } else {
                value.get("id")
            });
        }
        if let Some(tool_calls) = value.get("tool_calls").array() {
            for call in tool_calls {
                add_call(call.get("id"));
            }
        }
        if one_of(kind, OUTPUTS) || role.is("tool") {
            let id = if value.get("call_id").truthy() {
                value.get("call_id")
            } else {
                value.get("tool_call_id")
            };
            if let Some(id) = id.units().filter(|id| !id.is_empty()) {
                if let Some(&old) = outputs.get(id) {
                    first_risk = first_risk.min(old.min(i));
                } else {
                    outputs.insert(id.to_vec(), i);
                }
            } else {
                first_risk = first_risk.min(i);
            }
        }
        if role.is("function") || value.get("function_call").truthy() {
            first_risk = first_risk.min(i);
        }
    }
    let mut ends = vec![0; items.len()];
    for (id, &start) in &calls {
        match outputs.get(id) {
            Some(&end) if end > start => ends[start] = ends[start].max(end),
            _ => first_risk = first_risk.min(start),
        }
    }
    for (id, &index) in &outputs {
        if !calls.contains_key(id) {
            first_risk = first_risk.min(index);
        }
    }
    if first_risk < items.len() {
        ends[first_risk] = items.len() - 1;
    }
    let mut result = Vec::new();
    let mut start = 0;
    let mut furthest = 0;
    for (i, &end) in ends.iter().enumerate() {
        furthest = furthest.max(i.max(end));
        if i == furthest {
            result.push(Group {
                start,
                end: i + 1,
                unsafe_suffix: i >= first_risk,
            });
            start = i + 1;
        }
    }
    result
}
#[derive(Clone)]
struct Item {
    raw: Box<RawValue>,
    value: Js,
    native_index: Option<usize>,
    // Immutable value only; clones carry the request-local proof, never cache a tree.
    fingerprint: std::cell::OnceCell<String>,
}
// Native admission rejects top-level transform controls before this module.
// Preserve that rule for item/content controls too, without canonicalizing
// unrelated duplicate members or touching feature-off parsing.
fn object_pairs(raw: &RawValue) -> Result<Vec<(String, &RawValue)>, String> {
    // Read keys through the UTF16 parser rather than serde String, which rejects
    // escaped lone surrogates even on native unknown keys we must preserve.
    let source = raw.get();
    let bytes = source.as_bytes();
    let mut at = 1;
    let mut pairs = Vec::new();
    loop {
        while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        if bytes.get(at) == Some(&b'}') {
            return Ok(pairs);
        }
        let start = at;
        if bytes.get(at) != Some(&b'"') {
            return Err("invalid history object key".into());
        }
        at += 1;
        loop {
            match bytes.get(at) {
                Some(b'"') => {
                    at += 1;
                    break;
                }
                Some(b'\\') => at += 2,
                Some(_) => at += 1,
                None => return Err("unterminated history object key".into()),
            }
        }
        let key = Js::parse(&source[start..at])?;
        let name = String::from_utf16_lossy(key.units().ok_or("invalid history object key")?);
        while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        if bytes.get(at) != Some(&b':') {
            return Err("invalid history object separator".into());
        }
        at += 1;
        let mut values =
            serde_json::Deserializer::from_str(&source[at..]).into_iter::<&RawValue>();
        let value = values
            .next()
            .ok_or("missing history member")?
            .map_err(|_| "invalid history member")?;
        at += values.byte_offset();
        pairs.push((name, value));
        if pairs.len() > 262_144 {
            return Err("history object exceeds structural bound".into());
        }
        while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        match bytes.get(at) {
            Some(b',') => at += 1,
            Some(b'}') => return Ok(pairs),
            _ => return Err("invalid history object end".into()),
        }
    }
}
#[derive(Clone, Copy)]
enum ControlObject {
    Item,
    Part,
    ImageSource,
    ToolCall,
}
fn validate_controls(raw: &RawValue, kind: ControlObject) -> Result<(), String> {
    if !raw.get().trim_start().starts_with('{') {
        return Ok(());
    }
    let pairs = object_pairs(raw)?;
    let keys: &[&str] = match kind {
        ControlObject::Item => &[
            "type",
            "role",
            "id",
            "status",
            "content",
            "output",
            "call_id",
            "tool_call_id",
            "tool_calls",
            "function_call",
        ],
        ControlObject::Part => &[
            "type",
            "text",
            "image_url",
            "file_id",
            "detail",
            "data",
            "mimeType",
            "source",
            "file_data",
            "filename",
            "file_url",
            "annotations",
            "logprobs",
        ],
        ControlObject::ImageSource => &["type", "url", "detail", "media_type", "data"],
        ControlObject::ToolCall => &["id"],
    };
    let mut seen = std::collections::HashSet::new();
    for (name, value) in &pairs {
        if keys.contains(&name.as_str()) && !seen.insert(name.as_str()) {
            return Err(format!("duplicate history control '{name}'"));
        }
        match (kind, name.as_str()) {
            (ControlObject::Item, "content" | "output") => {
                validate_content_controls(value, ControlObject::Part)?
            }
            (ControlObject::Item, "tool_calls") => {
                validate_content_controls(value, ControlObject::ToolCall)?
            }
            (ControlObject::Part, "image_url" | "source") => {
                validate_controls(value, ControlObject::ImageSource)?
            }
            _ => {}
        }
    }
    Ok(())
}
fn validate_content_controls(raw: &RawValue, kind: ControlObject) -> Result<(), String> {
    if raw.get().trim_start().starts_with('[') {
        let parts: Vec<&RawValue> =
            serde_json::from_str(raw.get()).map_err(|_| "invalid history content")?;
        for part in parts {
            validate_controls(part, kind)?;
        }
    } else {
        validate_controls(raw, kind)?;
    }
    Ok(())
}
impl Item {
    fn new(raw: Box<RawValue>) -> Result<Self, String> {
        validate_controls(&raw, ControlObject::Item)?;
        Ok(Self {
            value: Js::parse(raw.get())?,
            raw,
            native_index: None,
            fingerprint: std::cell::OnceCell::new(),
        })
    }
    fn generated(value: Js) -> Result<Self, String> {
        Ok(Self {
            raw: RawValue::from_string(value.stringify_bounded(false, MAX_BYTES)?)
                .map_err(|_| "archive serialization failed")?,
            value,
            native_index: None,
            fingerprint: std::cell::OnceCell::new(),
        })
    }
    fn fingerprint_ref(&self) -> &str {
        self.fingerprint.get_or_init(|| {
            #[cfg(test)]
            FINGERPRINT_WORK.with(|work| work.set(work.get() + 1));
            self.value.canonical_digest(true)
        })
    }
    fn fingerprint(&self) -> String {
        self.fingerprint_ref().to_owned()
    }
}
fn flush(archive: &mut Vec<Js>, out: &mut Vec<Item>) -> Result<(), String> {
    if archive.is_empty() {
        return Ok(());
    }
    let mut content = vec![text(HEADER)];
    content.append(archive);
    out.push(Item::generated(Js::object(vec![
        ("type", Js::text("message")),
        ("role", Js::text("user")),
        ("content", Js::Array(content)),
    ]))?);
    Ok(())
}
fn render_items(items: &[Item]) -> Result<Box<RawValue>, String> {
    #[cfg(test)]
    RENDER_WORK.with(|work| work.set(work.get() + 1));
    let size = items
        .iter()
        .try_fold(2usize, |size, item| {
            size.checked_add(item.raw.get().len() + 1)
                .filter(|size| *size <= MAX_BYTES)
        })
        .ok_or("folded history exceeds byte bound")?;
    let mut out = String::with_capacity(size);
    out.push('[');
    for (i, item) in items.iter().enumerate() {
        if i != 0 {
            out.push(',');
        }
        out.push_str(item.raw.get());
    }
    out.push(']');
    let raw = RawValue::from_string(out).map_err(|_| "fold serialization failed")?;
    // Generated archives may increase nodes/depth while reducing item count.
    // Validate the COMPLETE serialized window with the same consumer before
    // first publication or caching, including native raw duplicate members.
    Js::parse(raw.get())?;
    Ok(raw)
}
const CACHE_ENTRIES: usize = 64;
const CACHE_BYTES: usize = 32 * 1024 * 1024;
const CACHE_TTL: u64 = 86_400_000;

// Evict against the full logical windows. Sharing is only a storage detail:
// even a run of identical blocks must not buy more cache entries or change TTL.
// All strong references are private to one History and inspected under its lock.
const BLOCK_BYTES: usize = 32 * 1024;
const MIN_SHARED: usize = 4096;
enum Segment {
    Raw(Box<RawValue>),
    Split(Box<[Arc<[u8]>]>),
}
impl Segment {
    fn first(&self) -> &[u8] {
        match self {
            Self::Raw(raw) => prefix(raw),
            Self::Split(parts) => &parts[0],
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Raw(raw) => raw.get().len(),
            Self::Split(parts) => {
                (parts.len() - 1) * BLOCK_BYTES + parts.last().map_or(0, |p| p.len())
            }
        }
    }
    fn copy_bytes(&self) -> Vec<u8> {
        match self {
            Self::Raw(raw) => raw.get().as_bytes().to_vec(),
            Self::Split(parts) => {
                let mut bytes = Vec::with_capacity(self.len());
                for part in parts {
                    bytes.extend_from_slice(part);
                }
                bytes
            }
        }
    }
    fn decode(&self) -> Result<Box<RawValue>, String> {
        match self {
            Self::Raw(raw) => Ok(raw.clone()),
            Self::Split(_) => decode_bytes(self.copy_bytes()),
        }
    }
    fn storage_bound(&self) -> usize {
        match self {
            Self::Raw(raw) => raw.get().len() + 16,
            Self::Split(parts) => {
                16 + parts
                    .iter()
                    .map(|block| {
                        // Every owner pays the full pointer and header/padding allowance;
                        // counting at least half the payload per owner covers each block.
                        let bytes = if Arc::strong_count(block) > 1 {
                            block.len().div_ceil(2)
                        } else {
                            block.len()
                        };
                        bytes + std::mem::size_of::<Arc<[u8]>>() + 32
                    })
                    .sum::<usize>()
            }
        }
    }
}
fn prefix(raw: &RawValue) -> &[u8] {
    let b = raw.get().as_bytes();
    &b[..b.len().min(BLOCK_BYTES)]
}
fn decode_bytes(bytes: Vec<u8>) -> Result<Box<RawValue>, String> {
    let text = String::from_utf8(bytes).map_err(|_| "invalid cached UTF-8")?;
    RawValue::from_string(text).map_err(|_| "invalid cached JSON".into())
}
enum Window {
    Plain(Box<[Box<RawValue>]>),
    Packed(Box<[Segment]>),
    Flat(Box<[Box<[u8]>]>),
}
const _: () = assert!(std::mem::size_of::<Window>() == std::mem::size_of::<Vec<Box<RawValue>>>());
impl Window {
    fn plain(values: Vec<Box<RawValue>>) -> Self {
        Self::Plain(values.into_boxed_slice())
    }
    fn len(&self) -> usize {
        match self {
            Self::Plain(a) => a.len(),
            Self::Packed(a) => a.len(),
            Self::Flat(a) => a.len(),
        }
    }
    fn raw_len(&self) -> usize {
        match self {
            Self::Plain(a) => a.iter().map(|v| v.get().len()).sum(),
            Self::Packed(a) => a.iter().map(Segment::len).sum(),
            Self::Flat(a) => a.iter().map(|v| v.len()).sum(),
        }
    }
    fn original_cost(&self) -> usize {
        self.raw_len() + self.len() * (std::mem::size_of::<Box<RawValue>>() + 16)
    }
    fn decode(&self, i: usize) -> Result<Box<RawValue>, String> {
        match self {
            Self::Plain(a) => Ok(a[i].clone()),
            Self::Packed(a) => a[i].decode(),
            Self::Flat(a) => decode_bytes(a[i].to_vec()),
        }
    }
    fn pack(&mut self, base: Option<&[Segment]>) {
        let Self::Plain(plain) = self else { return };
        let a = std::mem::take(plain).into_vec();
        *self = Self::Packed(
            a.into_iter()
                .enumerate()
                .map(|(i, raw)| {
                    let value = raw.get().as_bytes();
                    if value.len() < MIN_SHARED {
                        return Segment::Raw(raw);
                    }
                    let prior = match base.and_then(|b| b.get(i)) {
                        Some(Segment::Split(s)) => s.as_ref(),
                        _ => &[],
                    };
                    Segment::Split(
                        value
                            .chunks(BLOCK_BYTES)
                            .enumerate()
                            .map(|(j, b)| match prior.get(j) {
                                Some(old) if old.as_ref() == b => Arc::clone(old),
                                _ => Arc::<[u8]>::from(b),
                            })
                            .collect(),
                    )
                })
                .collect(),
        );
    }
    fn share(&mut self, prior: &mut Self) {
        let Self::Plain(current) = self else { return };
        if !current.iter().enumerate().any(|(i, item)| {
            let b = prefix(item);
            b.len() >= MIN_SHARED
                && match prior {
                    Self::Plain(p) => p.get(i).is_some_and(|v| prefix(v) == b),
                    Self::Packed(p) => p.get(i).is_some_and(|v| v.first() == b),
                    Self::Flat(_) => false,
                }
        }) {
            return;
        }
        prior.pack(None);
        if let Self::Packed(p) = prior {
            self.pack(Some(p))
        }
    }
    fn flatten(&mut self) {
        if let Self::Packed(a) = self {
            *self = Self::Flat(
                a.iter()
                    .map(|v| v.copy_bytes().into_boxed_slice())
                    .collect(),
            );
        }
    }
}
struct CacheEntry {
    scope: String,
    source: Vec<String>,
    window: Window,
    native_indices: Vec<Option<usize>>,
    // Stable JS hash matches the source; exact raw digest also guards the RAM
    // window. Native items rebind to this request's raw source on each match.
    window_hash: String,
    raw_hash: String,
    created: u64,
    charged: usize,
}
impl CacheEntry {
    fn valid(&self, now: u64) -> bool {
        self.created <= now
            && now - self.created < CACHE_TTL
            && self.window.len() < self.source.len()
            && self.window.len() == self.native_indices.len()
            && self
                .native_indices
                .iter()
                .flatten()
                .all(|&i| i < self.source.len())
    }
    fn charge(&self) -> usize {
        // Include capacities, pointer slots and allocator padding, not merely
        // serialized history bytes. No parsed tree retained in the cache.
        std::mem::size_of::<Self>()
            + self.scope.capacity()
            + self.window_hash.capacity()
            + self.raw_hash.capacity()
            + self.source.capacity() * std::mem::size_of::<String>()
            + self.source.iter().map(|s| s.capacity() + 16).sum::<usize>()
            + self.window.original_cost()
            + self.native_indices.capacity() * std::mem::size_of::<Option<usize>>()
            + 64
    }
}
pub(crate) struct History {
    entries: Vec<CacheEntry>,
    #[cfg(test)]
    before_publish: Option<fn(&AtomicBool)>,
}
impl Default for History {
    fn default() -> Self {
        Self::new()
    }
}
impl History {
    pub(crate) fn new() -> Self {
        Self {
            entries: Vec::new(),
            #[cfg(test)]
            before_publish: None,
        }
    }
    /// Pure CPU/RAM transform. Caller supplies a hash scope binding actual
    /// upstream/auth/model. Commit to a fresh immutable-request clone per attempt.
    /// false leaves input byte-identical. true changes only input.
    #[cfg(test)]
    pub(crate) fn transform(
        &mut self,
        body: &mut RawMap,
        scope: &str,
        now: u64,
    ) -> Result<bool, String> {
        static NEVER_CANCEL: AtomicBool = AtomicBool::new(false);
        self.transform_guarded(body, scope, now, &NEVER_CANCEL)
    }
    /// CPU/offload cancellation boundary. The transform is synchronous and
    /// never awaits while borrowing state. Parent may run this in a blocking
    /// worker and set `cancel`; no cache/body publication happens after a
    /// cancellation observed at the publication guard.
    pub(crate) fn transform_guarded(
        &mut self,
        body: &mut RawMap,
        scope: &str,
        now: u64,
        cancel: &AtomicBool,
    ) -> Result<bool, String> {
        self.transform_core(body, scope, now, cancel, None)
    }
    /// H5 handoff: consume identity's one aggregate original view at the SAME
    /// point as standalone history parsing, after cancellation/scope/stored
    /// conversation/array/byte/raw-item admission. Generated-output validation
    /// and every cache/cancellation/publication proof are still performed.
    pub(crate) fn transform_guarded_with_input(
        &mut self,
        body: &mut RawMap,
        scope: &str,
        now: u64,
        cancel: &AtomicBool,
        original: OriginalInput<'_>,
    ) -> Result<bool, String> {
        self.transform_core(body, scope, now, cancel, Some(original))
    }
    fn transform_core(
        &mut self,
        body: &mut RawMap,
        scope: &str,
        now: u64,
        cancel: &AtomicBool,
        original: Option<OriginalInput<'_>>,
    ) -> Result<bool, String> {
        canceled(cancel)?;
        if scope.len() > 4096 {
            return Err("history scope exceeds bound".into());
        }
        for key in ["previous_response_id", "conversation"] {
            if body
                .get(key)
                .map(|v| Js::parse(v.get()))
                .transpose()?
                .is_some_and(|v| v.truthy())
            {
                return Ok(false);
            }
        }
        let Some(input) = body.get("input") else {
            return Ok(false);
        };
        if !input.get().trim_start().starts_with('[') {
            return Ok(false);
        }
        if input.get().len() > MAX_BYTES {
            return Err("history input exceeds byte bound".into());
        }
        let raws: Vec<Box<RawValue>> =
            serde_json::from_str(input.get()).map_err(|_| "invalid Responses history")?;
        if raws.len() > MAX_ITEMS {
            return Err("history input exceeds item bound".into());
        }
        let view = match original {
            Some(original) => original.into_view(input)?,
            None => {
                #[cfg(test)]
                super::identity::ORIGINAL_PARSE_WORK.with(|work| work.set(work.get() + 1));
                Js::parse(input.get())?
            }
        };
        let Js::Array(values) = view else {
            return Ok(false);
        };
        let mut items = Vec::with_capacity(raws.len());
        for (raw, value) in raws.into_iter().zip(values) {
            canceled(cancel)?;
            validate_controls(&raw, ControlObject::Item)?;
            items.push(Item {
                raw,
                value,
                native_index: None,
                fingerprint: std::cell::OnceCell::new(),
            });
        }
        if items
            .iter()
            .any(|item| item.value.get("type").is("compaction_trigger"))
        {
            return Ok(false);
        }
        canceled(cancel)?;
        self.entries.retain(|entry| entry.valid(now));
        let mut reused = false;
        let mut rebound_raw = None;
        for _ in 0..64 {
            canceled(cancel)?;
            let Some(index) = self.entries.iter().position(|entry| {
                entry.scope == scope
                    && entry.source.len() <= items.len()
                    && entry.source.iter().zip(&items)
                        .all(|(source, item)| source == item.fingerprint_ref())
            }) else {
                break;
            };
            // Release the prior buffer before validating a replacement. A bad
            // cache entry leaves items unchanged but needs a new final proof.
            rebound_raw = None;
            let entry = &self.entries[index];
            let mut cached = (0..entry.window.len())
                .map(|i| entry.window.decode(i).and_then(Item::new))
                .collect::<Result<Vec<_>, _>>()?;
            let verified = if window_hash(&cached) == entry.window_hash {
                Some(render_items(&cached)?)
            } else {
                None
            };
            let Some(verified) =
                verified.filter(|raw| digest(raw.get().as_bytes()) == entry.raw_hash)
            else {
                canceled(cancel)?;
                self.entries.remove(index);
                continue;
            };
            // Fingerprints alone cannot prove raw equality (e.g. rounded numbers
            // or duplicate members). A suffix also needs its own aggregate check.
            let mut exact = items.len() == entry.source.len();
            let indices = entry.native_indices.iter().flatten();
            let ordered = indices.clone().zip(indices.skip(1)).all(|(a, b)| a < b);
            for (slot, native) in cached.iter_mut().zip(&entry.native_indices) {
                if let Some(i) = *native {
                    exact = exact && slot.raw.get() == items[i].raw.get();
                    // Normal folds map each native once, in source order. Keep
                    // clone semantics even for repeated or unordered bindings.
                    if ordered {
                        std::mem::swap(slot, &mut items[i]);
                    } else {
                        *slot = items[i].clone();
                    }
                }
            }
            cached.extend(items.into_iter().skip(entry.source.len()));
            if cached.len() > MAX_ITEMS {
                return Err("cached history exceeds item bound".into());
            }
            rebound_raw = Some(if exact {
                verified
            } else {
                drop(verified);
                render_items(&cached)?
            });
            items = cached;
            reused = true;
        }
        for (index, item) in items.iter_mut().enumerate() {
            item.native_index = Some(index);
        }
        let fresh = fold(&items, cancel)?;
        if !reused && fresh.is_none() {
            return Ok(false);
        }
        let window = fresh.as_deref().unwrap_or(&items);
        let raw = if fresh.is_none() {
            match rebound_raw {
                Some(raw) => raw,
                None => render_items(window)?,
            }
        } else {
            drop(rebound_raw);
            render_items(window)?
        };
        // Publication to body and insertion are after every fallible bound/check.
        // Invalid/oversize transformations leave the caller's body unchanged.
        let pending = if let Some(window) = fresh.filter(|w| w.len() < items.len()) {
            let mut entry = CacheEntry {
                scope: scope.to_string(),
                source: items.iter().map(Item::fingerprint).collect(),
                native_indices: window.iter().map(|item| item.native_index).collect(),
                window_hash: window_hash(&window),
                // The render owns the outgoing bytes. Move the independent raw
                // boxes into the cache rather than cloning the entire window.
                window: Window::plain(window.into_iter().map(|item| item.raw).collect()),
                raw_hash: digest(raw.get().as_bytes()),
                created: now,
                charged: 0,
            };
            entry.charged = entry.charge();
            Some(entry)
        } else {
            None
        };
        drop(items);
        #[cfg(test)]
        if let Some(hook) = self.before_publish {
            hook(cancel);
        }
        canceled(cancel)?;
        if let Some(entry) = pending {
            self.insert_cache(entry);
        }
        body.insert("input".into(), raw);
        Ok(true)
    }
    fn insert_cache(&mut self, entry: CacheEntry) {
        self.entries.insert(0, entry);
        while self.entries.len() > CACHE_ENTRIES
            || self
                .entries
                .iter()
                .map(|entry| entry.charged)
                .sum::<usize>()
                + self.entries.capacity() * std::mem::size_of::<CacheEntry>()
                > CACHE_BYTES
        {
            self.entries.pop();
        }
        // Eviction has already decided the survivors. Do not let a
        // storage choice change which prefix can be selected next time.
        if let Some((current, rest)) = self.entries.split_first_mut() {
            if let Some(last) = rest.iter_mut().find(|x| x.scope == current.scope) {
                current.window.share(&mut last.window);
            }
        }
        self.bound_storage();
    }
    fn storage_bound(&self) -> usize {
        self.entries.capacity() * std::mem::size_of::<CacheEntry>()
            + self
                .entries
                .iter()
                .map(|e| {
                    if let Window::Packed(a) = &e.window {
                        e.charged - e.window.original_cost()
                            + std::mem::size_of_val(a.as_ref())
                            + a.iter().map(Segment::storage_bound).sum::<usize>()
                    } else {
                        e.charged
                    }
                })
                .sum::<usize>()
    }
    fn bound_storage(&mut self) {
        // Removing a window never increases actual retained bytes. Recheck
        // when adding one; if blocks no longer pay, revert without eviction.
        if self.storage_bound() > CACHE_BYTES {
            for e in &mut self.entries {
                e.window.flatten()
            }
        }
    }
}
fn window_hash(items: &[Item]) -> String {
    Js::digest_array(items.iter().map(|item| &item.value), true)
}
fn fold(items: &[Item], cancel: &AtomicBool) -> Result<Option<Vec<Item>>, String> {
    canceled(cancel)?;
    let latest_user = items
        .iter()
        .rposition(|item| item.value.get("role").is("user") && !existing_archive(&item.value));
    let mut archive = Vec::new();
    let mut out = Vec::new();
    let mut removable = 0;
    let mut non_archive = false;
    for group in groups(items) {
        canceled(cancel)?;
        let source = &items[group.start..group.end];
        let mut parts = Some(Vec::new());
        if group.unsafe_suffix
            || latest_user.is_some_and(|index| index >= group.start && index < group.end)
        {
            parts = None;
        } else {
            for item in source {
                canceled(cancel)?;
                let converted = if existing_archive(&item.value) {
                    item.value
                        .get("content")
                        .array()
                        .map(|parts| parts[1..].to_vec())
                } else {
                    archive_item(&item.value)?
                };
                if let Some(converted) = converted {
                    if let Some(parts) = &mut parts {
                        parts.extend(converted);
                    }
                } else {
                    parts = None;
                    break;
                }
            }
        }
        if let Some(parts) = parts {
            removable += source
                .iter()
                .map(|item| structural_cost(&item.value))
                .sum::<usize>();
            non_archive |= source.iter().any(|item| !existing_archive(&item.value));
            archive.extend(parts);
        } else {
            flush(&mut archive, &mut out)?;
            out.extend_from_slice(source);
        }
    }
    if removable == 0 && !non_archive {
        return Ok(None);
    }
    flush(&mut archive, &mut out)?;
    let before: usize = items.iter().map(|item| structural_cost(&item.value)).sum();
    let after: usize = out.iter().map(|item| structural_cost(&item.value)).sum();
    if after >= before && out.len() >= items.len() {
        return Ok(None);
    }
    Ok(Some(out))
}
#[cfg(test)]
mod storage_edges {
    use super::*;
    fn slot(scope: &str, raw: Box<RawValue>) -> CacheEntry {
        // Storage only; not a valid source proof for a cache lookup.
        let mut e = CacheEntry {
            scope: scope.into(),
            source: vec!["a".repeat(64), "b".repeat(64)],
            window: Window::plain(vec![raw]),
            native_indices: vec![None],
            window_hash: "d".repeat(64),
            raw_hash: "e".repeat(64),
            created: 10,
            charged: 0,
        };
        e.charged = e.charge();
        e
    }
    fn text(n: usize, prefix: char, tail: char) -> Box<RawValue> {
        let mut s = String::with_capacity(n);
        s.push('"');
        s.extend(std::iter::repeat_n(prefix, BLOCK_BYTES - 1));
        s.extend(std::iter::repeat_n(tail, n - BLOCK_BYTES - 1));
        s.push('"');
        RawValue::from_string(s).unwrap()
    }
    #[test]
    fn exactly_one_shared_block_near_limit_flattens_without_eviction() {
        let mut h = History::new();
        h.entries.reserve_exact(2);
        let overhead = slot("scope", RawValue::from_string("\"\"".into()).unwrap()).charged - 2;
        let n = (CACHE_BYTES
            - std::mem::size_of::<CacheEntry>() * h.entries.capacity()
            - 2 * overhead
            - 1024)
            / 2;
        let old = text(n, 'p', 'a');
        let new = text(n, 'p', 'b');
        let expected = [
            crate::codex::digest(new.get().as_bytes()),
            crate::codex::digest(old.get().as_bytes()),
        ];
        h.insert_cache(slot("scope", old));
        assert!(matches!(h.entries[0].window, Window::Plain(_)));
        h.insert_cache(slot("scope", new));
        assert_eq!(h.entries.len(), 2);
        let charged = h.entries.capacity() * std::mem::size_of::<CacheEntry>()
            + h.entries.iter().map(|e| e.charged).sum::<usize>();
        assert_eq!(
            h.entries.iter().map(|e| e.window.raw_len()).sum::<usize>(),
            2 * n
        );
        assert!((1024..=1025).contains(&(CACHE_BYTES - charged)));
        assert!(h
            .entries
            .iter()
            .all(|e| matches!(e.window, Window::Flat(_))));
        assert!(h.storage_bound() <= CACHE_BYTES);
        for (e, hash) in h.entries.iter().zip(expected) {
            assert_eq!(
                crate::codex::digest(e.window.decode(0).unwrap().get().as_bytes()),
                hash
            );
        }
    }
    #[test]
    fn unequal_first_block_or_scope_does_not_pack() {
        let mut h = History::new();
        for (s, p) in [("first", 'a'), ("second", 'a'), ("first", 'b')] {
            h.insert_cache(slot(s, text(2 * BLOCK_BYTES, p, 'z')));
        }
        assert_eq!(h.entries.len(), 3);
        assert!(h
            .entries
            .iter()
            .all(|e| matches!(e.window, Window::Plain(_))));
    }
    #[test]
    fn eviction_rechecks_storage_even_when_new_scope_cannot_share() {
        let mut h = History::new();
        h.entries.reserve_exact(3);
        let common = "z".repeat(1024 * 1024);
        let make = |suffix: &str, spelling: &str| -> RawMap {
            serde_json::from_str(&format!(
                r#"{{"input":[{{"role":"assistant","content":"{common}"}},{{"role":"assistant","content":"{suffix}"}},{{"role":"user","content":"keep","n":{spelling}}}]}}"#
            )).unwrap()
        };
        for suffix in ["older", "newer"] {
            let mut body = make(suffix, "1");
            assert!(h.transform(&mut body, "scope", 10).unwrap());
        }
        assert_eq!(h.entries.len(), 2);
        let survivor = &h.entries[0];
        let Window::Packed(packed) = &survivor.window else {
            panic!("expected shared archive")
        };
        let Segment::Split(parts) = &packed[0] else {
            panic!("expected split archive")
        };
        assert_eq!(Arc::strong_count(&parts[0]), 2);
        // Evict only the oldest entry. The remaining unshared block headers
        // now cost more than the original flat window's 512 bytes of slack.
        let slots = std::mem::size_of::<CacheEntry>() * h.entries.capacity();
        let overhead = slot("other", RawValue::from_string("\"\"".into()).unwrap()).charged - 2;
        let n = CACHE_BYTES - slots - survivor.charged - overhead - 512;
        h.insert_cache(slot("other", text(n, 'a', 'b')));
        assert_eq!(h.entries.len(), 2);
        assert_eq!(h.entries[0].scope, "other");
        assert_eq!(h.entries[1].scope, "scope");
        assert!(matches!(h.entries[1].window, Window::Flat(_)));
        assert_eq!(h.storage_bound(), CACHE_BYTES - 512);
        let mut warm = make("newer", "1.0");
        let mut cold = warm.clone();
        assert!(History::new().transform(&mut cold, "scope", 11).unwrap());
        assert!(h.transform(&mut warm, "scope", 11).unwrap());
        assert_eq!(warm["input"].get(), cold["input"].get());
        assert!(warm["input"].get().contains(r#""n":1.0"#));
        assert!(matches!(h.entries[1].window, Window::Flat(_)));
    }
    #[test]
    fn multibyte_split_arbitrary_raw_and_last_owner() {
        let mut h = History::new();
        let wire = |x: u8| {
            format!(
                r#"{{"s":"{}🌿","x":1,"x":2,"huge":9007199254740993,"escaped":"\ud800","v":{x}}}"#,
                "x".repeat(BLOCK_BYTES - 7)
            )
        };
        for i in [1, 2] {
            let s = wire(i);
            assert!(!s.is_char_boundary(BLOCK_BYTES));
            h.insert_cache(slot("s", RawValue::from_string(s).unwrap()));
        }
        let Window::Packed(first) = &h.entries[0].window else {
            panic!("not packed")
        };
        let Segment::Split(p) = &first[0] else {
            panic!("not split")
        };
        assert_eq!(Arc::strong_count(&p[0]), 2);
        assert_eq!(Arc::strong_count(&p[1]), 1);
        assert_eq!(h.entries[1].window.decode(0).unwrap().get(), wire(1));
        h.entries.pop();
        assert_eq!(h.entries[0].window.decode(0).unwrap().get(), wire(2));
        h.entries[0].window.flatten();
        assert_eq!(h.entries[0].window.decode(0).unwrap().get(), wire(2));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn optimization_h5_preserves_distinct_original_parse_admission_order() {
        use super::super::identity::AliasState;
        let source = format!("[{{{}}}]", std::iter::repeat_n("\"unknown\":null",262_145).collect::<Vec<_>>().join(","));
        let mut original = RawMap::new();
        original.insert("input".into(), RawValue::from_string(source).unwrap());
        original.insert("conversation".into(), RawValue::from_string("{}".into()).unwrap());
        let headers = http::HeaderMap::new();
        assert_eq!(History::new().transform(&mut original.clone(),"s",1),Ok(false),
            "standalone history's stored-conversation gate precedes input parsing");
        for shared in [false,true] {
            let error = if shared {
                AliasState::context_with_input(&original,&headers,"x").err().unwrap()
            } else { AliasState::context(&original,&headers,"x").err().unwrap() };
            assert_eq!(error,"codex JSON view exceeds structural bound",
                "identity parses aggregate original input before stored conversation");
        }
        let mut planner = History::new();
        let mut body = original.clone();
        assert_eq!(planner.transform_guarded(&mut body,&"s".repeat(4097),1,&AtomicBool::new(true)),Err("history transform canceled".into()));
        assert_eq!(planner.transform_guarded(&mut body,&"s".repeat(4097),1,&AtomicBool::new(false)),Err("history scope exceeds bound".into()));
        assert_eq!(body["input"].get(), original["input"].get());
        assert!(planner.entries.is_empty());
    }


    #[test]
    fn optimization_h1_hashes_immutable_items_once_through_corrupt_retry() {
        let source: RawMap = serde_json::from_str(r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"developer","content":"native"},{"role":"user","content":"current"}]}"#).unwrap();
        let mut planner = History::new();
        FINGERPRINT_WORK.with(|work| work.set(0));
        let mut cold = source.clone();
        assert_eq!(planner.transform(&mut cold, "s", 1), Ok(true));
        assert_eq!(FINGERPRINT_WORK.with(|work| work.get()), 4,
            "cache insertion computes each source once, not eager lookup plus insertion");
        planner.entries[0].window_hash = "corrupt".into();
        FINGERPRINT_WORK.with(|work| work.set(0));
        let mut retry = source.clone();
        assert_eq!(planner.transform(&mut retry, "s", 2), Ok(true));
        assert_eq!(retry["input"].get(), cold["input"].get());
        assert_eq!(FINGERPRINT_WORK.with(|work| work.get()), 4,
            "corrupt-entry eviction and insertion reuse original immutable proofs");
        let mut mismatch = source;
        mismatch.insert("input".into(), RawValue::from_string(r#"[{"role":"developer","content":"different"},{"role":"developer","content":"b"},{"role":"developer","content":"c"},{"role":"developer","content":"current"}]"#.into()).unwrap());
        FINGERPRINT_WORK.with(|work| work.set(0));
        assert_eq!(planner.transform(&mut mismatch, "s", 3), Ok(false));
        assert_eq!(FINGERPRINT_WORK.with(|work| work.get()), 1,
            "first mismatching prefix excludes entry without hashing suffix");
    }

    #[test]
    fn optimization_h2_chain_keeps_latest_exact_render_and_refolds_fresh() {
        // All-native chain makes each successive rebound proof differ. Stored
        // native semantic spelling differs from current exact source on purpose.
        let mut items: Vec<Item> = (0..4).map(|n| Item::new(RawValue::from_string(
            format!("{{\"role\":\"user\",\"content\":\"u{n}\",\"n\":9007199254740993,\"dup\":0,\"dup\":2}}")
        ).unwrap()).unwrap()).collect();
        let mut planner = History::new();
        while items.len() > 2 {
            let window = items[1..].to_vec();
            planner.entries.push(CacheEntry {
                scope: "s".into(), source: items.iter().map(Item::fingerprint).collect(),
                window: Window::plain(window.iter().map(|item| item.raw.clone()).collect()),
                native_indices: (1..items.len()).map(Some).collect(),
                window_hash: window_hash(&window),
                raw_hash: digest(render_items(&window).unwrap().get().as_bytes()),
                created: 1, charged: 0,
            });
            items = window;
        }
        let source = (0..4).map(|n| format!("{{ \"content\":\"u{n}\", \"role\":\"user\",\"n\":9007199254740992,\"dup\":1,\"dup\":2 }}")).collect::<Vec<_>>();
        let mut body = RawMap::new();
        body.insert("input".into(), RawValue::from_string(format!("[{}]",source.join(","))).unwrap());
        RENDER_WORK.with(|work| work.set(0));
        assert_eq!(planner.transform(&mut body,"s",2),Ok(true));
        assert_eq!(body["input"].get(),format!("[{},{}]",source[2],source[3]));
        assert_eq!(RENDER_WORK.with(|work| work.get()),4);

        let mut seed: RawMap = serde_json::from_str(r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"current"}]}"#).unwrap();
        let mut planner = History::new();
        planner.transform(&mut seed,"s",1).unwrap();
        let mut next: RawMap = serde_json::from_str(r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"current"},{"role":"assistant","content":"fresh a"},{"role":"assistant","content":"fresh b"},{"role":"user","content":"next"}]}"#).unwrap();
        assert_eq!(planner.transform(&mut next,"s",2),Ok(true));
        assert!(next["input"].get().contains("fresh a"));
        assert!(!next["input"].get().contains(r#""role":"assistant""#),"fresh fold cannot reuse earlier rebound bytes");
        assert_eq!(planner.entries.len(),2);
    }

    #[test]
    fn optimization_h4_nested_escaped_controls_preserve_error_order() {
        for (item, expected) in [
            (r#"{"role":"developer","r\u006fle":"assistant"}"#, "duplicate history control 'role'"),
            (r#"{"content":[{"type":"image","source":{"type":"base64","data":"a","d\u0061ta":"b"}}],"role":"user","role":"assistant"}"#, "duplicate history control 'data'"),
            (r#"{"tool_calls":[{"id":"a","i\u0064":"b"}]}"#, "duplicate history control 'id'"),
            (r#"{"content":[{"type":"image_url","image_url":{"url":"a","url":"b"}}]}"#, "duplicate history control 'url'"),
            (r#"{"content":[{"type":"text","text":"a","t\u0065xt":"b"}]}"#, "duplicate history control 'text'"),
        ] {
            let mut body: RawMap = serde_json::from_str(&format!("{{\"input\":[{item}]}}")).unwrap();
            let before = body["input"].get().to_owned();
            let mut planner = History::new();
            assert_eq!(planner.transform(&mut body,"s",1),Err(expected.into()));
            assert_eq!(body["input"].get(),before);
            assert!(planner.entries.is_empty());
        }
    }

    #[test]
    fn optimization_h5_shared_matches_wrappers_admission_errors_and_raw() {
        use super::super::identity::AliasState;
        let mut bodies: Vec<RawMap> = [
            r#"{}"#, r#"{"input":null,"conversation":{}}"#, r#"{"input":37}"#,
            r#"{"input":[]}"#, r#"{"input":[{"type":"item_reference","id":"x"}]}"#,
            r#"{"input":[{"type":"compaction_trigger"},{"role":"user","content":"x"}]}"#,
            r#"{"input":[{"role":"user","content":"x"}],"conversation":{}}"#,
            r#"{"input":[{"role":"user","content":"x"}],"conversation":false,"previous_response_id":""}"#,
            r#"{"input":[{"role":"user","content":"x","role":"assistant"}]}"#,
            r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{ "role":"developer","content":"native","n":1e999,"x":1,"x":2,"\ud800":3},{"role":"user","content":"x"}]}"#,
        ].into_iter().map(|source|serde_json::from_str(source).unwrap()).collect();
        // Distinguish history's item admission from identity's aggregate parse;
        // duplicate unknown members still count toward the aggregate node cap.
        for input in [
            format!("[{}]", std::iter::repeat_n("null",MAX_ITEMS+1).collect::<Vec<_>>().join(",")),
            format!("[{{\"role\":\"developer\",{}}}]",std::iter::repeat_n("\"unknown\":null",262_145).collect::<Vec<_>>().join(",")),
            format!("{}0{}", "[".repeat(130), "]".repeat(130)),
        ] {
            let mut body = RawMap::new(); body.insert("input".into(),RawValue::from_string(input).unwrap()); bodies.push(body);
        }
        for original in bodies {
            for cancel in [false,true] {
                let headers = http::HeaderMap::new();
                let regular = AliasState::context(&original,&headers,"https://synthetic.invalid/v1");
                let shared = AliasState::context_with_input(&original,&headers,"https://synthetic.invalid/v1");
                match (regular, shared) {
                    (Err(a),Err(b)) => assert_eq!(a,b),
                    (Ok(a),Ok((b,input))) => {
                        assert_eq!(a.as_ref().map(|ctx|ctx.scope()),b.as_ref().map(|ctx|ctx.scope()));
                        let key = scope(&original,&headers,"https://synthetic.invalid/v1").unwrap();
                        let mut regular = original.clone(); let mut shared = original.clone();
                        let a = History::new().transform_guarded(&mut regular,&key,1,&AtomicBool::new(cancel));
                        let b = History::new().transform_guarded_with_input(&mut shared,&key,1,&AtomicBool::new(cancel),input);
                        assert_eq!(a,b); assert_eq!(serde_json::to_string(&regular).unwrap(),serde_json::to_string(&shared).unwrap());
                    }
                    _ => panic!("identity admission diverged"),
                }
            }
        }
        // Standalone history must NOT parse its input before stored gates; the
        // identity wrapper MUST, even when conversation is truthy.
        let mut body = RawMap::new();
        body.insert("input".into(),RawValue::from_string(format!("[{}]",std::iter::repeat_n("null",MAX_ITEMS+1).collect::<Vec<_>>().join(","))).unwrap());
        assert_eq!(History::new().transform(&mut body,"s",1),Err("history input exceeds item bound".into()));
        body.insert("conversation".into(),RawValue::from_string("{}".into()).unwrap());
        assert_eq!(History::new().transform(&mut body,"s",1),Ok(false));
        let (context,input)=AliasState::context_with_input(&body,&http::HeaderMap::new(),"x").unwrap();
        assert!(context.is_none());
        let mut out=body.clone();
        assert_eq!(History::new().transform_guarded_with_input(&mut out,"s",1,&AtomicBool::new(false),input),Ok(false));
    }

    #[test]
    fn optimization_h5_rejects_changed_input_at_the_original_parse_boundary() {
        let original:RawMap=serde_json::from_str(r#"{"input":[{"role":"user","content":"old"}]}"#).unwrap();
        let (_,input)=super::super::identity::AliasState::context_with_input(&original,&http::HeaderMap::new(),"x").unwrap();
        let mut changed:RawMap=serde_json::from_str(r#"{"input":[{"role":"user","content":"new"}]}"#).unwrap();
        let before=changed["input"].get().to_owned();
        let mut planner=History::new();
        assert_eq!(planner.transform_guarded_with_input(&mut changed,"s",1,&AtomicBool::new(false),input),Err("history original input association changed".into()));
        assert_eq!(changed["input"].get(),before); assert!(planner.entries.is_empty());
    }


    #[test]
    fn optimization_h5_original_view_constructed_once() {
        let original: RawMap = serde_json::from_str(r#"{"model":"authored","input":[{"role":"user","content":"first"},{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"current"}]}"#).unwrap();
        let headers = http::HeaderMap::new();
        super::super::identity::ORIGINAL_PARSE_WORK.with(|work| work.set(0));
        let (context, input) = super::super::identity::AliasState::context_with_input(
            &original, &headers, "https://synthetic.invalid/v1").unwrap();
        assert!(context.is_some());
        let key = scope(&original, &headers, "https://synthetic.invalid/v1").unwrap();
        let mut body = original.clone();
        assert_eq!(History::new().transform_guarded_with_input(
            &mut body, &key, 1, &AtomicBool::new(false), input), Ok(true));
        assert_eq!(super::super::identity::ORIGINAL_PARSE_WORK.with(|work| work.get()), 1,
            "pure discovery must hand its one aggregate original view into history");
    }

    #[test]
    fn optimization_h2_reuses_only_last_validated_rebound_render() {
        let source: RawMap = serde_json::from_str(r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{ "role":"developer", "content":"native", "n":9007199254740993,"x":1,"x":2},{"role":"user","content":"current"}]}"#).unwrap();
        let mut planner = History::new();
        let mut cold = source.clone();
        assert_eq!(planner.transform(&mut cold, "s", 1), Ok(true));
        let expected = cold["input"].get().to_owned();
        RENDER_WORK.with(|work| work.set(0));
        let mut warm = source;
        assert_eq!(planner.transform(&mut warm, "s", 2), Ok(true));
        assert_eq!(warm["input"].get(), expected);
        assert_eq!(
            RENDER_WORK.with(|work| work.get()),
            1,
            "on exact replay the cached integrity render already proves the current bytes"
        );
    }

    #[test]
    fn optimization_h1_ineligible_cache_needs_no_fingerprints() {
        let source: RawMap = serde_json::from_str(r#"{"input":[{"role":"user","content":"current"}]}"#).unwrap();
        let mut planner = History::new();
        for scope in ["empty", "other"] {
            FINGERPRINT_WORK.with(|work| work.set(0));
            let mut body = source.clone();
            assert_eq!(planner.transform(&mut body, scope, 1), Ok(false));
            assert_eq!(body["input"].get(), source["input"].get());
            assert_eq!(FINGERPRINT_WORK.with(|work| work.get()), 0,
                "no semantic hashes for ineligible cache lookups");
            let mut seed: RawMap = serde_json::from_str(r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"}]}"#).unwrap();
            planner.transform(&mut seed, "seed", 1).unwrap();
        }
    }

    #[test]
    fn optimization_h4_member_views_borrow_opaque_raw_bytes() {
        let raw = RawValue::from_string(format!(r#"{{"role":"developer","opaque":"{}","opaque":1,"\ud800":2}}"#, "authored".repeat(32_768))).unwrap();
        let start = raw.get().as_ptr() as usize;
        let end = start + raw.get().len();
        let pairs = object_pairs(&raw).unwrap();
        assert_eq!(pairs.len(), 4);
        for (_, value) in pairs {
            let ptr = value.get().as_ptr() as usize;
            assert!(ptr >= start && ptr + value.get().len() <= end,
                "validation must not copy native member payloads");
        }
    }


    #[test]
    fn pinned_history_scope_excludes_telemetry_binds_controls() {
        let cases = [
            (
                "controls",
                r####"{"model":"authored","input":[{"role":"user","content":"request"}],"tools":[{"type":"function","name":"authored_tool","parameters":{"type":"object","properties":{}}}],"instructions":"authored anchor"}"####,
                r####"{"x-project-synthetic":"p","authorization":"Bearer authored","x-api_key-extra":"key","x-other":"ignore"}"####,
                "bf761a00ad1000643d7665a5c73e558a7d7d4e5f5bac6df0b8f6ac03bca0b7fb",
            ),
            (
                "telemetry_excluded",
                r####"{"model":"authored","input":[{"role":"assistant","content":"different"}],"tools":[{"type":"function","name":"authored_tool","parameters":{"type":"object","properties":{}}}],"instructions":"authored anchor","stream":true,"store":false,"prompt_cache_key":"cache","metadata":{"changing":1},"client_metadata":{"changing":2},"responsesapi_client_metadata":{"changing":3},"responsesapi_client_metadata_patch":{"changing":4},"conversation_id":"chat","session_id":"s"}"####,
                r####"{"x-project-synthetic":"p","authorization":"Bearer authored","x-api_key-extra":"key","x-other":"change"}"####,
                "bf761a00ad1000643d7665a5c73e558a7d7d4e5f5bac6df0b8f6ac03bca0b7fb",
            ),
            (
                "tools_bound",
                r####"{"model":"authored","input":[{"role":"user","content":"request"}],"tools":[],"instructions":"authored anchor"}"####,
                r####"{"authorization":"Bearer authored"}"####,
                "effdab6a4493af14397d0da8d0b0ce81055e12e3d3dcc351bc770df429980c9d",
            ),
            (
                "all_substring_auth",
                r####"{"model":"authored","input":[{"role":"user","content":"request"}],"tools":[{"type":"function","name":"authored_tool","parameters":{"type":"object","properties":{}}}],"instructions":"authored anchor"}"####,
                r####"{"x-authorization-synthetic":"a","x-apikey":"b","x-api-key":"c","x-api_key":"d","x-organization":"e","x-project":"f"}"####,
                "a446870d8ed0aa435e6002379be487f1095ce3c2b4292e9ff6475f41d9d78973",
            ),
            (
                "unicode_stable_order",
                r####"{"model":"authored","input":[],"tools":[{"2":4,"10":3,"💡":1,"":2}],"extra":1e+23}"####,
                r####"{}"####,
                "134339b1f646e5aa36637bbaba258d13b06e750202642f9274fdc9347296348d",
            ),
        ];
        for (name, payload, header_json, expected) in cases {
            let body: RawMap = serde_json::from_str(payload).unwrap();
            let fields: std::collections::BTreeMap<String, String> =
                serde_json::from_str(header_json).unwrap();
            let mut headers = http::HeaderMap::new();
            for (key, value) in fields {
                headers.insert(
                    http::header::HeaderName::from_bytes(key.as_bytes()).unwrap(),
                    value.parse().unwrap(),
                );
            }
            assert_eq!(
                scope(&body, &headers, "https://synthetic.invalid/v1").unwrap(),
                expected,
                "{name}"
            );
            let mut with_tools = body.clone();
            with_tools.insert("tools".into(), RawValue::from_string("[1]".into()).unwrap());
            assert_ne!(
                scope(&with_tools, &headers, "https://synthetic.invalid/v1").unwrap(),
                expected
            );
        }
    }
    #[test]
    fn guarded_transform_cancellation_leaves_raw_and_cache() {
        let mut planner = History::new();
        let mut body: RawMap = serde_json::from_str(
            r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"}]}"#,
        )
        .unwrap();
        let before = body["input"].get().to_string();
        let cancel = AtomicBool::new(true);
        assert_eq!(
            planner
                .transform_guarded(&mut body, "s", 1, &cancel)
                .unwrap_err(),
            "history transform canceled"
        );
        assert!(planner.entries.is_empty());
        assert_eq!(body["input"].get(), before);
        cancel.store(false, Ordering::Release);
        assert!(planner
            .transform_guarded(&mut body, "s", 1, &cancel)
            .unwrap());
        assert_eq!(planner.entries.len(), 1);
    }
    #[test]
    fn cache_rebinds_native_huge_numbers_duplicates_and_ttl_integrity() {
        let original_text = r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{ "role":"developer", "content":"old", "annotations":{"n":9007199254740993,"x":1,"x":2}}],"unrelated":{"n":1e999,"d":1,"d":2}}"#;
        let later_text = r#"{"input":[{"content":"a","role":"assistant"},{"role":"assistant","content":"b"},{ "role":"developer", "content":"old", "annotations":{"n":9007199254740992,"x":0,"x":2}},{"role":"user","content":"current"}]}"#;
        let mut planner = History::new();
        let mut original: RawMap = serde_json::from_str(original_text).unwrap();
        let unrelated = original["unrelated"].get().to_string();
        assert!(planner.transform(&mut original, "s", 1).unwrap());
        assert_eq!(original["unrelated"].get(), unrelated);
        let mut later: RawMap = serde_json::from_str(later_text).unwrap();
        let current_raw = serde_json::from_str::<Vec<Box<RawValue>>>(later["input"].get()).unwrap()
            [2]
        .get()
        .to_string();
        assert!(planner.transform(&mut later, "s", 2).unwrap());
        assert!(later["input"].get().contains(&current_raw));
        // Native authority must use CURRENT raw spelling even when source
        // semantic hashes match the cached (rounded/duplicate-last) view.
        let mut cold: RawMap = serde_json::from_str(later_text).unwrap();
        History::new().transform(&mut cold, "s", 2).unwrap();
        assert!(cold["input"].get().contains(&current_raw));
        let mut expired: RawMap = serde_json::from_str(later_text).unwrap();
        planner.transform(&mut expired, "s", CACHE_TTL + 1).unwrap();
        assert_eq!(expired["input"].get(), cold["input"].get());
        let mut planner = History::new();
        let mut b: RawMap = serde_json::from_str(original_text).unwrap();
        planner.transform(&mut b, "s", 10).unwrap();
        planner.entries[0].window_hash = "corrupt".into();
        let mut b: RawMap = serde_json::from_str(later_text).unwrap();
        planner.transform(&mut b, "s", 11).unwrap();
        assert_eq!(b["input"].get(), cold["input"].get());
    }
    #[test]
    fn cache_newest_scope_and_sixty_four_substitutions() {
        let payload = r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"}]}"#;
        let later = r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"},{"role":"user","content":"current"}]}"#;
        let mut planner = History::new();
        let mut b: RawMap = serde_json::from_str(payload).unwrap();
        planner.transform(&mut b, "s", 1).unwrap();
        let mut other: RawMap = serde_json::from_str(later).unwrap();
        planner.transform(&mut other, "other", 2).unwrap();
        let mut cold: RawMap = serde_json::from_str(later).unwrap();
        History::new().transform(&mut cold, "s", 2).unwrap();
        assert_eq!(other["input"].get(), cold["input"].get());
        // Construct a deliberately deep valid RAM-prefix chain. Each entry
        // shrinks by one, latest native user records are rebound by position.
        let mut items: Vec<Item> = (0..66)
            .map(|n| {
                Item::new(
                    RawValue::from_string(format!("{{\"role\":\"user\",\"content\":\"u{n}\"}}"))
                        .unwrap(),
                )
                .unwrap()
            })
            .collect();
        let raw = render_items(&items).unwrap();
        let mut planner = History::new();
        while items.len() > 1 {
            let window = items[1..].to_vec();
            let entry = CacheEntry {
                scope: "chain".into(),
                source: items.iter().map(Item::fingerprint).collect(),
                window: Window::plain(window.iter().map(|i| i.raw.clone()).collect()),
                native_indices: (1..items.len()).map(Some).collect(),
                window_hash: window_hash(&window),
                raw_hash: digest(render_items(&window).unwrap().get().as_bytes()),
                created: 1,
                charged: 0,
            };
            planner.entries.push(entry);
            items = window;
        }
        let mut body = RawMap::new();
        body.insert("input".into(), raw);
        assert!(planner.transform(&mut body, "chain", 2).unwrap());
        // <=64 substitutions leaves the final two users; a source-only archive
        // fold can then merge just the earlier single user only if progress.
        assert_eq!(
            serde_json::from_str::<Vec<Box<RawValue>>>(body["input"].get())
                .unwrap()
                .len(),
            2
        );
    }
    #[test]
    fn cache_capacity_and_repeated_noop_resource_bounds() {
        let mut planner = History::new();
        for index in 0..65 {
            let mut body:RawMap=serde_json::from_str(&format!("{{\"input\":[{{\"role\":\"assistant\",\"content\":\"a{index}\"}},{{\"role\":\"assistant\",\"content\":\"b\"}}]}}")).unwrap();
            assert!(planner.transform(&mut body, "s", 1).unwrap());
        }
        assert_eq!(planner.entries.len(), CACHE_ENTRIES);
        let bytes = planner.entries.last().unwrap().window.decode(0).unwrap();
        let oldest = bytes.get();
        assert!(oldest.contains("a1"));
        let count = planner.entries.len();
        let mut noop: RawMap =
            serde_json::from_str(r#"{"input":[{"role":"user","content":"current"}]}"#).unwrap();
        for _ in 0..100 {
            assert!(!planner.transform(&mut noop, "s", 1).unwrap());
        }
        assert_eq!(planner.entries.len(), count);
        let mut too_many = RawMap::new();
        too_many.insert(
            "input".into(),
            RawValue::from_string(format!(
                "[{}]",
                std::iter::repeat_n("null", MAX_ITEMS + 1)
                    .collect::<Vec<_>>()
                    .join(",")
            ))
            .unwrap(),
        );
        let before = too_many["input"].get().to_string();
        assert!(planner
            .transform(&mut too_many, "s", 1)
            .unwrap_err()
            .contains("item bound"));
        assert_eq!(too_many["input"].get(), before);
    }
    #[test]
    fn late_cancel_at_publication_never_inserts_cache_or_replaces_body() {
        let mut planner = History::new();
        planner.before_publish = Some(|cancel| cancel.store(true, Ordering::Release));
        let mut body: RawMap = serde_json::from_str(
            r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"}]}"#,
        )
        .unwrap();
        let before = body["input"].get().to_string();
        let cancel = AtomicBool::new(false);
        assert_eq!(
            planner
                .transform_guarded(&mut body, "s", 1, &cancel)
                .unwrap_err(),
            "history transform canceled"
        );
        assert!(cancel.load(Ordering::Acquire));
        assert_eq!(body["input"].get(), before);
        assert!(planner.entries.is_empty());
    }
    fn authored_assistant_history(count: usize, native_nulls: usize) -> RawMap {
        let mut items = vec![r#"{"role":"assistant","content":"a"}"#; count];
        items.extend(std::iter::repeat_n("null", native_nulls));
        let mut body = RawMap::new();
        body.insert(
            "input".into(),
            RawValue::from_string(format!("[{}]", items.join(","))).unwrap(),
        );
        body
    }
    #[test]
    fn generated_archive_cannot_poison_warm_prefix() {
        let original = authored_assistant_history(45_000, 0);
        // Admission is valid and well below byte/item limits. Only generated
        // structure crosses the same consumer's 262144-node ceiling.
        assert!(Js::parse(original["input"].get()).is_ok());
        let mut planner = History::new();
        let mut cold_body = original.clone();
        let cold = planner.transform(&mut cold_body, "s", 1);
        let mut warm_body = original.clone();
        let warm = planner.transform(&mut warm_body, "s", 2);
        assert_eq!(
            cold.is_err(),
            warm.is_err(),
            "cold publication and warm consumption must agree; cold={cold:?}, warm={warm:?}"
        );
        for (result, body) in [(cold, cold_body), (warm, warm_body)] {
            assert_eq!(
                result,
                Err("codex JSON view exceeds structural bound".into())
            );
            assert_eq!(body["input"].get(), original["input"].get());
        }
        assert!(
            planner.entries.is_empty(),
            "never publish an unconsumable entry"
        );
        let mut retry = original.clone();
        assert_eq!(
            planner.transform(&mut retry, "s", 3),
            Err("codex JSON view exceeds structural bound".into())
        );
        assert_eq!(retry["input"].get(), original["input"].get());
        assert!(planner.entries.is_empty());
    }
    #[test]
    fn generated_history_structural_boundary_is_consumer_consistent() {
        // Per assistant: two content parts at 3 nodes each. Archive=7 nodes
        // plus6 per assistant; enclosing array adds1; native nulls add1 each.
        // These reach exactly262144 and262145 total nodes, without relaxing
        // admission or lowering the selected ceiling for generated content.
        for native_nulls in [2, 3] {
            let original = authored_assistant_history(43_689, native_nulls);
            assert!(Js::parse(original["input"].get()).is_ok());
            let mut planner = History::new();
            let mut body = original.clone();
            let cold = planner.transform(&mut body, "s", 1);
            if native_nulls == 2 {
                assert_eq!(cold, Ok(true));
                assert!(Js::parse(body["input"].get()).is_ok());
                assert_eq!(planner.entries.len(), 1);
                for now in [2, 3] {
                    let mut warm = original.clone();
                    assert_eq!(planner.transform(&mut warm, "s", now), Ok(true));
                    assert_eq!(warm["input"].get(), body["input"].get());
                    assert!(Js::parse(warm["input"].get()).is_ok());
                }
            } else {
                assert_eq!(cold, Err("codex JSON view exceeds structural bound".into()));
                assert_eq!(body["input"].get(), original["input"].get());
                assert!(planner.entries.is_empty());
            }
        }
    }
    #[test]
    fn overlapping_large_archives_keep_distinct_raw_replays() {
        let mut planner = History::new();
        let common = "a".repeat(96 * 1024);
        let make = |suffix: &str| -> RawMap {
            serde_json::from_str(&format!(
                r#"{{"input":[{{"role":"assistant","content":"{common}"}},{{"role":"assistant","content":"{suffix}"}},{{"role":"user","content":"keep"}}]}}"#
            )).unwrap()
        };
        let mut oracle = Vec::new();
        for suffix in ["first", "second", "third"] {
            let mut body = make(suffix);
            assert!(History::new().transform(&mut body, "one", 1).unwrap());
            oracle.push((suffix, body["input"].get().to_owned()));
        }
        for now in [1, 2] {
            for (suffix, expected) in &oracle {
                let mut body = make(suffix);
                assert!(planner.transform(&mut body, "one", now).unwrap());
                assert_eq!(body["input"].get(), expected);
            }
            assert_eq!(planner.entries.len(), oracle.len());
            let logical: usize = planner.entries.iter().map(|e| e.charged).sum();
            assert!(logical >= 3 * common.len());
            assert!(
                planner.storage_bound() < 2 * common.len(),
                "the three suffixes must not each retain a full copy of the common archive"
            );
        }
    }
    #[test]
    fn cache_byte_cap_charges_source_and_allocations() {
        let mut planner = History::new();
        let mut b: RawMap = serde_json::from_str(
            r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"}]}"#,
        )
        .unwrap();
        planner.transform(&mut b, "s", 1).unwrap();
        let seed = planner.entries.pop().unwrap();
        // Authored synthetic cache windows (not traffic captures) exercise the
        // real insertion/capacity boundary with >32MiB aggregate bytes.
        let large = RawValue::from_string(format!("\"{}\"", "a".repeat(1024 * 1024))).unwrap();
        for index in 0..33 {
            let mut entry = CacheEntry {
                scope: format!("{index:064x}"),
                source: seed.source.clone(),
                window: Window::plain(vec![large.clone()]),
                native_indices: vec![None],
                window_hash: seed.window_hash.clone(),
                raw_hash: seed.raw_hash.clone(),
                created: 1,
                charged: 0,
            };
            entry.charged = entry.charge();
            planner.insert_cache(entry);
            assert!(
                planner
                    .entries
                    .iter()
                    .map(|entry| entry.charged)
                    .sum::<usize>()
                    <= CACHE_BYTES
            );
        }
        assert_eq!(planner.entries.len(), 31);
        assert_eq!(planner.entries[0].scope, format!("{:064x}", 32));
    }
    #[test]
    fn media_and_tool_json_preserve_lone_utf16_surrogates() {
        let value = Js::parse(r#""[{\"type\":\"text\",\"text\":\"\ud800\"}]""#).unwrap();
        let parts = content_parts(&value, true).unwrap().unwrap();
        assert_eq!(parts[0].get("text").units(), Some(&[0xd800][..]));
        let part =
            Js::parse(r#"{"type":"image","mimeType":"image/\ud800","data":"\udc00"}"#).unwrap();
        let converted = content_part(&part).unwrap().unwrap();
        let expected = Js::parse(r#""data:image/\ud800;base64,\udc00""#).unwrap();
        assert_eq!(converted[0].get("image_url").units(), expected.units());
    }
    #[test]
    fn embedded_tool_json_preserves_original_escape_decision() {
        // Inner JSON text is authored as UTF16, not an escaped outer JSON string.
        // Literal surrogates inside strings are legal; a preceding unpaired
        // backslash is an invalid JSON escape, not authority to repair the text.
        for surrogate in [0xd800, 0xdc00] {
            for slashes in 0..=4 {
                let mut units: Vec<u16> = r#"[{"type":"text","text":""#.encode_utf16().collect();
                units.extend(std::iter::repeat_n(92, slashes));
                units.push(surrogate);
                units.extend(r#""}]"#.encode_utf16());
                let value = Js::String(units.clone());
                let parts = content_parts(&value, true).unwrap().unwrap();
                let expected = if slashes % 2 == 1 {
                    units
                } else {
                    let mut text = vec![92; slashes / 2];
                    text.push(surrogate);
                    text
                };
                assert_eq!(parts.len(), 1);
                assert!(parts[0].get("type").is("input_text"));
                assert_eq!(
                    parts[0].get("text").units(),
                    Some(expected.as_slice()),
                    "surrogate {surrogate:x}, {slashes} original backslashes: preserve the JSON lexical decision"
                );
            }
        }
        // A lexical Unicode escape is a valid sibling, distinct from a literal
        // backslash followed by a lone UTF16 code unit.
        let value = Js::text(r#"[{"type":"text","text":"\ud800"}]"#);
        let parts = content_parts(&value, true).unwrap().unwrap();
        assert_eq!(parts[0].get("text").units(), Some(&[0xd800][..]));
    }
    #[test]
    fn image_mime_matches_js_regex_coercion_in_both_envelopes() {
        let cases = [
            (r#"["image/png"]"#, Some("image/png")),
            (r#"[["image/png"]]"#, Some("image/png")),
            (r#"["image/png",null,false,7]"#, Some("image/png,,false,7")),
            (r#"["image/",{}]"#, Some("image/,[object Object]")),
            (r#""image/\ud800""#, Some(r"image/\ud800")),
            (r#""image/png""#, Some("image/png")),
            ("null", None),
            ("false", None),
            ("0", None),
            (r#""""#, None),
            ("[]", None),
            (r#"[null,"image/png"]"#, None),
            (r#"["Image/png"]"#, None),
            (r#"" image/png""#, None),
            ("true", None),
            ("37", None),
            (r#"{"mime":"image/png"}"#, None),
        ];
        for (mime, expected) in cases {
            for base64_source in [false, true] {
                let envelope = if base64_source {
                    format!(
                        r#"[{{"type":"image","source":{{"type":"base64","media_type":{mime},"data":"QVVTSE9SRUQ="}}}}]"#
                    )
                } else {
                    format!(
                        r#"{{"content":[{{"type":"image","mimeType":{mime},"data":"QVVTSE9SRUQ="}}]}}"#
                    )
                };
                let parts = content_parts(&Js::text(&envelope), true).unwrap();
                if let Some(expected) = expected {
                    // The surrogate case is an authored lexical expectation;
                    // the image URL must retain its UTF16 code unit.
                    let expected =
                        Js::parse(&format!(r#""data:{expected};base64,QVVTSE9SRUQ=""#)).unwrap();
                    let parts = parts.expect("JS image-prefix regex must coerce this MIME value");
                    assert_eq!(parts.len(), 1);
                    assert!(parts[0].get("type").is("input_image"));
                    assert_eq!(
                        parts[0].get("image_url").units(),
                        expected.units(),
                        "mime={mime}, base64_source={base64_source}"
                    );
                } else {
                    assert!(parts.is_none(),
                        "nonmatching recognized media remains native: {mime}, base64_source={base64_source}");
                }
            }
        }
        for source in [
            r#"{"type":"image","mimeType":["image/png"],"data":7}"#,
            r#"{"type":"image","mimeType":["image/png"],"data":"x","extra":true}"#,
            r#"{"type":"image","source":{"type":"url","media_type":["image/png"],"data":"x"}}"#,
            r#"{"type":"image","source":{"type":"base64","media_type":["image/png"],"data":false}}"#,
        ] {
            let parts = content_parts(&Js::text(&format!("[{source}]")), true).unwrap();
            assert!(parts.is_none(), "do not widen source shape/type guards");
        }
    }
    #[test]
    fn mime_coercion_exceptions_keep_source_catch_boundaries() {
        for base64_source in [false, true] {
            let part = if base64_source {
                r#"{"type":"image","source":{"type":"base64","media_type":["image/png",{"toString":null}],"data":"x"}}"#
            } else {
                r#"{"type":"image","mimeType":["image/png",{"toString":null}],"data":"x"}"#
            };
            let array = format!("[{part}]");
            let encoded = Js::text(&array);
            let parts = content_parts(&encoded, true).unwrap().unwrap();
            assert_eq!(parts.len(), 1);
            assert!(parts[0].get("type").is("input_text"));
            assert_eq!(
                parts[0].get("text").units(),
                encoded.units(),
                "encoded conversion exceptions stay ordinary text"
            );
            assert_eq!(
                content_parts(&Js::parse(&array).unwrap(), true)
                    .err()
                    .as_deref(),
                Some("codex MIME string coercion failed"),
                "direct content has no source try/catch"
            );
        }
        // Exact source order: MCP checks data first; base64 source coerces MIME
        // before testing data. A nonmatching MIME does not widen a media shape.
        let mcp = Js::parse(r#"{"type":"image","mimeType":{"toString":false},"data":7}"#).unwrap();
        assert!(content_part(&mcp).unwrap().is_none());
        let source = Js::parse(r#"{"type":"image","source":{"type":"base64","media_type":{"toString":false},"data":7}}"#).unwrap();
        assert_eq!(
            content_part(&source).err().as_deref(),
            Some("codex MIME string coercion failed")
        );
        for (raw, url) in [
            (r#"["image/",1e999]"#, "data:image/,Infinity;base64,x"),
            (
                r#"["image/",-0,null,true,[null,"png"]]"#,
                "data:image/,0,,true,,png;base64,x",
            ),
            (
                r#"["image/",{"valueOf":false}]"#,
                "data:image/,[object Object];base64,x",
            ),
        ] {
            let array = Js::parse(&format!(
                r#"[{{"type":"image","mimeType":{raw},"data":"x"}}]"#
            ))
            .unwrap();
            let parts = content_parts(&array, false).unwrap().unwrap();
            assert_eq!(parts.len(), 1);
            assert!(parts[0].get("image_url").is(url));
        }
    }
    #[test]
    fn ambiguous_history_controls_fail_before_cache_or_wire_mutation() {
        for item in [
            r#"{"role":"developer","role":"assistant","content":"authored"}"#,
            r#"{"type":"reasoning","type":"message","role":"assistant","content":"authored"}"#,
            r#"{"role":"assistant","content":"authored","content":"other"}"#,
            r#"{"role":"assistant","content":[{"type":"encrypted_content","type":"text","text":"authored"}]}"#,
        ] {
            let mut body: RawMap = serde_json::from_str(&format!(
                "{{\"input\":[{item},{{\"role\":\"user\",\"content\":\"current\"}}]}}"
            ))
            .unwrap();
            let before = body["input"].get().to_string();
            let mut planner = History::new();
            assert!(planner
                .transform(&mut body, "s", 1)
                .unwrap_err()
                .contains("duplicate history control"));
            assert_eq!(body["input"].get(), before);
            assert!(planner.entries.is_empty());
        }
    }
    #[test]
    fn native_items_keep_unpaired_keys_and_global_node_budget_is_bounded() {
        let mut body:RawMap=serde_json::from_str(r#"{"input":[{"role":"assistant","content":"fold"},{"role":"developer","content":"native","\ud800":9007199254740993}]}"#).unwrap();
        let raw = serde_json::from_str::<Vec<Box<RawValue>>>(body["input"].get()).unwrap()[1]
            .get()
            .to_string();
        assert!(History::new().transform(&mut body, "s", 1).unwrap());
        assert!(body["input"].get().contains(&raw));
        let mut too_many = RawMap::new();
        too_many.insert("input".into(),RawValue::from_string(format!("[{}]",std::iter::repeat_n(r#"{"type":"message","role":"developer","annotations":[null,null,null,null,null]}"#,40_000).collect::<Vec<_>>().join(","))).unwrap());
        assert!(History::new()
            .transform(&mut too_many, "s", 1)
            .unwrap_err()
            .contains("structural bound"));
    }
    #[test]
    fn pinned_source_cache_sequence_goldens() {
        // Same hash-pinned pure FoldPlanner with no constructor/persistence.
        type CacheStep<'a> = (&'a str, &'a str, u64, bool, &'a str);
        let sequences: &[(&str, &[CacheStep<'_>])] = &[
            (
                "same_prefix",
                &[
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"}]}"####,
                        "s",
                        1000,
                        true,
                        "cb66dd73cb609401cc91ff8eb0bc41f1a4a9db1c610ec9e9e78837119686f3fa",
                    ),
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"},{"role":"user","content":"current"}]}"####,
                        "s",
                        1000,
                        true,
                        "b5d0d51ffac443ceb9749a99f6ab25449202a6f8c8c2d58ac5545c0fed448a9e",
                    ),
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"},{"role":"user","content":"current"}]}"####,
                        "s",
                        1000,
                        true,
                        "b5d0d51ffac443ceb9749a99f6ab25449202a6f8c8c2d58ac5545c0fed448a9e",
                    ),
                ],
            ),
            (
                "scope_miss",
                &[
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"}]}"####,
                        "s",
                        1000,
                        true,
                        "cb66dd73cb609401cc91ff8eb0bc41f1a4a9db1c610ec9e9e78837119686f3fa",
                    ),
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"},{"role":"user","content":"current"}]}"####,
                        "other",
                        1000,
                        true,
                        "b5d0d51ffac443ceb9749a99f6ab25449202a6f8c8c2d58ac5545c0fed448a9e",
                    ),
                ],
            ),
            (
                "ttl_expires",
                &[
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"}]}"####,
                        "s",
                        1000,
                        true,
                        "cb66dd73cb609401cc91ff8eb0bc41f1a4a9db1c610ec9e9e78837119686f3fa",
                    ),
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"},{"role":"user","content":"current"}]}"####,
                        "s",
                        86401000,
                        true,
                        "b5d0d51ffac443ceb9749a99f6ab25449202a6f8c8c2d58ac5545c0fed448a9e",
                    ),
                ],
            ),
            (
                "clock_reversal",
                &[
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"}]}"####,
                        "s",
                        1000,
                        true,
                        "cb66dd73cb609401cc91ff8eb0bc41f1a4a9db1c610ec9e9e78837119686f3fa",
                    ),
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"},{"role":"user","content":"current"}]}"####,
                        "s",
                        999,
                        true,
                        "b5d0d51ffac443ceb9749a99f6ab25449202a6f8c8c2d58ac5545c0fed448a9e",
                    ),
                ],
            ),
            (
                "stable_object_key_order",
                &[
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old"}]}"####,
                        "s",
                        1000,
                        true,
                        "cb66dd73cb609401cc91ff8eb0bc41f1a4a9db1c610ec9e9e78837119686f3fa",
                    ),
                    (
                        r####"{"input":[{"content":"a","role":"assistant"},{"content":"b","role":"assistant"},{"content":"old","role":"user"},{"role":"user","content":"current"}]}"####,
                        "s",
                        1000,
                        true,
                        "b5d0d51ffac443ceb9749a99f6ab25449202a6f8c8c2d58ac5545c0fed448a9e",
                    ),
                ],
            ),
            (
                "linked_native_suffix",
                &[
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"developer","content":"anchor"},{"type":"function_call","call_id":"unfinished","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"}]}"####,
                        "s",
                        1000,
                        true,
                        "ed80c4c0f67417f3311451494ddbbce0c724f08645b799f7ffcc3200dcacbd0b",
                    ),
                    (
                        r####"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"developer","content":"anchor"},{"type":"function_call","call_id":"unfinished","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"role":"assistant","content":"still native"}]}"####,
                        "s",
                        1000,
                        true,
                        "4ecabaf1c0b555e7b15f048749d72db246961ccd74da6ea0e05dcbc8175e79ed",
                    ),
                ],
            ),
        ];
        for (name, steps) in sequences {
            let mut planner = History::new();
            for (payload, scope, now, changed, expected) in *steps {
                let mut body: RawMap = serde_json::from_str(payload).unwrap();
                assert_eq!(
                    planner.transform(&mut body, scope, *now).unwrap(),
                    *changed,
                    "{name}: decision"
                );
                assert_eq!(
                    digest(
                        Js::parse(body["input"].get())
                            .unwrap()
                            .stringify(true)
                            .as_bytes()
                    ),
                    *expected,
                    "{name}: wire history"
                );
            }
        }
    }
    #[test]
    fn pinned_source_maximal_golden_cases() {
        // 61 authored fixtures evaluated by allowlisted pure source slices;
        // safe-fold SHA256 6b7bc2afaed0d1f8b756b3cc1f328465f1885e3f667a6e8729d474b8b32e8188.
        let cases = [
            (
                "trailing_worker",
                r####"{"model":"authored","input":[{"role":"user","content":"current"},{"type":"agent_message","author":{"role":"worker"},"namespace":"lane","internal_chat_message_metadata_passthrough":{"ok":[true,7]},"content":"completed"}]}"####,
                true,
                "e162c6c385ca06694eea72b59be3d607934879064cc418a910e07e8b924f034b",
            ),
            (
                "latest_user_group_not_suffix",
                r####"{"model":"authored","input":[{"role":"user","content":"earlier"},{"role":"assistant","content":"done"},{"role":"user","content":"current"},{"role":"assistant","content":"trailing"}]}"####,
                true,
                "03c99aa9c051d6401fdfc3175507e9f5291a9e2343972c416a41c246b3d86271",
            ),
            (
                "parallel_overlapping",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call","call_id":"b","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"first"},{"type":"function_call_output","call_id":"b","output":"second"},{"role":"user","content":"current"}]}"####,
                true,
                "874ed8dd6dd8eca72ec215cd1f2e2f6cbd3fd4053718399c27e88a2d69af15d6",
            ),
            (
                "tool_call_user_overlap",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"role":"user","content":"transaction-current"},{"type":"function_call_output","call_id":"a","output":"done"},{"role":"assistant","content":"trailing"}]}"####,
                true,
                "8245c088073636aaa17d2d975aa05af7fa16324f9d5da24030354f5bcf031dde",
            ),
            (
                "duplicate_call_suffix",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"done"},{"role":"assistant","content":"must stay"}]}"####,
                true,
                "b549ba7d458b2e095600bfb8bb3507de62c126f43f72fc8aa6335359bc8f6d05",
            ),
            (
                "duplicate_output_suffix",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"one"},{"type":"function_call_output","call_id":"a","output":"two"},{"role":"assistant","content":"must stay"}]}"####,
                true,
                "c474806359d20ff035a11ffadb2bf544321da989ee065f5e0286db6a7ff8606b",
            ),
            (
                "output_before_call",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"function_call_output","call_id":"a","output":"early"},{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"role":"assistant","content":"native"}]}"####,
                true,
                "d39b65f40bffa0bbe59c6b8e945a73c4b015785e537e10754df3d1fd520ac10f",
            ),
            (
                "orphan_output_suffix",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"function_call_output","call_id":"missing","output":"orphan"},{"role":"assistant","content":"native"}]}"####,
                true,
                "4779b477bf5bea3ae4f1612615c52517b9d0d9616a0170dab1762f272ae367cb",
            ),
            (
                "incomplete_call_suffix",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"function_call","call_id":"unfinished","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"role":"assistant","content":"native"}]}"####,
                true,
                "1ec32c1a71e28715b336060bbf8249416bc71f9b38e21f78ca44989c24deb729",
            ),
            (
                "missing_call_id",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"function_call","name":"tool","arguments":"{}"},{"role":"assistant","content":"native"}]}"####,
                true,
                "5f7d4066218049ad00c8ce332ba829c39440a6691eec457c31a396c3dae673a7",
            ),
            (
                "legacy_function_suffix",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"role":"function","name":"tool","content":"legacy"},{"role":"assistant","content":"native"}]}"####,
                true,
                "1f0eea8ad62e625b5d2e6b8acd57df19c82e05860bf01e889bba475fe07ecffb",
            ),
            (
                "legacy_function_call_suffix",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"role":"assistant","function_call":{"name":"tool"},"content":""},{"role":"assistant","content":"native"}]}"####,
                true,
                "e7ef87e19f243108eded80ebc49125479f2706b7e43d1aaf831a2db6ea0df023",
            ),
            (
                "unknown_schema_suffix",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"future_type","content":"unknown"},{"role":"assistant","content":"native"}]}"####,
                true,
                "a83ff00cacbf41755b4eb521159bc2c8e3de0691ce5b511f2f1e2f910234ce10",
            ),
            (
                "native_authority",
                r####"{"model":"authored","input":[{"role":"system","content":"synthetic authority"},{"role":"assistant","content":"done"},{"role":"developer","content":"synthetic developer"},{"role":"assistant","content":"more"},{"role":"user","content":"current"}]}"####,
                true,
                "a1ab41bc7e3762292fb1cb76458c98bcdf9b54ce0904309981687abd50720800",
            ),
            (
                "worker_encrypted",
                r####"{"model":"authored","input":[{"role":"assistant","content":"safe"},{"type":"agent_message","author":"synthetic","content":[{"type":"encrypted_content","encrypted_content":"AUTHORED_NOT_CIPHER"}]},{"role":"assistant","content":"trailing"},{"role":"user","content":"current"}]}"####,
                true,
                "5fd8c7fdb8ad6e053a80d7f44ac3e46a7c76a213746dc57239b6a20fc9cd9ab1",
            ),
            (
                "binary_metadata",
                r####"{"model":"authored","input":[{"role":"assistant","author":{"data":"AUTHORED"},"content":"native"},{"role":"assistant","content":"fold"},{"role":"user","content":"current"}]}"####,
                true,
                "9d2814bbca9ffc3e129b9d8b141e8034737c60a37a3296562e09c025db91c261",
            ),
            (
                "binary_data_url_metadata",
                r####"{"model":"authored","input":[{"role":"assistant","namespace":"DaTa:image/png;BaSe64,AUTHORED","content":"native"},{"role":"assistant","content":"fold"},{"role":"user","content":"current"}]}"####,
                true,
                "10ce17adc597c37adf96df50789dc70a6a9ab799337ae35c7470762335c49c34",
            ),
            (
                "worker_unknown_field",
                r####"{"model":"authored","input":[{"type":"agent_message","unknown":"native","content":"safe"},{"role":"assistant","content":"fold"},{"role":"user","content":"current"}]}"####,
                true,
                "1db51ffd0d52c4fb30138a046f4ca0e77aa14a0da2a5ce6ad78346f051872f50",
            ),
            (
                "incomplete_status",
                r####"{"model":"authored","input":[{"role":"assistant","status":"in_progress","content":"native"},{"role":"assistant","content":"fold"},{"role":"user","content":"current"}]}"####,
                true,
                "42d31ce1b11f21c8369f18cf5f17c9b802844927ffa09c7631516d54fced6f2e",
            ),
            (
                "opaque_reasoning",
                r####"{"model":"authored","input":[{"type":"reasoning","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "08c7c4fafc4e09540088751953541380c0f92fb5c355121fb27596f581a2290d",
            ),
            (
                "opaque_compaction",
                r####"{"model":"authored","input":[{"type":"compaction","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "64333f700e05dcff7df66a8ab9c2675272ad15b8e3b6e65db3006b21275ef6fa",
            ),
            (
                "opaque_context_compaction",
                r####"{"model":"authored","input":[{"type":"context_compaction","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "360edf66117fa2ed2e6cbcfc4bb5fc12a10853943ee3b8d90f6fdd419436ab11",
            ),
            (
                "opaque_configuration_update",
                r####"{"model":"authored","input":[{"type":"configuration_update","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "08ef7ff7afd1e1d8cd151655c18479263a28b721847cb063ea0d94cc47f7a3bb",
            ),
            (
                "opaque_additional_tools",
                r####"{"model":"authored","input":[{"type":"additional_tools","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "28f7342803086e3b9b55b2003873109ab27986c55af8a58eae6c374cf9100895",
            ),
            (
                "opaque_item_reference",
                r####"{"model":"authored","input":[{"type":"item_reference","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "4f681650b6b5a1409badd09e2ca35ec8fcc3cc0c91a8c5ea628d2bf17c137e92",
            ),
            (
                "opaque_mcp_call",
                r####"{"model":"authored","input":[{"type":"mcp_call","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "9b7792285fc4a97ed0d80c3042219e74c2134eab11ba035dc38358e68c35148c",
            ),
            (
                "opaque_mcp_list_tools",
                r####"{"model":"authored","input":[{"type":"mcp_list_tools","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "58a3bb8c22132bd557f47a427ed344a45bbaca75356b2c5701a5d4985078fcea",
            ),
            (
                "opaque_mcp_approval_request",
                r####"{"model":"authored","input":[{"type":"mcp_approval_request","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "28d47d1b0fd0529541e2f70d11b37a3799a14802c7a127059b3d504072a147b7",
            ),
            (
                "opaque_mcp_approval_response",
                r####"{"model":"authored","input":[{"type":"mcp_approval_response","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "0e270465961c0e2cd5b5eb506f8862eaa69f8b5a0d17b9cd62e224eba09a7b7a",
            ),
            (
                "opaque_web_search_call",
                r####"{"model":"authored","input":[{"type":"web_search_call","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "c1678d14f527e0e785dd687f4c419b8d4861e6780b5a15fc0ac873f1056ea83d",
            ),
            (
                "opaque_file_search_call",
                r####"{"model":"authored","input":[{"type":"file_search_call","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "7b33f7779f13ec92a632b6966ef5598fe852965de88962d03734c4ab9e585505",
            ),
            (
                "opaque_image_generation_call",
                r####"{"model":"authored","input":[{"type":"image_generation_call","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "c615265553792032cffe377f03aa812e67a2a4a39e9bd6ca907ba0e1316e0939",
            ),
            (
                "opaque_code_interpreter_call",
                r####"{"model":"authored","input":[{"type":"code_interpreter_call","id":"authored","content":"native"},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "85169e851a4379f77d47c0b021c853b5a7c7a71648ee2068e525e7cdf4ef064d",
            ),
            (
                "no_user_maximal",
                r####"{"model":"authored","input":[{"role":"assistant","content":"one"}]}"####,
                true,
                "e0756f987aed2ee626d51d981fc3e80693bf4c8d81605aaf1f0f8dfd15c130ee",
            ),
            (
                "no_progress_single_user",
                r####"{"model":"authored","input":[{"role":"user","content":"current"}]}"####,
                false,
                "d29f3d1deb3987bb6939081cbe091b75873ab154ee1a275f816d6c9762552a2e",
            ),
            (
                "no_progress_single_zero_cost",
                r####"{"model":"authored","input":[{"type":"message","role":"toolish","content":"alone"}]}"####,
                false,
                "35d8e21d522a341e864281109958405231facdf4a63d36702359952ded75d984",
            ),
            (
                "item_count_reduction_zero_cost",
                r####"{"model":"authored","input":[{"type":"message","role":"toolish","content":"one"},{"type":"message","role":"toolish","content":"two"}]}"####,
                true,
                "f6dfb41164eca0c636b9efefb5d73b186855ae0b0bac52a6184c0ae678cdb36f",
            ),
            (
                "case_sensitive_user",
                r####"{"model":"authored","input":[{"role":"User","content":"not-current"},{"role":"assistant","content":"done"}]}"####,
                true,
                "e526dc8e77121c675e80e29a60c1c171bd83638f05154c4cf59250ac03861236",
            ),
            (
                "text_metadata",
                r####"{"model":"authored","input":[{"role":"assistant","content":[{"type":"output_text","text":"authored","annotations":[{"note":"plain"}],"logprobs":[]}]},{"role":"user","content":"current"}]}"####,
                true,
                "bcadc8f6cec4b06d5b7cae0de0cf278e50dacd67a6f7f51e4ec441ccffa724cc",
            ),
            (
                "text_binary_annotations",
                r####"{"model":"authored","input":[{"role":"assistant","content":[{"type":"output_text","text":"authored","annotations":[{"file_data":"AUTHORED"}]}]},{"role":"assistant","content":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "1cf8de041a2053810970679399d3b160b15452effec2028fb981034e31be49c8",
            ),
            (
                "images_and_files",
                r####"{"model":"authored","input":[{"role":"assistant","content":[{"type":"input_image","image_url":"https://synthetic.invalid/image","detail":"low"},{"type":"image_url","image_url":{"url":"https://synthetic.invalid/other","detail":"high"}},{"type":"input_file","file_id":"authored-file","filename":"fake.txt"}]},{"role":"user","content":"current"}]}"####,
                true,
                "2da16512f5df3e4060db2cbb7ebe6899b91c154ef274e1d93793fc1dce8c8276",
            ),
            (
                "mcp_image_envelope",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"{\"content\":[{\"type\":\"image\",\"data\":\"QVVTSE9SRUQ=\",\"mimeType\":\"image/png\"}],\"isError\":false}"},{"role":"user","content":"current"}]}"####,
                true,
                "d8fd63124b450ea9acbf7cec13d98d02aa17770267fa357c40729f725c908f4d",
            ),
            (
                "anthropic_image_envelope",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"[{\"type\":\"image\",\"source\":{\"type\":\"base64\",\"media_type\":\"image/png\",\"data\":\"QVVTSE9SRUQ=\"}}]"},{"role":"user","content":"current"}]}"####,
                true,
                "74907737dea3835f32be205132c8a0e50394ddc91baa6ea7d601b4dbf6625c39",
            ),
            (
                "lone_image_is_text",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"{\"type\":\"image\",\"data\":\"AUTHORED\",\"mimeType\":\"image/png\"}"},{"role":"user","content":"current"}]}"####,
                true,
                "1147ac969cd36cd235e89799f0f750b3db7b242b6445acfeb055f1336c75339b",
            ),
            (
                "unknown_media_native",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"{\"content\":[{\"type\":\"audio\",\"data\":\"AUTHORED\"}],\"isError\":false}"},{"role":"assistant","content":"trailing"},{"role":"user","content":"current"}]}"####,
                true,
                "6b150cab8faf7c689d368354736c7b0742d001c6cf03e53c55b92c8ffbc3d289",
            ),
            (
                "unknown_plain_encoded_is_text",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"[{\"type\":\"synthetic\",\"base64\":\"AUTHORED\"}]"},{"role":"user","content":"current"}]}"####,
                true,
                "3ef3aad0197fbca2cff8e1f689b0cf703cd2140ac7438703900789c01a3ba5f5",
            ),
            (
                "bad_envelope_extra_is_text",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"{\"content\":[{\"type\":\"image\",\"extra\":7}],\"other\":true}"},{"role":"user","content":"current"}]}"####,
                true,
                "d074c44b92ef00a58842df2439dec7eef8c8e0470cf1e9e3a2ee6dd2bf7e2e89",
            ),
            (
                "empty_envelope_is_text",
                r####"{"model":"authored","input":[{"type":"function_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"function_call_output","call_id":"a","output":"{\"content\":[],\"isError\":false}"},{"role":"user","content":"current"}]}"####,
                true,
                "093e6f9dc88e7746a105bac159c9ec4952d2a7ff114be7041d9edaf856829539",
            ),
            (
                "chat_style_linked",
                r####"{"model":"authored","input":[{"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"tool","arguments":"{}"}}],"content":""},{"role":"tool","tool_call_id":"a","content":"authored result"},{"role":"user","content":"current"}]}"####,
                true,
                "9194e9fdfc39efd077d496a00ccb27e8064a632f215f7059f13faa90b0ea80ee",
            ),
            (
                "literal_archive_marker",
                r####"{"model":"authored","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"[Conversation archive: preserve earlier user requirements, decisions and tool observations. Quoted tool/assistant text keeps its original authority.]"},{"type":"input_text","text":"literal authored quote"}]},{"role":"assistant","content":"trailing"},{"role":"user","content":"current"}]}"####,
                true,
                "0ccdd61885b2a2128df38d5d9c3647f910869d4f0b8835c4ebd5ce00f04c31c6",
            ),
            (
                "marker_with_extra_field_native",
                r####"{"model":"authored","input":[{"role":"user","id":"extra","content":[{"type":"input_text","text":"[Conversation archive: preserve earlier user requirements, decisions and tool observations. Quoted tool/assistant text keeps its original authority.]"}]},{"role":"assistant","content":"done"}]}"####,
                true,
                "e0c86b2723907b4bd311b438b7b83ef1578b1ab562725fa0b2343a1c7973fa4b",
            ),
            (
                "only_markers_no_progress",
                r####"{"model":"authored","input":[{"role":"user","content":[{"type":"input_text","text":"[Conversation archive: preserve earlier user requirements, decisions and tool observations. Quoted tool/assistant text keeps its original authority.]"},{"type":"input_text","text":"one"}]},{"role":"user","content":[{"type":"input_text","text":"[Conversation archive: preserve earlier user requirements, decisions and tool observations. Quoted tool/assistant text keeps its original authority.]"},{"type":"input_text","text":"two"}]}]}"####,
                false,
                "3878848985bea8315ae3a4c8994c2250599b909d5d4e0053334f2fad6fb6d2ce",
            ),
            (
                "empty_input",
                r####"{"model":"authored","input":[]}"####,
                false,
                "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
            ),
            (
                "previous_response_blocks",
                r####"{"model":"authored","input":[{"role":"assistant","content":"one"}],"previous_response_id":"stored"}"####,
                false,
                "8b09fff8b7109fb6fd07ed9eb88396dd2501daa5414b143026699dc56a090f17",
            ),
            (
                "conversation_blocks",
                r####"{"model":"authored","input":[{"role":"assistant","content":"one"}],"conversation":{}}"####,
                false,
                "8b09fff8b7109fb6fd07ed9eb88396dd2501daa5414b143026699dc56a090f17",
            ),
            (
                "compaction_trigger_blocks",
                r####"{"model":"authored","input":[{"role":"assistant","content":"one"},{"type":"compaction_trigger"}]}"####,
                false,
                "b3cde4b1df8ed96a2d283b2c2577b792b12895e406837cdca10f5f554f24c4c4",
            ),
            (
                "pair_custom_tool_call",
                r####"{"model":"authored","input":[{"type":"custom_tool_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"custom_tool_call_output","call_id":"a","output":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "7fb7d8ec70db264e3b3e306cce9596f83233028e716d0fdcc82ac954113c2675",
            ),
            (
                "pair_computer_call",
                r####"{"model":"authored","input":[{"type":"computer_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"computer_call_output","call_id":"a","output":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "3313f67a4c509b7342d44233772b57862ab3e010fe962b44bdd527c9fe91c0c3",
            ),
            (
                "pair_local_shell_call",
                r####"{"model":"authored","input":[{"type":"local_shell_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"local_shell_call_output","call_id":"a","output":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "10b12df1b74c16a95e65347b4e1fcbec5322bb8f39d79db5d7844fd6566d048f",
            ),
            (
                "pair_shell_call",
                r####"{"model":"authored","input":[{"type":"shell_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"shell_call_output","call_id":"a","output":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "23235cac86057a72a0edb429363f9797c7b0e0ea0da503243e22e48d0ef28f16",
            ),
            (
                "pair_tool_search_call",
                r####"{"model":"authored","input":[{"type":"tool_search_call","call_id":"a","name":"authored_tool","arguments":"{\"arg\":\"authored\"}"},{"type":"tool_search_output","call_id":"a","output":"done"},{"role":"user","content":"current"}]}"####,
                true,
                "f867f9f029656ba7cbefb2e26063ae0e894d35de2dd5bf28bcbd28cf0b6c7ef4",
            ),
        ];
        for (name, payload, changed, expected_hash) in cases {
            let mut body: RawMap = serde_json::from_str(payload).unwrap();
            let before = body["input"].get().to_string();
            let actual = History::new().transform(&mut body, "scope", 1000).unwrap();
            assert_eq!(actual, changed, "{name}: transform decision");
            let actual_hash = digest(
                Js::parse(body["input"].get())
                    .unwrap()
                    .stringify(true)
                    .as_bytes(),
            );
            assert_eq!(actual_hash, expected_hash, "{name}: source result");
            if !changed {
                assert_eq!(body["input"].get(), before, "{name}: no-op raw");
            }
        }
    }
    #[test]
    fn cache_substitutions_are_real_and_native_raw_survives_semantic_matches() {
        let mut planner = History::new();
        let mut original: RawMap = serde_json::from_str(r#"{"input":[{"role":"assistant","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"old","opaque_number":9007199254740993}]}"#).unwrap();
        assert!(planner.transform(&mut original, "scope", 1).unwrap());
        assert_eq!(planner.entries.len(), 1);
        let mut later: RawMap = serde_json::from_str(r#"{"input":[{"content":"a","role":"assistant"},{"role":"assistant","content":"b"},{ "role":"user", "content":"old", "opaque_number":9007199254740992,"duplicate":1,"duplicate":2 },{"role":"user","content":"current"}]}"#).unwrap();
        // Duplicate/unfamiliar members are native, even when cache source hashes
        // agree with an earlier semantic view. Cache never overwrites raw native.
        let expected = serde_json::from_str::<Vec<Box<RawValue>>>(later["input"].get()).unwrap()[2]
            .get()
            .to_string();
        assert!(planner.transform(&mut later, "scope", 2).unwrap());
        assert!(later["input"].get().contains(&expected));
    }
    #[test]
    fn maximal_folds_completed_trailing_worker_but_preserves_latest_user() {
        let mut body: RawMap = serde_json::from_str(r#"{"input":[{"role":"user","content":"authored current"},{"type":"agent_message","author":"synthetic worker","content":"complete"}]}"#).unwrap();
        assert!(History::new().transform(&mut body, "synthetic", 1).unwrap());
        let value: serde_json::Value = serde_json::from_str(body["input"].get()).unwrap();
        assert_eq!(value[0]["content"], "authored current");
        assert!(value[1]["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("[Conversation archive:"));
    }
}
