//! Coordinated volatile aliases, adapted from Nayumi SessionRecovery at
//! 8ffd8d675dbab442bde46096a8ed9627f4bbacd8 (source-derived; modified for Rust,
//! Responses only, caller-supplied clock, RAM only and checked safe integers).
//! Parent must call context on immutable originals using ACTUAL selected upstream,
//! effective auth headers and model; prepare only after admission/allowance.
use super::{digest, random_id, RawMap};
use http::{HeaderMap, HeaderValue};
use serde_json::value::RawValue;
use std::collections::VecDeque;

#[cfg(test)]
thread_local! {
    // Only original-input parse observations; no runtime counters or raw retention.
    pub(super) static ORIGINAL_PARSE_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

const SESSION_HEADERS: [&str; 4] = [
    "session_id",
    "x-session-id",
    "session-id",
    "x-codex-session-id",
];
const SESSION_FIELDS: [&str; 2] = ["session_id", "conversation_id"];
const MAX_SAFE: u64 = 9_007_199_254_740_991;
const TTL: u64 = 86_400_000;
const MAX_ENTRIES: usize = 2048;

// Keep UTF-16, insertion order and JS number semantics for source hash/JSON parity.
// RawValue remains the wire representation; this bounded view is NEVER used to
// serialize untouched input items/member values.
#[derive(Clone, PartialEq)]
pub(super) enum Js {
    Null,
    Bool(bool),
    Number(f64),
    String(Vec<u16>),
    Array(Vec<Js>),
    Object(Vec<(Vec<u16>, Js)>),
}
impl Js {
    pub(super) fn text(value: &str) -> Self {
        Self::String(value.encode_utf16().collect())
    }
    pub(super) fn object(entries: Vec<(&str, Js)>) -> Self {
        Self::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key.encode_utf16().collect(), value))
                .collect(),
        )
    }
    pub(super) fn get(&self, key: &str) -> &Js {
        static NULL: Js = Js::Null;
        match self {
            Self::Object(fields) => fields
                .iter()
                .find(|(name, _)| name.iter().copied().eq(key.encode_utf16()))
                .map(|(_, value)| value)
                .unwrap_or(&NULL),
            _ => &NULL,
        }
    }
    pub(super) fn has(&self, key: &str) -> bool {
        matches!(self, Self::Object(fields) if fields.iter().any(|(name, _)| name.iter().copied().eq(key.encode_utf16())))
    }
    pub(super) fn is(&self, text: &str) -> bool {
        self.units()
            .is_some_and(|units| units.iter().copied().eq(text.encode_utf16()))
    }
    pub(super) fn units(&self) -> Option<&[u16]> {
        if let Self::String(text) = self {
            Some(text)
        } else {
            None
        }
    }
    pub(super) fn array(&self) -> Option<&[Js]> {
        if let Self::Array(items) = self {
            Some(items)
        } else {
            None
        }
    }
    pub(super) fn truthy(&self) -> bool {
        match self {
            Self::Null => false,
            Self::Bool(v) => *v,
            Self::Number(v) => *v != 0.0 && !v.is_nan(),
            Self::String(v) => !v.is_empty(),
            _ => true,
        }
    }
    /// ECMAScript ToString for JSON values (including Array#join). JSON cannot
    /// contain callable overrides: an own object toString shadows the inherited
    /// method, so conversion then fails rather than inventing a string value.
    pub(super) fn coerce_string(&self) -> Result<Vec<u16>, String> {
        Ok(match self {
            Self::Null => "null".encode_utf16().collect(),
            Self::Bool(v) => (if *v { "true" } else { "false" }).encode_utf16().collect(),
            Self::Number(v) if v.is_nan() => "NaN".encode_utf16().collect(),
            Self::Number(v) if v.is_infinite() => (if v.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            })
            .encode_utf16()
            .collect(),
            Self::Number(v) => js_number(*v).encode_utf16().collect(),
            Self::String(v) => v.clone(),
            Self::Array(values) => {
                let mut out = Vec::new();
                for (index, value) in values.iter().enumerate() {
                    if index > 0 {
                        out.push(44);
                    }
                    if !matches!(value, Self::Null) {
                        out.extend(value.coerce_string()?);
                    }
                }
                out
            }
            Self::Object(_) if self.has("toString") => {
                return Err("codex MIME string coercion failed".into())
            }
            Self::Object(_) => "[object Object]".encode_utf16().collect(),
        })
    }
    fn serialized_size_bounded(&self, max: usize) -> Result<usize, String> {
        fn string_len(units: &[u16], max: usize) -> Result<usize, String> {
            let mut size = 2usize;
            for c in char::decode_utf16(units.iter().copied()) {
                let n = match c {
                    Err(_) => 6,
                    Ok('"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\u{d}' | '\t') => 2,
                    Ok(c) if c < ' ' => 6,
                    Ok(c) => c.len_utf8(),
                };
                size = size
                    .checked_add(n)
                    .filter(|n| *n <= max)
                    .ok_or("codex JSON serialization exceeds bound")?;
            }
            if size > max {
                return Err("codex JSON serialization exceeds bound".into());
            }
            Ok(size)
        }
        fn size(value: &Js, max: usize) -> Result<usize, String> {
            let mut total = match value {
                Js::String(v) => return string_len(v, max),
                Js::Null => 4,
                Js::Bool(true) => 4,
                Js::Bool(false) => 5,
                Js::Number(n) => js_number(*n).len(),
                Js::Array(_) | Js::Object(_) => 2,
            };
            let mut add = |n: usize| -> Result<(), String> {
                total = total
                    .checked_add(n)
                    .filter(|n| *n <= max)
                    .ok_or("codex JSON serialization exceeds bound")?;
                Ok(())
            };
            match value {
                Js::Array(values) => {
                    for (i, value) in values.iter().enumerate() {
                        add(usize::from(i > 0))?;
                        add(size(value, max)?)?;
                    }
                }
                Js::Object(fields) => {
                    for (i, (key, value)) in fields.iter().enumerate() {
                        add(usize::from(i > 0) + 1)?;
                        add(string_len(key, max)?)?;
                        add(size(value, max)?)?;
                    }
                }
                _ => {}
            }
            if total > max {
                return Err("codex JSON serialization exceeds bound".into());
            }
            Ok(total)
        }
        size(self, max)
    }
    pub(super) fn stringify_bounded(&self, stable: bool, max: usize) -> Result<String, String> {
        self.serialized_size_bounded(max)?;
        Ok(self.stringify(stable))
    }
    fn render(&self, stable: bool, out: &mut impl CanonicalOutput) {
        fn quote(units: &[u16], out: &mut impl CanonicalOutput) {
            out.push('"');
            for ch in char::decode_utf16(units.iter().copied()) {
                match ch {
                    Ok('"') => out.push_str("\\\""),
                    Ok('\\') => out.push_str("\\\\"),
                    Ok('\u{8}') => out.push_str("\\b"),
                    Ok('\u{c}') => out.push_str("\\f"),
                    Ok('\n') => out.push_str("\\n"),
                    Ok('\u{d}') => { out.push('\\'); out.push('r'); }
                    Ok('\t') => out.push_str("\\t"),
                    Ok(c) if c < ' ' => {
                        let _ = write!(out, "\\u{:04x}", c as u32);
                    }
                    Ok(c) => out.push(c),
                    Err(e) => {
                        let _ = write!(out, "\\u{:04x}", e.unpaired_surrogate());
                    }
                }
            }
            out.push('"');
        }
        fn index(key: &[u16]) -> Option<u32> {
            let s = String::from_utf16(key).ok()?;
            let n = s.parse::<u32>().ok()?;
            (n != u32::MAX && n.to_string() == s).then_some(n)
        }
        fn render(value: &Js, stable: bool, out: &mut impl CanonicalOutput) {
            match value {
                Js::Null => out.push_str("null"),
                Js::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
                Js::Number(v) => out.push_str(&js_number(*v)),
                Js::String(s) => quote(s, out),
                Js::Array(items) => {
                    out.push('[');
                    for (i, value) in items.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        render(value, stable, out);
                    }
                    out.push(']');
                }
                Js::Object(fields) => {
                    let mut order: Vec<usize> = (0..fields.len()).collect();
                    if stable {
                        order.sort_by(|&a, &b| fields[a].0.cmp(&fields[b].0));
                    } else {
                        order.sort_by_key(|&i| index(&fields[i].0).map_or((1, 0), |n| (0, n)));
                    }
                    out.push('{');
                    for (i, &n) in order.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        quote(&fields[n].0, out);
                        out.push(':');
                        render(&fields[n].1, stable, out);
                    }
                    out.push('}');
                }
            }
        }
        render(self, stable, out);
    }
    pub(super) fn stringify(&self, stable: bool) -> String {
        let mut result = String::new();
        self.render(stable, &mut result);
        result
    }
    pub(super) fn canonical_digest(&self, stable: bool) -> String {
        let mut out = CanonicalHash::new();
        self.render(stable, &mut out);
        out.finish()
    }
    pub(super) fn digest_bounded(&self, stable: bool, max: usize) -> Result<String, String> {
        // Preserve the complete preflight and its original rejection order.
        self.serialized_size_bounded(max)?;
        Ok(self.canonical_digest(stable))
    }
    pub(super) fn digest_array<'a>(items: impl IntoIterator<Item = &'a Js>, stable: bool) -> String {
        let mut out = CanonicalHash::new();
        out.push('[');
        for (index, value) in items.into_iter().enumerate() {
            if index > 0 { out.push(','); }
            value.render(stable, &mut out);
        }
        out.push(']');
        out.finish()
    }
    pub(super) fn parse(raw: &str) -> Result<Self, String> {
        // Same body ceiling as existing native ingress; explicitly refuse view
        // expansion instead of spilling/clipping or disabling the transform.
        if raw.len() > 64 * 1024 * 1024 {
            return Err("codex JSON view exceeds byte bound".into());
        }
        serde_json::from_str::<&RawValue>(raw).map_err(|_| "invalid JSON view".to_string())?;
        struct Parser<'a> {
            bytes: &'a [u8],
            at: usize,
            nodes: usize,
        }
        impl Parser<'_> {
            fn space(&mut self) {
                while self.bytes.get(self.at).is_some_and(u8::is_ascii_whitespace) {
                    self.at += 1;
                }
            }
            fn string(&mut self) -> Result<Vec<u16>, String> {
                if self.bytes.get(self.at) != Some(&b'"') {
                    return Err("invalid JSON string".into());
                }
                self.at += 1;
                let mut out = Vec::new();
                loop {
                    let start = self.at;
                    while self
                        .bytes
                        .get(self.at)
                        .is_some_and(|b| *b != b'"' && *b != b'\\')
                    {
                        self.at += 1;
                    }
                    out.extend(
                        std::str::from_utf8(&self.bytes[start..self.at])
                            .map_err(|_| "invalid UTF-8 JSON")?
                            .encode_utf16(),
                    );
                    match self.bytes.get(self.at) {
                        Some(b'"') => {
                            self.at += 1;
                            return Ok(out);
                        }
                        Some(b'\\') => {
                            self.at += 1;
                            let code = *self.bytes.get(self.at).ok_or("invalid JSON escape")?;
                            self.at += 1;
                            out.push(match code {
                                b'"' => 34,
                                b'\\' => 92,
                                b'/' => 47,
                                b'b' => 8,
                                b'f' => 12,
                                b'n' => 10,
                                b'r' => 13,
                                b't' => 9,
                                b'u' => {
                                    let end = self.at.checked_add(4).ok_or("invalid escape")?;
                                    let hex = std::str::from_utf8(
                                        self.bytes.get(self.at..end).ok_or("short escape")?,
                                    )
                                    .map_err(|_| "invalid escape")?;
                                    self.at = end;
                                    u16::from_str_radix(hex, 16).map_err(|_| "invalid escape")?
                                }
                                _ => return Err("invalid JSON escape".into()),
                            });
                        }
                        _ => return Err("unterminated JSON string".into()),
                    }
                }
            }
            fn value(&mut self, depth: usize) -> Result<Js, String> {
                self.space();
                self.nodes += 1;
                if depth > 128 || self.nodes > 262_144 {
                    return Err("codex JSON view exceeds structural bound".into());
                }
                Ok(match self.bytes.get(self.at) {
                    Some(b'"') => Js::String(self.string()?),
                    Some(b'{') => {
                        self.at += 1;
                        self.space();
                        let mut fields: Vec<(Vec<u16>, Js)> = Vec::new();
                        let mut positions: std::collections::HashMap<Vec<u16>, usize> =
                            std::collections::HashMap::new();
                        while self.bytes.get(self.at) != Some(&b'}') {
                            let key = self.string()?;
                            self.space();
                            if self.bytes.get(self.at) != Some(&b':') {
                                return Err("invalid JSON object".into());
                            }
                            self.at += 1;
                            let value = self.value(depth + 1)?;
                            if let Some(&index) = positions.get(&key) {
                                fields[index].1 = value;
                            } else {
                                positions.insert(key.clone(), fields.len());
                                fields.push((key, value));
                            }
                            self.space();
                            if self.bytes.get(self.at) != Some(&b',') {
                                break;
                            }
                            self.at += 1;
                            self.space();
                        }
                        if self.bytes.get(self.at) != Some(&b'}') {
                            return Err("invalid JSON object end".into());
                        }
                        self.at += 1;
                        Js::Object(fields)
                    }
                    Some(b'[') => {
                        self.at += 1;
                        self.space();
                        let mut items = Vec::new();
                        while self.bytes.get(self.at) != Some(&b']') {
                            items.push(self.value(depth + 1)?);
                            self.space();
                            if self.bytes.get(self.at) != Some(&b',') {
                                break;
                            }
                            self.at += 1;
                        }
                        if self.bytes.get(self.at) != Some(&b']') {
                            return Err("invalid JSON array end".into());
                        }
                        self.at += 1;
                        Js::Array(items)
                    }
                    Some(_) => {
                        let start = self.at;
                        while self
                            .bytes
                            .get(self.at)
                            .is_some_and(|b| !b.is_ascii_whitespace() && !b",]}".contains(b))
                        {
                            self.at += 1;
                        }
                        match &self.bytes[start..self.at] {
                            b"null" => Js::Null,
                            b"true" => Js::Bool(true),
                            b"false" => Js::Bool(false),
                            token => Js::Number(
                                std::str::from_utf8(token)
                                    .ok()
                                    .and_then(|s| s.parse().ok())
                                    .ok_or("invalid JSON scalar")?,
                            ),
                        }
                    }
                    _ => return Err("missing JSON value".into()),
                })
            }
        }
        let mut parser = Parser {
            bytes: raw.as_bytes(),
            at: 0,
            nodes: 0,
        };
        let value = parser.value(0)?;
        parser.space();
        if parser.at != raw.len() {
            return Err("trailing JSON view input".into());
        }
        Ok(value)
    }
}

// String and SHA consume the same exact JS canonical byte emitter. Buffer
// small punctuation/UTF16 writes so SHA never receives pathological per-byte updates.
trait CanonicalOutput: std::fmt::Write {
    fn push(&mut self, value: char) {
        self.write_char(value).expect("infallible canonical sink");
    }
    fn push_str(&mut self, value: &str) {
        self.write_str(value).expect("infallible canonical sink");
    }
}
impl<T: std::fmt::Write> CanonicalOutput for T {}
struct CanonicalHash {
    context: ring::digest::Context,
    buffer: [u8; 8192],
    used: usize,
}
impl CanonicalHash {
    fn new() -> Self {
        Self { context: ring::digest::Context::new(&ring::digest::SHA256), buffer: [0; 8192], used: 0 }
    }
    fn flush(&mut self) {
        self.context.update(&self.buffer[..self.used]);
        self.used = 0;
    }
    fn finish(mut self) -> String {
        self.flush();
        let hash = self.context.finish();
        let mut out = String::with_capacity(64);
        use std::fmt::Write;
        for byte in hash.as_ref() { let _ = write!(out, "{byte:02x}"); }
        out
    }
}
impl std::fmt::Write for CanonicalHash {
    fn write_char(&mut self, ch: char) -> std::fmt::Result {
        let size = ch.len_utf8();
        if self.buffer.len() - self.used < size { self.flush(); }
        ch.encode_utf8(&mut self.buffer[self.used..self.used + size]);
        self.used += size;
        Ok(())
    }
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        if text.len() > self.buffer.len() - self.used {
            self.flush();
        }
        if text.len() >= self.buffer.len() {
            self.context.update(text.as_bytes());
        } else {
            self.buffer[self.used..self.used + text.len()].copy_from_slice(text.as_bytes());
            self.used += text.len();
        }
        Ok(())
    }
}

fn js_number(n: f64) -> String {
    if !n.is_finite() {
        return "null".into();
    }
    if n == 0.0 {
        return "0".into();
    }
    let s = n.abs().to_string();
    let (mantissa, exponent) = s
        .split_once(['e', 'E'])
        .map_or((s.as_str(), 0), |(a, b)| (a, b.parse::<i32>().unwrap_or(0)));
    let dot = mantissa.find('.').unwrap_or(mantissa.len()) as i32;
    let mut digits: String = mantissa.chars().filter(|&c| c != '.').collect();
    let mut point = dot + exponent;
    while digits.starts_with('0') {
        digits.remove(0);
        point -= 1;
    }
    while digits.ends_with('0') {
        digits.pop();
    }
    let mut out = if n < 0.0 {
        "-".to_string()
    } else {
        String::new()
    };
    if (-5..=21).contains(&point) {
        if point <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-point) as usize));
            out.push_str(&digits);
        } else if point as usize >= digits.len() {
            out.push_str(&digits);
            out.extend(std::iter::repeat_n('0', point as usize - digits.len()));
        } else {
            out.push_str(&digits[..point as usize]);
            out.push('.');
            out.push_str(&digits[point as usize..]);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        let exponent = point - 1;
        if exponent >= 0 {
            out.push('+');
        }
        out.push_str(&exponent.to_string());
    }
    out
}

/// Worker-local original input/view pair. The raw borrow pins the exact
/// immutable source association; only its Js view moves into history. No Clone
/// implementation: a plan cannot accidentally multiply the aggregate tree.
pub(crate) struct OriginalInput<'a> {
    raw: Option<&'a RawValue>,
    view: Option<Js>,
}
impl OriginalInput<'_> {
    pub(super) fn into_view(self, input: &RawValue) -> Result<Js, String> {
        match (self.raw, self.view) {
            (Some(raw), Some(view)) if raw.get() == input.get() => Ok(view),
            _ => Err("history original input association changed".into()),
        }
    }
}
fn parse_original(input: &RawValue) -> Result<Js, String> {
    #[cfg(test)]
    ORIGINAL_PARSE_WORK.with(|work| work.set(work.get() + 1));
    Js::parse(input.get())
}

#[derive(Clone)]
pub(crate) struct Context {
    key: String,
    original: Option<Vec<u16>>,
    active: Option<String>,
    rotated: bool,
}
impl Context {
    /// Hash only: no raw auth/session values exposed in diagnostics.
    pub(crate) fn scope(&self) -> &str {
        &self.key
    }
    #[cfg(test)]
    pub(crate) fn active(&self) -> Option<&str> {
        self.active.as_deref()
    }
    #[cfg(test)]
    pub(crate) fn proactively_rotated(&self) -> bool {
        self.rotated
    }
}
#[derive(Clone)]
struct Entry {
    key: String,
    active: Option<String>,
    count: u64,
    updated: u64,
}
pub(crate) struct AliasState {
    #[cfg(test)]
    rotate_after: u64,
    entries: VecDeque<Entry>,
}
impl AliasState {
    pub(crate) fn new(rotate_after: u64) -> Result<Self, String> {
        if rotate_after > MAX_SAFE {
            return Err("session rotate-after exceeds JS safe integer".into());
        }
        Ok(Self {
            #[cfg(test)]
            rotate_after,
            entries: VecDeque::new(),
        })
    }
    /// Pure discovery, no epoch, credential allocation or counter mutation.
    pub(crate) fn context(
        body: &RawMap,
        headers: &HeaderMap,
        upstream: &str,
    ) -> Result<Option<Context>, String> {
        Self::context_with_input(body, headers, upstream).map(|(context, _)| context)
    }
    /// Same admission/error order as context: parse original input FIRST,
    /// before stored-conversation controls, session carriers, auth and model.
    /// Consume the returned token only after history scope succeeds, on a fresh
    /// clone of this exact immutable body; never memoize it across attempts.
    pub(crate) fn context_with_input<'a>(
        body: &'a RawMap,
        headers: &HeaderMap,
        upstream: &str,
    ) -> Result<(Option<Context>, OriginalInput<'a>), String> {
        let raw = body.get("input").map(Box::as_ref);
        let original = OriginalInput {
            raw,
            view: raw.map(parse_original).transpose()?,
        };
        let context = Self::context_from_view(body, headers, upstream, original.view.as_ref())?;
        Ok((context, original))
    }
    fn context_from_view(
        body: &RawMap,
        headers: &HeaderMap,
        upstream: &str,
        history: Option<&Js>,
    ) -> Result<Option<Context>, String> {
        let Some(history) = history else { return Ok(None); };
        let Some(items) = history.array().filter(|a| !a.is_empty()) else {
            return Ok(None);
        };
        for name in ["previous_response_id", "conversation"] {
            if body
                .get(name)
                .map(|v| Js::parse(v.get()))
                .transpose()?
                .is_some_and(|v| v.truthy())
            {
                return Ok(None);
            }
        }
        if items
            .iter()
            .any(|item| item.get("type").is("item_reference"))
        {
            return Ok(None);
        }
        let mut carriers = Vec::new();
        for name in SESSION_HEADERS {
            if let Some(value) = headers.get(name) {
                carriers.push(Js::text(
                    value
                        .to_str()
                        .map_err(|_| "invalid effective session header")?,
                ));
            }
        }
        for name in SESSION_FIELDS {
            if let Some(value) = body.get(name) {
                carriers.push(Js::parse(value.get())?);
            }
        }
        let original = carriers
            .iter()
            .filter_map(Js::units)
            .find(|v| !v.is_empty() && v.len() <= 4096)
            .map(<[u16]>::to_vec);
        let seed = if let Some(value) = &original {
            Js::String(value.clone())
        } else if let Some(value) = body
            .get("prompt_cache_key")
            .map(|v| Js::parse(v.get()))
            .transpose()?
            .filter(|v| v.units().is_some() && v.truthy())
        {
            value
        } else if let Some(item) = items.iter().find(|item| item.get("role").is("user")) {
            Js::text(&item.stringify_bounded(false, 64 * 1024 * 1024)?)
        } else {
            return Ok(None);
        };
        let mut authentication = Vec::new();
        for name in [
            "authorization",
            "x-api-key",
            "api-key",
            "openai-organization",
            "openai-project",
        ] {
            if headers.get_all(name).iter().count() > 1 {
                return Err("ambiguous effective authentication header".into());
            }
            if let Some(value) = headers.get(name) {
                authentication.push(Js::Array(vec![
                    Js::text(name),
                    Js::text(
                        value
                            .to_str()
                            .map_err(|_| "invalid effective authentication header")?,
                    ),
                ]));
            }
        }
        authentication.sort_by_key(|pair| pair.get_index_zero());
        let model = body
            .get("model")
            .map(|v| Js::parse(v.get()))
            .transpose()?
            .unwrap_or(Js::Null);
        let scope = Js::Array(vec![
            Js::text(upstream),
            Js::Array(authentication),
            Js::text("responses"),
            model,
            seed,
        ]);
        Ok(Some(Context {
            key: scope.digest_bounded(false, 64 * 1024 * 1024)?,
            original,
            active: None,
            rotated: false,
        }))
    }
    fn valid(entry: &Entry, now: u64) -> bool {
        entry.count <= MAX_SAFE && now >= entry.updated && now - entry.updated < TTL
    }
    fn prune(&mut self, now: u64) {
        self.entries.retain(|entry| Self::valid(entry, now));
        while self.entries.len() > MAX_ENTRIES {
            self.entries.pop_front();
        }
    }
    /// One committed real attempt preparation. Mutated body/headers must be a
    /// fresh clone of immutable originals, NOT the prior wire attempt. A later
    /// serialization/abort does not roll back this count. No external I/O here.
    #[cfg(test)]
    pub(crate) fn prepare(
        &mut self,
        context: &mut Context,
        body: &mut RawMap,
        headers: &mut HeaderMap,
        now: u64,
    ) -> Result<(), String> {
        self.prepare_with_interval(context, body, headers, now, self.rotate_after)
    }
    /// Per-send preset policy using the SAME source-scoped entry table. The
    /// parent shares one AliasState globally; do not add preset identity to key.
    pub(crate) fn prepare_with_interval(
        &mut self,
        context: &mut Context,
        body: &mut RawMap,
        headers: &mut HeaderMap,
        now: u64,
        rotate_after: u64,
    ) -> Result<(), String> {
        if rotate_after > MAX_SAFE {
            return Err("session rotate-after exceeds JS safe integer".into());
        }
        let position = self
            .entries
            .iter()
            .position(|entry| entry.key == context.key);
        let mut entry = position
            .and_then(|i| self.entries.get(i))
            .filter(|entry| Self::valid(entry, now))
            .cloned()
            .unwrap_or(Entry {
                key: context.key.clone(),
                active: None,
                count: 0,
                updated: now,
            });
        let rotated = rotate_after > 0 && entry.count >= rotate_after;
        if rotated {
            entry.active = Some(random_id()?);
            entry.count = 0;
        }
        if entry.count >= MAX_SAFE {
            return Err("session preparation count exceeds JS safe integer".into());
        }
        entry.count += 1;
        entry.updated = now;
        if let Some(i) = position {
            self.entries.remove(i);
        }
        self.entries.push_back(entry.clone());
        self.prune(now);
        context.active = entry.active.clone();
        context.rotated = rotated;
        let Some(active) = entry.active else {
            return Ok(());
        };
        let alias = |units: &[u16]| {
            if context.original.as_deref() == Some(units) {
                return active.clone();
            }
            let hash = digest(format!("{active}\0{}", String::from_utf16_lossy(units)).as_bytes());
            format!(
                "{}-{}-4{}-a{}-{}",
                &hash[..8],
                &hash[8..12],
                &hash[13..16],
                &hash[17..20],
                &hash[20..32]
            )
        };
        let mut originals: Vec<Vec<u16>> = Vec::new();
        for name in SESSION_HEADERS {
            if let Some(value) = headers.get(name) {
                let text = value
                    .to_str()
                    .map_err(|_| "invalid effective session header")?;
                if !text.is_empty() {
                    let units: Vec<u16> = text.encode_utf16().collect();
                    let next = alias(&units);
                    originals.push(units);
                    headers.insert(
                        name,
                        HeaderValue::from_str(&next).map_err(|_| "invalid alias header")?,
                    );
                }
            }
        }
        for name in SESSION_FIELDS {
            if let Some(value) = body.get(name) {
                let value = Js::parse(value.get())?;
                if let Some(units) = value.units().filter(|v| !v.is_empty()) {
                    originals.push(units.to_vec());
                    body.insert(name.to_string(), raw_string(&alias(units))?);
                }
            }
        }
        if let Some(value) = body.get("prompt_cache_key") {
            let value = Js::parse(value.get())?;
            if let Some(units) = value
                .units()
                .filter(|units| originals.iter().any(|v| v == units))
            {
                body.insert("prompt_cache_key".into(), raw_string(&alias(units))?);
            }
        }
        if !SESSION_HEADERS
            .iter()
            .any(|&name| headers.get(name).is_some_and(|v| !v.is_empty()))
        {
            headers.insert(
                "session_id",
                HeaderValue::from_str(&active).map_err(|_| "invalid alias header")?,
            );
        }
        Ok(())
    }
    /// Call under the same lock just after a real preparation. An inactive
    /// observation needs no slot: fresh discovery also carries None. Remember
    /// active epochs even if this send fails for an ordinary non-reactive cause.
    pub(crate) fn remember_preparation(
        &self,
        context: &Context,
        observed: &mut std::collections::HashMap<String, Context>,
        now: u64,
    ) {
        if context.active.is_none() {
            observed.remove(context.scope());
            return;
        }
        if observed.len() >= MAX_ENTRIES && !observed.contains_key(context.scope()) {
            // Drop only observations that cannot equal a future live epoch:
            // evicted/expired epochs never return, and a newer epoch is genuine
            // concurrent progress. The just-prepared entry is in the live table,
            // so this always leaves room within its existing MAX_ENTRIES bound.
            let current: std::collections::HashMap<_, _> = self.entries.iter()
                .filter(|entry| Self::valid(entry, now))
                .map(|entry| (entry.key.as_str(), &entry.active))
                .collect();
            observed.retain(|key, previous| current.get(key.as_str()) == Some(&&previous.active));
        }
        // Only rotate() consumes these snapshots. Do not multiply retention of
        // the original (up to4096 UTF-16 units) carrier across the bounded map.
        observed.insert(context.scope().to_owned(), Context {
            key: context.key.clone(), original: None, active: context.active.clone(), rotated: false,
        });
        debug_assert!(observed.len() <= MAX_ENTRIES);
    }

    /// A stale context joins an already-new epoch without another reset. Caller
    /// consumes force intent ONCE and enforces <=5 rotations within shared sends.
    pub(crate) fn rotate(&mut self, context: &mut Context, now: u64) -> Result<bool, String> {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.key == context.key && Self::valid(entry, now))
        {
            if entry.active.is_some() && entry.active != context.active {
                context.active = entry.active.clone();
                return Ok(true);
            }
            entry.active = Some(random_id()?);
            entry.count = 0;
            entry.updated = now;
            context.active = entry.active.clone();
        } else {
            let active = random_id()?;
            context.active = Some(active.clone());
            if let Some(i) = self
                .entries
                .iter()
                .position(|entry| entry.key == context.key)
            {
                self.entries.remove(i);
            }
            self.entries.push_back(Entry {
                key: context.key.clone(),
                active: Some(active),
                count: 0,
                updated: now,
            });
        }
        self.prune(now);
        Ok(true)
    }
}
impl Js {
    fn get_index_zero(&self) -> Vec<u16> {
        self.array()
            .and_then(|v| v.first())
            .and_then(Js::units)
            .unwrap_or_default()
            .to_vec()
    }
}
fn raw_string(value: &str) -> Result<Box<RawValue>, String> {
    RawValue::from_string(serde_json::to_string(value).map_err(|_| "alias serialization failed")?)
        .map_err(|_| "alias serialization failed".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn optimization_h3_borrowed_canonical_array_golden() {
        let values = vec![
            Js::parse(r#"{"10":1e21,"2":1e-6,"dup":1,"dup":2,"\ud800":"\udfff","💡":-0,"":1e999,"n":9007199254740993}"#).unwrap(),
            Js::parse(r#"[null,true,false,1e-7,1e20,1e23,"a\nb\t\u0001\\\""]"#).unwrap(),
        ];
        for stable in [false, true] {
            let owned = Js::Array(values.clone()).stringify(stable);
            assert_eq!(Js::digest_array(values.iter(), stable), digest(owned.as_bytes()));
            for value in &values {
                assert_eq!(value.canonical_digest(stable), digest(value.stringify(stable).as_bytes()));
                assert_eq!(value.digest_bounded(stable, 1), Err("codex JSON serialization exceeds bound".into()));
            }
        }
        assert_eq!(Js::digest_array(std::iter::empty::<&Js>(), true), digest(b"[]"));
    }

    #[test]
    fn explicit_context_precedes_fallback() {
        let body = serde_json::from_str(r#"{"model":"synthetic","input":[{"role":"user","content":"authored"}],"prompt_cache_key":"cache"}"#).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("session_id", "explicit".parse().unwrap());
        let context = AliasState::context(&body, &headers, "https://synthetic.invalid/v1")
            .unwrap()
            .unwrap();
        assert_eq!(context.original, Some("explicit".encode_utf16().collect()));
    }
    fn fixture() -> RawMap {
        serde_json::from_str(r#"{"model":"synthetic","input":[{"role":"user","content":"authored"}],"session_id":"s","conversation_id":"other","prompt_cache_key":"s"}"#).unwrap()
    }
    fn context(body: &RawMap, headers: &HeaderMap) -> Context {
        AliasState::context(body, headers, "https://synthetic.invalid/v1")
            .unwrap()
            .unwrap()
    }
    #[test]
    fn n_plus_one_and_reactive_coalescing_use_immutable_carriers() {
        let original = fixture();
        let headers = HeaderMap::new();
        let mut state = AliasState::new(2).unwrap();
        let mut ctx = context(&original, &headers);
        for now in [1, 2] {
            let mut body = original.clone();
            let mut h = headers.clone();
            state.prepare(&mut ctx, &mut body, &mut h, now).unwrap();
            assert_eq!(body["session_id"].get(), "\"s\"");
            assert!(ctx.active().is_none());
        }
        let mut body = original.clone();
        let mut h = headers.clone();
        state.prepare(&mut ctx, &mut body, &mut h, 3).unwrap();
        assert!(ctx.proactively_rotated());
        let active = ctx.active().unwrap().to_string();
        assert_eq!(body["session_id"].get(), format!("\"{active}\""));
        assert_eq!(body["session_id"].get(), body["prompt_cache_key"].get());
        assert_eq!(h["session_id"], active);
        assert_ne!(body["conversation_id"].get(), body["session_id"].get());
        let mut stale = ctx.clone();
        state.rotate(&mut ctx, 4).unwrap();
        let new = ctx.active().unwrap().to_string();
        assert_ne!(new, active);
        state.rotate(&mut stale, 5).unwrap();
        assert_eq!(stale.active(), Some(new.as_str()));
        assert_eq!(state.entries[0].count, 0);
        let mut body = original.clone();
        let mut h = headers.clone();
        state.prepare(&mut ctx, &mut body, &mut h, 6).unwrap();
        assert_eq!(state.entries[0].count, 1);
        assert!(!ctx.proactively_rotated());
        assert_eq!(ctx.active(), Some(new.as_str()));
    }
    #[test]
    fn concurrent_same_account_failed_contexts_coalesce_one_reactive_epoch() {
        let state = std::sync::Arc::new(std::sync::Mutex::new(AliasState::new(0).unwrap()));
        let prepared = std::sync::Arc::new(std::sync::Barrier::new(2));
        let rotated = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut workers = Vec::new();
        for _ in 0..2 {
            let state = state.clone();
            let prepared = prepared.clone();
            let rotated = rotated.clone();
            workers.push(std::thread::spawn(move || {
                let original = fixture();
                let headers = HeaderMap::new();
                let mut ctx = context(&original, &headers);
                state
                    .lock()
                    .unwrap()
                    .prepare(&mut ctx, &mut original.clone(), &mut headers.clone(), 1)
                    .unwrap();
                assert!(ctx.active().is_none());
                // Both sends used the same observed None epoch before either
                // error arrives. Discovery on a different account is not this proof.
                prepared.wait();
                state.lock().unwrap().rotate(&mut ctx, 2).unwrap();
                let active = ctx.active().unwrap().to_owned();
                rotated.wait();
                let mut body = original;
                let mut headers = headers;
                state
                    .lock()
                    .unwrap()
                    .prepare(&mut ctx, &mut body, &mut headers, 3)
                    .unwrap();
                assert_eq!(body["session_id"].get(), format!("\"{active}\""));
                assert_eq!(headers["session_id"], active);
                active
            }));
        }
        let epochs: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect();
        assert_eq!(
            epochs[0], epochs[1],
            "stale concurrent failures must share one rotation"
        );
        let state = state.lock().unwrap();
        assert_eq!(state.entries.len(), 1);
        assert_eq!(state.entries[0].count, 2);
    }

    #[test]
    fn remembered_preparations_bound_active_epochs_without_discarding_live_failures() {
        let mut state = AliasState::new(1).unwrap();
        let original = fixture();
        let headers = HeaderMap::new();
        let mut observed = std::collections::HashMap::new();
        let mut inactive = context(&original, &headers);
        state.prepare(&mut inactive, &mut original.clone(), &mut headers.clone(), 1).unwrap();
        state.remember_preparation(&inactive, &mut observed, 1);
        assert!(observed.is_empty(), "None needs no stored observation");
        // Two real preparations per source proactively activate more scopes than
        // any reactive sublimit, including MAX_ENTRIES and eviction neighbors.
        for i in 0..MAX_ENTRIES + 3 {
            let mut ctx = Context { key: format!("{i:064x}"), original: Some("authored seed".encode_utf16().collect()), active: None, rotated: false };
            for _ in 0..2 {
                state.prepare(&mut ctx, &mut original.clone(), &mut headers.clone(), 2).unwrap();
                state.remember_preparation(&ctx, &mut observed, 2);
            }
            assert!(observed.len() <= MAX_ENTRIES);
            let remembered = &observed[ctx.scope()];
            assert_eq!(remembered.active(), ctx.active());
            assert!(remembered.original.is_none(), "rotation observations retain no original carrier");
        }
        assert_eq!(observed.len(), MAX_ENTRIES);
        assert!(!observed.contains_key(&format!("{:064x}", 0)));
        let key = format!("{:064x}", MAX_ENTRIES + 2);
        let mut failed = observed[&key].clone();
        let old = failed.active().unwrap().to_owned();
        state.rotate(&mut failed, 3).unwrap();
        assert_ne!(failed.active(), Some(old.as_str()), "a known failed epoch must rotate");
        let newer = failed.active().unwrap().to_owned();
        let mut concurrent_stale = observed[&key].clone();
        state.rotate(&mut concurrent_stale, 4).unwrap();
        assert_eq!(concurrent_stale.active(), Some(newer.as_str()), "real concurrent progress must coalesce");
        state.prepare_with_interval(&mut failed, &mut original.clone(), &mut headers.clone(), TTL + 5, 0).unwrap();
        state.remember_preparation(&failed, &mut observed, TTL + 5);
        assert!(!observed.contains_key(&key), "expiry/inactive preparation drops old observation");
    }

    #[test]
    fn fallback_scope_utf16_truthiness_and_actual_credentials() {
        let mut body = fixture();
        let headers = HeaderMap::new();
        body.insert("session_id".into(), raw_string(&"💡".repeat(2048)).unwrap());
        assert_eq!(context(&body, &headers).original.unwrap().len(), 4096);
        body.insert("session_id".into(), raw_string(&"💡".repeat(2049)).unwrap());
        assert_eq!(
            context(&body, &headers).original,
            Some("other".encode_utf16().collect())
        );
        body.remove("conversation_id");
        assert!(context(&body, &headers).original.is_none());
        let fallback = context(&body, &headers).scope().to_string();
        body.remove("prompt_cache_key");
        assert_ne!(context(&body, &headers).scope(), fallback);
        let baseline = context(&body, &headers).scope().to_string();
        let mut h = headers.clone();
        h.insert("authorization", "Bearer authored-key-A".parse().unwrap());
        assert_ne!(context(&body, &h).scope(), baseline);
        assert_ne!(
            AliasState::context(&body, &h, "https://other.invalid/v1")
                .unwrap()
                .unwrap()
                .scope(),
            context(&body, &h).scope()
        );
        body.insert(
            "session_id".into(),
            RawValue::from_string("37".into()).unwrap(),
        );
        let mut ctx = context(&body, &headers);
        let mut state = AliasState::new(0).unwrap();
        state.rotate(&mut ctx, 1).unwrap();
        state.prepare(&mut ctx, &mut body, &mut h, 2).unwrap();
        assert_eq!(body["session_id"].get(), "37");
        assert!(h.contains_key("session_id"));
    }
    #[test]
    fn scope_excludes_non_auth_headers_and_refuses_non_self_contained() {
        let mut body = fixture();
        let mut h = HeaderMap::new();
        let baseline = context(&body, &h).scope().to_string();
        h.insert("x-unrelated", "ignored".parse().unwrap());
        assert_eq!(context(&body, &h).scope(), baseline);
        for (name, raw) in [
            ("previous_response_id", "\"r\""),
            ("conversation", "{}"),
            ("input", "[{\"type\":\"item_reference\"}]"),
        ] {
            let mut test = body.clone();
            test.insert(name.into(), RawValue::from_string(raw.into()).unwrap());
            assert!(AliasState::context(&test, &h, "x").unwrap().is_none());
        }
        body.insert("input".into(), RawValue::from_string("[]".into()).unwrap());
        assert!(AliasState::context(&body, &h, "x").unwrap().is_none());
    }
    #[test]
    fn ttl_capacity_order_safe_overflow_and_no_speculative_mutation() {
        assert!(AliasState::new(MAX_SAFE + 1).is_err());
        let mut state = AliasState::new(0).unwrap();
        let body = fixture();
        let headers = HeaderMap::new();
        let mut ctx = context(&body, &headers);
        assert!(state.entries.is_empty());
        state
            .prepare(&mut ctx, &mut body.clone(), &mut headers.clone(), 1)
            .unwrap();
        state.entries[0].count = MAX_SAFE;
        assert!(state
            .prepare(&mut ctx, &mut body.clone(), &mut headers.clone(), 2)
            .is_err());
        assert_eq!(state.entries[0].count, MAX_SAFE);
        state
            .prepare(&mut ctx, &mut body.clone(), &mut headers.clone(), TTL + 1)
            .unwrap();
        assert_eq!(state.entries[0].count, 1);
        for i in 0..MAX_ENTRIES + 1 {
            let mut ctx = Context {
                key: format!("{i:064x}"),
                original: None,
                active: None,
                rotated: false,
            };
            state
                .prepare(&mut ctx, &mut body.clone(), &mut headers.clone(), TTL + 2)
                .unwrap();
        }
        assert_eq!(state.entries.len(), MAX_ENTRIES);
        assert_eq!(state.entries.front().unwrap().key, format!("{:064x}", 1));
    }
    #[test]
    fn per_send_intervals_share_one_source_entry() {
        let mut state = AliasState::new(0).unwrap();
        let original = fixture();
        let h = HeaderMap::new();
        let mut ctx = context(&original, &h);
        let mut other = context(&original, &h);
        state
            .prepare_with_interval(&mut ctx, &mut original.clone(), &mut h.clone(), 1, 2)
            .unwrap();
        state
            .prepare_with_interval(&mut other, &mut original.clone(), &mut h.clone(), 2, 0)
            .unwrap();
        assert_eq!(state.entries.len(), 1);
        assert_eq!(state.entries[0].count, 2);
        state
            .prepare_with_interval(&mut ctx, &mut original.clone(), &mut h.clone(), 3, 2)
            .unwrap();
        assert!(ctx.active().is_some());
        assert!(ctx.proactively_rotated());
        assert_eq!(state.entries[0].count, 1);
        state
            .prepare_with_interval(&mut other, &mut original.clone(), &mut h.clone(), 4, 0)
            .unwrap();
        assert_eq!(ctx.active(), other.active());
        assert_eq!(state.entries[0].count, 2);
    }
    #[test]
    fn javascript_numeric_golden_corpus() {
        // Same authored xorshift32 seed/corpus as independent native JS oracle;
        // no source runtime/dependency or fixture file required by Rust tests.
        let mut seed = 0x51f00d23u32;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed
        };
        let mut numbers = Vec::new();
        for _ in 0..2048 {
            let low = next() as u64;
            let high = next() as u64;
            let value = f64::from_bits(low | (high << 32));
            if value.is_finite() {
                numbers.push(Js::Number(value));
            }
        }
        numbers.extend(
            [
                0.0,
                -0.0,
                1e-6,
                1e-7,
                1e20,
                1e21,
                1e23,
                1_000_000_000_000_000_128.0,
                f64::from_bits(1),
                f64::MAX,
                2.2250738585072014e-308,
                0.10000000000000002,
                333333333.3333333,
            ]
            .into_iter()
            .map(Js::Number),
        );
        assert_eq!(numbers.len(), 2061);
        let rendered = Js::Array(numbers).stringify(false);
        assert_eq!(
            digest(rendered.as_bytes()),
            "18d611a5768c3ce14c2432620749ed725df88b8525a8aa837931a409590f9e41"
        );
        assert_eq!(Js::parse(&rendered).unwrap().stringify(false), rendered);
    }
    #[test]
    fn js_serialization_bounds_and_duplicate_object_lookup() {
        assert!(Js::text(&"x".repeat(100))
            .stringify_bounded(false, 100)
            .is_err());
        assert_eq!(Js::text("a").stringify_bounded(false, 3).unwrap(), "\"a\"");
        let source = format!(
            "{{{}}}",
            (0..10_000)
                .map(|n| format!("\"k{n}\":{n}"))
                .collect::<Vec<_>>()
                .join(",")
        );
        let value = Js::parse(&source).unwrap();
        assert!(matches!(value.get("k9999"),Js::Number(n) if *n==9999.0));
    }
    #[test]
    fn pinned_source_context_and_prepare_goldens() {
        // Hash-pinned session-recovery pure methods; authored synthetic only.
        let contexts = [
            (
                "header_precedence",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"body","conversation_id":"conv","prompt_cache_key":"cache"}"####,
                r####"{"x-codex-session-id":"fourth","session-id":"third","x-session-id":"second","session_id":"first"}"####,
                Some("6179dcd18ae83977b981b29caa9672fe85c2aaf13889020807dd26a9a41666b1"),
            ),
            (
                "empty_header_body",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"body"}"####,
                r####"{"session_id":"","x-session-id":""}"####,
                Some("3ae5958224c8648fa3656be73f6f4296d818bdbdb702d8433cc1691ce74e0ff2"),
            ),
            (
                "utf16_max",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"AUTHORED_ASTRAL_2048"}"####,
                r####"{}"####,
                Some("1afe983e5e4d5617738b06969443164ba2aa1fa1b9e6a23d09193f5eb70916dd"),
            ),
            (
                "utf16_above",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"AUTHORED_ASTRAL_2049","conversation_id":"second"}"####,
                r####"{}"####,
                Some("74252603fb6a61f76afb1dbf74e4bf6066d2929676709150066d9f5825bb611b"),
            ),
            (
                "fallback_cache",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"prompt_cache_key":"cache","session_id":37}"####,
                r####"{}"####,
                Some("f8cdbe6bfa17c94b683148c3c39973beea89f2a44638f9011cb9ab8f5df275c4"),
            ),
            (
                "fallback_first_user",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}]}"####,
                r####"{}"####,
                Some("5f314ed9b48d136a18302b98ae670b3c8b144eae36bb23595e39dfad957d04d4"),
            ),
            (
                "fallback_member_order",
                r####"{"model":"authored","input":[{"content":"first user","role":"user"}]}"####,
                r####"{}"####,
                Some("61bceaae24152759b3a44a805034af559541afdd375f1771b2329bf579abb092"),
            ),
            (
                "no_seed",
                r####"{"model":"authored","input":[{"role":"assistant","content":"assistant only"}]}"####,
                r####"{}"####,
                None,
            ),
            (
                "cache_no_length_cap",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"prompt_cache_key":"AUTHORED_ASCII_4097"}"####,
                r####"{}"####,
                Some("ff130b6baf2b4558254809eabe307722e396f819318a30372b2b3dfc10bbadf5"),
            ),
            (
                "selected_auth_a",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}]}"####,
                r####"{"authorization":"Bearer authored-A","openai-project":"project","openai-organization":"org","api-key":"api","x-api-key":"xapi"}"####,
                Some("216211be8d2382620ba8a457c04fef5e72daf8f3366541b55cba6266277bff29"),
            ),
            (
                "selected_auth_b",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}]}"####,
                r####"{"x-api-key":"xapi","api-key":"api","openai-organization":"org","openai-project":"project","authorization":"Bearer authored-B"}"####,
                Some("c620293758ade680e48819535302f3f6d28ad438353e69f71d58802e6e3145eb"),
            ),
            (
                "model_missing",
                r####"{"input":[{"role":"user","content":"first user"}]}"####,
                r####"{}"####,
                Some("e2c40cf19d43c4384f3941993c94dd032295b87d2dc4bc45624470142ffbbf22"),
            ),
            (
                "truthy_stored_conversation",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"conversation":{}}"####,
                r####"{}"####,
                None,
            ),
            (
                "falsy_stored",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"conversation":false,"previous_response_id":""}"####,
                r####"{}"####,
                Some("5f314ed9b48d136a18302b98ae670b3c8b144eae36bb23595e39dfad957d04d4"),
            ),
            (
                "truthy_previous",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"previous_response_id":"x"}"####,
                r####"{}"####,
                None,
            ),
            (
                "reference",
                r####"{"model":"authored","input":[{"type":"item_reference","id":"x"}]}"####,
                r####"{}"####,
                None,
            ),
            (
                "empty_history",
                r####"{"model":"authored","input":[]}"####,
                r####"{}"####,
                None,
            ),
        ];
        let expand = |s: &str| {
            s.replace("AUTHORED_ASTRAL_2049", &"💡".repeat(2049))
                .replace("AUTHORED_ASTRAL_2048", &"💡".repeat(2048))
                .replace("AUTHORED_ASCII_4097", &"a".repeat(4097))
        };
        fn headers(raw: &str) -> HeaderMap {
            let values: std::collections::BTreeMap<String, String> =
                serde_json::from_str(raw).unwrap();
            let mut out = HeaderMap::new();
            for (key, value) in values {
                out.insert(
                    http::header::HeaderName::from_bytes(key.as_bytes()).unwrap(),
                    value.parse().unwrap(),
                );
            }
            out
        }
        for (name, payload, header_json, expected) in contexts {
            let body: RawMap = serde_json::from_str(&expand(payload)).unwrap();
            let h = headers(header_json);
            let ctx = AliasState::context(&body, &h, "https://synthetic.invalid/v1").unwrap();
            assert_eq!(ctx.as_ref().map(Context::scope), expected, "{name}: scope");
        }
        let preparations = [
            (
                "equal_and_distinct",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"s","conversation_id":"different","prompt_cache_key":"s"}"####,
                r####"{"session_id":"s","x-session-id":"different"}"####,
                0,
                1,
                true,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"00000000-0000-4000-a000-000000000001","conversation_id":"31143c0d-9085-4669-a37b-1f068d50c2e8","prompt_cache_key":"00000000-0000-4000-a000-000000000001"}"####,
                r####"{"session_id":"00000000-0000-4000-a000-000000000001","x-session-id":"31143c0d-9085-4669-a37b-1f068d50c2e8"}"####,
                Some("00000000-0000-4000-a000-000000000001"),
                false,
            ),
            (
                "independent_cache",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"s","prompt_cache_key":"independent"}"####,
                r####"{}"####,
                0,
                1,
                true,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"00000000-0000-4000-a000-000000000002","prompt_cache_key":"independent"}"####,
                r####"{"session_id":"00000000-0000-4000-a000-000000000002"}"####,
                Some("00000000-0000-4000-a000-000000000002"),
                false,
            ),
            (
                "fallback_synth",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"prompt_cache_key":"cache"}"####,
                r####"{}"####,
                0,
                1,
                true,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"prompt_cache_key":"cache"}"####,
                r####"{"session_id":"00000000-0000-4000-a000-000000000003"}"####,
                Some("00000000-0000-4000-a000-000000000003"),
                false,
            ),
            (
                "nonstring_body_truthy",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":37,"conversation_id":{}}"####,
                r####"{}"####,
                0,
                1,
                true,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":37,"conversation_id":{}}"####,
                r####"{"session_id":"00000000-0000-4000-a000-000000000004"}"####,
                Some("00000000-0000-4000-a000-000000000004"),
                false,
            ),
            (
                "empty_body_strings",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"","conversation_id":""}"####,
                r####"{"session_id":""}"####,
                0,
                1,
                true,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"","conversation_id":""}"####,
                r####"{"session_id":"00000000-0000-4000-a000-000000000005"}"####,
                Some("00000000-0000-4000-a000-000000000005"),
                false,
            ),
            (
                "long_body_carrier",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"AUTHORED_ASTRAL_2049","prompt_cache_key":"cache"}"####,
                r####"{}"####,
                0,
                1,
                true,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"5aead629-152c-43ba-ac53-ce9c963e4349","prompt_cache_key":"cache"}"####,
                r####"{"session_id":"00000000-0000-4000-a000-000000000006"}"####,
                Some("00000000-0000-4000-a000-000000000006"),
                false,
            ),
            (
                "default_no_rotation",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"s"}"####,
                r####"{}"####,
                0,
                3,
                false,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"s"}"####,
                r####"{}"####,
                None,
                false,
            ),
            (
                "nth_preparation_no_rotation",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"s"}"####,
                r####"{}"####,
                2,
                2,
                false,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"s"}"####,
                r####"{}"####,
                None,
                false,
            ),
            (
                "nplusone_rotation",
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"s"}"####,
                r####"{}"####,
                2,
                3,
                false,
                r####"{"model":"authored","input":[{"role":"user","content":"first user"},{"role":"user","content":"second user"}],"session_id":"00000000-0000-4000-a000-000000000007"}"####,
                r####"{"session_id":"00000000-0000-4000-a000-000000000007"}"####,
                Some("00000000-0000-4000-a000-000000000007"),
                true,
            ),
        ];
        for (
            name,
            payload,
            header_json,
            rotate_after,
            count,
            reactive,
            expected_body,
            expected_headers,
            epoch,
            rotated,
        ) in preparations
        {
            let original: RawMap = serde_json::from_str(&expand(payload)).unwrap();
            let h = headers(header_json);
            let mut ctx = context(&original, &h);
            let mut state = AliasState::new(rotate_after).unwrap();
            if reactive {
                state.entries.push_back(Entry {
                    key: ctx.key.clone(),
                    active: epoch.map(str::to_string),
                    count: 0,
                    updated: 1000,
                });
            }
            let mut body = original.clone();
            let mut actual_headers = h.clone();
            for _ in 0..count {
                body = original.clone();
                actual_headers = h.clone();
                state
                    .prepare(&mut ctx, &mut body, &mut actual_headers, 1000)
                    .unwrap();
            }
            assert_eq!(
                ctx.proactively_rotated(),
                rotated,
                "{name}: proactive transition"
            );
            let normalize = |s: String| match (ctx.active(), epoch) {
                (Some(actual), Some(expected)) => s.replace(actual, expected),
                _ => s,
            };
            assert_eq!(
                Js::parse(&normalize(serde_json::to_string(&body).unwrap()))
                    .unwrap()
                    .stringify(true),
                Js::parse(&expand(expected_body)).unwrap().stringify(true),
                "{name}: prepared body"
            );
            let actual: std::collections::BTreeMap<String, String> = actual_headers
                .iter()
                .map(|(key, value)| {
                    (
                        key.as_str().to_string(),
                        normalize(value.to_str().unwrap().to_string()),
                    )
                })
                .collect();
            let expected: std::collections::BTreeMap<String, String> =
                serde_json::from_str(expected_headers).unwrap();
            assert_eq!(actual, expected, "{name}: coordinated headers");
        }
    }
    #[test]
    fn js_view_retains_utf16_keys_order_and_js_numbers_without_touching_raw() {
        let raw = r#"{"z":-0,"10":1e21,"2":1e-6,"dup":1,"dup":2,"x":"\ud800","astral":"💡","large":9007199254740993}"#;
        let view = Js::parse(raw).unwrap();
        assert_eq!(view.stringify(false), "{\"2\":0.000001,\"10\":1e+21,\"z\":0,\"dup\":2,\"x\":\"\\ud800\",\"astral\":\"💡\",\"large\":9007199254740992}");
        assert!(Js::parse("{\"x\":1,}").is_err());
        assert_eq!(js_number(1e-7), "1e-7");
    }
}
