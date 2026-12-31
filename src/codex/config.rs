//! Strict per-preset controls and lossless operator-file editing.
//! No environment mutation, migration, observer allocation or filesystem writes here.
use serde::Deserialize;
use serde_json::{value::RawValue, Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::fmt;

pub(crate) const SWITCH: &str = "souffle-codex";
pub(crate) const FOLD: &str = "souffle-codex-fold-policy";
pub(crate) const KEEP: &str = "souffle-codex-keep-turns";
pub(crate) const ROTATE: &str = "souffle-codex-rotate-after";
pub(crate) const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CodexConfig {
    pub(crate) enabled: bool,
    pub(crate) rotate_after: u64,
    /// Compatibility only: maximal never reads a turn threshold.
    pub(crate) keep_turns: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ConfigError {
    Invalid(String),
    ModeConflict { preset: String },
}
impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::ModeConflict { preset } => write!(
                f,
                "preset '{preset}': turn off either the stripping or nayumi"
            ),
        }
    }
}
impl std::error::Error for ConfigError {}
impl From<String> for ConfigError {
    fn from(value: String) -> Self {
        Self::Invalid(value)
    }
}

impl CodexConfig {
    pub(crate) fn parse(preset: &str, fields: &Map<String, Value>) -> Result<Self, ConfigError> {
        for key in fields.keys() {
            if feature_like(key) && !feature_key(key) {
                return Err(invalid(
                    preset,
                    key,
                    "is not a recognized control (use the exact documented spelling)",
                ));
            }
        }
        let enabled = match fields.get(SWITCH) {
            None => false,
            Some(Value::Bool(value)) => *value,
            _ => return Err(invalid(preset, SWITCH, "must be a boolean")),
        };
        if fields
            .get(FOLD)
            .is_some_and(|v| v.as_str() != Some("maximal"))
        {
            return Err(invalid(preset, FOLD, "must be exactly 'maximal'"));
        }
        let keep_turns = match fields.get(KEEP) {
            None => None,
            Some(value) if value.as_u64() == Some(100) => Some(100),
            _ => {
                return Err(invalid(
                    preset,
                    KEEP,
                    "must be the integer 100; ignored by maximal folding",
                ))
            }
        };
        let rotate_after = match fields.get(ROTATE) {
            None => 0,
            Some(value) => value
                .as_u64()
                .filter(|n| *n <= MAX_SAFE_INTEGER)
                .ok_or_else(|| invalid(preset, ROTATE, "must be a non-negative safe integer"))?,
        };
        Ok(Self {
            enabled,
            rotate_after,
            keep_turns,
        })
    }

    /// Preserve a typed overlap until explicit launch-mode handling; never auto-disable.
    pub(crate) fn validate(
        self,
        preset: &str,
        responses: bool,
        classic: bool,
    ) -> Result<(), ConfigError> {
        if self.enabled && classic {
            return Err(ConfigError::ModeConflict {
                preset: preset.into(),
            });
        }
        if self.enabled && !responses {
            return Err(invalid(preset, SWITCH, "requires api_mode 'responses'"));
        }
        Ok(())
    }
    pub(crate) fn startup_label(self) -> String {
        if !self.enabled {
            return "off".into();
        }
        format!(
            "ON (Responses Create only; maximal; keep-turns ignored; rotate-after {})",
            self.rotate_after
        )
    }
}
fn invalid(preset: &str, key: &str, message: &str) -> ConfigError {
    ConfigError::Invalid(format!("preset '{preset}' field '{key}' {message}"))
}
fn feature_key(key: &str) -> bool {
    matches!(key, SWITCH | FOLD | KEEP | ROTATE | crate::session_isolation::SWITCH)
}
fn feature_like(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .flat_map(char::to_lowercase)
        .collect();
    normalized.starts_with("soufflecodex") || normalized.starts_with("soufflesessionisolation")
}

const PRESET_KEYS: &[&str] = &[
    "name",
    "api_mode",
    "model",
    "models",
    "alias",
    "aliases",
    "model_alias",
    "model_aliases",
    "key_env",
    "upstream_bases",
    "inject",
    "append_messages",
    "prepend_messages",
    "degen_repeat",
    "souffle_stubborn",
    "brotli",
    "zstd",
    "http3",
    "souffle_pout",
    "extra_headers",
    "session_filter",
    crate::session_isolation::SWITCH,
    SWITCH,
    FOLD,
    KEEP,
    ROTATE,
];

/// Borrow raw members so edits replace just value ranges, retaining all other bytes.
struct Object<'a>(Vec<(String, &'a RawValue)>);
impl<'de> Deserialize<'de> for Object<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Object<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut fields = Vec::new();
                while let Some(entry) = map.next_entry::<String, &'de RawValue>()? {
                    fields.push(entry);
                }
                Ok(Object(fields))
            }
        }
        d.deserialize_map(Visitor)
    }
}
fn object<'a>(text: &'a str, context: &str) -> Result<Object<'a>, ConfigError> {
    serde_json::from_str(text)
        .map_err(|_| ConfigError::Invalid(format!("{context} must be a valid JSON object")))
}
fn member<'a>(fields: &'a Object<'a>, key: &str) -> Option<&'a RawValue> {
    fields
        .0
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, raw)| *raw)
}
fn unique(
    fields: &Object<'_>,
    context: &str,
    controlled: impl Fn(&str) -> bool,
) -> Result<(), ConfigError> {
    let mut seen = HashSet::new();
    for (key, _) in &fields.0 {
        if controlled(key) && !seen.insert(key) {
            return Err(ConfigError::Invalid(format!(
                "{context} has duplicate field '{key}'"
            )));
        }
    }
    Ok(())
}
fn misplaced(raw: &RawValue, context: &str, depth: usize) -> Result<(), ConfigError> {
    if depth > 64 {
        return Err(ConfigError::Invalid(format!(
            "{context} exceeds safe config nesting"
        )));
    }
    match raw.get().as_bytes().first() {
        Some(b'{') => {
            for (key, value) in object(raw.get(), context)?.0 {
                if feature_like(&key) {
                    return Err(ConfigError::Invalid(format!(
                        "{context}: '{key}' is only allowed directly inside a preset"
                    )));
                }
                misplaced(value, context, depth + 1)?;
            }
        }
        Some(b'[') => {
            let items: Vec<&RawValue> = serde_json::from_str(raw.get())
                .map_err(|_| ConfigError::Invalid(format!("{context} has invalid JSON")))?;
            for item in items {
                misplaced(item, context, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A validated document retains unknown options, duplicate unrelated keys, numeric
/// spellings and whitespace. Only known preset fields are materialized as Value.
pub(crate) struct ConfigDocument {
    text: String,
}
impl ConfigDocument {
    pub(crate) fn parse(text: String) -> Result<Self, ConfigError> {
        let root = object(&text, "config.json")?;
        unique(&root, "config.json", |k| matches!(k, "default" | "presets"))?;
        for (key, value) in &root.0 {
            if feature_like(key) {
                return Err(ConfigError::Invalid(format!(
                    "config.json: '{key}' belongs inside a preset"
                )));
            }
            if key != "presets" {
                misplaced(value, "config.json", 0)?;
            }
        }
        let presets = member(&root, "presets")
            .ok_or_else(|| ConfigError::Invalid("config.json missing 'presets' object".into()))?;
        let presets = object(presets.get(), "config.json 'presets'")?;
        unique(&presets, "config.json 'presets'", |_| true)?;
        if presets.0.is_empty() {
            return Err(ConfigError::Invalid(
                "config.json 'presets' is empty".into(),
            ));
        }
        for (name, raw) in presets.0 {
            let context = format!("preset '{name}'");
            let fields = object(raw.get(), &context)?;
            unique(&fields, &context, |key| {
                PRESET_KEYS.contains(&key) || feature_like(key)
            })?;
            for alternatives in [
                &["model", "models"][..],
                &["alias", "aliases", "model_alias", "model_aliases"][..],
            ] {
                if fields
                    .0
                    .iter()
                    .filter(|(key, _)| alternatives.contains(&key.as_str()))
                    .count()
                    > 1
                {
                    return Err(ConfigError::Invalid(format!(
                        "{context} has ambiguous alternative routing fields"
                    )));
                }
            }
            for (key, raw) in &fields.0 {
                if feature_like(key) && !feature_key(key) {
                    return Err(invalid(&name, key, "is not a recognized exact control"));
                }
                misplaced(raw, &format!("{context} field '{key}'"), 0)?;
                if key == "session_filter" && raw.get().starts_with('{') {
                    unique(&object(raw.get(), &context)?, &context, |_| true)?;
                }
                if key == "extra_headers" && raw.get().starts_with('{') {
                    let headers = object(raw.get(), &context)?;
                    let mut seen = HashSet::new();
                    for (header, _) in headers.0 {
                        if !seen.insert(header.to_ascii_lowercase()) {
                            return Err(invalid(
                                &name,
                                key,
                                "has duplicate or case-colliding headers",
                            ));
                        }
                    }
                }
            }
            // Validate every preset, not just selected/default; no secrets, paths or state.
            let value = known_value(&fields, &context)?;
            let obj = value.as_object().expect("known_value builds object");
            let codex = CodexConfig::parse(&name, obj)?;
            let classic = crate::session_filter::SessionFilterConfig::parse(
                &name,
                obj.get("session_filter"),
            )?;
            let api = crate::responses::ApiMode::parse(obj.get("api_mode"))
                .map_err(|message| ConfigError::Invalid(format!("{context} {message}")))?;
            crate::session_isolation::parse_config(&name, obj, api)?;
            codex.validate(
                &name,
                api == crate::responses::ApiMode::Responses,
                classic.enabled(),
            )?;
        }
        Ok(Self { text })
    }
    pub(crate) fn default_name(&self) -> Option<String> {
        let root = object(&self.text, "config.json").ok()?;
        member(&root, "default").and_then(|v| serde_json::from_str(v.get()).ok())
    }
    pub(crate) fn presets(&self) -> Result<Vec<(String, Value)>, ConfigError> {
        let root = object(&self.text, "config.json")?;
        let presets = object(
            member(&root, "presets").expect("validated").get(),
            "presets",
        )?;
        presets
            .0
            .into_iter()
            .map(|(name, raw)| {
                let value = known_value(&object(raw.get(), &name)?, &name)?;
                Ok((name, value))
            })
            .collect()
    }
    /// Caller validates all old and resulting Presets before publishing these bytes.
    /// Entries not explicitly edited (including options unknown to this build) survive.
    pub(crate) fn update_preset(
        &self,
        name: &str,
        updates: &BTreeMap<String, String>,
    ) -> Result<String, ConfigError> {
        let root = object(&self.text, "config.json")?;
        let presets_raw = member(&root, "presets").expect("validated");
        let presets = object(presets_raw.get(), "presets")?;
        let old = member(&presets, name).map(RawValue::get).unwrap_or("{}");
        let changed = edit_object(old, updates)?;
        let changed_presets =
            edit_object(presets_raw.get(), &BTreeMap::from([(name.into(), changed)]))?;
        edit_object(
            &self.text,
            &BTreeMap::from([
                (
                    "default".into(),
                    serde_json::to_string(name).expect("string"),
                ),
                ("presets".into(), changed_presets),
            ]),
        )
    }
}
fn known_value(fields: &Object<'_>, context: &str) -> Result<Value, ConfigError> {
    let mut value = Map::new();
    for (key, raw) in &fields.0 {
        if PRESET_KEYS.contains(&key.as_str()) {
            let parsed = serde_json::from_str(raw.get()).map_err(|_| {
                ConfigError::Invalid(format!("{context} field '{key}' is not supported JSON"))
            })?;
            value.insert(key.clone(), parsed);
        }
    }
    Ok(Value::Object(value))
}
// Native recovery discovery follows fixed platform/user-relative rules. It only
// inspects metadata and executable headers: no --version/app-server launch, registry
// reads/writes, shell helpers, directory creation, config writeback or Codex contents.
#[derive(Debug, Clone, Default)]
pub(crate) struct Environment {
    values: BTreeMap<String, std::ffi::OsString>,
}
impl Environment {
    pub(crate) fn capture() -> Self {
        let mut env = Self::default();
        for name in [
            "SOUFFLE_CODEX_HOME",
            "CODEX_HOME",
            "SOUFFLE_CODEX_EXECUTABLE",
            "SOUFFLE_CODEX_STORE",
            "APPDATA",
            "LOCALAPPDATA",
            "ProgramFiles",
            "ProgramW6432",
            "PATH",
            "XDG_STATE_HOME",
        ] {
            if let Some(value) = std::env::var_os(name) {
                env.values.insert(name.into(), value);
            }
        }
        env
    }
    #[cfg(test)]
    pub(super) fn set(&mut self, key: &str, value: impl Into<std::ffi::OsString>) {
        self.values.insert(key.into(), value.into());
    }
    fn path(&self, name: &str) -> Result<Option<std::path::PathBuf>, String> {
        let Some(raw) = self.values.get(name) else {
            return Ok(None);
        };
        let text = raw
            .to_str()
            .ok_or_else(|| format!("{name} must be a Unicode absolute native path"))?;
        if text.is_empty()
            || text.trim() != text
            || text.contains(['\0', '\r', '\n', '"'])
            || text.contains('%')
            || text.contains('$')
            || text.starts_with('~')
        {
            return Err(format!(
                "{name} must be a non-empty literal absolute native path"
            ));
        }
        let path = std::path::PathBuf::from(raw);
        if !path.is_absolute()
            || path.components().any(|p| {
                matches!(
                    p,
                    std::path::Component::CurDir | std::path::Component::ParentDir
                )
            })
        {
            return Err(format!(
                "{name} must be an absolute native path without dot components"
            ));
        }
        #[cfg(windows)]
        {
            use std::path::{Component, Prefix};
            if !matches!(path.components().next(), Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_)))
                || text.get(2..).is_some_and(|tail| tail.contains(':'))
            {
                return Err(format!(
                    "{name} must be a local drive-absolute path (no UNC/device/stream path)"
                ));
            }
        }
        Ok(Some(path))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RecoveryPaths {
    /// Original selection, deliberately not a pre-canonicalized target. Service
    /// and each native launch must revalidate this spelling before sensitive work.
    pub(crate) home: std::path::PathBuf,
    /// Test-only legacy metadata assertion; never recovery authority.
    #[cfg(test)]
    pub(crate) home_identity: String,
    pub(crate) executable: std::path::PathBuf,
    /// Original store-root spelling; CapsuleStore owns its handle-bound identity.
    pub(crate) store_root: std::path::PathBuf,
    /// Test-only legacy metadata assertion; actual storage uses file identity.
    #[cfg(test)]
    pub(crate) store: std::path::PathBuf,
}
impl RecoveryPaths {
    /// Observe only once an enabled active preset needs recovery; errors disable
    /// recovery rather than ordinary valid HTTP traffic. The caller owns that policy.
    pub(crate) fn discover() -> Result<Self, String> {
        Self::resolve(&Environment::capture(), &os_user_home()?)
    }
    /// Deterministic process-environment seam; user_home must come from the OS,
    /// never caller CWD or a config-file absolute path. Does not create the store.
    pub(crate) fn resolve(env: &Environment, user_home: &std::path::Path) -> Result<Self, String> {
        Self::resolve_using(env, user_home, native_executable)
    }
    // Validator seam keeps environment/candidate tests on authored paths without
    // running any installed client or consulting its history/configuration.
    fn resolve_using(
        env: &Environment,
        user_home: &std::path::Path,
        validate: impl Fn(&std::path::Path) -> Result<std::path::PathBuf, String>,
    ) -> Result<Self, String> {
        let home = match env.path("SOUFFLE_CODEX_HOME")? {
            Some(path) => path,
            None => env
                .path("CODEX_HOME")?
                .unwrap_or_else(|| user_home.join(".codex")),
        };
        let (home, canonical_home) = secure_directory(&home, true)?;
        #[cfg(test)]
        let home_identity = canonical_home_identity(&canonical_home);
        let store = match env.path("SOUFFLE_CODEX_STORE")? {
            Some(path) => path,
            None => default_store(env, user_home)?,
        };
        let (store_root, canonical_store) = secure_directory(&store, false)?;
        if within(&canonical_store, &canonical_home) || within(&canonical_home, &canonical_store) {
            return Err("Codex recovery store must be separate from Codex home".into());
        }
        #[cfg(test)]
        let store = store_root.join(&home_identity);
        let executable = if let Some(explicit) = env.path("SOUFFLE_CODEX_EXECUTABLE")? {
            validate(&explicit).map_err(|error| {
                format!("SOUFFLE_CODEX_EXECUTABLE invalid; no fallback: {error}")
            })?
        } else {
            installation_candidates(env, user_home)?
                .into_iter()
                .take(128)
                .find_map(|candidate| validate(&candidate).ok())
                .ok_or_else(|| {
                    "no verified installed native Codex CLI; set SOUFFLE_CODEX_EXECUTABLE"
                        .to_string()
                })?
        };
        if within(&executable, &canonical_store) {
            return Err("Codex executable must not be inside the recovery store".into());
        }
        Ok(Self {
            home,
            #[cfg(test)]
            home_identity,
            executable,
            store_root,
            #[cfg(test)]
            store,
        })
    }
}
fn within(child: &std::path::Path, parent: &std::path::Path) -> bool {
    #[cfg(windows)]
    {
        std::path::Path::new(&child.to_string_lossy().to_lowercase())
            .starts_with(parent.to_string_lossy().to_lowercase())
    }
    #[cfg(not(windows))]
    {
        child.starts_with(parent)
    }
}
#[cfg(test)]
fn canonical_home_identity(home: &std::path::Path) -> String {
    #[cfg(windows)]
    {
        let units: Vec<u8> = home
            .to_string_lossy()
            .to_lowercase()
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        super::digest(&units)
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        super::digest(home.as_os_str().as_bytes())
    }
    #[cfg(not(any(windows, unix)))]
    {
        super::digest(home.to_string_lossy().as_bytes())
    }
}
fn default_store(env: &Environment, home: &std::path::Path) -> Result<std::path::PathBuf, String> {
    #[cfg(windows)]
    {
        Ok(env
            .path("LOCALAPPDATA")?
            .unwrap_or_else(|| home.join("AppData/Local"))
            .join("souffle-proxy/codex-recovery"))
    }
    #[cfg(target_os = "macos")]
    {
        let _ = env;
        Ok(home.join("Library/Application Support/souffle-proxy/codex-recovery"))
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        Ok(env
            .path("XDG_STATE_HOME")?
            .unwrap_or_else(|| home.join(".local/state"))
            .join("souffle-proxy/codex-recovery"))
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (env, home);
        Err("native recovery discovery unsupported on this platform".into())
    }
}
fn installation_candidates(
    env: &Environment,
    home: &std::path::Path,
) -> Result<Vec<std::path::PathBuf>, String> {
    let mut candidates = Vec::new();
    #[cfg(all(windows, target_arch = "x86_64"))]
    {
        let roaming = env
            .path("APPDATA")?
            .unwrap_or_else(|| home.join("AppData/Roaming"));
        // This exact 1.2.1-reviewed npm layout is verified, not a guessed codex/codex.exe tail.
        candidates.push(roaming.join("npm/node_modules/@openai/codex/node_modules/@openai/codex-win32-x64/vendor/x86_64-pc-windows-msvc/bin/codex.exe"));
    }
    #[cfg(windows)]
    {
        let local = env
            .path("LOCALAPPDATA")?
            .unwrap_or_else(|| home.join("AppData/Local"));
        let mut roots = vec![local.join("Programs/OpenAI/Codex")];
        for key in ["ProgramFiles", "ProgramW6432"] {
            if let Some(root) = env.path(key)? {
                roots.push(root.join("OpenAI/Codex"));
            }
        }
        for root in roots {
            for tail in ["bin/codex.exe", "resources/codex.exe"] {
                candidates.push(root.join(tail));
            }
        }
    }
    if let Some(path) = env.values.get("PATH") {
        // Absolute entries only. Never search CWD, expand shell syntax or run a wrapper.
        let text = path.to_str().ok_or("PATH is not Unicode")?;
        if text.len() > 32768 {
            return Err("native Codex PATH exceeds discovery bound".into());
        }
        for directory in std::env::split_paths(path).take(64) {
            if !directory.is_absolute() {
                continue;
            }
            candidates.push(directory.join(if cfg!(windows) { "codex.exe" } else { "codex" }));
        }
    }
    #[cfg(unix)]
    {
        candidates.extend([
            home.join(".local/bin/codex"),
            std::path::PathBuf::from("/usr/local/bin/codex"),
            std::path::PathBuf::from("/usr/bin/codex"),
        ]);
        #[cfg(target_os = "macos")]
        {
            candidates.extend([
                std::path::PathBuf::from("/opt/homebrew/bin/codex"),
                std::path::PathBuf::from("/Applications/Codex.app/Contents/Resources/codex"),
                home.join("Applications/Codex.app/Contents/Resources/codex"),
            ]);
        }
    }
    let mut seen = HashSet::new();
    candidates.retain(|p| {
        seen.insert(if cfg!(windows) {
            p.to_string_lossy().to_lowercase()
        } else {
            p.to_string_lossy().into_owned()
        })
    });
    Ok(candidates)
}
fn no_links(path: &std::path::Path) -> Result<(), String> {
    for parent in path.ancestors() {
        match std::fs::symlink_metadata(parent) {
            Ok(metadata) => {
                #[cfg(windows)]
                {
                    use std::os::windows::fs::MetadataExt;
                    if metadata.file_attributes() & 0x400 != 0 {
                        return Err("recovery path has a reparse point".into());
                    }
                }
                if metadata.file_type().is_symlink() {
                    return Err("recovery path has a link".into());
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err("cannot inspect recovery path ancestry".into()),
        }
    }
    Ok(())
}
/// Keep the original spelling for practical service/launch revalidation. Home
/// checks are non-locking identity snapshots; private-store checks retain pins.
/// The canonical view is used for separation and the legacy identity hint.
fn secure_directory(
    path: &std::path::Path,
    required: bool,
) -> Result<(std::path::PathBuf, std::path::PathBuf), String> {
    // Native home consumers use pathnames under local-account trust. Even a
    // short deny-write home pin can collide with a concurrent native rename.
    // The separate private store retains its stronger publication/ACL guards.
    let (canonical, _pins) = if required {
        (super::coordination::HomeIdentity::open(path)?.canonical, Vec::new())
    } else {
        super::coordination::resolve_pinned(path)?
    };
    let mut ancestor = canonical.as_path();
    while !ancestor
        .try_exists()
        .map_err(|_| "cannot inspect recovery directory")?
    {
        if required {
            return Err("selected Codex home does not exist".into());
        }
        ancestor = ancestor
            .parent()
            .ok_or("invalid recovery directory ancestor")?;
    }
    verify_owner(ancestor, false)?;
    Ok((path.to_owned(), canonical))
}
fn native_executable(path: &std::path::Path) -> Result<std::path::PathBuf, String> {
    Ok(pin_native_executable(path)?.path().to_owned())
}

/// Launch-time native-file validation, not a cached discovery result. On Windows
/// the executable leaf is held read-only through owned process creation and its
/// owner/DACL/header are checked. Path ancestry is checked for current reparse
/// points, NOT pinned or certified through the volume root. The local OS account
/// and selected installation are trusted: a writable ancestor can still replace
/// a pathname between checks and use. This is not continuous image/home binding.
#[derive(Debug)]
pub(crate) struct NativeExecutablePin {
    path: std::path::PathBuf,
    _guards: Vec<std::fs::File>,
}
impl NativeExecutablePin {
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }
}
pub(crate) fn pin_native_executable(path: &std::path::Path) -> Result<NativeExecutablePin, String> {
    if !path.is_absolute() {
        return Err("CLI path is not absolute".into());
    }
    no_links(path)?;
    #[cfg(windows)]
    let guards = windows_security::pin_leaf(path)?;
    #[cfg(not(windows))]
    let guards = {
        verify_owner(path, true)?;
        vec![std::fs::File::open(path).map_err(|_| "cannot inspect native CLI")?]
    };
    validate_pinned_executable(path, guards)
}
fn validate_pinned_executable(
    path: &std::path::Path,
    mut guards: Vec<std::fs::File>,
) -> Result<NativeExecutablePin, String> {
    let file = guards.last_mut().ok_or("native CLI handle missing")?;
    let metadata = file
        .metadata()
        .map_err(|_| "native CLI is missing or unreadable")?;
    if !metadata.is_file() {
        return Err("native CLI is not a regular file".into());
    }
    use std::io::{Read, Seek, SeekFrom};
    let mut header = [0u8; 64];
    file.read_exact(&mut header)
        .map_err(|_| "short native CLI header")?;
    #[cfg(windows)]
    {
        if path
            .extension()
            .and_then(|v| v.to_str())
            .is_none_or(|v| !v.eq_ignore_ascii_case("exe"))
            || &header[..2] != b"MZ"
        {
            return Err("CLI must be a native PE executable, not a shell wrapper".into());
        }
        let offset = u32::from_le_bytes(header[60..64].try_into().unwrap()) as u64;
        if !(64..=1024 * 1024).contains(&offset) {
            return Err("invalid PE header bound".into());
        }
        file.seek(SeekFrom::Start(offset))
            .map_err(|_| "cannot seek PE header")?;
        let mut pe = [0u8; 94];
        file.read_exact(&mut pe).map_err(|_| "short PE header")?;
        let machine = u16::from_le_bytes([pe[4], pe[5]]);
        let native = if cfg!(target_arch = "x86_64") {
            machine == 0x8664
        } else if cfg!(target_arch = "aarch64") {
            machine == 0xaa64
        } else {
            false
        };
        let magic = u16::from_le_bytes([pe[24], pe[25]]);
        let flags = u16::from_le_bytes([pe[22], pe[23]]);
        if &pe[..4] != b"PE\0\0"
            || !native
            || magic != 0x20b
            || flags & 0x2002 != 2
            || u16::from_le_bytes([pe[92], pe[93]]) != 3
        {
            return Err("CLI must be a native architecture console PE (not GUI/DLL)".into());
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = SeekFrom::Start(0);
        if metadata.permissions().mode() & 0o111 == 0 {
            return Err("CLI is not executable".into());
        }
        let elf = &header[..4] == b"\x7fELF";
        let macho = matches!(
            &header[..4],
            b"\xcf\xfa\xed\xfe" | b"\xfe\xed\xfa\xcf" | b"\xca\xfe\xba\xbe"
        );
        if !elf && !macho {
            return Err("CLI must be native binary, not script/wrapper".into());
        }
    }
    let path = std::fs::canonicalize(path).map_err(|_| "cannot canonicalize native CLI")?;
    Ok(NativeExecutablePin {
        path,
        _guards: guards,
    })
}

#[cfg(windows)]
mod windows_security {
    use std::ffi::c_void;
    type Handle = *mut c_void;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> Handle;
        fn CloseHandle(handle: Handle) -> i32;
        fn LocalFree(memory: Handle) -> Handle;
    }
    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn OpenProcessToken(process: Handle, access: u32, token: *mut Handle) -> i32;
        fn GetTokenInformation(
            token: Handle,
            class: u32,
            data: Handle,
            size: u32,
            required: *mut u32,
        ) -> i32;
        fn GetNamedSecurityInfoW(
            name: *const u16,
            kind: u32,
            info: u32,
            owner: *mut Handle,
            group: *mut Handle,
            dacl: *mut Handle,
            sacl: *mut Handle,
            descriptor: *mut Handle,
        ) -> u32;
        fn GetSecurityInfo(
            handle: Handle,
            kind: u32,
            info: u32,
            owner: *mut Handle,
            group: *mut Handle,
            dacl: *mut Handle,
            sacl: *mut Handle,
            descriptor: *mut Handle,
        ) -> u32;
        fn IsValidAcl(acl: Handle) -> i32;
        fn IsValidSid(sid: Handle) -> i32;
        fn GetLengthSid(sid: Handle) -> u32;
        fn GetAclInformation(acl: Handle, info: Handle, size: u32, class: u32) -> i32;
        fn GetAce(acl: Handle, index: u32, ace: *mut Handle) -> i32;
        fn EqualSid(a: Handle, b: Handle) -> i32;
        fn ConvertStringSidToSidW(text: *const u16, sid: *mut Handle) -> i32;
    }
    #[link(name = "userenv")]
    unsafe extern "system" {
        fn GetUserProfileDirectoryW(token: Handle, text: *mut u16, size: *mut u32) -> i32;
    }
    struct Token(Handle);
    impl Drop for Token {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
    struct Local(Handle);
    impl Drop for Local {
        fn drop(&mut self) {
            unsafe {
                LocalFree(self.0);
            }
        }
    }
    fn token() -> Result<Token, String> {
        let mut token = std::ptr::null_mut();
        if unsafe { OpenProcessToken(GetCurrentProcess(), 8, &mut token) } == 0 {
            return Err("cannot inspect process user token".into());
        }
        Ok(Token(token))
    }
    fn validate_local_path(path: &std::path::Path) -> Result<(), String> {
        use std::path::{Component, Prefix};
        let text = path.to_str().ok_or("CLI path must be Unicode")?;
        if !matches!(path.components().next(), Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)))
            || path
                .components()
                .any(|c| matches!(c, Component::CurDir | Component::ParentDir))
            || text.contains(['\0', '\r', '\n'])
            || text.trim() != text
            || text
                .rsplit_once(':')
                .is_some_and(|(prefix, _)| prefix.contains(':'))
        {
            return Err(
                "CLI pin requires a literal local drive path without streams/dot components".into(),
            );
        }
        Ok(())
    }
    pub(super) fn pin_leaf(path: &std::path::Path) -> Result<Vec<std::fs::File>, String> {
        validate_local_path(path)?;
        pin_from(path, path)
    }
    /// Retained authored evidence for the former stricter contract; not a launch gate.
    #[cfg(test)]
    pub(super) fn pin_chain(path: &std::path::Path) -> Result<Vec<std::fs::File>, String> {
        validate_local_path(path)?;
        pin_from(path, path.ancestors().last().ok_or("CLI root missing")?)
    }
    fn pin_from(
        path: &std::path::Path,
        anchor: &std::path::Path,
    ) -> Result<Vec<std::fs::File>, String> {
        use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
        let mut guards = Vec::new();
        let ancestors: Vec<_> = path
            .ancestors()
            .take_while(|p| p.starts_with(anchor))
            .collect();
        for entry in ancestors.iter().rev() {
            let executable = *entry == path;
            let file = std::fs::OpenOptions::new()
                .access_mode(if executable { 0x20081 } else { 0x20080 }) // READ_CONTROL, READ_ATTRIBUTES (+ READ_DATA)
                .share_mode(1) // FILE_SHARE_READ only: retain deny-write/delete guards through spawn.
                .custom_flags(0x02200000) // BACKUP_SEMANTICS | OPEN_REPARSE_POINT
                .open(entry)
                .map_err(|error| format!("cannot pin native CLI ancestry: {error}"))?;
            let metadata = file
                .metadata()
                .map_err(|_| "cannot inspect pinned CLI ancestry")?;
            if metadata.file_attributes() & 0x400 != 0 {
                return Err("native CLI ancestry has a reparse point".into());
            }
            if executable && !metadata.is_file() || !executable && !metadata.is_dir() {
                return Err("invalid native CLI ancestry object type".into());
            }
            validate_handle(&file, !executable)?;
            guards.push(file);
        }
        Ok(guards)
    }

    /// Authored historical full-chain mechanism seam; production validates the leaf.
    #[cfg(test)]
    pub(super) fn pin_authored_chain(
        path: &std::path::Path,
        anchor: &std::path::Path,
    ) -> Result<Vec<std::fs::File>, String> {
        let scratch = std::env::var_os("TMPDIR").ok_or("test scratch directory missing")?;
        if !anchor.starts_with(scratch) || !path.starts_with(anchor) || path == anchor {
            return Err("authored pin outside private fixture".into());
        }
        pin_from(path, anchor)
    }
    fn trusted_sid(sid: Handle, user: Handle, owner_rights: bool) -> Result<bool, String> {
        if sid.is_null() || unsafe { IsValidSid(sid) } == 0 {
            return Err("invalid CLI security SID".into());
        }
        if unsafe { EqualSid(user, sid) } != 0 {
            return Ok(true);
        }
        for text in [
            "S-1-5-18",
            "S-1-5-32-544",
            "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464",
            "S-1-3-4",
        ] {
            if text == "S-1-3-4" && !owner_rights {
                continue;
            }
            let text: Vec<u16> = text.encode_utf16().chain(Some(0)).collect();
            let mut known = std::ptr::null_mut();
            if unsafe { ConvertStringSidToSidW(text.as_ptr(), &mut known) } == 0 {
                return Err("cannot validate CLI security SID".into());
            }
            let known = Local(known);
            if unsafe { EqualSid(known.0, sid) } != 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn validate_handle(file: &std::fs::File, directory: bool) -> Result<(), String> {
        use std::os::windows::io::AsRawHandle;
        let token = token()?;
        let mut size = 0;
        unsafe {
            GetTokenInformation(token.0, 1, std::ptr::null_mut(), 0, &mut size);
        }
        if !(std::mem::size_of::<Handle>() as u32..=65536).contains(&size) {
            return Err("invalid CLI user identity".into());
        }
        let mut user = vec![0usize; (size as usize).div_ceil(std::mem::size_of::<usize>())];
        if unsafe { GetTokenInformation(token.0, 1, user.as_mut_ptr().cast(), size, &mut size) }
            == 0
        {
            return Err("cannot inspect CLI user identity".into());
        }
        let sid = unsafe { *user.as_ptr().cast::<Handle>() };
        let mut owner = std::ptr::null_mut();
        let mut dacl = std::ptr::null_mut();
        let mut descriptor = std::ptr::null_mut();
        if unsafe {
            GetSecurityInfo(
                file.as_raw_handle(),
                1,
                5,
                &mut owner,
                std::ptr::null_mut(),
                &mut dacl,
                std::ptr::null_mut(),
                &mut descriptor,
            )
        } != 0
        {
            return Err("cannot inspect pinned CLI owner/DACL".into());
        }
        let _descriptor = Local(descriptor);
        if !trusted_sid(owner, sid, false)? {
            return Err("untrusted native CLI ancestry owner".into());
        }
        if dacl.is_null() || unsafe { IsValidAcl(dacl) } == 0 {
            return Err("native CLI ancestry has absent/invalid DACL".into());
        }
        let mut acl_info = [0u32; 3]; // ACL_SIZE_INFORMATION: count, bytes-in-use, bytes-free
        if unsafe { GetAclInformation(dacl, acl_info.as_mut_ptr().cast(), 12, 2) } == 0
            || acl_info[0] > 65535
        {
            return Err("cannot inspect native CLI DACL".into());
        }
        // Existing directories may permit creation of siblings (FILE_ADD_FILE=2,
        // ADD_SUBDIRECTORY=4), including standard drive roots. Those grants alone
        // cannot replace an existing pinned component. DELETE/DELETE_CHILD, ACL/
        // owner changes and metadata writes can; for files also data/append writes.
        let dangerous = 0x000d0110 | if directory { 0x40 } else { 0x6 };
        for index in 0..acl_info[0] {
            let mut ace = std::ptr::null_mut();
            if unsafe { GetAce(dacl, index, &mut ace) } == 0 || ace.is_null() {
                return Err("cannot inspect native CLI ACE".into());
            }
            let header = unsafe { std::slice::from_raw_parts(ace.cast::<u8>(), 4) };
            if header[1] & 0x08 != 0 {
                continue;
            } // INHERIT_ONLY is not authority on this object.
            match header[0] {
                1 => continue, // Deny cannot add authority; intentionally don't use it to cancel an allow.
                0 => {}
                _ => {
                    return Err(
                        "unsupported native CLI DACL ACE; refusing automatic recovery".into(),
                    )
                }
            }
            let length = u16::from_le_bytes([header[2], header[3]]) as usize;
            if length < 16 {
                return Err("invalid native CLI allow ACE".into());
            }
            let bytes = unsafe { std::slice::from_raw_parts(ace.cast::<u8>(), length) };
            let rights = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
            let trustee = unsafe { ace.cast::<u8>().add(8).cast::<c_void>() };
            if unsafe { IsValidSid(trustee) } == 0
                || unsafe { GetLengthSid(trustee) } as usize > length - 8
            {
                return Err("invalid native CLI allow SID".into());
            }
            // Generic write/all and MAXIMUM_ALLOWED are unsafe without trusting the SID.
            if rights & (dangerous | 0x52000000) != 0 && !trusted_sid(trustee, sid, true)? {
                return Err("native CLI executable/ancestor grants write or replace authority to another principal".into());
            }
        }
        Ok(())
    }

    pub(super) fn home() -> Result<std::path::PathBuf, String> {
        let token = token()?;
        let mut size = 0;
        unsafe {
            GetUserProfileDirectoryW(token.0, std::ptr::null_mut(), &mut size);
        }
        if size == 0 || size > 32768 {
            return Err("invalid OS user-home length".into());
        }
        let mut text = vec![0u16; size as usize];
        if unsafe { GetUserProfileDirectoryW(token.0, text.as_mut_ptr(), &mut size) } == 0 {
            return Err("cannot resolve OS user home".into());
        }
        use std::os::windows::ffi::OsStringExt;
        let end = text
            .iter()
            .position(|unit| *unit == 0)
            .ok_or("invalid OS user home")?;
        Ok(std::ffi::OsString::from_wide(&text[..end]).into())
    }
    pub(super) fn owner(path: &std::path::Path, installed: bool) -> Result<(), String> {
        use std::os::windows::ffi::OsStrExt;
        let token = token()?;
        let mut size = 0;
        unsafe {
            GetTokenInformation(token.0, 1, std::ptr::null_mut(), 0, &mut size);
        }
        if size < std::mem::size_of::<Handle>() as u32 || size > 65536 {
            return Err("invalid process user identity".into());
        }
        let mut info = vec![0u8; size as usize];
        if unsafe { GetTokenInformation(token.0, 1, info.as_mut_ptr().cast(), size, &mut size) }
            == 0
        {
            return Err("cannot read process user identity".into());
        }
        let user_sid = unsafe { std::ptr::read_unaligned(info.as_ptr().cast::<Handle>()) };
        let name: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        let mut owner = std::ptr::null_mut();
        let mut descriptor = std::ptr::null_mut();
        if unsafe {
            GetNamedSecurityInfoW(
                name.as_ptr(),
                1,
                1,
                &mut owner,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut descriptor,
            )
        } != 0
        {
            return Err("cannot read recovery path owner".into());
        }
        let _descriptor = Local(descriptor);
        if owner.is_null() {
            return Err("recovery path has no owner".into());
        }
        if unsafe { EqualSid(user_sid, owner) } != 0 {
            return Ok(());
        }
        if installed {
            // Native machine installs may be owned by built-in administrators,
            // SYSTEM or TrustedInstaller; arbitrary other users are never accepted.
            for sid in [
                "S-1-5-18",
                "S-1-5-32-544",
                "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464",
            ] {
                let text: Vec<u16> = sid.encode_utf16().chain(Some(0)).collect();
                let mut known = std::ptr::null_mut();
                if unsafe { ConvertStringSidToSidW(text.as_ptr(), &mut known) } == 0 {
                    return Err("cannot validate native CLI owner".into());
                }
                let _known = Local(known);
                if unsafe { EqualSid(known, owner) } != 0 {
                    return Ok(());
                }
            }
        }
        Err(
            "recovery path is not owned by the current OS user (or trusted native-install owner)"
                .into(),
        )
    }
}
fn os_user_home() -> Result<std::path::PathBuf, String> {
    #[cfg(windows)]
    {
        windows_security::home()
    }
    #[cfg(unix)]
    {
        // Non-Windows defaults are rules only; no native platform parity claim.
        let home = std::env::var_os("HOME").ok_or("OS user HOME unavailable")?;
        let path = std::path::PathBuf::from(home);
        if !path.is_absolute() {
            return Err("OS user HOME is not absolute".into());
        }
        Ok(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        Err("OS user-home discovery unsupported".into())
    }
}
fn verify_owner(path: &std::path::Path, installed: bool) -> Result<(), String> {
    #[cfg(windows)]
    {
        windows_security::owner(path, installed)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        unsafe extern "C" {
            fn geteuid() -> u32;
        }
        let metadata = std::fs::metadata(path).map_err(|_| "cannot inspect recovery owner")?;
        let uid = unsafe { geteuid() };
        if metadata.uid() != uid && !(installed && metadata.uid() == 0) {
            return Err("recovery path owner does not match process user".into());
        }
        if metadata.mode() & 0o022 != 0 {
            return Err("recovery path is writable by another principal".into());
        }
        Ok(())
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (path, installed);
        Err("owner validation unsupported".into())
    }
}

fn edit_object(text: &str, updates: &BTreeMap<String, String>) -> Result<String, ConfigError> {
    let fields = object(text, "config edit")?;
    let mut ranges = Vec::new();
    let mut additions = Vec::new();
    for (key, replacement) in updates {
        serde_json::from_str::<&RawValue>(replacement)
            .map_err(|_| ConfigError::Invalid("invalid internal config edit".into()))?;
        if let Some(value) = member(&fields, key) {
            // Keep operator spelling/duplicates/whitespace inside semantically untouched
            // edited fields too. Unknown options never pass through a Value DOM.
            if serde_json::from_str::<Value>(value.get())
                .ok()
                .zip(serde_json::from_str::<Value>(replacement).ok())
                .is_some_and(|(old, new)| old == new)
            {
                continue;
            }
            let start = value.get().as_ptr() as usize - text.as_ptr() as usize;
            ranges.push((start, start + value.get().len(), replacement.clone()));
        } else {
            additions.push(format!(
                "{}:{replacement}",
                serde_json::to_string(key).expect("key")
            ));
        }
    }
    let mut result = text.to_string();
    if !additions.is_empty() {
        let at = text.rfind('}').expect("object");
        ranges.push((
            at,
            at,
            format!(
                "{}{}",
                if fields.0.is_empty() { "" } else { "," },
                additions.join(",")
            ),
        ));
    }
    ranges.sort_by_key(|range| std::cmp::Reverse(range.0));
    for (start, end, replacement) in ranges {
        result.replace_range(start..end, &replacement);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn base() -> Value {
        serde_json::json!({"api_mode":"responses","model":"authored-model","upstream_bases":["https://authored.invalid/v1"]})
    }
    #[cfg(windows)]
    struct Fixture {
        base: std::path::PathBuf,
        root: std::path::PathBuf,
        env: Environment,
        home: std::path::PathBuf,
        exe: std::path::PathBuf,
    }
    #[cfg(windows)]
    impl Fixture {
        fn new() -> Self {
            let base = std::path::PathBuf::from(
                std::env::var_os("TMPDIR")
                    .expect("authored fixtures require the task scratch directory"),
            )
            .join(format!(
                "codex-discovery-authored-{}",
                super::super::random_id().unwrap()
            ));
            // Per-fixture unselected parent: parallel selected pins on the shared
            // scratch directory must not mask post-drop root-rename assertions.
            let root = base.join("fixture");
            let home = root.join("home");
            std::fs::create_dir_all(&home).unwrap();
            let exe = root.join("codex.exe");
            Self::pe(&exe, 3, 0x8664);
            let mut env = Environment::default();
            env.set("SOUFFLE_CODEX_HOME", &home);
            env.set("SOUFFLE_CODEX_EXECUTABLE", &exe);
            env.set("SOUFFLE_CODEX_STORE", root.join("store"));
            Self {
                base,
                root,
                env,
                home,
                exe,
            }
        }
        fn dacl(path: &std::path::Path, extra: &str) {
            Self::security_descriptor(
                path,
                &format!("D:P(A;;FA;;;{{user}})(A;;FA;;;SY)(A;;FA;;;BA){extra}"),
            );
        }
        fn security_descriptor(path: &std::path::Path, template: &str) {
            // Only isolated authored fixture paths; never alter a real user's ACL.
            assert!(path.starts_with(std::env::var_os("TMPDIR").expect("private task scratch")));
            use std::ffi::c_void;
            use std::os::windows::ffi::OsStrExt;
            type Handle = *mut c_void;
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn GetCurrentProcess() -> Handle;
                fn CloseHandle(handle: Handle) -> i32;
                fn LocalFree(memory: Handle) -> Handle;
            }
            #[link(name = "advapi32")]
            unsafe extern "system" {
                fn OpenProcessToken(process: Handle, access: u32, token: *mut Handle) -> i32;
                fn GetTokenInformation(
                    token: Handle,
                    class: u32,
                    data: Handle,
                    size: u32,
                    required: *mut u32,
                ) -> i32;
                fn ConvertSidToStringSidW(sid: Handle, text: *mut *mut u16) -> i32;
                fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    text: *const u16,
                    revision: u32,
                    descriptor: *mut Handle,
                    size: *mut u32,
                ) -> i32;
                fn SetFileSecurityW(name: *const u16, info: u32, descriptor: Handle) -> i32;
            }
            unsafe {
                let mut token = std::ptr::null_mut();
                assert_ne!(OpenProcessToken(GetCurrentProcess(), 8, &mut token), 0);
                let mut len = 0;
                GetTokenInformation(token, 1, std::ptr::null_mut(), 0, &mut len);
                let mut data = vec![0usize; (len as usize).div_ceil(std::mem::size_of::<usize>())];
                assert_ne!(
                    GetTokenInformation(token, 1, data.as_mut_ptr().cast(), len, &mut len),
                    0
                );
                CloseHandle(token);
                let sid = *(data.as_ptr().cast::<Handle>());
                let mut sid_text = std::ptr::null_mut();
                assert_ne!(ConvertSidToStringSidW(sid, &mut sid_text), 0);
                let mut n = 0;
                while *sid_text.add(n) != 0 {
                    n += 1;
                }
                let user = String::from_utf16(std::slice::from_raw_parts(sid_text, n)).unwrap();
                LocalFree(sid_text.cast());
                let sddl: Vec<u16> = template
                    .replace("{user}", &user)
                    .encode_utf16()
                    .chain(Some(0))
                    .collect();
                let mut descriptor = std::ptr::null_mut();
                assert_ne!(
                    ConvertStringSecurityDescriptorToSecurityDescriptorW(
                        sddl.as_ptr(),
                        1,
                        &mut descriptor,
                        std::ptr::null_mut()
                    ),
                    0
                );
                let name: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
                let result = SetFileSecurityW(name.as_ptr(), 0x80000004, descriptor);
                let error = std::io::Error::last_os_error();
                LocalFree(descriptor);
                assert_ne!(result, 0, "fixture DACL: {error}");
            }
        }
        fn pe(path: &std::path::Path, subsystem: u16, machine: u16) {
            // Authored data, not runnable code. Discovery may inspect it but never execute it.
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut bytes = vec![0u8; 256];
            bytes[..2].copy_from_slice(b"MZ");
            bytes[60..64].copy_from_slice(&64u32.to_le_bytes());
            bytes[64..68].copy_from_slice(b"PE\0\0");
            bytes[68..70].copy_from_slice(&machine.to_le_bytes());
            bytes[86..88].copy_from_slice(&2u16.to_le_bytes());
            bytes[88..90].copy_from_slice(&0x20bu16.to_le_bytes());
            bytes[156..158].copy_from_slice(&subsystem.to_le_bytes());
            std::fs::write(path, bytes).unwrap();
        }
        fn junction(target: &std::path::Path, link: &std::path::Path) {
            use std::ffi::c_void;
            use std::os::windows::ffi::OsStrExt;
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn CreateFileW(
                    name: *const u16,
                    access: u32,
                    share: u32,
                    security: *const c_void,
                    disposition: u32,
                    flags: u32,
                    template: *mut c_void,
                ) -> *mut c_void;
                fn DeviceIoControl(
                    handle: *mut c_void,
                    code: u32,
                    input: *const u8,
                    input_len: u32,
                    output: *mut c_void,
                    output_len: u32,
                    bytes: *mut u32,
                    overlapped: *mut c_void,
                ) -> i32;
                fn CloseHandle(handle: *mut c_void) -> i32;
            }
            std::fs::create_dir(link).unwrap();
            let native = target.to_string_lossy().replace('/', "\\");
            let substitute: Vec<u16> = format!("\\??\\{native}").encode_utf16().collect();
            let print: Vec<u16> = native.encode_utf16().collect();
            let mut data = Vec::new();
            data.extend_from_slice(&0xa0000003u32.to_le_bytes());
            data.extend_from_slice(
                &((8 + (substitute.len() + print.len() + 2) * 2) as u16).to_le_bytes(),
            );
            data.extend_from_slice(&0u16.to_le_bytes());
            for value in [
                0u16,
                (substitute.len() * 2) as u16,
                ((substitute.len() + 1) * 2) as u16,
                (print.len() * 2) as u16,
            ] {
                data.extend_from_slice(&value.to_le_bytes());
            }
            for unit in substitute
                .iter()
                .chain([0u16].iter())
                .chain(print.iter())
                .chain([0u16].iter())
            {
                data.extend_from_slice(&unit.to_le_bytes());
            }
            let name: Vec<u16> = link.as_os_str().encode_wide().chain(Some(0)).collect();
            let handle = unsafe {
                CreateFileW(
                    name.as_ptr(),
                    0x40000000,
                    0,
                    std::ptr::null(),
                    3,
                    0x02200000,
                    std::ptr::null_mut(),
                )
            };
            assert_ne!(handle as isize, -1);
            let mut returned = 0;
            let result = unsafe {
                DeviceIoControl(
                    handle,
                    0x000900a4,
                    data.as_ptr(),
                    data.len() as u32,
                    std::ptr::null_mut(),
                    0,
                    &mut returned,
                    std::ptr::null_mut(),
                )
            };
            let error = std::io::Error::last_os_error();
            unsafe {
                CloseHandle(handle);
            }
            assert_ne!(result, 0, "authored directory junction: {error}");
        }
        fn pin(&self) -> Result<NativeExecutablePin, String> {
            validate_pinned_executable(
                &self.exe,
                windows_security::pin_authored_chain(&self.exe, &self.root)?,
            )
        }
        fn resolve(&self) -> Result<RecoveryPaths, String> {
            RecoveryPaths::resolve_using(&self.env, &self.root, |path| {
                no_links(path)?;
                let pin = validate_pinned_executable(
                    path,
                    windows_security::pin_authored_chain(path, &self.root)?,
                )?;
                Ok(pin.path().to_owned())
            })
        }
    }
    #[cfg(windows)]
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.base);
        }
    }
    #[cfg(windows)]
    #[test]
    fn windows_corrections_untrusted_executable_write_grants_are_rejected() {
        let fixture = Fixture::new();
        Fixture::dacl(&fixture.root, "");
        Fixture::dacl(&fixture.exe, "");
        fixture.pin().unwrap();
        for rights in ["0x2", "0x4", "0x10", "0x100", "SD", "WD", "WO", "GW", "GA"] {
            Fixture::dacl(&fixture.exe, &format!("(A;;{rights};;;WD)"));
            let result = fixture.pin();
            assert!(result.is_err(), "current-user ownership must not trust an executable writable by Everyone ({rights})");
        }
        Fixture::dacl(&fixture.exe, "(A;;GRGX;;;WD)");
        fixture.pin().unwrap();
    }
    #[cfg(windows)]
    #[test]
    fn windows_corrections_parent_replace_grants_are_rejected() {
        let fixture = Fixture::new();
        Fixture::dacl(&fixture.exe, "");
        for rights in ["0x40", "SD", "WD", "WO"] {
            Fixture::dacl(&fixture.root, &format!("(A;;{rights};;;WD)"));
            let result = fixture.pin();
            assert!(result.is_err(), "an otherwise safe executable must not trust replaceable parent ancestry ({rights})");
        }
        Fixture::dacl(&fixture.root, "(A;;0x6;;;WD)");
        fixture.pin().unwrap(); // Create siblings alone cannot replace existing path components.
        Fixture::dacl(&fixture.root, "");
    }
    #[cfg(windows)]
    #[test]
    fn windows_corrections_pin_guards_hold_bytes_and_namespace_until_drop() {
        let fixture = Fixture::new();
        Fixture::dacl(&fixture.root, "");
        Fixture::dacl(&fixture.exe, "");
        let pin = fixture.pin().unwrap();
        assert_eq!(pin.path(), std::fs::canonicalize(&fixture.exe).unwrap());
        let replacement = fixture.root.join("replacement.exe");
        Fixture::pe(&replacement, 3, 0x8664);
        assert!(
            std::fs::OpenOptions::new()
                .write(true)
                .open(&fixture.exe)
                .is_err(),
            "pin must block in-place writes"
        );
        assert!(
            std::fs::rename(&replacement, &fixture.exe).is_err(),
            "pin must block executable replacement"
        );
        assert!(
            std::fs::remove_file(&fixture.exe).is_err(),
            "pin must block deletion"
        );
        let renamed = fixture.root.with_extension("renamed");
        assert!(
            std::fs::rename(&fixture.root, &renamed).is_err(),
            "pin must block ancestor rename"
        );
        drop(pin);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&fixture.exe)
            .unwrap();
        std::fs::rename(&replacement, &fixture.exe).unwrap();
        std::fs::rename(&fixture.root, &renamed).unwrap();
        std::fs::rename(&renamed, &fixture.root).unwrap();
    }
    #[cfg(windows)]
    #[test]
    fn windows_corrections_preexisting_writer_blocks_pin_before_validation() {
        let fixture = Fixture::new();
        Fixture::dacl(&fixture.root, "");
        Fixture::dacl(&fixture.exe, "");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&fixture.exe)
            .unwrap();
        assert!(
            fixture.pin().unwrap_err().contains("cannot pin"),
            "existing writable handle must fence validation"
        );
        drop(writer);
        fixture.pin().unwrap();
    }
    #[cfg(windows)]
    #[test]
    fn windows_corrections_readonly_and_inherit_only_grants_are_not_authority() {
        let fixture = Fixture::new();
        Fixture::dacl(&fixture.root, "(A;OICIIO;GA;;;WD)(A;;0x6;;;WD)");
        Fixture::dacl(&fixture.exe, "(A;;GRGX;;;WD)");
        fixture.pin().unwrap();
        // Standard root-style ADD_FILE/ADD_SUBDIRECTORY grants cannot replace an
        // existing object. Non-inherited metadata writes still fail closed.
        Fixture::dacl(&fixture.root, "(A;;0x100;;;WD)");
        assert!(fixture.pin().is_err());
        Fixture::dacl(&fixture.root, "");
    }
    #[cfg(windows)]
    #[test]
    fn windows_corrections_restricted_token_proves_write_and_parent_replace_authority() {
        use std::ffi::c_void;
        use std::os::windows::fs::OpenOptionsExt;
        type Handle = *mut c_void;
        #[repr(C)]
        struct SidAndAttributes {
            sid: Handle,
            attributes: u32,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetCurrentProcess() -> Handle;
            fn CloseHandle(handle: Handle) -> i32;
            fn LocalFree(memory: Handle) -> Handle;
        }
        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn OpenProcessToken(process: Handle, access: u32, token: *mut Handle) -> i32;
            fn ConvertStringSidToSidW(text: *const u16, sid: *mut Handle) -> i32;
            fn CreateRestrictedToken(
                existing: Handle,
                flags: u32,
                disable_count: u32,
                disable: *const SidAndAttributes,
                delete_count: u32,
                delete: *const c_void,
                restrict_count: u32,
                restrict: *const SidAndAttributes,
                new_token: *mut Handle,
            ) -> i32;
            fn ImpersonateLoggedOnUser(token: Handle) -> i32;
            fn RevertToSelf() -> i32;
        }
        struct Impersonation;
        impl Drop for Impersonation {
            fn drop(&mut self) {
                assert_ne!(
                    unsafe { RevertToSelf() },
                    0,
                    "must restore fixture thread token"
                );
            }
        }
        struct RestrictedToken(Handle);
        impl Drop for RestrictedToken {
            fn drop(&mut self) {
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
        let token = unsafe {
            let mut source = std::ptr::null_mut();
            assert_ne!(OpenProcessToken(GetCurrentProcess(), 10, &mut source), 0);
            let everyone: Vec<u16> = "S-1-1-0".encode_utf16().chain(Some(0)).collect();
            let mut sid = std::ptr::null_mut();
            assert_ne!(ConvertStringSidToSidW(everyone.as_ptr(), &mut sid), 0);
            let restrict = SidAndAttributes { sid, attributes: 0 };
            let mut token = std::ptr::null_mut();
            let result = CreateRestrictedToken(
                source,
                1,
                0,
                std::ptr::null(),
                0,
                std::ptr::null(),
                1,
                &restrict,
                &mut token,
            );
            LocalFree(sid);
            CloseHandle(source);
            assert_ne!(result, 0, "create task-owned restricted token");
            RestrictedToken(token)
        };
        let as_restricted = |operation: &mut dyn FnMut()| {
            assert_ne!(
                unsafe { ImpersonateLoggedOnUser(token.0) },
                0,
                "impersonate only fixture thread"
            );
            let _restore = Impersonation;
            operation();
        };
        let fixture = Fixture::new();
        Fixture::dacl(&fixture.root, "(A;;GRGX;;;WD)(A;;0x6;;;WD)");
        Fixture::dacl(&fixture.exe, "(A;;GRGX;;;WD)");
        as_restricted(&mut || {
            assert_eq!(
                std::fs::OpenOptions::new()
                    .access_mode(2)
                    .open(&fixture.exe)
                    .unwrap_err()
                    .raw_os_error(),
                Some(5),
                "private PE must not admit restricted writer"
            );
        });
        Fixture::dacl(&fixture.exe, "(A;;GRGX;;;WD)(A;;0x2;;;WD)");
        as_restricted(&mut || {
            let writer = std::fs::OpenOptions::new()
                .access_mode(2)
                .open(&fixture.exe)
                .unwrap();
            drop(writer); // No executable content changed or launched.
        });
        assert!(
            fixture.pin().is_err(),
            "the real data-write grant must also be refused by trust validation"
        );
        Fixture::dacl(&fixture.exe, "(A;;GRGX;;;WD)");
        let moved = fixture.root.join("moved-authored.exe");
        as_restricted(&mut || {
            assert!(
                std::fs::rename(&fixture.exe, &moved).is_err(),
                "sibling-create alone cannot replace a protected existing child"
            );
        });
        Fixture::dacl(&fixture.root, "(A;;GRGX;;;WD)(A;;0x46;;;WD)");
        assert!(fixture.pin().is_err());
        as_restricted(&mut || {
            std::fs::rename(&fixture.exe, &moved).expect("DELETE_CHILD plus sibling-create permits replacing the name despite protected child DACL");
        });
        assert!(!fixture.exe.exists());
        std::fs::rename(&moved, &fixture.exe).unwrap();
        Fixture::dacl(&fixture.root, "");
    }
    #[cfg(windows)]
    #[test]
    fn local_trust_native_validation_accepts_authored_leaf_on_host_root() {
        let fixture = Fixture::new();
        let pin = pin_native_executable(&fixture.exe)
            .expect("local trust validates the native PE leaf without a volume-root ACL predicate");
        assert_eq!(pin.path(), fixture.exe.canonicalize().unwrap());
    }
    #[cfg(windows)]
    #[test]
    fn host_root_trust_matches_restricted_token_authority_without_acl_changes() {
        use std::{ffi::c_void, os::windows::fs::OpenOptionsExt};
        type Handle = *mut c_void;
        #[repr(C)]
        struct SidAndAttributes {
            sid: Handle,
            attributes: u32,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetCurrentProcess() -> Handle;
            fn CloseHandle(handle: Handle) -> i32;
            fn LocalFree(memory: Handle) -> Handle;
        }
        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn OpenProcessToken(process: Handle, access: u32, token: *mut Handle) -> i32;
            fn ConvertStringSidToSidW(text: *const u16, sid: *mut Handle) -> i32;
            fn CreateRestrictedToken(
                existing: Handle,
                flags: u32,
                disable_count: u32,
                disable: *const SidAndAttributes,
                delete_count: u32,
                delete: *const c_void,
                restrict_count: u32,
                restrict: *const SidAndAttributes,
                new_token: *mut Handle,
            ) -> i32;
            fn ImpersonateLoggedOnUser(token: Handle) -> i32;
            fn RevertToSelf() -> i32;
        }
        struct Restricted(Handle);
        impl Drop for Restricted {
            fn drop(&mut self) {
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
        struct Impersonation;
        impl Drop for Impersonation {
            fn drop(&mut self) {
                assert_ne!(unsafe { RevertToSelf() }, 0);
            }
        }
        let restricted = unsafe {
            let mut source = std::ptr::null_mut();
            assert_ne!(OpenProcessToken(GetCurrentProcess(), 10, &mut source), 0);
            let everyone: Vec<u16> = "S-1-1-0".encode_utf16().chain(Some(0)).collect();
            let mut sid = std::ptr::null_mut();
            assert_ne!(ConvertStringSidToSidW(everyone.as_ptr(), &mut sid), 0);
            let sid_and_attributes = SidAndAttributes { sid, attributes: 0 };
            let mut restricted = std::ptr::null_mut();
            let result = CreateRestrictedToken(
                source,
                1,
                0,
                std::ptr::null(),
                0,
                std::ptr::null(),
                1,
                &sid_and_attributes,
                &mut restricted,
            );
            LocalFree(sid);
            CloseHandle(source);
            assert_ne!(result, 0);
            Restricted(restricted)
        };
        let fixture = Fixture::new();
        let root = fixture.exe.ancestors().last().unwrap();
        let trusted = windows_security::pin_chain(&fixture.exe);
        let as_restricted = |path: &std::path::Path, access| {
            assert_ne!(unsafe { ImpersonateLoggedOnUser(restricted.0) }, 0);
            let _restore = Impersonation;
            // Request authority, close immediately: never write ACL/content or rename.
            std::fs::OpenOptions::new()
                .access_mode(access)
                .share_mode(7)
                .custom_flags(0x02200000)
                .open(path)
                .map(drop)
        };
        // Scratch inherits private user/system/admin ACL, no fixture ACL mutation.
        assert_eq!(
            as_restricted(&fixture.exe, 2).unwrap_err().raw_os_error(),
            Some(5)
        );
        assert_eq!(
            as_restricted(&fixture.root, 0x40000)
                .unwrap_err()
                .raw_os_error(),
            Some(5)
        );
        let can_write_dacl = as_restricted(root, 0x40000).is_ok();
        let can_delete_child = as_restricted(root, 0x40).is_ok();
        if can_write_dacl || can_delete_child {
            assert!(
                trusted.is_err(),
                "untrusted restricted-token authority on root must fence the full production chain"
            );
        }
        println!("AUTHORED_ROOT_TRUST_PROOF restricted_write_dacl={can_write_dacl} restricted_delete_child={can_delete_child} historical_full_chain_accepted={}", trusted.is_ok());
        // Authored native header only; never run the installed or recovered CLI.
        let mut env = fixture.env.clone();
        env.set("SOUFFLE_CODEX_EXECUTABLE", &fixture.exe);
        let resolved = RecoveryPaths::resolve(&env, &fixture.root);
        assert!(resolved.is_ok(),
            "approved local launch model validates the leaf, not the volume-root predicate: {resolved:?}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_corrections_null_dacl_and_unsupported_aces_fail_closed() {
        let fixture = Fixture::new();
        Fixture::dacl(&fixture.root, "");
        Fixture::security_descriptor(&fixture.exe, "D:NO_ACCESS_CONTROL");
        let error = pin_native_executable(&fixture.exe).unwrap_err();
        assert!(
            error.contains("DACL"),
            "a NULL DACL grants everyone full control: {error}"
        );
        Fixture::dacl(
            &fixture.exe,
            "(OA;;GW;00000000-0000-0000-0000-000000000001;;WD)",
        );
        let error = pin_native_executable(&fixture.exe).unwrap_err();
        assert!(
            error.contains("ACE"),
            "unsupported object-specific grants must fail closed: {error}"
        );
        Fixture::dacl(&fixture.exe, "");
        pin_native_executable(&fixture.exe).unwrap();
    }
    #[cfg(windows)]
    #[test]
    fn windows_corrections_unsafe_higher_ancestor_is_not_hidden_by_private_child() {
        let mut fixture = Fixture::new();
        let exe = fixture.root.join("private/native/codex.exe");
        Fixture::pe(&exe, 3, 0x8664);
        Fixture::dacl(&fixture.root, "(A;;0x40;;;WD)");
        Fixture::dacl(&fixture.root.join("private"), "");
        Fixture::dacl(&fixture.root.join("private/native"), "");
        Fixture::dacl(&exe, "");
        fixture.exe = exe;
        assert!(
            fixture.pin().is_err(),
            "safe immediate parent cannot hide an unsafe ancestor"
        );
        Fixture::dacl(&fixture.root, "");
        fixture.pin().unwrap();
    }
    #[cfg(windows)]
    #[test]
    fn native_windows_discovery_precedence_identity_and_zero_store_creation() {
        let mut fixture = Fixture::new();
        fixture.env.set("CODEX_HOME", "bad lower priority ignored");
        let paths = fixture.resolve().unwrap();
        assert_eq!(paths.home, fixture.home, "retain original home selection");
        assert_eq!(
            paths.executable,
            std::fs::canonicalize(&fixture.exe).unwrap()
        );
        assert_eq!(paths.home_identity.len(), 64);
        assert_eq!(paths.store, paths.store_root.join(&paths.home_identity));
        assert!(!paths.store_root.exists());
        assert!(!paths.store.exists());
        let alias = fixture.home.to_string_lossy().to_uppercase();
        fixture.env.set("SOUFFLE_CODEX_HOME", alias);
        assert_eq!(
            fixture.resolve().unwrap().home_identity,
            paths.home_identity
        );
        fixture.env.values.remove("SOUFFLE_CODEX_HOME");
        fixture.env.set("CODEX_HOME", &fixture.home);
        assert_eq!(
            fixture.resolve().unwrap().home_identity,
            paths.home_identity
        );
        fixture.env.values.remove("CODEX_HOME");
        std::fs::create_dir(fixture.root.join(".codex")).unwrap();
        assert_eq!(fixture.resolve().unwrap().home, fixture.root.join(".codex"));
        assert!(os_user_home().unwrap().is_absolute()); // OS metadata only, never reads a real Codex home.
    }
    #[cfg(windows)]
    #[test]
    fn explicit_bad_cli_has_no_fallback_and_native_gui_wrappers_are_refused() {
        let mut fixture = Fixture::new();
        let roaming = fixture.root.join("roaming");
        fixture.env.set("APPDATA", &roaming);
        let candidates = installation_candidates(&fixture.env, &fixture.root).unwrap();
        let exact = roaming.join("npm/node_modules/@openai/codex/node_modules/@openai/codex-win32-x64/vendor/x86_64-pc-windows-msvc/bin/codex.exe");
        assert_eq!(candidates[0], exact);
        Fixture::pe(&exact, 3, 0x8664);
        fixture
            .env
            .set("SOUFFLE_CODEX_EXECUTABLE", fixture.root.join("missing.exe"));
        assert!(fixture.resolve().unwrap_err().contains("no fallback"));
        fixture.env.values.remove("SOUFFLE_CODEX_EXECUTABLE");
        assert_eq!(
            fixture.resolve().unwrap().executable,
            std::fs::canonicalize(&exact).unwrap()
        );
        for (subsystem, machine) in [(2, 0x8664), (3, 0x14c), (3, 0xaa64)] {
            Fixture::pe(&fixture.exe, subsystem, machine);
            assert!(native_executable(&fixture.exe).is_err());
        }
        let wrapper = fixture.root.join("codex.cmd");
        std::fs::write(&wrapper, b"@echo authored synthetic wrapper").unwrap();
        assert!(native_executable(&wrapper).is_err());
    }
    #[cfg(windows)]
    #[test]
    fn malformed_overrides_and_store_overlap_fail_without_creation() {
        let mut fixture = Fixture::new();
        for name in [
            "SOUFFLE_CODEX_HOME",
            "SOUFFLE_CODEX_EXECUTABLE",
            "SOUFFLE_CODEX_STORE",
        ] {
            let before = fixture.env.values[name].clone();
            for bad in [
                "",
                " ",
                "relative",
                "C:relative",
                "\\\\server\\share",
                "\\\\?\\C:\\device",
                "C:/x/../y",
                "C:/x\n",
                "\"C:/quoted\"",
                "%APPDATA%/codex",
                "C:/file:stream",
            ] {
                fixture.env.set(name, bad);
                let error = fixture.resolve().unwrap_err();
                assert!(error.contains(name), "{name}: {error}");
            }
            fixture.env.set(name, before);
        }
        fixture
            .env
            .set("SOUFFLE_CODEX_STORE", fixture.home.join("store"));
        assert!(fixture.resolve().unwrap_err().contains("separate"));
        assert!(!fixture.home.join("store").exists());
        fixture.env.set("SOUFFLE_CODEX_STORE", &fixture.root);
        assert!(fixture.resolve().unwrap_err().contains("separate"));
    }
    #[cfg(windows)]
    #[test]
    fn defaults_bounded_path_and_link_rejection() {
        let mut fixture = Fixture::new();
        fixture.env.values.remove("SOUFFLE_CODEX_STORE");
        let local = fixture.root.join("local-appdata");
        std::fs::create_dir(&local).unwrap();
        fixture.env.set("LOCALAPPDATA", &local);
        assert_eq!(
            fixture.resolve().unwrap().store_root,
            local.join("souffle-proxy/codex-recovery")
        );
        fixture.env.values.remove("SOUFFLE_CODEX_EXECUTABLE");
        let pathdir = fixture.root.join("native-path");
        let path_exe = pathdir.join("codex.exe");
        Fixture::pe(&path_exe, 3, 0x8664);
        fixture.env.set(
            "PATH",
            std::env::join_paths([
                std::path::PathBuf::from("relative-is-never-searched"),
                pathdir,
            ])
            .unwrap(),
        );
        assert_eq!(
            fixture.resolve().unwrap().executable,
            std::fs::canonicalize(&path_exe).unwrap()
        );
        fixture.env.set("PATH", "x".repeat(32769));
        assert!(fixture.resolve().unwrap_err().contains("bound"));
        let link = fixture.root.join("linked-home");
        // Authored mount-point reparse fixture uses native APIs, no symlink
        // privilege, shell helper or real user path.
        Fixture::junction(&fixture.home, &link);
        fixture.env.set("SOUFFLE_CODEX_HOME", &link);
        assert!(fixture.resolve().unwrap_err().contains("reparse"));
        std::fs::remove_dir(link).unwrap();
    }
    #[test]
    fn routing_alternatives_must_not_silently_shadow_each_other() {
        for text in [
            r#"{"presets":{"a":{"model":"m","models":"other"}}}"#,
            r#"{"presets":{"a":{"alias":"m","aliases":["other"]}}}"#,
        ] {
            assert!(ConfigDocument::parse(text.into())
                .err()
                .unwrap()
                .to_string()
                .contains("ambiguous"));
        }
    }
    #[test]
    fn schema_defaults_maximal_keep_compatibility_and_safe_rotation() {
        let mut value = base();
        let parse = |v: &Value| CodexConfig::parse("authored", v.as_object().unwrap());
        assert_eq!(parse(&value).unwrap(), CodexConfig::default());
        value[SWITCH] = true.into();
        value[FOLD] = "maximal".into();
        value[KEEP] = 100.into();
        let enabled = parse(&value).unwrap();
        assert!(enabled.enabled);
        assert_eq!(enabled.rotate_after, 0);
        assert_eq!(enabled.keep_turns, Some(100));
        for n in [0, 1, 100, MAX_SAFE_INTEGER] {
            value[ROTATE] = n.into();
            assert_eq!(parse(&value).unwrap().rotate_after, n);
        }
        for bad in [
            serde_json::json!(null),
            serde_json::json!(-1),
            serde_json::json!(1.0),
            serde_json::json!("1"),
            serde_json::json!(MAX_SAFE_INTEGER + 1),
        ] {
            value[ROTATE] = bad;
            assert!(parse(&value).is_err());
        }
        value.as_object_mut().unwrap().remove(ROTATE);
        for bad in [
            serde_json::json!(null),
            serde_json::json!(99),
            serde_json::json!(100.0),
            serde_json::json!("100"),
            serde_json::json!(true),
        ] {
            value[KEEP] = bad;
            assert!(parse(&value).is_err());
        }
    }
    #[test]
    fn duplicate_containers_routing_and_controls_fail_without_echoing_values() {
        for text in [
            r#"{"presets":{},"presets":{}}"#,
            r#"{"default":"a","default":"b","presets":{}}"#,
            r#"{"presets":{"a":{},"a":{}}}"#,
            r#"{"presets":{"a":{"model":"private-authored-sentinel","model":"b"}}}"#,
            r#"{"presets":{"a":{"souffle-codex":true,"souffle-codex":false}}}"#,
            r#"{"presets":{"a":{"session_filter":{"mode":"strip","mode":"rotate"}}}}"#,
            r#"{"presets":{"a":{"api_mode":"responses","api_mode":"messages"}}}"#,
            r#"{"presets":{"a":{"key_env":"a","key_env":"b"}}}"#,
        ] {
            let error = ConfigDocument::parse(text.into())
                .err()
                .expect("duplicates invalid");
            assert!(error.to_string().contains("duplicate"), "{error}");
            assert!(!error.to_string().contains("private-authored-sentinel"));
        }
    }
    #[test]
    fn lookalikes_and_misplacement_are_not_silently_ignored() {
        for text in [
            r#"{"souffle-codex":true,"presets":{"a":{}}}"#,
            r#"{"presets":{"a":{"souffle_codex":true}}}"#,
            r#"{"presets":{"a":{"Souffle-Codex":true}}}"#,
            r#"{"presets":{"a":{"inject":{"souffle-codex":true}}}}"#,
            r#"{"presets":{"a":{"extra_headers":{"souffle-codex":true}}}}"#,
            r#"{"presets":{"a":{"souffle-codex-policy":"windowed"}}}"#,
        ] {
            assert!(ConfigDocument::parse(text.into()).is_err());
        }
    }
    #[test]
    fn raw_writer_preserves_unknown_duplicate_numbers_and_untouched_preset_bytes() {
        let text = "{\r\n \"opaque\":1e9999, \"opaque\":-0, \"default\":\"a\",\"presets\":{\"a\":{\"model\":\"m\",\"x\":123456789012345678901234567890, \"x\":1.00,\"souffle-codex-keep-turns\":100}, \"b\" : { \"model\":\"b\" } }}";
        let doc = ConfigDocument::parse(text.into()).unwrap();
        let edited = doc
            .update_preset("a", &BTreeMap::from([("model".into(), "\"new\"".into())]))
            .unwrap();
        assert_eq!(edited, text.replace("\"model\":\"m\"", "\"model\":\"new\""));
        ConfigDocument::parse(edited).unwrap();
    }
    #[test]
    fn separate_modes_valid_but_unselected_overlap_is_structured() {
        let mut a = base();
        a["session_filter"] = true.into();
        let mut b = base();
        b[SWITCH] = true.into();
        let valid = serde_json::json!({"default":"a","presets":{"a":a,"b":b}}).to_string();
        ConfigDocument::parse(valid).unwrap();
        b["session_filter"] = serde_json::json!({"mode":"rotate"});
        let bad = serde_json::json!({"default":"a","presets":{"a":a,"b":b}}).to_string();
        assert!(
            matches!(ConfigDocument::parse(bad), Err(ConfigError::ModeConflict { preset }) if preset == "b")
        );
    }
}
