//! Separate Responses-only Codex mode. Classic session_filter stays independent.
//! Module state is volatile except the active-recovery capsule boundary.
pub(crate) mod console;
pub(crate) mod config;
pub(crate) mod identity;
pub(crate) mod history;
pub(crate) mod controller;
pub(crate) mod runtime;
pub(crate) mod protocol;
pub(crate) mod capsule;
pub(crate) mod coordination;
pub(crate) mod claims;
pub(crate) mod recovery_state;
pub(crate) mod recovery_driver;
pub(crate) mod recovery_service;
pub(crate) mod preflight;

use std::collections::BTreeMap;
use serde_json::value::RawValue;

pub(crate) mod observer;

pub(crate) type RawMap = BTreeMap<String, Box<RawValue>>;

pub(crate) fn digest(bytes: &[u8]) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, bytes);
    let mut out = String::with_capacity(64);
    for byte in digest.as_ref() {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

pub(crate) fn random_id() -> Result<String, String> {
    use ring::rand::SecureRandom;
    let mut bytes = [0u8; 16];
    ring::rand::SystemRandom::new().fill(&mut bytes).map_err(|_| "OS randomness unavailable".to_string())?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format!("{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
       bytes[0],bytes[1],bytes[2],bytes[3],bytes[4],bytes[5],bytes[6],bytes[7],bytes[8],bytes[9],bytes[10],bytes[11],bytes[12],bytes[13],bytes[14],bytes[15]))
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis().min(u64::MAX as u128) as u64
}
