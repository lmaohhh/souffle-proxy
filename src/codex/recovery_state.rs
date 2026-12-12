//! Necessary current-session authority, not a recovery journal.
use super::{capsule, claims::Work, observer, protocol};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Session {
    version: u32,
    pub(super) phase: String,
    pub(super) claimed_ms: u64,
    pub(super) work: Work,
    pub(super) origin: String,
    pub(super) source: protocol::SourceSettings,
    pub(super) protocol: Value,
}

pub(super) fn work(candidate: &observer::RecoveryCandidate) -> Result<Work, String> {
    let source = candidate.source.as_ref().ok_or("current source unavailable")?;
    Ok(Work { event: candidate.event_id.clone(), root: source.thread_id.clone(), turn: source.turn_id.clone() })
}
fn phase(protocol: protocol::Phase) -> Result<&'static str, String> {
    use protocol::Phase::*;
    Ok(match protocol {
        Fresh => "unclaimed",
        CreationReserved => "create_reserved",
        CreationUnknown | PreflightUnknown | ContinuationUnknown => "uncertain",
        Created => "created",
        PreflightReserved => "preparation_reserved",
        PreflightAccepted | PreflightCompleted | DestinationVerified => "preparation_accepted",
        ContinuationReserved => "continue_reserved",
        ContinuationAccepted => "continue_accepted",
        Review => "review",
        Terminal => return Err("terminal state must be cleaned, not persisted".into()),
    })
}
impl Session {
    pub(super) fn new(candidate: &observer::RecoveryCandidate, claimed_ms: u64) -> Result<(Self, protocol::Recovery), String> {
        if candidate.status != observer::Eligibility::Eligible || candidate.checkpoint.as_ref().is_none_or(|c| c.request_count == 0) {
            return Err("export-ready eligible checkpoint required".into());
        }
        let source = protocol::SourceSettings::from_value(&candidate.source.as_ref().ok_or("source unavailable")?.to_json()).map_err(str::to_owned)?;
        let recovery = protocol::Recovery::new(source.clone(), &candidate.event_id, &super::random_id()?).map_err(|_| "current recovery invalid")?;
        let session = Self { version: 1, phase: "unclaimed".into(), claimed_ms, work: work(candidate)?, origin: source.thread_id.clone(), source, protocol: recovery.receipt() };
        Ok((session, recovery))
    }
    pub(super) fn parse(value: &Value, candidate: Option<&observer::RecoveryCandidate>) -> Result<Self, String> {
        let session: Self = serde_json::from_value(value.clone()).map_err(|_| "current authority schema invalid")?;
        if session.version != 1 || session.work.event.is_empty() || session.work.root.is_empty() || session.work.turn.is_empty()
            || [&session.work.event, &session.work.root, &session.work.turn].iter().any(|id| id.len() > 512)
            || session.source.thread_id != session.work.root || session.origin.is_empty() || session.origin.len()>512 {
            return Err("current authority binding invalid".into());
        }
        if let Some(candidate) = candidate {
            if session.work != work(candidate)? || session.source != protocol::SourceSettings::from_value(&candidate.source.as_ref().ok_or("source unavailable")?.to_json()).map_err(str::to_owned)? {
                return Err("current checkpoint/source binding invalid".into());
            }
        }
        let stored=protocol::Recovery::cleanup_receipt(session.source.clone(),&session.protocol).map_err(|_|"protocol authority invalid")?;
        if stored.event_id != session.work.event || session.phase != phase(stored.phase)? {
            return Err("current protocol phase binding invalid".into());
        }
        // A receipt-only hint may permit exact-ID terminal cleanup even after
        // source cwd/settings disappear. It NEVER grants a new RPC capability.
        let valid = |id:&str| !id.is_empty() && id.len()<=101 && id.bytes().all(|b|b.is_ascii_alphanumeric() || b==b'_' || b==b'-');
        if stored.known.destination_thread_id.as_deref().is_some_and(|id| !valid(id) || id==session.source.thread_id || Some(id)==session.work.event.split_once(':').map(|p|p.0))
            || [&stored.known.preflight_turn_id,&stored.known.continuation_turn_id].into_iter().flatten().any(|id|!valid(id))
            || (stored.known.continuation_turn_id.is_some() && stored.known.continuation_turn_id==stored.known.preflight_turn_id) {
            return Err("current hint identity invalid".into());
        }
        Ok(session)
    }
    pub(super) fn restore(value: &Value, candidate: Option<&observer::RecoveryCandidate>) -> Result<(Self, protocol::Recovery), String> {
        let session=Self::parse(value,candidate)?;
        let recovery = protocol::Recovery::restore(session.source.clone(), &session.protocol).map_err(|_| "restored protocol authority invalid")?;
        Ok((session, recovery))
    }
    pub(super) fn update(&mut self, recovery: &protocol::Recovery) -> Result<Value, String> {
        self.phase = phase(recovery.phase())?.into();
        self.protocol = recovery.receipt();
        serde_json::to_value(self).map_err(|_| "current authority serialization failed".into())
    }
}

/// Offloaded compression/publication owns the store/election until it really exits.
/// A canceled awaiting task cannot release OS ownership while this job publishes.
pub(super) async fn seal(store: Arc<capsule::CapsuleStore>, event: String, expected_generation: u64, state: Value) -> Result<u64, String> {
    tokio::task::spawn_blocking(move || {
        store.replace_receipt(&event, expected_generation, state.clone())?;
        let actual = store.current_receipt(&event)?;
        if actual.state != state { return Err("current authority readback differs".into()); }
        Ok(actual.generation)
    }).await.map_err(|_| "current authority worker failed")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn no_terminal_or_unknown_phase_can_become_durable_send_authority() {
        assert!(phase(protocol::Phase::Terminal).is_err());
        assert!(Session::restore(&json!({"phase":"unclaimed"}), None).is_err());
        assert!(Session::restore(&json!({"version":1,"phase":"terminal"}), None).is_err());
        assert_eq!(phase(protocol::Phase::CreationUnknown).unwrap(), "uncertain");
        assert_eq!(phase(protocol::Phase::PreflightUnknown).unwrap(), "uncertain");
        assert_eq!(phase(protocol::Phase::ContinuationUnknown).unwrap(), "uncertain");
    }
}
