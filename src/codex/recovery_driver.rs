//! Explicit capsule barriers around the staged native recovery protocol.
//! The HTTP allowance belongs to each resulting HTTP request, not these RPCs.
use super::{capsule::{CapsuleStore, CleanupAuthority, CleanupDisposition}, observer::RecoveryCandidate, protocol::{self, Client, DestinationEvidence, Phase, Recovery, Reconciliation, SourceSettings, TurnStatus}, recovery_state::{self, Session}};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

/// Implementations read current source evidence; checkpoint JSON alone is never
/// automatic authorization. No mutable RPC is hidden in this interface.
pub(super) trait Facts: Send + Sync {
    fn current(&self, sealed: &RecoveryCandidate) -> Result<SourceSettings, String>;
    fn destination(&self, id: &str) -> Result<Option<DestinationEvidence>, String>;
}
pub(super) trait Connect: Send + Sync {
    fn open(&self, source: &SourceSettings) -> Result<Client, String>;
}
#[derive(Clone)]
pub(super) struct Stop {
    flag: Arc<AtomicBool>,
    pub(super) rpc: protocol::Cancellation,
}
impl Stop {
    pub(super) fn new() -> Self { Self { flag: Arc::new(AtomicBool::new(false)), rpc: protocol::Cancellation::new() } }
    pub(super) fn cancel(&self) { self.flag.store(true, Ordering::Release); self.rpc.cancel(); }
    pub(super) fn check(&self) -> Result<(), String> { if self.flag.load(Ordering::Acquire) { Err("recovery stopping".into()) } else { Ok(()) } }
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome { Finished, Retained }

/// Owned runtime dependencies are passed as one lifetime-bound bundle.
pub(super) struct Services {
    pub(super) store: Arc<CapsuleStore>,
    pub(super) facts: Arc<dyn Facts>,
    pub(super) connector: Arc<dyn Connect>,
    pub(super) stop: Stop,
}

/// Receipt-only authority never constructs a runner or opens a native client.
/// Repeated nonterminal observations keep the exact durable bytes unchanged.
pub(super) async fn reconcile_receipt_only(session:Session,services:Services)->(Outcome,Session) {
    let result=async {
        let receipt=Recovery::cleanup_receipt(session.source.clone(),&session.protocol).map_err(|e|e.reason.to_owned())?;
        let Some(id)=receipt.known.destination_thread_id else {return Ok(Outcome::Retained);};
        let facts=services.facts.clone();
        let Some(evidence)=tokio::task::spawn_blocking(move ||facts.destination(&id)).await
            .map_err(|_|"destination evidence worker failed")?? else {return Ok(Outcome::Retained);};
        if !Recovery::terminal_cleanup(session.source.clone(),&session.protocol,&evidence).map_err(|e|e.reason.to_owned())? {
            return Ok(Outcome::Retained);
        }
        let store=services.store.clone();let event=session.work.event.clone();
        tokio::task::spawn_blocking(move ||store.cleanup(&event,CleanupAuthority {
            disposition:CleanupDisposition::VerifiedTerminal,no_active_dependencies:true,evidence:"exact-known-destination-terminal".into()
        })).await.map_err(|_|"terminal cleanup worker failed")??;
        Ok::<_,String>(Outcome::Finished)
    }.await;
    let outcome=result.unwrap_or_else(|reason|{
        crate::log(&format!("Codex receipt-only cleanup requires review: {reason}"),None);
        Outcome::Retained
    });
    (outcome,session)
}

pub(super) struct Runner {
    pub(super) session: Session,
    pub(super) recovery: Recovery,
    pub(super) generation: u64,
    pub(super) checkpoint: Option<Arc<RecoveryCandidate>>,
    pub(super) store: Arc<CapsuleStore>,
    pub(super) facts: Arc<dyn Facts>,
    pub(super) connector: Arc<dyn Connect>,
    pub(super) stop: Stop,
    client: Option<Client>,
    destinations: Option<Arc<std::sync::Mutex<std::collections::BTreeMap<String,String>>>>,
}
impl Runner {
    pub(super) fn new(session: Session, recovery: Recovery, generation: u64, checkpoint: Option<Arc<RecoveryCandidate>>, services: Services) -> Self {
        let Services { store, facts, connector, stop } = services;
        Self { session, recovery, generation, checkpoint, store, facts, connector, stop, client: None, destinations: None }
    }
    pub(super) fn with_destinations(mut self, destinations: Arc<std::sync::Mutex<std::collections::BTreeMap<String,String>>>) -> Self {
        self.destinations=Some(destinations);self
    }
    fn publish_destination(&self)->Result<(),String> {
        if let (Some(destinations),Some(id))=(&self.destinations,&self.recovery.known().destination_thread_id) {
            let mut known=destinations.lock().map_err(|_|"live destination index poisoned")?;
            if let Some(old)=known.get(&self.session.work.event) {
                if old!=id {return Err("live destination identity conflict".into());}
            } else {
                if known.len()>=1024 {return Err("live destination capacity".into());}
                known.insert(self.session.work.event.clone(),id.clone());
            }
        }
        Ok(())
    }
    async fn current(&mut self) -> Result<SourceSettings, String> {
        self.stop.check()?;
        let sealed = self.checkpoint.clone().ok_or("complete checkpoint required for any new work")?;
        let facts = self.facts.clone();
        let current = tokio::task::spawn_blocking(move || facts.current(&sealed)).await.map_err(|_| "source evidence worker failed")??;
        self.stop.check()?;
        if current != self.session.source { return Err("current source settings changed".into()); }
        Ok(current)
    }
    async fn destination(&mut self) -> Result<Option<DestinationEvidence>, String> {
        let Some(id) = self.recovery.known().destination_thread_id.clone() else { return Ok(None); };
        let facts = self.facts.clone();
        tokio::task::spawn_blocking(move || facts.destination(&id)).await.map_err(|_| "destination evidence worker failed")?
    }
    async fn client(&mut self) -> Result<(), String> {
        self.stop.check()?;
        if self.client.is_none() {
            let mut client = self.connector.open(&self.session.source)?;
            self.recovery.initialize_client(&mut client, &self.stop.rpc).await.map_err(|e| e.reason.to_owned())?;
            self.stop.check()?;
            self.client = Some(client);
        }
        Ok(())
    }
    async fn seal(&mut self) -> Result<(), String> {
        // Publish exact identity synchronously, before store compression/readback
        // or a later RPC await can let the observer admit its destination.
        self.publish_destination()?;
        let state = self.session.update(&self.recovery)?;
        self.generation = recovery_state::seal(self.store.clone(), self.session.work.event.clone(), self.generation, state).await?;
        Ok(())
    }
    async fn cleanup(&mut self, evidence: &'static str) -> Result<Outcome, String> {
        let store = self.store.clone(); let event = self.session.work.event.clone();
        tokio::task::spawn_blocking(move || store.cleanup(&event, CleanupAuthority { disposition: CleanupDisposition::VerifiedTerminal, no_active_dependencies: true, evidence: evidence.into() }))
            .await.map_err(|_| "terminal cleanup worker failed")??;
        Ok(Outcome::Finished)
    }
    async fn terminal(&mut self) -> Result<Option<Outcome>, String> {
        let Some(evidence) = self.destination().await? else { return Ok(None); };
        let disposition = self.recovery.reconcile(Some(&evidence)).map_err(|e| e.reason.to_owned())?;
        if matches!(disposition, Reconciliation::Terminal(_)) {
            // Exact known terminal turn is insufficient if any other destination
            // work is active or steering introduced additional turns.
            let known=self.recovery.known();
            if evidence.turns.iter().any(|turn| turn.status == TurnStatus::InProgress
                || (Some(&turn.id)!=known.preflight_turn_id.as_ref() && Some(&turn.id)!=known.continuation_turn_id.as_ref())) {
                return Err("destination has active or unrelated dependencies".into());
            }
            return self.cleanup("exact-known-destination-terminal").await.map(Some);
        }
        Ok(None)
    }
    /// On a lost result/receipt the last complete reservation remains. Catching
    /// an error never rolls back an accepted turn or resets a send capability.
    pub(super) async fn run(mut self) -> (Outcome, Session) {
        let result = self.drive().await;
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(reason) => {
                crate::log(&format!("Codex recovery requires review: {reason}; destination={}", self.recovery.known().destination_thread_id.as_deref().unwrap_or("unknown")), None);
                Outcome::Retained
            }
        };
        if outcome == Outcome::Retained && self.checkpoint.is_some() && self.recovery.phase() != Phase::Terminal {
            // Optional naming/wait errors can still have changed known IDs or
            // review authority. Publish the necessary current state on EVERY
            // retained exit, including successful reconciliation-only exits.
            // Identical state is a store-level no-op, never a poll/heartbeat.
            // Failed publication retains RAM state and the prior sealed fence;
            // neither failure grants another send.
            let _ = self.seal().await;
        }
        if let Some(mut client) = self.client.take() { let _ = client.shutdown().await; }
        (outcome, self.session)
    }
    async fn drive(&mut self) -> Result<Outcome, String> {
        if let Some(outcome) = self.terminal().await? { return Ok(outcome); }
        if self.checkpoint.is_none() { return Ok(Outcome::Retained); } // receipt-only cleanup hints are never send authority
        loop {
            self.stop.check()?;
            match self.recovery.phase() {
                Phase::Fresh => {
                    self.current().await?;
                    self.client().await?;
                    self.current().await?;
                    self.recovery.reserve_creation().map_err(|e| e.reason.to_owned())?;
                    self.seal().await?;
                    self.current().await?;
                    if let Err(error)=self.recovery.start_thread(self.client.as_mut().expect("initialized"), &self.stop.rpc).await {
                        if error.kind==protocol::ErrorKind::Rejected && error.known.destination_thread_id.is_none() {
                            return self.cleanup("exact-rpc-creation-rejection-no-prior-work").await;
                        }
                        return Err(error.reason.into());
                    }
                    self.seal().await?;
                }
                Phase::Created => {
                    let source = self.current().await?;
                    let Some(evidence) = self.destination().await? else { return Ok(Outcome::Retained); };
                    self.client().await?;
                    self.recovery.verify_created(self.client.as_mut().expect("initialized"), &source, &evidence, &self.stop.rpc).await.map_err(|e| e.reason.to_owned())?;
                    self.current().await?;
                    let Some(latest) = self.destination().await? else { return Ok(Outcome::Retained); };
                    if latest.archived || !latest.turns.is_empty() { return Err("destination changed before preparation".into()); }
                    self.recovery.reserve_preflight().map_err(|e| e.reason.to_owned())?;
                    self.seal().await?;
                    self.current().await?;
                    self.recovery.start_preflight(self.client.as_mut().expect("initialized"), &self.stop.rpc).await.map_err(|e| e.reason.to_owned())?;
                    self.seal().await?;
                    // Completion is a protocol observation, not receipt history.
                    // If it lags, next pass uses exact SQL IDs, never another send.
                    let _ = self.recovery.wait_preflight(self.client.as_mut().expect("initialized"), &self.stop.rpc).await.map_err(|e| e.reason.to_owned())?;
                }
                Phase::PreflightAccepted | Phase::PreflightUnknown => {
                    let Some(evidence) = self.destination().await? else { return Ok(Outcome::Retained); };
                    match self.recovery.reconcile(Some(&evidence)).map_err(|e| e.reason.to_owned())? {
                        Reconciliation::PreflightReady => (),
                        Reconciliation::Terminal(_) if evidence.turns.len()==1 && evidence.turns[0].status != TurnStatus::InProgress => return self.cleanup("exact-known-preparation-terminal").await,
                        _ => return Ok(Outcome::Retained),
                    }
                }
                Phase::PreflightCompleted => {
                    let source = self.current().await?;
                    let Some(evidence) = self.destination().await? else { return Ok(Outcome::Retained); };
                    self.client().await?;
                    self.recovery.verify_destination(self.client.as_mut().expect("initialized"), &source, &evidence, &self.stop.rpc).await.map_err(|e| e.reason.to_owned())?;
                }
                Phase::DestinationVerified => {
                    self.current().await?;
                    let Some(evidence) = self.destination().await? else { return Ok(Outcome::Retained); };
                    if evidence.archived || evidence.turns.len() != 1 || evidence.turns[0].status != TurnStatus::Completed || Some(&evidence.turns[0].id) != self.recovery.known().preflight_turn_id.as_ref() { return Err("destination changed before continuation".into()); }
                    let checkpoint = self.checkpoint.as_ref().and_then(|candidate| candidate.checkpoint.as_ref()).ok_or("checkpoint unavailable")?;
                    let count = checkpoint.request_count; let markdown = checkpoint.markdown.clone();
                    self.recovery.reserve_continuation(count).map_err(|e| e.reason.to_owned())?;
                    self.seal().await?;
                    self.current().await?;
                    self.recovery.start_continuation(self.client.as_mut().expect("initialized"), &markdown, &self.stop.rpc).await.map_err(|e| e.reason.to_owned())?;
                    self.seal().await?;
                    // Naming is optional, one-shot and sealed before its RPC.
                    self.recovery.reserve_name("Recovered local task").map_err(|e| e.reason.to_owned())?;
                    self.seal().await?;
                    self.stop.check()?;
                    let _ = self.recovery.name_destination(self.client.as_mut().expect("initialized"), "Recovered local task", &self.stop.rpc).await;
                    let _ = self.recovery.wait_continuation(self.client.as_mut().expect("initialized"), &self.stop.rpc).await;
                    if let Some(outcome) = self.terminal().await? { return Ok(outcome); }
                    return Ok(Outcome::Retained);
                }
                // A recovered reservation or unknown result is never a fresh
                // capability. Only exact known IDs can advance reconciliation.
                Phase::CreationReserved | Phase::CreationUnknown | Phase::PreflightReserved | Phase::ContinuationReserved | Phase::ContinuationUnknown | Phase::ContinuationAccepted | Phase::Review | Phase::Terminal => return Ok(Outcome::Retained),
            }
        }
    }
}

#[cfg(test)]
#[path = "recovery_driver_tests.rs"]
mod tests;
