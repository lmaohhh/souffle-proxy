//! One elected controller per native home. No poll/cursor/lease/history writes.
use super::{
    capsule::CapsuleStore,
    claims::{Claims, Offer, Work},
    config::RecoveryPaths,
    coordination::{CapacityPermit, HomeIdentity, HomeOwner},
    observer::{Eligibility, Incident, Monitor, RecoveryCandidate},
    protocol::{self, DestinationEvidence, SourceSettings},
    recovery_driver::{Connect, Facts, Outcome, Runner, Stop},
    recovery_state::{self, Session},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::Notify,
    task::{JoinHandle, JoinSet},
};

struct Pending {
    incident: Incident,
    queued: bool,
    _capacity: CapacityPermit,
}
struct Active {
    work: Work,
    claimed_ms: u64,
    ram: Option<Session>,
    busy: bool,
}
struct ResultItem {
    event: String,
    outcome: Outcome,
    ram: Option<Session>,
}
struct Controller {
    paths: RecoveryPaths,
    owner: HomeOwner,
    store: Arc<CapsuleStore>,
    monitor: Option<Monitor>,
    facts: Arc<dyn Facts>,
    connector: Arc<dyn Connect>,
    claims: Claims,
    pending: BTreeMap<String, Pending>,
    active: BTreeMap<String, Active>,
    tasks: JoinSet<ResultItem>,
    destinations: Arc<std::sync::Mutex<BTreeMap<String,String>>>,
    stop: Stop,
    blocked: bool,
    hard_blocked: bool,
    barrier_dirty: bool,
    cursor: usize,
}

/// Incomplete/corrupt records remain barriers. A missing snapshot is never an
/// automatically resumable unclaimed session; tiny receipt hints are cleanup only.
fn restore_index(
    store: &CapsuleStore,
    claims: &mut Claims,
    now: u64,
) -> Result<(BTreeMap<String, Active>, bool), String> {
    let mut active = BTreeMap::new();
    let mut blocked = false;
    for entry in store.enumerate_current()? {
        let summary = match entry.current {
            Ok(summary) => summary,
            Err(_) => {
                blocked = true;
                match entry.receipt_hint {
                    Some(summary) => summary,
                    None => continue,
                }
            }
        };
        let session = if summary.phase == "unclaimed" {
            store.load(&summary.event).and_then(|current| {
                if current.receipt.generation != summary.generation {
                    return Err("current receipt changed during index restoration".into());
                }
                let candidate = RecoveryCandidate::from_owned_json(current.checkpoint)
                    .map_err(|_| "sealed checkpoint invalid")?;
                Session::new(&candidate, now).map(|p| p.0)
            })
        } else {
            store.current_receipt_key(&entry.key).and_then(|receipt| {
                if receipt.generation != summary.generation {
                    return Err("current receipt changed during index restoration".into());
                }
                Session::parse(&receipt.state, None)
            })
        };
        let session = match session {
            Ok(session) => session,
            Err(_) => {
                blocked = true;
                continue;
            }
        };
        if session.work.event != summary.event {
            blocked = true;
            continue;
        }
        active.insert(
            summary.event,
            Active {
                work: session.work.clone(),
                claimed_ms: session.claimed_ms,
                ram: Some(session),
                busy: false,
            },
        );
    }
    for current in active.values() {
        let session=current.ram.as_ref().expect("restored session");
        if claims.restore_origin(&session.work.root,&session.origin,now).is_err()
            || session.protocol["known"]["destinationThreadId"].as_str().is_some_and(|id|claims.link_destination(&session.work.root,id,now).is_err()) {
            blocked=true;
        }
    }
    active.retain(|_,current|{
        if claims.restore_at(current.work.clone(),current.claimed_ms,now).is_err(){blocked=true;false}else{true}
    });
    Ok((active, blocked))
}
impl Controller {
    fn open(
        paths: RecoveryPaths,
        facts: Arc<dyn Facts>,
        connector: Arc<dyn Connect>,
        stop: Stop,
    ) -> Result<Option<Self>, String> {
        let home = HomeIdentity::open(&paths.home)?;
        let Some(owner) = HomeOwner::try_acquire(&home)? else {
            return Ok(None);
        };
        if owner.abandoned {
            crate::log("Codex recovery owner lost; restoring current reservations before new work (not retry authority)", None);
        }
        let store = Arc::new(CapsuleStore::open_owned(
            &paths.store_root,
            home,
            owner.clone(),
        )?);
        let mut monitor = Monitor::new(&paths.home).map_err(|e| e.0.to_owned())?;
        // Establish the current MAX baseline before spending time on restoration.
        // Failure stays unavailable rather than turning old rows into new work.
        monitor.poll().map_err(|e| e.0.to_owned())?;
        let mut claims = Claims::default();
        let (active, blocked) = restore_index(&store, &mut claims, super::now_ms())?;
        Ok(Some(Self {
            paths,
            owner,
            store,
            monitor: Some(monitor),
            facts,
            connector,
            claims,
            pending: BTreeMap::new(),
            active,
            tasks: JoinSet::new(),
            destinations: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            stop,
            blocked,
            hard_blocked: false,
            barrier_dirty: false,
            cursor: 0,
        }))
    }
    // No new incident claim while a running creation association is unresolved.
    // Once an exact ID is known the worker publishes it before its next await.
    fn sync_destinations(&mut self)->bool {
        let Ok(known)=self.destinations.lock() else {
            self.blocked=true;self.hard_blocked=true;return false;
        };
        let mut resolved=true;
        for (event,active) in &self.active {
            let id=known.get(event).map(String::as_str).or_else(||active.ram.as_ref().and_then(|session|session.protocol["known"]["destinationThreadId"].as_str()));
            if let Some(id)=id {
                if self.claims.link_destination(&active.work.root,id,super::now_ms()).is_err(){self.blocked=true;self.hard_blocked=true;resolved=false;}
            } else if active.busy || active.ram.is_none() || active.ram.as_ref().is_some_and(|session|
                session.phase=="review" || matches!(session.protocol["phase"].as_str(),Some("creation_reserved"|"creation_unknown"))) {
                // Review can be caused by human input while thread/start is still
                // unresolved. It is not positive evidence that creation did not happen.
                resolved=false;
            }
        }
        resolved
    }
    fn collect(&mut self) {
        while let Some(result) = self.tasks.try_join_next() {
            match result {
                Ok(item) => {
                    if let Some(session) = &item.ram {
                        if let Some(destination) =
                            session.protocol["known"]["destinationThreadId"].as_str()
                        {
                            if self
                                .claims
                                .link_destination(&session.work.root, destination, super::now_ms())
                                .is_err()
                            {
                                self.blocked = true;
                                self.hard_blocked = true;
                            }
                        }
                    }
                    self.claims.release_worker(&item.event);
                    if item.outcome == Outcome::Finished {
                        self.claims.finish(&item.event);
                        self.active.remove(&item.event);
                        if let Ok(mut known)=self.destinations.lock(){known.remove(&item.event);}
                        self.barrier_dirty |= self.blocked;
                    } else if let Some(active) = self.active.get_mut(&item.event) {
                        active.busy = false;
                        if let Some(ram) = item.ram { active.ram = Some(ram); }
                    }
                }
                Err(_) => {
                    self.blocked = true;
                    self.hard_blocked = true;
                    crate::log("Codex recovery worker lost; current authority retained; new recovery disabled",None);
                }
            }
        }
    }
    async fn scan(&mut self) -> Result<(), String> {
        if self.barrier_dirty && self.tasks.is_empty() {
            let store=self.store.clone();
            let (current,current_blocked)=tokio::task::spawn_blocking(move || {
                restore_index(&store,&mut Claims::default(),super::now_ms())
            }).await.map_err(|_| "current barrier worker failed")??;
            let mut next_claims=self.claims.clone();
            let now=super::now_ms();
            let mut conflict=current_blocked || self.hard_blocked;
            for (event,active) in &current {
                let session=active.ram.as_ref().expect("restored session");
                if next_claims.restore_origin(&session.work.root,&session.origin,now).is_err()
                    || session.protocol["known"]["destinationThreadId"].as_str().is_some_and(|id|next_claims.link_destination(&session.work.root,id,now).is_err()) {
                    conflict=true;
                }
                if let Some(old)=self.active.get(event) {
                    if old.work!=active.work || old.claimed_ms!=active.claimed_ms || old.busy { conflict=true; }
                }
                if next_claims.restore_at(active.work.clone(),active.claimed_ms,now).is_err() { conflict=true; }
            }
            // A previously owned volatile session missing from the current set
            // is not silently forgotten just because a different scan succeeded.
            if self.active.keys().any(|event|!current.contains_key(event)) { conflict=true; }
            if conflict {
                self.blocked=true;
            } else {
                self.claims=next_claims;
                for (event,active) in current {
                    self.active.entry(event).or_insert(active);
                }
                self.blocked=false;
            }
            self.barrier_dirty=false;
        }
        if self.blocked {
            return Ok(());
        }
        let Some(permit) = self.owner.try_worker() else {
            return Ok(());
        };
        self.owner.revalidate_home()?;
        let mut monitor = self.monitor.take().ok_or("observer unavailable")?;
        let pending = self
            .pending
            .values()
            .filter(|p| !p.queued)
            .map(|p| p.incident.clone())
            .collect::<Vec<_>>();
        let (monitor, observed, decisions) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let observed = monitor.poll().map_err(|e| e.0.to_owned());
            let decisions = pending
                .into_iter()
                .map(|incident| {
                    let decision = monitor
                        .assess(&incident)
                        .map(|candidate| {
                            let work = if candidate.status == Eligibility::Eligible {
                                recovery_state::work(&candidate).ok()
                            } else {
                                None
                            };
                            (candidate.status, work)
                        })
                        .map_err(|e| e.0.to_owned());
                    (incident.event_id, decision)
                })
                .collect::<Vec<_>>();
            (monitor, observed, decisions)
        })
        .await
        .map_err(|_| "observer scan worker failed")?;
        self.monitor = Some(monitor);
        self.stop.check()?;
        for incident in observed? {
            if self.pending.contains_key(&incident.event_id)
                || self.active.contains_key(&incident.event_id)
            {
                continue;
            }
            if let Some(capacity) = self.owner.try_pending() {
                self.pending.insert(
                    incident.event_id.clone(),
                    Pending {
                        incident,
                        queued: false,
                        _capacity: capacity,
                    },
                );
            } else {
                crate::log(
                    "Codex recovery pending capacity reached; no disk queue",
                    None,
                );
                break;
            }
        }
        if !self.sync_destinations() {return Ok(());}
        for (event, decision) in decisions {
            match decision {
                Ok((Eligibility::Eligible, Some(work))) => {
                    match self.claims.offer(work, super::now_ms()) {
                        Offer::Queued => {
                            if let Some(pending) = self.pending.get_mut(&event) {
                                pending.queued = true;
                            }
                        }
                        Offer::Duplicate => {
                            self.pending.remove(&event);
                        }
                        Offer::Busy | Offer::Capacity => (),
                    }
                }
                Ok((Eligibility::Pending, _)) => (),
                _ => {
                    self.pending.remove(&event);
                }
            }
        }
        Ok(())
    }
    fn launch(
        &mut self,
        work: Work,
        incident: Option<Incident>,
        ram: Option<Session>,
        claimed_ms: u64,
        permit: CapacityPermit,
    ) {
        if let Some(active) = self.active.get_mut(&work.event) {
            active.busy = true;
        }
        let origin = self.claims.origin(&work.root);
        let store = self.store.clone();
        let home = self.paths.home.clone();
        let facts = self.facts.clone();
        let connector = self.connector.clone();
        let stop = self.stop.clone();
        let reconcile_only = self.blocked || self.owner.revalidate_home().is_err();
        let destinations=self.destinations.clone();
        let initial_no_send = incident.is_some() && ram.is_none();
        self.tasks.spawn(async move {
            let _permit = permit; // retains home election through every await and offloaded job
            let event = work.event.clone();
            match prepare(Preparation {
                store: store.clone(),
                home,
                expected: work,
                incident,
                ram,
                claimed_ms,
                origin,
                stop: stop.clone(),
            })
            .await
            {
                Ok((session, recovery, generation, checkpoint)) => {
                    let checkpoint = if reconcile_only { None } else { checkpoint };
                    let services=super::recovery_driver::Services {store,facts,connector,stop};
                    let (outcome,ram)=if let Some(recovery)=recovery {
                        Runner::new(session,recovery,generation,checkpoint,services)
                            .with_destinations(destinations).run().await
                    } else {
                        super::recovery_driver::reconcile_receipt_only(session,services).await
                    };
                    ResultItem {
                        event,
                        outcome,
                        ram: Some(ram),
                    }
                }
                Err(reason) => {
                    // Preparation has never opened an RPC. Only a first attempt
                    // with positive absence of ANY exact current directory may
                    // release ownership; corrupt/partial/unreadable is retained.
                    let check_store=store.clone(); let check_event=event.clone();
                    let no_current=initial_no_send && tokio::task::spawn_blocking(move || {
                        check_store.has_current(&check_event).map(|present|!present)
                    }).await.ok().and_then(Result::ok)==Some(true);
                    crate::log(
                        &format!("Codex recovery preparation stopped (retained={}): {reason}", !no_current),
                        None,
                    );
                    ResultItem {
                        event,
                        outcome: if no_current { Outcome::Finished } else { Outcome::Retained },
                        ram: None,
                    }
                }
            }
        });
    }
    fn schedule(&mut self) {
        if self.stop.check().is_err() {
            return;
        }
        // Resume exact active IDs without allocating another event/rate claim.
        let keys = self.active.keys().cloned().collect::<Vec<_>>();
        if !keys.is_empty() {
            let active_limit = if self.pending.values().any(|p| p.queued) {
                2
            } else {
                4
            };
            let mut scheduled = 0;
            for offset in 0..keys.len() {
                let event = &keys[(self.cursor + offset) % keys.len()];
                if self.active[event].busy {
                    continue;
                }
                let Some(permit) = self.owner.try_worker() else {
                    break;
                };
                if scheduled >= active_limit {
                    break;
                }
                if !self.claims.resume(event) {
                    continue;
                }
                scheduled += 1;
                let active = &mut self.active.get_mut(event).expect("indexed active");
                let work = active.work.clone();
                // Keep the last exact RAM evidence while offloaded restoration
                // runs; a read/parse/sharing failure cannot erase accepted IDs.
                let ram = active.ram.clone();
                let claimed = active.claimed_ms;
                self.launch(work, None, ram, claimed, permit);
            }
            self.cursor = (self.cursor + 1) % keys.len();
        }
        if self.owner.revalidate_home().is_err() || !self.sync_destinations() || self.blocked {
            return;
        }
        while let Some(permit) = self.owner.try_worker() {
            if !self.sync_destinations() || self.blocked {break;}
            let now = super::now_ms();
            let Some(work) = self.claims.begin(now) else {
                break;
            };
            let Some(pending) = self.pending.remove(&work.event) else {
                self.claims.finish(&work.event);
                continue;
            };
            let incident = pending.incident; // drop the queue permit before worker export
            self.active.insert(
                work.event.clone(),
                Active {
                    work: work.clone(),
                    claimed_ms: now,
                    ram: None,
                    busy: false,
                },
            );
            self.launch(work, Some(incident), None, now, permit);
        }
    }
}

/// Immutable selection/claim inputs moved together into the offloaded job.
struct Preparation {
    store: Arc<CapsuleStore>,
    home: std::path::PathBuf,
    expected: Work,
    incident: Option<Incident>,
    ram: Option<Session>,
    claimed_ms: u64,
    origin: String,
    stop: Stop,
}
async fn prepare(
    preparation: Preparation,
) -> Result<
    (
        Session,
        Option<protocol::Recovery>,
        u64,
        Option<Arc<RecoveryCandidate>>,
    ),
    String,
> {
    tokio::task::spawn_blocking(move || {
        let Preparation {
            store,
            home,
            expected,
            incident,
            ram,
            claimed_ms,
            origin,
            stop,
        } = preparation;
        let current = if let Some(incident) = incident {
            store.revalidate_home()?;
            let monitor = Monitor::new(home).map_err(|e| e.0.to_owned())?;
            let candidate = monitor.export(&incident).map_err(|e| e.0.to_owned())?;
            if candidate.status != Eligibility::Eligible
                || recovery_state::work(&candidate)? != expected
            {
                return Err("source changed before snapshot".into());
            }
            store.create_if(&expected.event, candidate.to_json(), || {
                stop.check().is_ok()
            })?
        } else {
            match store.load(&expected.event) {
                Ok(current)=>current,
                Err(load_error)=>{
                    // Independently valid tiny hints survive interrupted cleanup.
                    // This route has no checkpoint and cannot create RPC work,
                    // even when the original receipt described a runnable phase.
                    let receipt=store.current_receipt(&expected.event).map_err(|_|load_error)?;
                    let state=ram.and_then(|session|serde_json::to_value(session).ok()).unwrap_or(receipt.state);
                    let session=Session::parse(&state,None)?;
                    if session.work!=expected { return Err("receipt-only work identity changed".into()); }
                    return Ok((session,None,receipt.generation,None));
                }
            }
        };
        let candidate = Arc::new(
            RecoveryCandidate::from_owned_json(current.checkpoint)
                .map_err(|_| "sealed current checkpoint invalid")?,
        );
        if recovery_state::work(&candidate)? != expected {
            return Err("sealed work identity changed".into());
        }
        let unclaimed = current.receipt.state == serde_json::json!({"phase":"unclaimed"});
        let (mut session, recovery) = if unclaimed {
            Session::new(&candidate, claimed_ms)?
        } else {
            // Retain known RAM IDs after a post-send seal failure. Always bind
            // them to this exact immutable checkpoint; disk generation still CASes.
            let state = ram
                .and_then(|session| serde_json::to_value(session).ok())
                .unwrap_or(current.receipt.state);
            Session::restore(&state, Some(&candidate))?
        };
        if unclaimed {
            session.origin = origin;
        }
        Ok((
            session,
            Some(recovery),
            current.receipt.generation,
            Some(candidate),
        ))
    })
    .await
    .map_err(|_| "current restore worker failed")?
}

/// Service lifetime is owned by main; stopping prevents new mutations and wakes
/// all pending RPCs, but never sends turn/interrupt or claims external rollback.
pub(crate) struct Service {
    stop: Stop,
    wake: Arc<Notify>,
    task: Option<JoinHandle<()>>,
}
impl Service {
    pub(crate) async fn discover_and_start() -> Option<Self> {
        let paths = match tokio::task::spawn_blocking(RecoveryPaths::discover).await {
            Ok(Ok(paths)) => paths,
            _ => {
                crate::log("Codex request mode active; automatic continuation unavailable (native home/CLI path trust failed); HTTP unaffected",None);
                return None;
            }
        };
        crate::log(&format!("Codex recovery observes all local chats in {}; current-state store root {}; static Zstd21 <=2MiB/4MiB, tiny Zstd10 receipts; no logs/history",paths.home.display(),paths.store_root.display()),None);
        let home = match HomeIdentity::open(&paths.home) {
            Ok(home) => home,
            Err(_) => return None,
        };
        let facts = Arc::new(NativeFacts { home: home.clone() });
        let connector = Arc::new(NativeConnect {
            paths: paths.clone(),
            home,
        });
        Some(Self::start(paths, facts, connector))
    }
    pub(super) fn start(
        paths: RecoveryPaths,
        facts: Arc<dyn Facts>,
        connector: Arc<dyn Connect>,
    ) -> Self {
        let stop = Stop::new();
        let wake = Arc::new(Notify::new());
        let task_stop = stop.clone();
        let task_wake = wake.clone();
        let task = tokio::spawn(async move {
            let mut controller = None;
            let mut reported = None;
            loop {
                if task_stop.check().is_err() {
                    break;
                }
                if controller.is_none() {
                    let paths = paths.clone();
                    let facts = facts.clone();
                    let connector = connector.clone();
                    let stop = task_stop.clone();
                    let opened = tokio::task::spawn_blocking(move || {
                        Controller::open(paths, facts, connector, stop)
                    })
                    .await;
                    match opened {
                        Ok(Ok(Some(current))) => {
                            crate::log("Codex recovery owner elected; current sessions restored, all-local-chat observer active",None);
                            controller = Some(current);
                            reported = None;
                        }
                        Ok(Ok(None)) => {
                            if reported != Some("standby") {
                                crate::log("Codex recovery standby: another proxy owns this home; HTTP unaffected",None);
                                reported = Some("standby");
                            }
                        }
                        _ => {
                            if reported != Some("unavailable") {
                                crate::log("Codex recovery unavailable: native home, source schema or current store needs operator inspection; HTTP unaffected",None);
                                reported = Some("unavailable");
                            }
                        }
                    }
                }
                if let Some(current) = &mut controller {
                    current.collect();
                    if current.scan().await.is_err() && task_stop.check().is_ok() {
                        crate::log("Codex observer temporarily unavailable; existing current authority retained",None);
                    }
                    current.schedule();
                }
                tokio::select! {_=tokio::time::sleep(Duration::from_secs(5))=>(),_=task_wake.notified()=>()}
            }
            if let Some(mut current) = controller {
                // Jobs get cancellation, then close only their owned app-server.
                while let Some(result) = current.tasks.join_next().await {
                    if let Ok(item) = result {
                        current.claims.release_worker(&item.event);
                    }
                }
            }
        });
        Self {
            stop,
            wake,
            task: Some(task),
        }
    }
    pub(crate) fn stop(&self) {
        self.stop.cancel();
        self.wake.notify_one();
    }
    pub(crate) async fn shutdown(mut self) {
        self.stop();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        self.stop();
    }
}

struct NativeFacts {
    home: HomeIdentity,
}
impl Facts for NativeFacts {
    fn current(&self, sealed: &RecoveryCandidate) -> Result<SourceSettings, String> {
        self.home.revalidate()?;
        let monitor = Monitor::new(&self.home.canonical).map_err(|e| e.0.to_owned())?;
        let current = monitor.revalidate_source(sealed).map_err(|e| e.0.to_owned())?;
        if current.status != Eligibility::Eligible {
            return Err("current source no longer eligible".into());
        }
        SourceSettings::from_value(
            &current
                .source
                .ok_or("current source settings missing")?
                .to_json(),
        )
        .map_err(str::to_owned)
    }
    fn destination(&self, id: &str) -> Result<Option<DestinationEvidence>, String> {
        self.home.revalidate()?;
        let monitor = Monitor::new(&self.home.canonical).map_err(|e| e.0.to_owned())?;
        monitor
            .destination(id)
            .map_err(|e| e.0.to_owned())?
            .map(|value| {
                serde_json::from_value(value).map_err(|_| "destination projection invalid".into())
            })
            .transpose()
    }
}

/// Native lookup is revalidated at each launch; config owns executable trust.
/// No installed executable is launched merely by starting an idle observer.
#[cfg(test)]
#[path = "recovery_service_tests.rs"]
mod tests;

#[cfg(all(test, windows))]
mod path_selection_tests {
    use super::super::{config::Environment, coordination::path_race_test};
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn discovery_to_service_rejects_original_directory_junction_interleaving() {
        // Full production resolver, not resolve_using's candidate-validator seam.
        // On unsafe host roots CLI trust can fail later; a substituted home/store
        // must instead fail at the original selected directory before that point.
        for store in [false, true] {
            for ancestor in [false, true] {
                let base =
                    PathBuf::from(std::env::var_os("TMPDIR").expect("task scratch")).join(format!(
                        "codex-finish-selection-{}",
                        super::super::random_id().unwrap()
                    ));
                let selected = base.join("selected");
                let moved = base.join("moved");
                let target = base.join("target");
                std::fs::create_dir_all(&selected).unwrap();
                std::fs::create_dir(&target).unwrap();
                let path = if ancestor {
                    std::fs::create_dir(selected.join("leaf")).unwrap();
                    std::fs::create_dir(target.join("leaf")).unwrap();
                    selected.join("leaf")
                } else {
                    selected.clone()
                };
                let other = base.join("other-home");
                std::fs::create_dir(&other).unwrap();
                let home = if store { other } else { path.clone() };
                let store_root = if store {
                    path.clone()
                } else {
                    base.join("store")
                };
                let mut env = Environment::default();
                env.set("SOUFFLE_CODEX_HOME", &home);
                env.set("SOUFFLE_CODEX_STORE", &store_root);
                env.set("SOUFFLE_CODEX_EXECUTABLE", std::env::current_exe().unwrap());
                let (result, substituted) = path_race_test::interleave(
                    &path,
                    {
                        let selected = selected.clone();
                        let target = target.clone();
                        let moved = moved.clone();
                        move || path_race_test::replace_with_junction(&selected, &moved, &target)
                    },
                    || {
                        RecoveryPaths::resolve(&env, &base).and_then(|paths| {
                            let home = HomeIdentity::open(&paths.home)?;
                            let facts = Arc::new(NativeFacts { home: home.clone() });
                            let connector = Arc::new(NativeConnect {
                                paths: paths.clone(),
                                home,
                            });
                            Controller::open(paths, facts, connector, Stop::new())
                        })
                    },
                );
                let error = match result {
                    Err(error) => error,
                    Ok(_) => panic!("discovery-to-service accepted substituted selection"),
                };
                if substituted {
                    std::fs::remove_dir(&selected).unwrap();
                }
                std::fs::remove_dir_all(&base).unwrap();
                assert!(
                    substituted,
                    "original selected component was actually replaced"
                );
                assert!(error.contains("reparse"),
                    "original selection must fail as reparse before CLI/service (store={store}, ancestor={ancestor}): {error}");
            }
        }
    }
}

pub(super) struct NativeConnect {
    pub(super) paths: RecoveryPaths,
    home: HomeIdentity,
}
impl Connect for NativeConnect {
    fn open(&self, source: &SourceSettings) -> Result<protocol::Client, String> {
        let current = RecoveryPaths::discover()?;
        if current.home != self.paths.home
            || current.executable != self.paths.executable
            || current.store_root != self.paths.store_root
        {
            return Err("recovery launch paths changed".into());
        }
        // Practical launch-boundary revalidation under local-account trust.
        // Only the native file leaf is guarded through fixed-argument creation;
        // home/path ancestry are not held deny-write/delete for the child lifetime.
        self.home.revalidate()?;
        let pin = super::config::pin_native_executable(&current.executable)?;
        protocol::Client::spawn(
            pin.path(),
            &current.home,
            std::path::Path::new(&source.cwd),
            protocol::Limits::default(),
        )
        .map_err(|e| e.reason.to_owned())
    }
}
