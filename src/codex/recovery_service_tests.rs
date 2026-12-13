//! Authored WAL+protected-store+real native RPC seams, no installed CLI/provider.
#![cfg(windows)]
use super::*;
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
struct PeerFactory {
    home: PathBuf,
    store: Mutex<Option<Arc<CapsuleStore>>>,
    calls: AtomicUsize,
    hang: bool,
    after_creation: Option<Arc<tokio::sync::Notify>>,
    resuming: Arc<std::sync::atomic::AtomicBool>,
    review_before_creation_result: bool,
}
impl Connect for PeerFactory {
    fn open(&self, source: &SourceSettings) -> Result<protocol::Client, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let (a, b) = tokio::io::duplex(16 * 1024);
        let (ar, aw) = tokio::io::split(a);
        let home = self.home.clone();
        let source = source.clone();
        let store = self.store.lock().unwrap().clone().unwrap();
        let hang = self.hang;
        let after_creation=self.after_creation.clone();
        let resuming=self.resuming.clone();
        let review_before_creation_result=self.review_before_creation_result;
        tokio::spawn(async move {
            let (r, mut w) = tokio::io::split(b);
            let mut reader = BufReader::new(r);
            let mut turn = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                let req: Value = serde_json::from_str(&line).unwrap();
                let answer = match req["method"].as_str().unwrap() {
                    "initialize" => json!({"userAgent":"authored fixture"}),
                    "initialized" => continue,
                    "thread/start" => {
                        assert_eq!(
                            store.current_receipt("source:failed-1").unwrap().state["phase"],
                            "create_reserved"
                        );
                        if hang {
                            std::future::pending::<()>().await;
                        }
                        let db = rusqlite::Connection::open(home.join("state_5.sqlite")).unwrap();
                        db.execute("INSERT INTO threads VALUES('destination','Authored recovery',?1,'authored-model','authored-provider','high',0,'{\"type\":\"read-only\",\"network_access\":false}','never','paginated')",[source.cwd.as_str()]).unwrap();
                        if review_before_creation_result {
                            w.write_all(format!("{}\n",json!({"id":900,"method":"item/tool/requestUserInput","params":{}})).as_bytes()).await.unwrap();
                            let mut acknowledgement=String::new();
                            reader.read_line(&mut acknowledgement).await.unwrap();
                            let acknowledgement:Value=serde_json::from_str(&acknowledgement).unwrap();
                            assert_eq!(acknowledgement["id"],900);
                            assert!(acknowledgement["error"].is_object());
                            break;
                        }
                        settings(&source)
                    }
                    "thread/resume" => {
                        assert_eq!(req["params"]["threadId"], "destination");
                        resuming.store(true,Ordering::SeqCst);
                        if let Some(wake)=&after_creation {wake.notified().await;}
                        settings(&source)
                    }
                    "turn/start" => {
                        turn += 1;
                        assert!(turn <= 2);
                        let id = if turn == 1 { "prep" } else { "task" };
                        assert_eq!(
                            store.current_receipt("source:failed-1").unwrap().state["phase"],
                            if turn == 1 {
                                "preparation_reserved"
                            } else {
                                "continue_reserved"
                            }
                        );
                        let db = rusqlite::Connection::open(home.join("thread_history_1.sqlite"))
                            .unwrap();
                        db.execute("INSERT INTO thread_turns VALUES('destination',?1,'completed',?2,1700000001,1700000002)",rusqlite::params![id,turn]).unwrap();
                        json!({"turn":{"id":id,"status":"completed"}})
                    }
                    "thread/set_name" => {
                        assert_eq!(
                            store.current_receipt("source:failed-1").unwrap().state["protocol"]
                                ["nameAttempted"],
                            true
                        );
                        json!({})
                    }
                    other => panic!("unexpected authored RPC {other}"),
                };
                if w.write_all(format!("{}\n", json!({"id":req["id"],"result":answer})).as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        protocol::Client::from_io(
            ar,
            aw,
            protocol::Limits {
                rpc_timeout: if self.after_creation.is_some(){Duration::from_secs(5)}else{Duration::from_millis(300)},
                ..protocol::Limits::default()
            },
        )
        .map_err(|e| e.reason.into())
    }
}
fn settings(source: &SourceSettings) -> Value {
    json!({"thread":{"id":"destination"},"cwd":source.cwd,"modelProvider":source.model_provider,"model":source.model,"reasoningEffort":"high","approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false},"runtimeWorkspaceRoots":[source.cwd]})
}
struct Fixture {
    base: PathBuf,
    paths: RecoveryPaths,
    logs: rusqlite::Connection,
    factory: Arc<PeerFactory>,
}
impl Fixture {
    fn new() -> Self {
        Self::with_nested_home(false)
    }
    fn with_nested_home(nested: bool) -> Self {
        let scratch = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(std::env::temp_dir);
        let base = scratch.join(format!(
            "codex-service-authored-{}",
            super::super::random_id().unwrap()
        ));
        let home = base.join(if nested { "selected-parent/source" } else { "source" });
        std::fs::create_dir_all(&home).unwrap();
        let logs = rusqlite::Connection::open(home.join("logs_2.sqlite")).unwrap();
        logs.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE logs(id INTEGER PRIMARY KEY,ts REAL,thread_id TEXT,feedback_log_body TEXT,level TEXT,target TEXT);").unwrap();
        let state = rusqlite::Connection::open(home.join("state_5.sqlite")).unwrap();
        state.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE threads(id TEXT PRIMARY KEY,title TEXT,cwd TEXT,model TEXT,model_provider TEXT,reasoning_effort TEXT,archived INTEGER,sandbox_policy TEXT,approval_mode TEXT,history_mode TEXT);CREATE TABLE thread_spawn_edges(parent_thread_id TEXT,child_thread_id TEXT);").unwrap();
        state.execute("INSERT INTO threads VALUES('source','Authored task',?1,'authored-model','authored-provider','high',0,'{\"type\":\"read-only\",\"network_access\":false}','never','paginated')",[home.to_str().unwrap()]).unwrap();
        let history = rusqlite::Connection::open(home.join("thread_history_1.sqlite")).unwrap();
        history.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE thread_turns(thread_id TEXT,turn_id TEXT,status TEXT,rollout_ordinal INTEGER,started_at,completed_at);CREATE TABLE thread_items(thread_id TEXT,turn_id TEXT,item_id TEXT,item_type TEXT,item_json TEXT,rollout_ordinal INTEGER,created_at_ms INTEGER);INSERT INTO thread_turns VALUES('source','failed-1','failed',1,1699999900,NULL);").unwrap();
        history.execute("INSERT INTO thread_items VALUES('source','failed-1','item-1','userMessage',?1,1,1700000000000)",[json!({"type":"userMessage","content":[{"type":"input_text","text":"Authored synthetic widget request"}]}).to_string()]).unwrap();
        let home = home.canonicalize().unwrap();
        let paths = RecoveryPaths {
            home: home.clone(),
            home_identity: String::new(),
            executable: std::env::current_exe().unwrap(),
            store_root: base.join("current"),
            store: base.join("current-unused"),
        };
        let factory = Arc::new(PeerFactory {
            home,
            store: Mutex::new(None),
            calls: AtomicUsize::new(0),
            hang: false,
            after_creation: None,
            resuming: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            review_before_creation_result:false,
        });
        Self {
            base,
            paths,
            logs,
            factory,
        }
    }
    fn controller(&self) -> Controller {
        let facts = Arc::new(NativeFacts {
            home: HomeIdentity::open(&self.paths.home).unwrap(),
        });
        let current =
            Controller::open(self.paths.clone(), facts, self.factory.clone(), Stop::new())
                .unwrap()
                .unwrap();
        *self.factory.store.lock().unwrap() = Some(current.store.clone());
        current
    }
    fn incident(&self) {
        self.logs.execute("INSERT INTO logs VALUES(1,1700000000,'source',?1,'ERROR','codex_core::session')",["turn_id=failed-1 stream disconnected before completion: Encrypted function output content could not be decrypted or decoded"]).unwrap();
    }
    fn dispose(self) {
        let base = self.base.clone();
        drop(self);
        std::fs::remove_dir_all(base).unwrap();
    }
}
fn files(path: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries {
            let p = entry.unwrap().path();
            if p.is_dir() {
                out.extend(files(&p));
            } else {
                out.push((p.clone(), std::fs::read(p).unwrap()));
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}
fn replace_authored_home(f: &Fixture) {
    let moved = f.paths.home.with_file_name("authored-original");
    std::fs::rename(&f.paths.home, &moved).unwrap();
    std::fs::create_dir(&f.paths.home).unwrap();
    for name in ["logs_2.sqlite", "state_5.sqlite", "thread_history_1.sqlite"] {
        let db = rusqlite::Connection::open(moved.join(name)).unwrap();
        db.execute("VACUUM INTO ?1", [f.paths.home.join(name).to_str().unwrap()]).unwrap();
    }
    let history = rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    history.execute("UPDATE thread_items SET item_json=?1", [json!({"type":"userMessage","content":[{"type":"input_text","text":"REPLACEMENT-CONTEXT-MUST-NOT-SEAL"}]}).to_string()]).unwrap();
}
#[tokio::test]
async fn local_trust_failed_home_recheck_fences_queued_snapshot_work() {
    let mut f = Fixture::with_nested_home(true);
    let mut c = f.controller();
    f.incident();
    c.scan().await.unwrap();
    c.scan().await.unwrap();
    assert_eq!(c.pending.len(), 1);
    assert!(c.pending.values().next().unwrap().queued);
    // Close authored SQLite handles for this owner-permitted directory change;
    // the elected snapshot/store remain alive throughout the replacement.
    drop(c.monitor.take());
    drop(std::mem::replace(&mut f.logs, rusqlite::Connection::open_in_memory().unwrap()));
    replace_authored_home(&f);
    assert!(c.scan().await.unwrap_err().contains("home identity changed"));
    c.schedule();
    drain_tasks(&mut c).await;
    let sealed = c.store.enumerate_current().unwrap();
    let still_queued = c.pending.values().any(|p| p.queued);
    let calls = f.factory.calls.load(Ordering::SeqCst);
    f.factory.store.lock().unwrap().take();
    drop(c);
    f.dispose();
    assert!(sealed.is_empty(), "failed home recheck sealed replacement-home context");
    assert!(still_queued, "home-unavailable work must remain queued, not gain a claim");
    assert_eq!(calls, 0, "failed home recheck gained native RPC authority");
}
#[tokio::test]
async fn local_trust_snapshot_publication_rechecks_elected_home() {
    let mut f = Fixture::with_nested_home(true);
    let mut c = f.controller();
    drop(c.monitor.take());
    drop(std::mem::replace(&mut f.logs, rusqlite::Connection::open_in_memory().unwrap()));
    let checks = AtomicUsize::new(0);
    let result = c.store.create_if("authored-home-publication", json!({"text":"authored snapshot"}), || {
        if checks.fetch_add(1, Ordering::SeqCst) == 1 {
            replace_authored_home(&f);
        }
        true
    });
    let sealed = c.store.enumerate_current().unwrap();
    f.factory.store.lock().unwrap().take();
    drop(c);
    f.dispose();
    assert!(result.is_err(), "publication after elected-home replacement was accepted");
    assert!(sealed.is_empty(), "home replacement published a new checkpoint");
}
#[tokio::test]
async fn elected_real_sql_observer_continues_once_cleans_pair_and_never_writes_idle_polls() {
    let f = Fixture::new();
    let mut c = f.controller();
    assert!(!f.paths.store_root.exists());
    for _ in 0..3 {
        c.scan().await.unwrap();
        c.schedule();
    }
    assert!(!f.paths.store_root.exists());
    f.incident();
    c.scan().await.unwrap();
    c.scan().await.unwrap();
    c.schedule();
    assert_eq!(c.tasks.len(), 1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !c.tasks.is_empty() {
            tokio::task::yield_now().await;
            c.collect();
        }
    })
    .await
    .unwrap();
    assert!(c.active.is_empty());
    assert!(c.store.enumerate_current().unwrap().is_empty());
    assert_eq!(f.factory.calls.load(Ordering::SeqCst), 1);
    let snapshot = files(&f.paths.store_root);
    for _ in 0..3 {
        c.scan().await.unwrap();
        c.schedule();
    }
    assert_eq!(files(&f.paths.store_root), snapshot);
    assert_eq!(f.factory.calls.load(Ordering::SeqCst), 1);
    assert!(
        c.claims.offer(
            Work {
                event: "different-event".into(),
                root: "source".into(),
                turn: "failed-1".into()
            },
            super::super::now_ms()
        ) == Offer::Duplicate
    );
    f.factory.store.lock().unwrap().take();
    drop(c);
    f.dispose();
}
#[tokio::test]
async fn supervisor_terminal_cleanup_waits_for_authoritative_spawned_child_completion() {
    let f = Fixture::new();
    let mut c = f.controller();
    f.incident();
    let m = Monitor::new(&f.paths.home).unwrap();
    // The log is baseline here; use the main owner's actual newly observed event.
    c.scan().await.unwrap();
    let incident = c.pending.values().next().unwrap().incident.clone();
    let candidate = Arc::new(m.export(&incident).unwrap());
    let (mut session, _) = Session::new(&candidate, super::super::now_ms()).unwrap();
    c.store.create(&candidate.event_id, candidate.to_json()).unwrap();
    let mut value = session.protocol.clone();
    value["phase"] = json!("continuation_accepted");
    value["known"] = json!({"destinationThreadId":"destination","preflightTurnId":"prep","continuationTurnId":"task"});
    let recovery = protocol::Recovery::restore(session.source.clone(), &value).unwrap();
    let state = session.update(&recovery).unwrap();
    c.store.replace_receipt(&candidate.event_id, 1, state).unwrap();
    let db = rusqlite::Connection::open(f.paths.home.join("state_5.sqlite")).unwrap();
    for id in ["destination", "child"] {
        db.execute("INSERT INTO threads VALUES(?1,'Authored dependency',?2,'authored-model','authored-provider','high',0,'{\"type\":\"read-only\",\"network_access\":false}','never','paginated')", rusqlite::params![id, f.paths.home.to_str().unwrap()]).unwrap();
    }
    db.execute("INSERT INTO thread_spawn_edges VALUES('destination','child')", []).unwrap();
    let history = rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    history.execute_batch("INSERT INTO thread_turns VALUES('destination','prep','completed',1,1700000001,1700000002);INSERT INTO thread_turns VALUES('destination','task','completed',2,1700000002,1700000003);INSERT INTO thread_turns VALUES('child','child-task','inProgress',1,1700000003,NULL);").unwrap();
    let runner = Runner::new(session, recovery, 2, Some(candidate.clone()), super::super::recovery_driver::Services {
        store: c.store.clone(), facts: c.facts.clone(), connector: c.connector.clone(), stop: c.stop.clone() });
    assert_eq!(runner.run().await.0, Outcome::Retained, "known completed task cannot discard state while a spawned child is running");
    assert_eq!(c.store.enumerate_current().unwrap().len(), 1);
    history.execute("UPDATE thread_turns SET status='completed',completed_at=1700000004 WHERE thread_id='child'", []).unwrap();
    let current = c.store.load(&candidate.event_id).unwrap();
    let (session, recovery) = Session::restore(&current.receipt.state, Some(&candidate)).unwrap();
    let runner = Runner::new(session, recovery, current.receipt.generation, Some(candidate), super::super::recovery_driver::Services {
        store: c.store.clone(), facts: c.facts.clone(), connector: c.connector.clone(), stop: c.stop.clone() });
    assert_eq!(runner.run().await.0, Outcome::Finished);
    assert!(c.store.enumerate_current().unwrap().is_empty());
    assert_eq!(f.factory.calls.load(Ordering::SeqCst), 0, "cleanup is SQL-only, not native generation");
    drop(history); drop(db);
    f.factory.store.lock().unwrap().take();
    drop(c); f.dispose();
}

async fn drain_tasks(c: &mut Controller) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !c.tasks.is_empty() { tokio::task::yield_now().await; c.collect(); }
    }).await.unwrap();
}
fn sealed_session(f: &Fixture, c: &mut Controller, phase: &str) -> (Session, Arc<RecoveryCandidate>) {
    f.incident();
    let monitor = Monitor::new(&f.paths.home).unwrap();
    // Rebuild an exact incident from the independently bounded logs adapter.
    let incident = Incident { version:1, home_id:monitor.home_id().into(), event_id:"source:failed-1".into(), log_id:1,
        detected_at_ms:super::super::now_ms(), logged_at_ms:Some(1700000000000), thread_id:Some("source".into()), turn_id:Some("failed-1".into()), occurrences:1 };
    let candidate = Arc::new(monitor.export(&incident).unwrap());
    c.store.create(&candidate.event_id,candidate.to_json()).unwrap();
    let (mut session, _) = Session::new(&candidate, super::super::now_ms()).unwrap();
    let mut value=session.protocol.clone(); value["phase"]=json!(phase);
    if !matches!(phase,"fresh"|"creation_reserved"|"creation_unknown") { value["known"]=json!({"destinationThreadId":"destination","preflightTurnId":null,"continuationTurnId":null}); }
    if phase=="continuation_accepted" { value["known"]=json!({"destinationThreadId":"destination","preflightTurnId":"prep","continuationTurnId":"task"}); }
    let recovery=protocol::Recovery::restore(session.source.clone(), &value).unwrap();
    c.store.replace_receipt(&candidate.event_id,1,session.update(&recovery).unwrap()).unwrap();
    (session,candidate)
}

#[tokio::test]
async fn revalidation_steering_after_each_seal_remains_fenced() {
    struct SteeringFacts {
        native: NativeFacts,
        store: Arc<CapsuleStore>,
        home: PathBuf,
        phase: &'static str,
        applied: std::sync::atomic::AtomicBool,
    }
    impl Facts for SteeringFacts {
        fn current(&self, sealed: &RecoveryCandidate) -> Result<SourceSettings, String> {
            let receipt = self.store.current_receipt(&sealed.event_id)?;
            if receipt.state["phase"] == self.phase && !self.applied.swap(true, Ordering::SeqCst) {
                // Mutate authored WAL only after observing the real durable seal;
                // NativeFacts must reread source, never reuse prior eligibility.
                let state = rusqlite::Connection::open(self.home.join("state_5.sqlite")).unwrap();
                state.execute("UPDATE threads SET model='steered-model' WHERE id='source'", []).unwrap();
            }
            self.native.current(sealed)
        }
        fn destination(&self, id: &str) -> Result<Option<DestinationEvidence>, String> {
            self.native.destination(id)
        }
    }
    for phase in ["create_reserved", "preparation_reserved", "continue_reserved"] {
        let f = Fixture::new();
        let mut c = f.controller();
        let (session, candidate) = sealed_session(&f, &mut c, "fresh");
        let current = c.store.load(&candidate.event_id).unwrap();
        let facts = Arc::new(SteeringFacts {
            native: NativeFacts { home: HomeIdentity::open(&f.paths.home).unwrap() },
            store: c.store.clone(), home: f.paths.home.clone(), phase,
            applied: std::sync::atomic::AtomicBool::new(false),
        });
        let recovery = protocol::Recovery::restore(session.source.clone(), &session.protocol).unwrap();
        let runner = Runner::new(session, recovery, current.receipt.generation, Some(candidate.clone()),
            super::super::recovery_driver::Services {
                store: c.store.clone(), facts: facts.clone(), connector: f.factory.clone(), stop: Stop::new(),
            });
        let (outcome, ram) = tokio::time::timeout(Duration::from_secs(5), runner.run()).await.unwrap();
        assert_eq!(outcome, Outcome::Retained);
        assert!(facts.applied.load(Ordering::SeqCst), "must reach durable {phase} barrier");
        let current = c.store.load(&candidate.event_id).unwrap();
        assert_eq!(current.receipt.state["phase"], phase, "new source settings cannot advance sealed reservation");
        assert_eq!(ram.phase, phase);
        let state = rusqlite::Connection::open(f.paths.home.join("state_5.sqlite")).unwrap();
        let destination: i64 = state.query_row("SELECT count(*) FROM threads WHERE id='destination'", [], |r| r.get(0)).unwrap();
        let history = rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
        let turns: i64 = history.query_row("SELECT count(*) FROM thread_turns WHERE thread_id='destination'", [], |r| r.get(0)).unwrap();
        assert_eq!(destination, if phase == "create_reserved" {0} else {1});
        assert_eq!(turns, if phase == "continue_reserved" {1} else {0}, "the reserved RPC must not reach the authored peer");
        drop(history); drop(state); drop(facts); drop(candidate);
        f.factory.store.lock().unwrap().take(); drop(c); f.dispose();
    }
}

#[tokio::test]
async fn supervisor_transient_load_failure_preserves_unsealed_ram_identity() {
    use std::os::windows::fs::OpenOptionsExt;
    let f=Fixture::new(); let mut c=f.controller();
    let (mut ram, candidate)=sealed_session(&f,&mut c,"creation_reserved");
    // The prior reservation remains durable; RAM has independently validated
    // exact accepted identity from the preceding failed publication window.
    ram.protocol["phase"]=json!("created"); ram.phase="created".into();
    ram.protocol["known"]["destinationThreadId"]=json!("destination");
    let work=ram.work.clone();
    c.claims.restore_at(work.clone(),ram.claimed_ms,super::super::now_ms()).unwrap();
    c.active.insert(work.event.clone(),Active{work:work.clone(),claimed_ms:ram.claimed_ms,ram:Some(ram),busy:false});
    let home=HomeIdentity::open(&f.paths.home).unwrap();
    let path=f.paths.store_root.join(&home.fingerprint).join(super::super::digest(work.event.as_bytes())).join("checkpoint.zst");
    let denied=std::fs::OpenOptions::new().read(true).share_mode(0).open(path).unwrap();
    assert!(c.store.load(&work.event).is_err(),"transient exclusive checkpoint read denial must be real");
    c.schedule(); assert_eq!(c.tasks.len(),1,"the actual scheduled load must be reached"); drain_tasks(&mut c).await;
    let retained=c.active[&work.event].ram.as_ref().expect("a transient load failure cannot erase sole unsealed known IDs");
    assert_eq!(retained.protocol["known"]["destinationThreadId"],"destination");
    assert_eq!(retained.protocol["phase"],"created");
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),0);
    drop(denied); drop(home); drop(candidate);
    f.factory.store.lock().unwrap().take();drop(c);f.dispose();
}

#[tokio::test]
async fn supervisor_partial_cleanup_restart_reconciles_receipt_only_without_sends() {
    use std::os::windows::fs::OpenOptionsExt;
    use super::super::capsule::{CleanupAuthority, CleanupDisposition};
    for other_unresolved in [false, true] {
        let f=Fixture::new(); let mut c=f.controller();
        let (mut session,candidate)=sealed_session(&f,&mut c,"continuation_accepted");
        session.protocol["known"]=json!({"destinationThreadId":"destination","preflightTurnId":"prep","continuationTurnId":"task"});
        c.store.replace_receipt(&session.work.event,2,serde_json::to_value(&session).unwrap()).unwrap();
        let db=rusqlite::Connection::open(f.paths.home.join("state_5.sqlite")).unwrap();
        db.execute("INSERT INTO threads VALUES('destination','Authored terminal',?1,'authored-model','authored-provider','high',0,'{\"type\":\"read-only\",\"network_access\":false}','never','paginated')",[f.paths.home.to_str().unwrap()]).unwrap();
        let history=rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
        history.execute_batch("INSERT INTO thread_turns VALUES('destination','prep','completed',1,1700000001,1700000002);INSERT INTO thread_turns VALUES('destination','task','completed',2,1700000002,1700000003);").unwrap();
        let home=HomeIdentity::open(&f.paths.home).unwrap();
        let namespace=f.paths.store_root.join(&home.fingerprint);
        let dir=namespace.join(super::super::digest(session.work.event.as_bytes()));
        let denied=std::fs::OpenOptions::new().read(true).share_mode(3).open(dir.join("receipt.zst")).unwrap();
        assert!(c.store.cleanup(&session.work.event,CleanupAuthority{disposition:CleanupDisposition::VerifiedTerminal,no_active_dependencies:true,evidence:"authored exact terminal".into()}).is_err());
        assert!(!dir.join("checkpoint.zst").exists(),"must reach actual checkpoint-deleted/receipt-retained boundary");
        drop(denied);
        if other_unresolved {
            c.store.create("other:unknown",json!({"authored":"unresolved"})).unwrap();
            std::fs::remove_file(namespace.join(super::super::digest(b"other:unknown")).join("receipt.zst")).unwrap();
        }
        drop(candidate); drop(home);f.factory.store.lock().unwrap().take();drop(c);
        let mut restarted=f.controller();
        assert!(restarted.blocked);
        assert_eq!(restarted.active.len(),1,"validated receipt must be available to the service");
        restarted.schedule();assert_eq!(restarted.tasks.len(),1);drain_tasks(&mut restarted).await;
        assert!(restarted.active.is_empty(),"receipt-only exact known terminal authority must finish cleanup after restart");
        restarted.scan().await.unwrap();
        assert_eq!(restarted.blocked,other_unresolved,"clear only resolved barriers, not unrelated corrupt authority");
        assert!(!dir.exists());
        assert_eq!(f.factory.calls.load(Ordering::SeqCst),0,"receipt-only recovery must never launch native RPC");
        f.factory.store.lock().unwrap().take();drop(restarted);drop(history);drop(db);f.dispose();
    }
}

#[tokio::test]
async fn supervisor_receipt_only_cleanup_outlives_removed_project_without_rpc_or_seals() {
    use std::os::windows::fs::OpenOptionsExt;
    use super::super::capsule::{CleanupAuthority,CleanupDisposition};
    let f=Fixture::new();
    let project=f.base.join("authored-project");
    std::fs::create_dir(&project).unwrap();
    let project=project.canonicalize().unwrap();
    assert_ne!(project,f.paths.home,"project cwd and live SQL home are independent");
    let db=rusqlite::Connection::open(f.paths.home.join("state_5.sqlite")).unwrap();
    db.execute("UPDATE threads SET cwd=?1 WHERE id='source'",[project.to_str().unwrap()]).unwrap();
    let mut c=f.controller();
    let (session,candidate)=sealed_session(&f,&mut c,"continuation_accepted");
    assert_eq!(session.source.cwd,project.to_str().unwrap());
    db.execute("INSERT INTO threads VALUES('destination','Authored terminal',?1,'authored-model','authored-provider','high',0,'{\"type\":\"read-only\",\"network_access\":false}','never','paginated')",[project.to_str().unwrap()]).unwrap();
    let history=rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    history.execute_batch("INSERT INTO thread_turns VALUES('destination','prep','completed',1,1700000001,1700000002);INSERT INTO thread_turns VALUES('destination','task','inProgress',2,1700000002,NULL);").unwrap();
    let home=HomeIdentity::open(&f.paths.home).unwrap();
    let dir=f.paths.store_root.join(&home.fingerprint).join(super::super::digest(session.work.event.as_bytes()));
    let denied=std::fs::OpenOptions::new().read(true).share_mode(3).open(dir.join("receipt.zst")).unwrap();
    assert!(c.store.cleanup(&session.work.event,CleanupAuthority{disposition:CleanupDisposition::VerifiedTerminal,no_active_dependencies:true,evidence:"authored interrupted cleanup fixture".into()}).is_err());
    assert!(!dir.join("checkpoint.zst").exists(),"reach actual payload-deleted receipt-retained boundary");
    drop(denied);drop(home);drop(candidate);f.factory.store.lock().unwrap().take();drop(c);
    std::fs::remove_dir(&project).unwrap();
    assert!(!project.exists());assert!(f.paths.home.join("state_5.sqlite").exists());
    assert!(protocol::Recovery::restore(session.source.clone(),&session.protocol).is_err(),"ordinary send-capable restoration must still reject the missing cwd");
    let before=files(&f.paths.store_root);
    let mut restarted=f.controller();
    assert!(restarted.blocked);assert_eq!(restarted.active.len(),1);
    restarted.schedule();drain_tasks(&mut restarted).await;
    assert_eq!(files(&f.paths.store_root),before,"active receipt-only polls must not seal or alter retained state");
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),0);
    history.execute("UPDATE thread_turns SET status='completed',completed_at=1700000003 WHERE thread_id='destination' AND turn_id='task'",[]).unwrap();
    restarted.schedule();drain_tasks(&mut restarted).await;
    assert!(restarted.active.is_empty(),"exact terminal receipt-only cleanup must not require the vanished source project cwd");
    assert!(!dir.exists());
    restarted.scan().await.unwrap();assert!(!restarted.blocked);
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),0,"receipt-only cleanup has no native client or generation capability");
    drop(session);f.factory.store.lock().unwrap().take();drop(restarted);drop(history);drop(db);f.dispose();
}

#[tokio::test]
async fn supervisor_barrier_rescan_rehomes_surviving_valid_conflict_before_admission() {
    let f=Fixture::new();
    let mut c=f.controller();
    let (_a_session,a_candidate)=sealed_session(&f,&mut c,"continuation_accepted");
    let db=rusqlite::Connection::open(f.paths.home.join("state_5.sqlite")).unwrap();
    db.execute("INSERT INTO threads VALUES('destination','Authored terminal',?1,'authored-model','authored-provider','high',0,'{\"type\":\"read-only\",\"network_access\":false}','never','paginated')",[f.paths.home.to_str().unwrap()]).unwrap();
    let history=rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    history.execute_batch("INSERT INTO thread_turns VALUES('destination','prep','completed',1,1700000001,1700000002);INSERT INTO thread_turns VALUES('destination','task','completed',2,1700000002,1700000003);").unwrap();
    let b_turn=(0..10000).map(|n|format!("zzblocked-{n}")).find(|turn|super::super::digest(format!("source:{turn}").as_bytes())>a_candidate.event_key).unwrap();
    history.execute("INSERT INTO thread_turns VALUES('source',?1,'failed',2,1699999901,NULL)",[&b_turn]).unwrap();
    history.execute("INSERT INTO thread_items VALUES('source',?1,'blocked-user','userMessage',?2,2,1700000001001)",rusqlite::params![&b_turn,json!({"type":"userMessage","content":[{"type":"input_text","text":"Authored second unresolved recovery"}]}).to_string()]).unwrap();
    f.logs.execute("INSERT INTO logs VALUES(2,1700000001,'source',?1,'ERROR','codex_core::session')",[format!("turn_id={b_turn} stream disconnected before completion: Encrypted function output content could not be decrypted or decoded")]).unwrap();
    let b_event=format!("source:{b_turn}");
    let incident=Incident{version:1,home_id:a_candidate.incident.home_id.clone(),event_id:b_event.clone(),log_id:2,detected_at_ms:super::super::now_ms(),logged_at_ms:Some(1700000001000),thread_id:Some("source".into()),turn_id:Some(b_turn.clone()),occurrences:1};
    let b_candidate=Arc::new(Monitor::new(&f.paths.home).unwrap().export(&incident).unwrap());
    assert!(b_candidate.event_key>a_candidate.event_key,"the known terminal entry must restore before the unresolved same-root entry");
    c.store.create(&b_event,b_candidate.to_json()).unwrap();
    let (mut b_session,_)=Session::new(&b_candidate,super::super::now_ms()).unwrap();
    let mut b_value=b_session.protocol.clone();b_value["phase"]=json!("creation_reserved");
    let b_recovery=protocol::Recovery::restore(b_session.source.clone(),&b_value).unwrap();
    let b_state=b_session.update(&b_recovery).unwrap();
    c.store.replace_receipt(&b_event,1,b_state).unwrap();
    f.factory.store.lock().unwrap().take();drop(c);drop(history);drop(db);

    let mut restored=f.controller();
    assert!(restored.blocked,"the second same-root unresolved unit is initially excluded by the valid active record");
    assert!(restored.active.contains_key(&a_candidate.event_id));
    assert!(!restored.active.contains_key(&b_event));
    restored.schedule();drain_tasks(&mut restored).await;
    assert!(!restored.active.contains_key(&a_candidate.event_id),"the first exact terminal unit must be cleaned");
    assert!(restored.barrier_dirty,"cleanup must trigger current-set re-evaluation");
    restored.scan().await.unwrap();
    assert!(restored.blocked||restored.active.contains_key(&b_event),"surviving valid receipt must be adopted into real ownership or keep the barrier closed");
    let next=Work{event:"source:after-barrier".into(),root:"source".into(),turn:"next".into()};
    let offer=restored.claims.offer(next.clone(),super::super::now_ms());
    if restored.active.contains_key(&b_event) {assert_eq!(offer,Offer::Busy,"adopted unresolved receipt owns its effective root");}
    restored.schedule();drain_tasks(&mut restored).await;
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),0,"barrier reconciliation is read-only and cannot create a native peer");
    assert!(!restored.active.contains_key(&next.event),"no incident may become a send-capable active claim behind an unresolved receipt");
    drop(a_candidate);drop(b_candidate);f.factory.store.lock().unwrap().take();drop(restored);f.dispose();
}

#[tokio::test]
async fn supervisor_blocked_restore_does_not_schedule_send_capable_current_state() {
    let f=Fixture::new();let mut c=f.controller();
    let (_session,candidate)=sealed_session(&f,&mut c,"fresh");
    let other_root=(0..1000).map(|n|format!("source-{n}")).find(|id|super::super::digest(format!("{id}:failed-1").as_bytes())>candidate.event_key).unwrap();
    let db=rusqlite::Connection::open(f.paths.home.join("state_5.sqlite")).unwrap();
    db.execute("INSERT INTO threads SELECT ?1,title,cwd,model,model_provider,reasoning_effort,archived,sandbox_policy,approval_mode,history_mode FROM threads WHERE id='source'",[&other_root]).unwrap();
    let history=rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    history.execute("INSERT INTO thread_turns SELECT ?1,turn_id,status,rollout_ordinal,started_at,completed_at FROM thread_turns WHERE thread_id='source'",[&other_root]).unwrap();
    history.execute("INSERT INTO thread_items SELECT ?1,turn_id,item_id,item_type,item_json,rollout_ordinal,created_at_ms FROM thread_items WHERE thread_id='source'",[&other_root]).unwrap();
    f.logs.execute("INSERT INTO logs VALUES(2,1700000000,?1,?2,'ERROR','codex_core::session')",[&other_root,"turn_id=failed-1 stream disconnected before completion: Encrypted function output content could not be decrypted or decoded"]).unwrap();
    let incident=Incident{version:1,home_id:candidate.incident.home_id.clone(),event_id:format!("{other_root}:failed-1"),log_id:2,detected_at_ms:super::super::now_ms(),logged_at_ms:Some(1700000000000),thread_id:Some(other_root),turn_id:Some("failed-1".into()),occurrences:1};
    let other=Monitor::new(&f.paths.home).unwrap().export(&incident).unwrap();
    c.store.create(&other.event_id,other.to_json()).unwrap();
    let (mut second,_)=Session::new(&other,super::super::now_ms()).unwrap();
    second.origin="source".into();
    second.protocol["phase"]=json!("creation_reserved");second.phase="create_reserved".into();
    c.store.replace_receipt(&other.event_id,1,serde_json::to_value(&second).unwrap()).unwrap();
    drop(history);drop(db);
    f.factory.store.lock().unwrap().take();drop(c);
    let mut restored=f.controller();
    assert!(restored.blocked,"same-root current conflict must be real");
    let before=files(&f.paths.store_root);
    restored.schedule();drain_tasks(&mut restored).await;
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),0,"a restoration conflict must fence even the first admitted runnable record");
    assert_eq!(files(&f.paths.store_root),before,"read-only blocked reconciliation must not rewrite current receipt");
    f.factory.store.lock().unwrap().take();drop(restored);f.dispose();
}

#[tokio::test]
async fn supervisor_precheckpoint_source_change_releases_active_without_erasing_claims() {
    let f=Fixture::new();let mut c=f.controller();
    f.incident();c.scan().await.unwrap();c.scan().await.unwrap();
    assert!(c.pending.values().any(|p|p.queued));
    let history=rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    history.execute("UPDATE thread_turns SET status='completed',completed_at=1700000001 WHERE thread_id='source'",[]).unwrap();
    c.schedule();assert_eq!(c.tasks.len(),1);drain_tasks(&mut c).await;
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),0);
    assert!(c.store.enumerate_current().unwrap().is_empty());
    assert!(c.active.is_empty(),"proved pre-checkpoint/no-send rejection must release the active root");
    let now=super::super::now_ms();
    assert_eq!(c.claims.offer(Work{event:"source:failed-1".into(),root:"source".into(),turn:"failed-1".into()},now),Offer::Duplicate,"the same claim remains deduped");
    let second=Work{event:"source:next".into(),root:"source".into(),turn:"next".into()};
    assert_eq!(c.claims.offer(second.clone(),now),Offer::Queued,"a new event in the root may be admitted");
    assert_eq!(c.claims.begin(now),Some(second.clone()));c.claims.finish(&second.event);
    assert_eq!(c.claims.offer(Work{event:"source:third".into(),root:"source".into(),turn:"third".into()},now),Offer::Queued);
    assert!(c.claims.begin(now).is_none(),"pre-checkpoint failures still count toward two-claims/root/hour");
    drop(history);f.factory.store.lock().unwrap().take();drop(c);f.dispose();
}

#[tokio::test]
async fn supervisor_precheckpoint_full_store_releases_only_proved_absent_event() {
    use super::super::coordination::{ensure_private_dir,create_private_dir};
    for partial_event in [false,true] {
        let f=Fixture::new();let mut c=f.controller();
        f.incident();c.scan().await.unwrap();c.scan().await.unwrap();
        let home=HomeIdentity::open(&f.paths.home).unwrap();
        let namespace=f.paths.store_root.join(&home.fingerprint);
        let ns=ensure_private_dir(&namespace).unwrap();
        let namespace=namespace.canonicalize().unwrap();
        for n in 0..1024 {
            let key=if partial_event && n==0 {super::super::digest(b"source:failed-1")}else{super::super::digest(format!("authored-capacity-{n}").as_bytes())};
            drop(create_private_dir(&namespace.join(key)).unwrap());
        }
        drop(ns);drop(home);
        c.schedule();assert_eq!(c.tasks.len(),1);
        tokio::time::timeout(Duration::from_secs(60),async {while !c.tasks.is_empty(){tokio::task::yield_now().await;c.collect();}}).await.unwrap();
        assert_eq!(f.factory.calls.load(Ordering::SeqCst),0);
        assert_eq!(c.active.contains_key("source:failed-1"),partial_event,"no-current capacity failure releases ownership; a partial exact event stays fenced");
        assert_eq!(std::fs::read_dir(&namespace).unwrap().count(),1024,"proof must never reset any existing current directory");
        f.factory.store.lock().unwrap().take();drop(c);f.dispose();
    }
}

#[tokio::test]
async fn supervisor_review_before_creation_result_keeps_destination_admission_fenced() {
    review_before_creation_result(false).await;
}
#[tokio::test]
async fn supervisor_idle_review_fences_prequeued_destination_behind_two_known_workers() {
    review_before_creation_result(true).await;
}
async fn review_before_creation_result(multi_active:bool) {
    let mut f=Fixture::new();
    Arc::get_mut(&mut f.factory).unwrap().review_before_creation_result=true;
    let mut c=f.controller();
    f.incident();c.scan().await.unwrap();c.scan().await.unwrap();c.schedule();
    assert_eq!(c.tasks.len(),1);
    drain_tasks(&mut c).await;
    let source_event="source:failed-1";
    let active=c.active.get(source_event).expect("uncertain create remains owned");
    let ram=active.ram.as_ref().unwrap();
    assert_eq!(ram.protocol["phase"],"review");
    assert!(ram.protocol["known"]["destinationThreadId"].is_null());
    assert!(!active.busy);
    let original_creation_peer_calls=f.factory.calls.load(Ordering::SeqCst);
    assert_eq!(original_creation_peer_calls,1,"the real thread/start peer created the unknown destination before requesting human input");
    let history=rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    let db=rusqlite::Connection::open(f.paths.home.join("state_5.sqlite")).unwrap();
    history.execute("INSERT INTO thread_turns VALUES('destination','failed-2','failed',1,1699999999,NULL)",[]).unwrap();
    history.execute("INSERT INTO thread_items VALUES('destination','failed-2','next-user','userMessage',?1,1,1700000001000)",[json!({"type":"userMessage","content":[{"type":"input_text","text":"Authored destination task"}]}).to_string()]).unwrap();
    f.logs.execute("INSERT INTO logs VALUES(2,1700000001,'destination',?1,'ERROR','codex_core::session')",["turn_id=failed-2 stream disconnected before completion: Encrypted function output content could not be decrypted or decoded"]).unwrap();
    c.scan().await.unwrap();c.scan().await.unwrap();
    assert!(c.pending.contains_key("destination:failed-2"),"observer sees the actual destination incident while creation result remains unknown");
    if !multi_active {
        assert!(!c.pending["destination:failed-2"].queued,"unassociated destination remains fenced before Claims::begin");
        c.schedule();drain_tasks(&mut c).await;
        c.schedule();drain_tasks(&mut c).await;
        assert_eq!(f.factory.calls.load(Ordering::SeqCst),original_creation_peer_calls,"human-input Review cannot admit a second native peer for the hidden destination");
        assert!(!c.active.contains_key("destination:failed-2"));
        assert!(c.active.contains_key(source_event));
    } else {
    // A pre-offered destination can sit in the bounded queue before creation's
    // association is known. Two exact-known idle index fixtures take the first
    // active slice, leaving the no-ID Review idle while permits remain.
    let unknown=c.active[source_event].ram.as_ref().unwrap().clone();
    for root in ["a-root","b-root"] {
        let mut session=unknown.clone();
        session.source.thread_id=root.into();
        session.work=Work{event:format!("{root}:old-turn"),root:root.into(),turn:"old-turn".into()};
        session.origin=root.into();
        let mut value=protocol::Recovery::new(session.source.clone(),&session.work.event,"authored-slice").unwrap().receipt();
        value["phase"]=json!("review");
        value["known"]["destinationThreadId"]=json!(format!("{root}-destination"));
        let recovery=protocol::Recovery::restore(session.source.clone(),&value).unwrap();
        session.update(&recovery).unwrap();
        c.claims.restore_at(session.work.clone(),session.claimed_ms,super::super::now_ms()).unwrap();
        c.active.insert(session.work.event.clone(),Active{work:session.work.clone(),claimed_ms:session.claimed_ms,ram:Some(session),busy:false});
    }
    let destination_work=Work{event:"destination:failed-2".into(),root:"destination".into(),turn:"failed-2".into()};
    if !c.pending[&destination_work.event].queued {
        assert_eq!(c.claims.offer(destination_work.clone(),super::super::now_ms()),Offer::Queued);
        c.pending.get_mut(&destination_work.event).unwrap().queued=true;
    }
    c.cursor=0;c.schedule();
    assert!(c.active["a-root:old-turn"].busy && c.active["b-root:old-turn"].busy,"two known index controls occupy the bounded active slice");
    assert!(!c.active[source_event].busy,"the unknown Review is genuinely idle during admission");
    assert!(!c.active.contains_key(&destination_work.event),"idle no-ID Review must fence Claims::begin even with spare worker permits");
    assert_eq!(c.tasks.len(),2,"the pending destination cannot become a third worker");
    drain_tasks(&mut c).await;
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),original_creation_peer_calls);
    }
    drop(history);drop(db);f.factory.store.lock().unwrap().take();drop(c);f.dispose();
}

#[tokio::test]
async fn supervisor_restored_destination_lineage_precedes_new_claim_admission() {
    let f=Fixture::new();let mut c=f.controller();
    let (session,candidate)=sealed_session(&f,&mut c,"created");
    f.factory.store.lock().unwrap().take();drop(c);
    let mut restored=f.controller();
    assert_eq!(restored.claims.origin("destination"),"source","sealed known destination must be rebuilt before admission");
    assert_eq!(restored.claims.offer(Work{event:"destination:failed-2".into(),root:"destination".into(),turn:"failed-2".into()},super::super::now_ms()),Offer::Busy,"restored original still owns the destination chain");
    assert!(restored.active.contains_key(&session.work.event));
    drop(candidate);f.factory.store.lock().unwrap().take();drop(restored);f.dispose();
}

#[tokio::test]
async fn supervisor_running_destination_is_linked_before_worker_exit() {
    let mut f=Fixture::new();let wake=Arc::new(tokio::sync::Notify::new());
    Arc::get_mut(&mut f.factory).unwrap().after_creation=Some(wake.clone());
    let mut c=f.controller();f.incident();c.scan().await.unwrap();c.scan().await.unwrap();c.schedule();
    tokio::time::timeout(Duration::from_secs(3),async{while !f.factory.resuming.load(Ordering::SeqCst){tokio::task::yield_now().await;}}).await.unwrap();
    assert_eq!(c.tasks.len(),1,"must test while the original worker is genuinely delayed");
    let history=rusqlite::Connection::open(f.paths.home.join("thread_history_1.sqlite")).unwrap();
    history.execute_batch("INSERT INTO thread_turns VALUES('destination','failed-2','failed',1,1699999999,NULL);").unwrap();
    history.execute("INSERT INTO thread_items VALUES('destination','failed-2','next-user','userMessage',?1,1,1700000001000)",[json!({"type":"userMessage","content":[{"type":"input_text","text":"Authored destination task"}]}).to_string()]).unwrap();
    f.logs.execute("INSERT INTO logs VALUES(2,1700000001,'destination',?1,'ERROR','codex_core::session')",["turn_id=failed-2 stream disconnected before completion: Encrypted function output content could not be decrypted or decoded"]).unwrap();
    c.scan().await.unwrap();c.scan().await.unwrap();
    assert_eq!(c.claims.origin("destination"),"source","lineage must arrive before delayed resume completes");
    c.schedule();assert_eq!(c.active.len(),1,"a destination failure must not overlap its active original");
    assert_eq!(f.factory.calls.load(Ordering::SeqCst),1);
    c.stop.cancel();wake.notify_waiters();drain_tasks(&mut c).await;
    assert_eq!(c.claims.origin("destination"),"source");
    drop(history);f.factory.store.lock().unwrap().take();drop(c);f.dispose();
}

#[tokio::test]
async fn idle_standby_cannot_start_a_second_observer_for_same_native_home() {
    let f = Fixture::new();
    let c = f.controller();
    let facts = Arc::new(NativeFacts {
        home: HomeIdentity::open(&f.paths.home).unwrap(),
    });
    assert!(
        Controller::open(f.paths.clone(), facts, f.factory.clone(), Stop::new())
            .unwrap()
            .is_none()
    );
    assert!(!f.paths.store_root.exists());
    f.factory.store.lock().unwrap().take();
    drop(c);
    f.dispose();
}
