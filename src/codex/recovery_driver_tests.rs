//! Authored synthetic SQL export + real store/duplex protocol glue contracts.
//! Facts below model destination SQL only; final service tests own real SQL projection.
#![cfg(windows)]
use super::*;
use crate::codex::{coordination::HomeIdentity, observer::{Monitor, RecoveryCandidate}};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Mutex, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

struct LiteralFacts { source: SourceSettings, destination: Mutex<Option<DestinationEvidence>>, authorized: AtomicBool }
impl Facts for LiteralFacts {
    fn current(&self, _: &RecoveryCandidate) -> Result<SourceSettings, String> {
        if !self.authorized.load(Ordering::Acquire) { return Err("authored policy revoked".into()); }
        Ok(self.source.clone())
    }
    fn destination(&self, id: &str) -> Result<Option<DestinationEvidence>, String> {
        let actual = self.destination.lock().unwrap().clone();
        if actual.as_ref().is_some_and(|v| v.thread_id != id) { return Err("wrong authored destination".into()); }
        Ok(actual)
    }
}
struct OnceClient(Mutex<Option<Client>>);
impl Connect for OnceClient {
    fn open(&self, _: &SourceSettings) -> Result<Client, String> { self.0.lock().unwrap().take().ok_or("no second authored client".into()) }
}
struct Fixture { base: PathBuf, store: Arc<CapsuleStore>, candidate: Arc<RecoveryCandidate>, facts: Arc<LiteralFacts>, session: Session }
impl Fixture {
    fn new() -> Self {
        let scratch = std::env::var_os("TMPDIR").map(PathBuf::from).filter(|p| p.is_absolute()).unwrap_or_else(std::env::temp_dir);
        let base = scratch.join(format!("codex-driver-authored-{}", crate::codex::random_id().unwrap()));
        let home = base.join("source"); std::fs::create_dir_all(&home).unwrap();
        let logs = rusqlite::Connection::open(home.join("logs_2.sqlite")).unwrap();
        logs.execute_batch("CREATE TABLE logs(id INTEGER PRIMARY KEY,ts REAL,thread_id TEXT,feedback_log_body TEXT,level TEXT,target TEXT);").unwrap();
        let state = rusqlite::Connection::open(home.join("state_5.sqlite")).unwrap();
        state.execute_batch("CREATE TABLE threads(id TEXT PRIMARY KEY,title TEXT,cwd TEXT,model TEXT,model_provider TEXT,reasoning_effort TEXT,archived INTEGER,sandbox_policy TEXT,approval_mode TEXT,history_mode TEXT);CREATE TABLE thread_spawn_edges(parent_thread_id TEXT,child_thread_id TEXT);").unwrap();
        state.execute("INSERT INTO threads VALUES('source','Authored task',?1,'authored-model','authored-provider','high',0,'{\"type\":\"read-only\",\"network_access\":false}','never','paginated')", [home.to_str().unwrap()]).unwrap();
        let history = rusqlite::Connection::open(home.join("thread_history_1.sqlite")).unwrap();
        history.execute_batch("CREATE TABLE thread_turns(thread_id TEXT,turn_id TEXT,status TEXT,rollout_ordinal INTEGER,started_at,completed_at);CREATE TABLE thread_items(thread_id TEXT,turn_id TEXT,item_id TEXT,item_type TEXT,item_json TEXT,rollout_ordinal INTEGER,created_at_ms INTEGER);INSERT INTO thread_turns VALUES('source','failed-1','failed',1,1699999900,NULL);").unwrap();
        history.execute("INSERT INTO thread_items VALUES('source','failed-1','item-1','userMessage',?1,1,1700000000000)", [json!({"type":"userMessage","content":[{"type":"input_text","text":"Authored request: inspect the synthetic widget without edits."}]}).to_string()]).unwrap();
        let mut monitor = Monitor::new(&home).unwrap(); assert!(monitor.poll().unwrap().is_empty());
        logs.execute("INSERT INTO logs VALUES(1,1700000000,'source',?1,'ERROR','codex_core::session')", ["turn_id=failed-1 stream disconnected before completion: Encrypted function output content could not be decrypted or decoded"]).unwrap();
        let incident = monitor.poll().unwrap().remove(0);
        let candidate = Arc::new(monitor.export(&incident).unwrap());
        assert_eq!(candidate.status, crate::codex::observer::Eligibility::Eligible);
        assert_eq!(candidate.checkpoint.as_ref().unwrap().request_count, 1);
        let (session, _) = Session::new(&candidate, 10).unwrap();
        let facts = Arc::new(LiteralFacts { source: session.source.clone(), destination: Mutex::new(None), authorized: AtomicBool::new(true) });
        let store = Arc::new(CapsuleStore::open(&base.join("current"), HomeIdentity::open(&home).unwrap()).unwrap());
        store.create(&candidate.event_id, candidate.to_json()).unwrap();
        Self { base, store, candidate, facts, session }
    }
    fn runner(&self, client: Client) -> Runner {
        let recovery = Recovery::restore(self.session.source.clone(), &self.session.protocol).unwrap();
        Runner::new(self.session.clone(), recovery, 1, Some(self.candidate.clone()), Services { store: self.store.clone(), facts: self.facts.clone(), connector: Arc::new(OnceClient(Mutex::new(Some(client)))), stop: Stop::new() })
    }
    fn receipt_path(&self) -> PathBuf {
        let home = HomeIdentity::open(&self.base.join("source")).unwrap();
        self.base.join("current").join(home.fingerprint).join(crate::codex::digest(self.candidate.event_id.as_bytes())).join("receipt.zst")
    }
    fn dispose(self) { let base = self.base.clone(); drop(self); std::fs::remove_dir_all(base).unwrap(); }
}
fn channel() -> (Client, tokio::io::DuplexStream) {
    let (a,b) = tokio::io::duplex(16*1024); let (ar,aw) = tokio::io::split(a);
    (Client::from_io(ar,aw,protocol::Limits {rpc_timeout:Duration::from_millis(500), ..protocol::Limits::default()}).unwrap(),b)
}
async fn read<R: tokio::io::AsyncBufRead + Unpin>(reader:&mut R) -> Value {
    let mut text=String::new(); assert!(reader.read_line(&mut text).await.unwrap()>0); serde_json::from_str(&text).unwrap()
}
async fn answer<W:tokio::io::AsyncWrite+Unpin>(writer:&mut W,req:&Value,result:Value) {
    writer.write_all(format!("{}\n",json!({"id":req["id"],"result":result})).as_bytes()).await.unwrap();
}
async fn init<R:tokio::io::AsyncBufRead+Unpin,W:tokio::io::AsyncWrite+Unpin>(reader:&mut R,writer:&mut W) {
    let req=read(reader).await;assert_eq!(req["method"],"initialize");answer(writer,&req,json!({"userAgent":"authored peer"})).await;
    assert_eq!(read(reader).await["method"],"initialized");
}
fn settings(source:&SourceSettings)->Value {
    json!({"thread":{"id":"destination"},"cwd":source.cwd,"modelProvider":source.model_provider,"model":source.model,"reasoningEffort":source.reasoning_effort,"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false},"runtimeWorkspaceRoots":[source.cwd]})
}
fn dest(turns:Vec<(&str,TurnStatus)>)->DestinationEvidence {
    DestinationEvidence {thread_id:"destination".into(),archived:false,turns:turns.into_iter().map(|(id,status)|protocol::TurnEvidence{id:id.into(),status}).collect()}
}
#[tokio::test]
async fn real_capsule_barriers_precede_each_authored_rpc_and_terminal_removes_current_pair() {
    let f=Fixture::new();let(client,peer)=channel();let runner=f.runner(client);
    let facts=f.facts.clone();let store=f.store.clone();let source=f.session.source.clone();
    let server=tokio::spawn(async move {
        let (r,mut w)=tokio::io::split(peer);let mut r=BufReader::new(r);init(&mut r,&mut w).await;
        let req=read(&mut r).await;assert_eq!(req["method"],"thread/start");
        assert_eq!(store.current_receipt("source:failed-1").unwrap().state["phase"],"create_reserved");
        *facts.destination.lock().unwrap()=Some(dest(vec![]));answer(&mut w,&req,settings(&source)).await;
        let req=read(&mut r).await;assert_eq!(req["method"],"thread/resume");answer(&mut w,&req,settings(&source)).await;
        let req=read(&mut r).await;assert_eq!(req["method"],"turn/start");assert!(req["params"]["input"][0]["text"].as_str().unwrap().contains("RECOVERY_PREFLIGHT_READY"));
        let state=store.current_receipt("source:failed-1").unwrap().state;assert_eq!(state["phase"],"preparation_reserved");assert_eq!(state["protocol"]["known"]["destinationThreadId"],"destination");
        *facts.destination.lock().unwrap()=Some(dest(vec![("prep",TurnStatus::Completed)]));answer(&mut w,&req,json!({"turn":{"id":"prep","status":"completed"}})).await;
        let req=read(&mut r).await;assert_eq!(req["method"],"thread/resume");answer(&mut w,&req,settings(&source)).await;
        let req=read(&mut r).await;assert_eq!(req["method"],"turn/start");let state=store.current_receipt("source:failed-1").unwrap().state;assert_eq!(state["phase"],"continue_reserved");assert_eq!(state["protocol"]["known"]["preflightTurnId"],"prep");
        assert!(req["params"]["input"][0]["text"].as_str().unwrap().contains("Authored request: inspect the synthetic widget without edits."));
        *facts.destination.lock().unwrap()=Some(dest(vec![("prep",TurnStatus::Completed),("task",TurnStatus::Completed)]));answer(&mut w,&req,json!({"turn":{"id":"task","status":"completed"}})).await;
        let req=read(&mut r).await;assert_eq!(req["method"],"thread/set_name");assert_eq!(store.current_receipt("source:failed-1").unwrap().state["protocol"]["nameAttempted"],true);answer(&mut w,&req,json!({})).await;
        let mut text=String::new();assert_eq!(r.read_line(&mut text).await.unwrap(),0);
    });
    let(outcome,_)=tokio::time::timeout(Duration::from_secs(5),runner.run()).await.unwrap();assert_eq!(outcome,Outcome::Finished);
    server.await.unwrap();assert!(f.store.enumerate_current().unwrap().is_empty());f.dispose();
}
#[tokio::test]
async fn lost_creation_result_restores_as_read_only_not_a_second_new_thread() {
    let f=Fixture::new();let(client,peer)=channel();let runner=f.runner(client);
    let server=tokio::spawn(async move {let(r,mut w)=tokio::io::split(peer);let mut r=BufReader::new(r);init(&mut r,&mut w).await;assert_eq!(read(&mut r).await["method"],"thread/start");});
    let(outcome,ram)=runner.run().await;server.await.unwrap();assert_eq!(outcome,Outcome::Retained);
    assert_eq!(ram.protocol["phase"],"creation_unknown");
    let current=f.store.load("source:failed-1").unwrap();assert_eq!(current.receipt.state["phase"],"uncertain");
    let(session,recovery)=Session::restore(&current.receipt.state,Some(&f.candidate)).unwrap();
    let restored=Runner::new(session,recovery,current.receipt.generation,Some(f.candidate.clone()),Services { store: f.store.clone(), facts: f.facts.clone(), connector: Arc::new(OnceClient(Mutex::new(None))), stop: Stop::new() });
    assert_eq!(restored.run().await.0,Outcome::Retained);f.dispose();
}
#[tokio::test]
async fn explicit_creation_rejection_has_no_active_work_and_does_not_become_permanent_history() {
    let f=Fixture::new();let(client,peer)=channel();let runner=f.runner(client);
    let server=tokio::spawn(async move {
        let(r,mut w)=tokio::io::split(peer);let mut r=BufReader::new(r);init(&mut r,&mut w).await;
        let req=read(&mut r).await;assert_eq!(req["method"],"thread/start");
        w.write_all(format!("{}\n",json!({"id":req["id"],"error":{"code":-32602,"message":"authored settings rejected"}})).as_bytes()).await.unwrap();
        let mut text=String::new();assert_eq!(r.read_line(&mut text).await.unwrap(),0);
    });
    assert_eq!(runner.run().await.0,Outcome::Finished);
    server.await.unwrap();assert!(f.store.enumerate_current().unwrap().is_empty());f.dispose();
}

#[tokio::test]
async fn unrelated_destination_work_prevents_terminal_cleanup_even_if_known_task_completed() {
    let f=Fixture::new();let(client,_peer)=channel();let mut runner=f.runner(client);
    let mut receipt=runner.recovery.receipt();
    receipt["phase"]="continuation_accepted".into();receipt["known"]=json!({"destinationThreadId":"destination","preflightTurnId":"prep","continuationTurnId":"task"});
    runner.recovery=Recovery::restore(runner.session.source.clone(),&receipt).unwrap();
    runner.session.update(&runner.recovery).unwrap();
    *f.facts.destination.lock().unwrap()=Some(dest(vec![("task",TurnStatus::Completed),("unrelated",TurnStatus::Completed)]));
    assert_eq!(runner.run().await.0,Outcome::Retained);
    assert_eq!(f.store.enumerate_current().unwrap().len(),1);f.dispose();
}

#[test]
fn canceled_after_level21_encoding_has_no_late_checkpoint_publication() {
    use std::sync::atomic::AtomicUsize;
    let f=Fixture::new();let checks=AtomicUsize::new(0);
    let result=f.store.create_if("canceled:turn",json!({"authored":"static checkpoint"}),||checks.fetch_add(1,Ordering::SeqCst)==0);
    assert!(result.unwrap_err().contains("canceled before publication"));
    assert_eq!(checks.load(Ordering::SeqCst),2);
    assert_eq!(f.store.enumerate_current().unwrap().len(),1);
    assert!(f.store.load("canceled:turn").is_err());f.dispose();
}

#[tokio::test]
async fn sealed_preparation_and_task_reservations_never_replay_after_owner_restart() {
    for phase in ["preflight_reserved","continuation_reserved"] {
        let f=Fixture::new();
        let mut receipt=f.session.protocol.clone();receipt["phase"]=phase.into();
        receipt["known"]=json!({"destinationThreadId":"destination","preflightTurnId":if phase=="continuation_reserved" {json!("prep")}else{Value::Null},"continuationTurnId":null});
        let recovery=Recovery::restore(f.session.source.clone(),&receipt).unwrap();let mut session=f.session.clone();
        let state=session.update(&recovery).unwrap();f.store.replace_receipt("source:failed-1",1,state).unwrap();
        *f.facts.destination.lock().unwrap()=Some(dest(if phase=="continuation_reserved" {vec![("prep",TurnStatus::Completed)]}else{vec![]}));
        let current=f.store.load("source:failed-1").unwrap();let(session,recovery)=Session::restore(&current.receipt.state,Some(&f.candidate)).unwrap();
        let runner=Runner::new(session,recovery,current.receipt.generation,Some(f.candidate.clone()),Services { store: f.store.clone(), facts: f.facts.clone(), connector: Arc::new(OnceClient(Mutex::new(None))), stop: Stop::new() });
        assert_eq!(runner.run().await.0,Outcome::Retained);
        assert_eq!(f.store.current_receipt("source:failed-1").unwrap().generation,current.receipt.generation,"unchanged read-only recovery does not write a poll");f.dispose();
    }
}

#[tokio::test]
async fn review_during_initialize_is_sealed_for_restored_created_and_prepared_work() {
    for prepared in [false, true] {
        let f = Fixture::new();
        let mut value = f.session.protocol.clone();
        value["phase"] = json!(if prepared { "preflight_completed" } else { "created" });
        value["known"] = json!({"destinationThreadId":"destination", "preflightTurnId": if prepared { json!("prep") } else { Value::Null }, "continuationTurnId":null});
        let recovery = Recovery::restore(f.session.source.clone(), &value).unwrap();
        let mut session = f.session.clone();
        let state = session.update(&recovery).unwrap();
        f.store.replace_receipt("source:failed-1", 1, state).unwrap();
        *f.facts.destination.lock().unwrap() = Some(dest(if prepared { vec![("prep", TurnStatus::Completed)] } else { vec![] }));
        let current = f.store.load("source:failed-1").unwrap();
        let (session, recovery) = Session::restore(&current.receipt.state, Some(&f.candidate)).unwrap();
        let (client, peer) = channel();
        let runner = Runner::new(session, recovery, current.receipt.generation, Some(f.candidate.clone()), Services {
            store: f.store.clone(), facts: f.facts.clone(), connector: Arc::new(OnceClient(Mutex::new(Some(client)))), stop: Stop::new() });
        let server = tokio::spawn(async move {
            let (r, mut w) = tokio::io::split(peer);
            let mut r = BufReader::new(r);
            assert_eq!(read(&mut r).await["method"], "initialize");
            w.write_all(format!("{}\n", json!({"id":902,"method":"item/tool/requestUserInput","params":{}})).as_bytes()).await.unwrap();
            assert_eq!(read(&mut r).await["error"]["code"], -32000);
            let mut text = String::new();
            assert_eq!(r.read_line(&mut text).await.unwrap(), 0, "initialization review must not generate work");
        });
        let (outcome, ram) = runner.run().await;
        server.await.unwrap();
        assert_eq!(outcome, Outcome::Retained);
        let current = f.store.load("source:failed-1").unwrap();
        assert_eq!(current.receipt.state["protocol"]["phase"], "review", "initialize cannot preserve resumable authority: prepared={prepared}");
        assert_eq!(ram.protocol["phase"], "review");
        let (_, mut recovery) = Session::restore(&current.receipt.state, Some(&f.candidate)).unwrap();
        assert!(recovery.reserve_creation().is_err());
        assert!(recovery.reserve_preflight().is_err());
        assert!(recovery.reserve_continuation(1).is_err());
        f.dispose();
    }
}

#[tokio::test]
async fn review_from_optional_naming_is_sealed_before_retaining_an_active_task() {
    let f = Fixture::new();
    let (client, peer) = channel();
    let runner = f.runner(client);
    let facts = f.facts.clone();
    let source = f.session.source.clone();
    let server = tokio::spawn(async move {
        let (r, mut w) = tokio::io::split(peer);
        let mut r = BufReader::new(r);
        init(&mut r, &mut w).await;
        let req = read(&mut r).await;
        assert_eq!(req["method"], "thread/start");
        *facts.destination.lock().unwrap() = Some(dest(vec![]));
        answer(&mut w, &req, settings(&source)).await;
        let req = read(&mut r).await;
        assert_eq!(req["method"], "thread/resume");
        answer(&mut w, &req, settings(&source)).await;
        let req = read(&mut r).await;
        assert_eq!(req["method"], "turn/start");
        *facts.destination.lock().unwrap() = Some(dest(vec![("prep", TurnStatus::Completed)]));
        answer(&mut w, &req, json!({"turn":{"id":"prep","status":"completed"}})).await;
        let req = read(&mut r).await;
        assert_eq!(req["method"], "thread/resume");
        answer(&mut w, &req, settings(&source)).await;
        let req = read(&mut r).await;
        assert_eq!(req["method"], "turn/start");
        *facts.destination.lock().unwrap() = Some(dest(vec![("prep", TurnStatus::Completed), ("task", TurnStatus::InProgress)]));
        answer(&mut w, &req, json!({"turn":{"id":"task","status":"inProgress"}})).await;
        let req = read(&mut r).await;
        assert_eq!(req["method"], "thread/set_name");
        w.write_all(format!("{}\n", json!({"id":901,"method":"item/tool/requestUserInput","params":{}})).as_bytes()).await.unwrap();
        let rejection = read(&mut r).await;
        assert_eq!(rejection["error"]["code"], -32000);
        let mut text = String::new();
        assert_eq!(r.read_line(&mut text).await.unwrap(), 0, "no new generation after review");
    });
    let (outcome, ram) = runner.run().await;
    server.await.unwrap();
    assert_eq!(outcome, Outcome::Retained);
    let current = f.store.current_receipt("source:failed-1").unwrap();
    assert_eq!(current.state["protocol"]["phase"], "review", "retaining a task cannot discard the observed review transition");
    assert_eq!(ram.protocol["phase"], "review");
    assert_eq!(current.state["protocol"]["known"]["continuationTurnId"], "task");
    f.dispose();
}

#[tokio::test]
async fn actual_windows_receipt_sharing_denial_forbids_unsealed_thread_start() {
    use std::os::windows::fs::OpenOptionsExt;
    let f=Fixture::new();let(client,peer)=channel();let runner=f.runner(client);
    let held=std::fs::OpenOptions::new().read(true).share_mode(1).open(f.receipt_path()).unwrap();
    let server=tokio::spawn(async move {let(r,mut w)=tokio::io::split(peer);let mut r=BufReader::new(r);init(&mut r,&mut w).await;let mut text=String::new();assert_eq!(r.read_line(&mut text).await.unwrap(),0,"no mutating request after failed seal");});
    assert_eq!(runner.run().await.0,Outcome::Retained);server.await.unwrap();
    assert_eq!(f.store.current_receipt("source:failed-1").unwrap().state,json!({"phase":"unclaimed"}));drop(held);f.dispose();
}
