//! Every byte of source data in this suite is authored; never discover CODEX_HOME.
use super::*;
use rusqlite::params;
use std::fs;

struct Fixture {
    home: PathBuf,
    logs: Connection,
    _cleanup: FixtureDir,
}
struct FixtureDir(PathBuf);
impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl Fixture {
    fn new() -> Self {
        let scratch = std::env::var_os("TMPDIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let home = scratch.join(format!(
            "souffle-observer-authored-{}",
            crate::codex::random_id().unwrap()
        ));
        fs::create_dir(&home).unwrap();
        let logs = Connection::open(home.join("logs_2.sqlite")).unwrap();
        logs.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE logs(id INTEGER PRIMARY KEY,ts REAL,thread_id TEXT,feedback_log_body TEXT,level TEXT,target TEXT);").unwrap();
        let cleanup = FixtureDir(home.clone());
        Self {
            home,
            logs,
            _cleanup: cleanup,
        }
    }
    fn log(&self, thread: &str, turn: Option<&str>, level: &str, target: &str, message: &str) {
        let body = format!(
            "{} {}",
            turn.map(|v| format!("turn_id={v}")).unwrap_or_default(),
            message
        );
        self.logs.execute("INSERT INTO logs(ts,thread_id,feedback_log_body,level,target) VALUES(1700000000,?1,?2,?3,?4)",params![thread,body,level,target]).unwrap();
    }
}
impl Fixture {
    fn sources(&self) -> (Connection, Connection, Connection) {
        let state = Connection::open(self.home.join("state_5.sqlite")).unwrap();
        let history = Connection::open(self.home.join("thread_history_1.sqlite")).unwrap();
        let goals = Connection::open(self.home.join("goals_1.sqlite")).unwrap();
        state.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE threads(id TEXT PRIMARY KEY,title TEXT,cwd TEXT,model TEXT,model_provider TEXT,reasoning_effort TEXT,archived INTEGER,project_id TEXT,sandbox_policy TEXT,approval_mode TEXT,history_mode TEXT,thread_source TEXT,rollout_path TEXT); CREATE TABLE thread_spawn_edges(parent_thread_id TEXT,child_thread_id TEXT);").unwrap();
        history.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE thread_turns(thread_id TEXT,turn_id TEXT,status TEXT,rollout_ordinal INTEGER,started_at,completed_at); CREATE TABLE thread_items(thread_id TEXT,turn_id TEXT,item_id TEXT,item_type TEXT,item_json TEXT,rollout_ordinal INTEGER,created_at_ms INTEGER);").unwrap();
        goals.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE thread_goals(thread_id TEXT PRIMARY KEY,status TEXT);").unwrap();
        (state, history, goals)
    }
    fn thread(&self, db: &Connection, id: &str) {
        db.execute("INSERT INTO threads(id,title,cwd,model,model_provider,reasoning_effort,archived,sandbox_policy,approval_mode,history_mode) VALUES(?1,'Authored task',?2,'authored-model','authored-provider','high',0,'{\"type\":\"workspace-write\",\"network_access\":false}','never','paginated')",params![id,self.home.to_str().unwrap()]).unwrap();
    }
    fn incident(&self, thread: &str, turn: &str) -> (Monitor, Incident) {
        let mut m = Monitor::new(&self.home).unwrap();
        assert!(m.poll().unwrap().is_empty());
        self.log(thread, Some(turn), "ERROR", "codex_core::session", TRIGGER);
        let incident = m.poll().unwrap().remove(0);
        (m, incident)
    }
}
fn turn(db: &Connection, thread: &str, turn: &str, status: &str, ordinal: i64, started: i64) {
    db.execute("INSERT INTO thread_turns(thread_id,turn_id,status,rollout_ordinal,started_at) VALUES(?1,?2,?3,?4,?5)",params![thread,turn,status,ordinal,started]).unwrap();
}

#[test]
fn poll_idle_seen_defers_clone_and_expires_only_on_success() {
    let f = Fixture::new();
    let mut m = Monitor::new(&f.home).unwrap();
    m.poll_at(0).unwrap();
    m.seen.insert("retained:turn".into(), Seen {
        count: 7, alerted: true, last_alert: 0, last_seen: WEEK_MS,
    });
    m.seen.insert("expired:turn".into(), Seen {
        count: 1, alerted: true, last_alert: 0, last_seen: 0,
    });
    let retained = m.seen.get_key_value("retained:turn").unwrap().0.as_ptr();
    assert!(m.poll_at(WEEK_MS + 1).unwrap().is_empty());
    assert!(!m.seen.contains_key("expired:turn"));
    assert_eq!(m.seen["retained:turn"].count, 7);
    assert_eq!(m.seen.get_key_value("retained:turn").unwrap().0.as_ptr(), retained,
        "idle success must retain the existing key allocation, not clone the debounce map");
}

#[test]
fn poll_failed_late_row_preserves_seen_and_cursor() {
    let f = Fixture::new();
    let mut m = Monitor::new(&f.home).unwrap();
    m.poll_at(0).unwrap();
    m.seen.insert("expired:turn".into(), Seen {
        count: 3, alerted: true, last_alert: 0, last_seen: 0,
    });
    let before_cursor = m.cursor;
    let before_identity = m.identity.clone();
    let before_key = m.seen.keys().next().unwrap().as_ptr();
    f.log("source", Some("turn"), "ERROR", "codex_core::session", TRIGGER);
    f.log(&"x".repeat(102), Some("turn"), "ERROR", "codex_core::session", TRIGGER);
    assert_eq!(m.poll_at(WEEK_MS + 1).unwrap_err().0, "incident_ids_too_large");
    assert_eq!(m.cursor, before_cursor);
    assert_eq!(m.identity, before_identity);
    assert_eq!(m.seen.len(), 1);
    assert_eq!(m.seen["expired:turn"].count, 3);
    assert_eq!(m.seen.keys().next().unwrap().as_ptr(), before_key);
    f.logs.execute("DELETE FROM logs WHERE id=2", []).unwrap();
    let incidents = m.poll_at(WEEK_MS + 1).unwrap();
    assert_eq!(incidents.len(), 1);
    assert_eq!(incidents[0].occurrences, 1, "failed batch must not increment new keys");
    assert!(!m.seen.contains_key("expired:turn"));
}

#[test]
fn poll_capacity_error_rolls_back_prior_rows_and_expiry_boundary() {
    let f = Fixture::new();
    let mut m = Monitor::new(&f.home).unwrap();
    m.poll_at(0).unwrap();
    for n in 0..SEEN_LIMIT {
        m.seen.insert(format!("source-{n}:turn"), Seen {
            count: 1, alerted: true, last_alert: 0, last_seen: 0,
        });
    }
    f.log("source-0", Some("turn"), "ERROR", "codex_core::session", TRIGGER);
    f.log("new-source", Some("turn"), "ERROR", "codex_core::session", TRIGGER);
    assert_eq!(m.poll_at(WEEK_MS).unwrap_err().0, "observer_capacity");
    assert_eq!(m.cursor, Some(0));
    assert_eq!(m.seen.len(), SEEN_LIMIT);
    assert_eq!(m.seen["source-0:turn"].count, 1);
    let incidents = m.poll_at(WEEK_MS + 1).unwrap();
    assert_eq!(incidents.len(), 2);
    assert_eq!(m.seen.len(), 2);
}


#[test]
fn owned_candidate_parse_matches_borrowed_validation() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(&history, "source", "request", "userMessage", "Authored 中 😃 é", 1);
    let (m, incident) = f.incident("source", "turn-1");
    let sealed = m.export(&incident).unwrap();
    let valid = sealed.to_json();
    assert_eq!(RecoveryCandidate::from_json(&valid).unwrap(), sealed);
    let mut cases = vec![valid.clone()];
    for (path, value) in [
        (vec!["version"], serde_json::json!(2)),
        (vec!["eventKey"], serde_json::json!("wrong")),
        (vec!["incident", "occurrences"], serde_json::json!(0)),
        (vec!["checkpoint", "markdownSha256"], serde_json::json!("wrong")),
        (vec!["checkpoint", "requestCount"], serde_json::json!(999)),
        (vec!["checkpoint", "sourceThreadIds"], serde_json::json!(["other"])),
        (vec!["unknown"], Value::Null),
    ] {
        let mut malformed = valid.clone();
        let mut target = &mut malformed;
        for key in &path[..path.len() - 1] { target = &mut target[*key]; }
        target[*path.last().unwrap()] = value;
        cases.push(malformed);
    }
    for value in cases {
        let borrowed = RecoveryCandidate::from_json(&value);
        let owned = RecoveryCandidate::from_owned_json(value);
        assert_eq!(owned, borrowed, "owned parser must share exact binding/checkpoint errors");
    }
    let mut owned = valid;
    let markdown = owned["checkpoint"]["markdown"].as_str().unwrap().as_ptr();
    let parsed = RecoveryCandidate::from_owned_json(std::mem::take(&mut owned)).unwrap();
    assert_eq!(parsed.checkpoint.unwrap().markdown.as_ptr(), markdown,
        "owned JSON parser must move immutable checkpoint strings, not clone them");
}

#[test]
fn source_projection_matches_full_revalidation_without_checkpoint_copy() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(&history, "source", "request", "userMessage", "Authored task 中 😃", 1);
    let (mut m, incident) = f.incident("source", "turn-1");
    let sealed = m.export(&incident).unwrap();
    let compare = |m: &Monitor, candidate: &RecoveryCandidate| {
        let full = m.revalidate(candidate);
        let projection = m.revalidate_source(candidate);
        match (full, projection) {
            (Ok(full), Ok(source)) => {
                assert_eq!(source.status, full.status);
                assert_eq!(source.reason, full.reason);
                assert_eq!(source.source, full.source);
                assert_eq!(full.checkpoint.is_some(), full.status == Eligibility::Eligible);
            }
            (Err(full), Err(source)) => assert_eq!(source, full),
            _ => panic!("full/projection authorization mismatch"),
        }
    };
    compare(&m, &sealed);
    let mut bad = sealed.clone();
    bad.checkpoint.as_mut().unwrap().markdown.push('x');
    compare(&m, &bad);
    assert_eq!(m.revalidate_source(&bad).err().unwrap().0, "checkpoint_source_mismatch");
    let mut empty = sealed.clone();
    let checkpoint = empty.checkpoint.as_mut().unwrap();
    checkpoint.sources[0].requests.clear();
    checkpoint.request_count = 0;
    compare(&m, &empty);
    assert_eq!(m.revalidate_source(&empty).unwrap().status, Eligibility::NeedsReview);
    state.execute("UPDATE threads SET model='changed-model'", []).unwrap();
    compare(&m, &sealed);
    assert_eq!(m.revalidate_source(&sealed).err().unwrap().0, "source_settings_changed");
    state.execute("UPDATE threads SET model='authored-model'", []).unwrap();
    f.thread(&state, "parent");
    turn(&history, "parent", "parent-turn", "failed", 1, 1699999800);
    state.execute("INSERT INTO thread_spawn_edges VALUES('parent','source')", []).unwrap();
    compare(&m, &sealed);
    assert!(m.revalidate_source(&sealed).is_err(), "fresh ancestry changes must not be cached");
    m.set_policy(ObserverPolicy { enabled: false, ..Default::default() }).unwrap();
    compare(&m, &sealed);
    assert_eq!(m.revalidate_source(&sealed).unwrap().status, Eligibility::Disabled);
    compare(&m, &bad);
    assert!(m.revalidate_source(&bad).is_err(), "even disabled projections validate sealed integrity");
}


#[test]
fn schema_layout_is_reused_only_within_source_snapshot() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    let db = SourceDb::open(&f.home).unwrap();
    assert_eq!(db.meta("source").unwrap().unwrap().model.as_deref(), Some("authored-model"));
    assert_eq!(db.latest("source").unwrap().unwrap().id, "turn-1");
    let state_steps = db.state._budget.get();
    let history_steps = db.history._budget.get();
    for _ in 0..32 {
        assert!(db.meta("source").unwrap().is_some());
        assert!(db.latest("source").unwrap().is_some());
    }
    assert!(db.state._budget.get() >= state_steps);
    assert!(db.history._budget.get() >= history_steps);
    state.execute_batch("ALTER TABLE threads DROP COLUMN model; ALTER TABLE threads DROP COLUMN reasoning_effort;").unwrap();
    history.execute_batch("ALTER TABLE thread_turns DROP COLUMN started_at; UPDATE thread_turns SET status='completed';").unwrap();
    assert_eq!(db.meta("source").unwrap().unwrap().model.as_deref(), Some("authored-model"));
    assert_eq!(db.latest("source").unwrap().unwrap().status, "failed", "snapshot must not refresh in place");
    let fresh = SourceDb::open(&f.home).unwrap();
    let meta = fresh.meta("source").unwrap().unwrap();
    assert!(meta.model.is_none());
    assert!(meta.effort.is_none());
    let latest = fresh.latest("source").unwrap().unwrap();
    assert_eq!(latest.status, "completed", "fresh read-only snapshot must see committed WAL rows");
    assert!(latest.started.is_none());
    drop(db);
    drop(fresh);
    state.execute_batch("ALTER TABLE threads ADD COLUMN model TEXT; UPDATE threads SET model='fresh-model';").unwrap();
    assert_eq!(SourceDb::open(&f.home).unwrap().meta("source").unwrap().unwrap().model.as_deref(), Some("fresh-model"));
    state.execute_batch("ALTER TABLE threads RENAME TO hidden_threads; CREATE VIEW threads AS SELECT * FROM hidden_threads;").unwrap();
    assert!(SourceDb::open(&f.home).is_err(), "cached optional decisions never authorize replacement views");
}

#[test]
fn cached_queries_preserve_read_only_policy_and_transaction_budgets() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    let db = SourceDb::open(&f.home).unwrap();
    for (pragma, expected) in [("query_only", 1), ("temp_store", 2), ("trusted_schema", 0)] {
        assert_eq!(db.state.query_row(&format!("PRAGMA {pragma}"), [], |r| r.get::<_, i64>(0)).unwrap(), expected);
    }
    assert!(db.state.execute("UPDATE threads SET title='forbidden'", []).is_err());
    assert!(db.meta("source").unwrap().is_some());
    db.state._budget.set(20_000);
    let denied = sql(db.state.query_row("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<10000) SELECT sum(x) FROM n", [], |r| r.get::<_, i64>(0)));
    assert_eq!(denied.unwrap_err().0, "source_schema_or_read_unavailable");
    assert!(db.state._budget.get() > 20_000, "query caching must not reset the shared instruction budget");
    let fresh = SourceDb::open(&f.home).unwrap();
    assert!(fresh.meta("source").unwrap().is_some(), "only a new transaction gets a fresh budget");
    state.execute("UPDATE threads SET title=?1", ["x".repeat(1024 * 1024 + 1)]).unwrap();
    assert!(SourceDb::open(&f.home).unwrap().meta("source").is_err(), "length cap survives prepare reuse");
}

#[test]
fn poll_identity_change_preserves_staged_seen_and_cursor() {
    let f = Fixture::new();
    let mut m = Monitor::new(&f.home).unwrap();
    m.poll_at(0).unwrap();
    m.seen.insert("expired:turn".into(), Seen {
        count: 9, alerted: true, last_alert: 0, last_seen: 0,
    });
    let cursor = m.cursor;
    let identity = m.identity.clone();
    f.log("source", Some("turn"), "ERROR", "codex_core::session", TRIGGER);
    for fail_read in [false, true] {
        let mut reads = 0;
        let error = m.poll_at_with_identity(WEEK_MS + 1, |path| {
            reads += 1;
            let actual = db_identity(path)?;
            if reads == 1 { return Ok(actual); }
            if fail_read { Err(ObserverError("source_identity_unavailable")) }
            else { Ok(DbIdentity(actual.0, actual.1 ^ 1, actual.2)) }
        }).unwrap_err();
        assert_eq!(reads, 2);
        assert_eq!(error.0, if fail_read {"source_identity_unavailable"} else {"source_database_changed"});
        assert_eq!(m.cursor, cursor);
        assert_eq!(m.identity, identity);
        assert_eq!(m.seen.len(), 1);
        assert_eq!(m.seen["expired:turn"].count, 9);
    }
    assert_eq!(m.poll_at(WEEK_MS + 1).unwrap()[0].occurrences, 1);
    assert!(!m.seen.contains_key("expired:turn"));
}

#[test]
fn source_eligibility_tracks_latest_goals_active_descendants_and_policy() {
    let f = Fixture::new();
    let (state, history, goals) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    let (mut m, incident) = f.incident("source", "turn-1");
    let eligible = m.assess(&incident).unwrap();
    assert_eq!(
        eligible.status,
        Eligibility::Eligible,
        "valid never policy must permit auto, not an every-case review stub"
    );
    assert_eq!(eligible.source.unwrap().model_provider, "authored-provider");
    for goal in [
        "paused",
        "blocked",
        "usage_limited",
        "budget_limited",
        "complete",
        "canceled",
        "cancelled",
    ] {
        goals
            .execute(
                "INSERT OR REPLACE INTO thread_goals VALUES('source',?1)",
                [goal],
            )
            .unwrap();
        let result = m.assess(&incident).unwrap();
        assert_eq!(result.status, Eligibility::Resolved);
        assert_eq!(result.reason.as_deref(), Some("source_goal_inactive"));
    }
    goals
        .execute("UPDATE thread_goals SET status='mystery'", [])
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_goal_unknown")
    );
    goals
        .execute("UPDATE thread_goals SET status='active'", [])
        .unwrap();
    f.thread(&state, "child");
    state
        .execute(
            "INSERT INTO thread_spawn_edges VALUES('source','child')",
            [],
        )
        .unwrap();
    turn(&history, "child", "child-turn", "inProgress", 1, 1699999950);
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_children_active")
    );
    history
        .execute("DELETE FROM thread_turns WHERE thread_id='child'", [])
        .unwrap();
    turn(&history, "source", "turn-2", "failed", 2, 1700000010);
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_superseded")
    );
    history
        .execute("DELETE FROM thread_turns WHERE turn_id='turn-2'", [])
        .unwrap();
    history
        .execute(
            "UPDATE thread_turns SET status='interrupted' WHERE thread_id='source'",
            [],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("interrupted_not_authorized")
    );
    let mut policy = ObserverPolicy::default();
    policy
        .authorized_interrupted_events
        .insert("source:other-turn".into());
    m.set_policy(policy.clone()).unwrap();
    assert_eq!(m.assess(&incident).unwrap().status, Eligibility::Pending);
    policy
        .authorized_interrupted_events
        .insert(incident.event_id.clone());
    m.set_policy(policy.clone()).unwrap();
    assert_eq!(m.assess(&incident).unwrap().status, Eligibility::Eligible);
    policy.enabled = false;
    m.set_policy(policy).unwrap();
    assert_eq!(m.assess(&incident).unwrap().status, Eligibility::Disabled);
}

#[test]
fn worker_incident_uses_authoritative_stopped_root_not_new_parent_work() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    for id in ["root", "worker"] {
        f.thread(&state, id);
    }
    state
        .execute("INSERT INTO thread_spawn_edges VALUES('root','worker')", [])
        .unwrap();
    turn(&history, "root", "root-turn", "failed", 1, 1699999800);
    turn(&history, "worker", "worker-turn", "failed", 1, 1699999900);
    let (m, incident) = f.incident("worker", "worker-turn");
    let result = m.assess(&incident).unwrap();
    assert_eq!(result.status, Eligibility::Eligible);
    assert_eq!(result.source.unwrap().thread_id, "root");
    assert_eq!(result.evidence_chain, vec!["worker", "root"]);
    history
        .execute(
            "UPDATE thread_turns SET started_at=1700000001 WHERE thread_id='root'",
            [],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("root_superseded")
    );
    history
        .execute(
            "UPDATE thread_turns SET started_at=NULL WHERE thread_id='root'",
            [],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("root_turn_timing_unavailable")
    );
    f.thread(&state, "other");
    state
        .execute(
            "INSERT INTO thread_spawn_edges VALUES('other','worker')",
            [],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap_err().0,
        "ambiguous_source_ancestry"
    );
}

#[test]
fn permission_subset_retains_full_access_managed_read_and_interactive_review() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    let (m, incident) = f.incident("source", "turn-1");
    state
        .execute(
            "UPDATE threads SET sandbox_policy='{\"type\":\"disabled\"}'",
            [],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident)
            .unwrap()
            .source
            .unwrap()
            .permissions
            .sandbox_mode,
        "danger-full-access"
    );
    for approval in ["on-request", "untrusted"] {
        state
            .execute("UPDATE threads SET approval_mode=?1", [approval])
            .unwrap();
        let result = m.assess(&incident).unwrap();
        assert_eq!(result.status, Eligibility::NeedsReview);
        assert_eq!(result.source.unwrap().permissions.approval_policy, approval);
    }
    let managed = serde_json::json!({"type":"managed","file_system":{"type":"restricted","entries":[{"path":{"type":"special","value":{"kind":"root"}},"access":"read"}]},"network":"restricted"});
    assert_eq!(
        normalize_permissions(&managed, "never")
            .unwrap()
            .sandbox_mode,
        "read-only"
    );
    let mut denied = managed.clone();
    denied["file_system"]["entries"][0]["access"] = "deny".into();
    assert_eq!(
        normalize_permissions(&denied, "never").unwrap_err().0,
        "source_permissions_unsupported"
    );
    assert!(normalize_permissions(
        &serde_json::json!({"type":"workspace-write","arbitrary":true}),
        "never"
    )
    .is_err());
    assert!(normalize_permissions(
        &serde_json::json!({"type":"workspace-write","network_access":false,"networkAccess":true}),
        "never"
    )
    .is_err());
    assert!(normalize_permissions(&managed, "on-failure").is_err());
}

#[test]
fn export_is_ready_redacted_plaintext_only_and_json_bound() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    for (id, kind, item, ordinal) in [
        (
            "env",
            "userMessage",
            serde_json::json!({"type":"userMessage","content":[{"type":"text","text":"<environment_context>authored system envelope"}]}),
            0,
        ),
        (
            "user",
            "userMessage",
            serde_json::json!({"type":"userMessage","content":[{"type":"text","text":"Authored original request Bearer pretend-token-123 api_key=pretendkey12345 sk-abcdefghijklmnop gAAAAA0123456789012345678901234567890123456789"}]}),
            1,
        ),
        (
            "tool",
            "commandExecution",
            serde_json::json!({"type":"commandExecution","output":"TOOL_OUTPUT_MUST_NOT_EXPORT"}),
            2,
        ),
        (
            "reason",
            "reasoning",
            serde_json::json!({"type":"reasoning","text":"REASONING_MUST_NOT_EXPORT"}),
            3,
        ),
        (
            "agent",
            "agentMessage",
            serde_json::json!({"type":"agentMessage","text":"Authored reported progress to verify."}),
            4,
        ),
    ] {
        history
            .execute(
                "INSERT INTO thread_items VALUES('source','turn-1',?1,?2,?3,?4,1700000000000)",
                params![id, kind, item.to_string(), ordinal],
            )
            .unwrap();
    }
    let (m, incident) = f.incident("source", "turn-1");
    let candidate = m.export(&incident).unwrap();
    assert_eq!(candidate.status, Eligibility::Eligible);
    let checkpoint = candidate
        .checkpoint
        .as_ref()
        .expect("eligible plaintext recovery requires a real bounded checkpoint");
    assert!(checkpoint.markdown.contains("Authored original request"));
    assert!(checkpoint.markdown.contains("Bearer [REDACTED]"));
    for excluded in [
        "TOOL_OUTPUT_MUST_NOT_EXPORT",
        "REASONING_MUST_NOT_EXPORT",
        "pretend-token-123",
        "pretendkey12345",
        "sk-abcdefghijklmnop",
        "gAAAAA0123456789",
        "authored system envelope",
    ] {
        assert!(
            !checkpoint.markdown.contains(excluded),
            "excluded {excluded}"
        );
    }
    assert_eq!(
        RecoveryCandidate::from_json(&candidate.to_json()).unwrap(),
        candidate
    );
    assert_eq!(Incident::from_json(&incident.to_json()).unwrap(), incident);
    let mut wrong = candidate.to_json();
    wrong["eventId"] = "other:turn-1".into();
    assert!(RecoveryCandidate::from_json(&wrong).is_err());
}

#[test]
fn poll_filters_generic_wrong_target_wrong_level_and_debounces_exact_ids() {
    let f = Fixture::new();
    let mut m = Monitor::new(&f.home).unwrap();
    assert!(m.poll_at(1000).unwrap().is_empty());
    for (level, target, message) in [
        ("WARN", "codex_core::session", "context window exceeded"),
        (
            "ERROR",
            "codex_core::responses_retry",
            "session limit reached 429",
        ),
        ("WARN", "other::session", TRIGGER),
        ("INFO", "codex_core::session", TRIGGER),
        ("warn", "codex_core::session", TRIGGER),
        ("ERROR", "tool_output", &format!("quoted prose: {TRIGGER}")),
    ] {
        f.log("negative", Some("negative-turn"), level, target, message);
    }
    assert!(m.poll_at(2000).unwrap().is_empty());
    f.log(
        "source",
        Some("stable-turn"),
        "WARN",
        "codex_core::session",
        TRIGGER,
    );
    f.log(
        "source",
        Some("stable-turn"),
        "ERROR",
        "codex_core::responses_retry",
        TRIGGER,
    );
    let alerts = m.poll_at(3000).unwrap();
    assert_eq!(alerts.len(), 1);
    assert_eq!(alerts[0].occurrences, 1);
    f.log(
        "source",
        Some("stable-turn"),
        "ERROR",
        "codex_core::session",
        TRIGGER,
    );
    assert!(
        m.poll_at(90000).unwrap().is_empty(),
        "stable turn never re-alerts within live retention"
    );
    f.log("missing", None, "WARN", "codex_core::session", TRIGGER);
    let unknown = m.poll_at(100000).unwrap();
    assert_eq!(unknown.len(), 1);
    assert!(unknown[0].turn_id.is_none());
    assert_eq!(
        m.assess(&unknown[0]).unwrap().reason.as_deref(),
        Some("incident_ids_unavailable")
    );
    f.log("missing", None, "WARN", "codex_core::session", TRIGGER);
    assert!(m.poll_at(100001).unwrap().is_empty());
    f.log("missing", None, "WARN", "codex_core::session", TRIGGER);
    assert_eq!(m.poll_at(160001).unwrap().len(), 1);
}

#[test]
fn replacement_and_max_rollback_baseline_but_explicit_existing_can_scan() {
    let f = Fixture::new();
    f.log(
        "old",
        Some("old-turn"),
        "WARN",
        "codex_core::session",
        TRIGGER,
    );
    let mut m = Monitor::new(&f.home).unwrap();
    assert!(m.poll().unwrap().is_empty());
    let mut existing = Monitor::with_existing(&f.home, true).unwrap();
    assert_eq!(existing.poll().unwrap()[0].event_id, "old:old-turn");
    let replacement = f.home.join("replacement.sqlite");
    let replacement_db = Connection::open(&replacement).unwrap();
    replacement_db.execute_batch("CREATE TABLE logs(id INTEGER PRIMARY KEY,ts REAL,thread_id TEXT,feedback_log_body TEXT,level TEXT,target TEXT);").unwrap();
    replacement_db
        .execute(
            "INSERT INTO logs VALUES(100,1700000000,'replaced',?1,'ERROR','codex_core::session')",
            [format!("turn_id=replaced-turn {TRIGGER}")],
        )
        .unwrap();
    drop(replacement_db);
    // Owned fixture writer closes before source file replacement on Windows.
    f.logs
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    let Fixture {
        home,
        logs,
        _cleanup,
    } = f;
    drop(logs);
    fs::rename(home.join("logs_2.sqlite"), home.join("previous.sqlite")).unwrap();
    fs::rename(replacement, home.join("logs_2.sqlite")).unwrap();
    assert!(
        m.poll().unwrap().is_empty(),
        "replacement with higher MAX must still baseline"
    );
    let writer = Connection::open(home.join("logs_2.sqlite")).unwrap();
    writer
        .execute(
            "INSERT INTO logs VALUES(101,1700000000,'fresh',?1,'ERROR','codex_core::session')",
            [format!("turn.id='fresh-turn' {TRIGGER}")],
        )
        .unwrap();
    assert_eq!(m.poll().unwrap()[0].event_id, "fresh:fresh-turn");
    writer.execute("DELETE FROM logs WHERE id>100", []).unwrap();
    assert!(
        m.poll().unwrap().is_empty(),
        "same inode MAX rollback baselines"
    );
}

#[test]
fn batches_do_not_drop_backlogged_matching_rows() {
    let f = Fixture::new();
    let mut m = Monitor::new(&f.home).unwrap();
    assert!(m.poll().unwrap().is_empty());
    for i in 0..600 {
        f.log(
            &format!("source-{i}"),
            Some("turn-1"),
            "WARN",
            "codex_core::session",
            TRIGGER,
        );
    }
    let mut events = Vec::new();
    for expected in [256, 256, 88] {
        let batch = m.poll().unwrap();
        assert_eq!(batch.len(), expected);
        events.extend(batch.into_iter().map(|v| v.event_id));
    }
    events.sort();
    events.dedup();
    assert_eq!(events.len(), 600);
    assert!(m.poll().unwrap().is_empty());
}

#[test]
fn unsupported_schema_absent_history_and_source_negatives_fail_closed() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    let (m, incident) = f.incident("source", "turn-1");
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_turn_missing")
    );
    turn(&history, "source", "turn-1", "completed", 1, 1699999900);
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_completed")
    );
    history
        .execute("UPDATE thread_turns SET status='inProgress'", [])
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_active")
    );
    history
        .execute("UPDATE thread_turns SET status='mystery'", [])
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_turn_unknown")
    );
    history
        .execute("UPDATE thread_turns SET status='failed'", [])
        .unwrap();
    state.execute("UPDATE threads SET archived=1", []).unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_archived")
    );
    state
        .execute("UPDATE threads SET archived=0,cwd='relative-path'", [])
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap_err().0,
        "source_working_directory_unavailable"
    );
    state
        .execute(
            "UPDATE threads SET cwd=?1,reasoning_effort='unknown-effort'",
            [f.home.to_str().unwrap()],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap_err().0,
        "source_reasoning_effort_unavailable"
    );
    state
        .execute("UPDATE threads SET reasoning_effort='high',model=NULL", [])
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap_err().0,
        "source_model_settings_unavailable"
    );
    state
        .execute_batch("ALTER TABLE threads RENAME COLUMN sandbox_policy TO unsupported_policy")
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap_err().0,
        "source_schema_unsupported"
    );
    f.logs
        .execute_batch("ALTER TABLE logs RENAME COLUMN feedback_log_body TO unsupported_body")
        .unwrap();
    assert_eq!(
        Monitor::new(&f.home).unwrap().poll().unwrap_err().0,
        "source_schema_unsupported"
    );
}

fn item(db: &Connection, thread: &str, id: &str, kind: &str, text: &str, ordinal: i64) {
    let value = if USER_TYPES.contains(&kind) {
        serde_json::json!({"type":kind,"content":[{"type":"text","text":text}]})
    } else {
        serde_json::json!({"type":kind,"text":text})
    };
    db.execute(
        "INSERT INTO thread_items VALUES(?1,'turn-1',?2,?3,?4,?5,?6)",
        params![
            thread,
            id,
            kind,
            value.to_string(),
            ordinal,
            1700000000000i64 + ordinal
        ],
    )
    .unwrap();
}

#[test]
fn export_unicode_budgets_prioritize_requests_across_parent_chain() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    for (id, started) in [
        ("root", 1699999700),
        ("parent", 1699999800),
        ("worker", 1699999900),
    ] {
        f.thread(&state, id);
        turn(&history, id, "turn-1", "failed", 1, started);
        for i in 0..16 {
            item(
                &history,
                id,
                &format!("{id}-request-{i}"),
                "userMessage",
                &format!("{id} request {i} {}", "界🦀é".repeat(3000)),
                i,
            );
        }
        for i in 0..150 {
            item(
                &history,
                id,
                &format!("{id}-progress-{i}"),
                "agentMessage",
                &format!("{id} progress {i} {}", "α".repeat(9000)),
                100 + i,
            );
        }
    }
    state
        .execute_batch("INSERT INTO thread_spawn_edges VALUES('root','parent'),('parent','worker')")
        .unwrap();
    let (m, incident) = f.incident("worker", "turn-1");
    let result = m.export(&incident).unwrap();
    let cp = result.checkpoint.as_ref().unwrap();
    assert_eq!(result.status, Eligibility::Eligible);
    assert_eq!(cp.request_count, 6);
    assert_eq!(cp.source_thread_ids, vec!["root", "parent", "worker"]);
    assert!(
        cp.sources.iter().all(|source| source.requests.len() == 2),
        "every ancestor's human objective reserves space before worker progress"
    );
    let chars: usize = cp
        .sources
        .iter()
        .flat_map(|s| s.requests.iter().chain(&s.progress))
        .map(|e| {
            assert!(e.text.chars().count() <= 6000);
            e.text.chars().count()
        })
        .sum();
    assert_eq!(chars, 48000);
    assert!(cp.markdown.contains(OMITTED));
    assert!(cp.sources.iter().flat_map(|s| &s.requests).all(|e| e
        .text
        .contains("[Text truncated for the recovery checkpoint.]")));
    assert!(serde_json::to_vec(cp).unwrap().len() <= 4 * 1024 * 1024);
    assert_eq!(
        cp.to_json()["sourceSettings"],
        result.source.as_ref().unwrap().to_json()
    );
    let mut changed = result.to_json();
    changed["checkpoint"]["turnId"] = "wrong-turn".into();
    assert!(RecoveryCandidate::from_json(&changed).is_err());
    let mut changed = result.to_json();
    changed["checkpoint"]["markdown"] = "changed".into();
    assert!(RecoveryCandidate::from_json(&changed).is_err());
}

#[test]
fn projection_selection_keeps_original_recent_users_and_only_twelve_progress() {
    let f = Fixture::new();
    let (_, history, _) = f.sources();
    for i in 0..20 {
        item(
            &history,
            "source",
            &format!("user-{i}"),
            "userMessage",
            &format!("Authored human {i}"),
            i,
        );
    }
    for i in 0..130 {
        item(
            &history,
            "source",
            &format!("agent-{i}"),
            "agentMessage",
            &format!("Authored report {i}"),
            100 + i,
        );
    }
    // Invalid and tool rows are neither display requests nor progress.
    history.execute("INSERT INTO thread_items VALUES('source','turn-1','malformed','userMessage','not json',1000,1)",[]).unwrap();
    item(
        &history,
        "source",
        "tool",
        "commandExecution",
        "TOOL_EXCLUDED",
        999,
    );
    let db = ReadDb::open(&f.home.join("thread_history_1.sqlite")).unwrap();
    let (requests, progress) = collect_projection(&db, "source").unwrap();
    assert_eq!(requests.len(), 9);
    assert_eq!(requests[0].text, "Authored human 0");
    assert_eq!(requests[1].text, "Authored human 12");
    assert_eq!(requests[8].text, "Authored human 19");
    assert_eq!(progress.len(), 12);
    assert_eq!(progress[0].text, "Authored report 118");
    assert_eq!(progress[11].text, "Authored report 129");
}

#[test]
fn legacy_fallback_is_bounded_display_only_and_rejects_outside_paths() {
    use std::io::Write;
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    fs::create_dir(f.home.join("sessions")).unwrap();
    let rollout = f.home.join("sessions/authored.jsonl");
    let mut file = fs::File::create(&rollout).unwrap();
    for record in [
        serde_json::json!({"type":"event_msg","timestamp":"2023-11-14T22:00:00Z","payload":{"type":"user_message","turn_id":"turn-1","message":"Authored legacy original"}}),
        serde_json::json!({"type":"response_item","payload":{"type":"message","role":"assistant","channel":"analysis","content":[{"type":"output_text","text":"SECRET_REASONING"}]}}),
        serde_json::json!({"type":"response_item","payload":{"type":"function_call_output","output":"SECRET_TOOL_OUTPUT"}}),
        serde_json::json!({"type":"event_msg","payload":{"type":"agent_message","message":"Authored legacy progress"}}),
    ] {
        writeln!(file, "{record}").unwrap();
    }
    // Oversized complete JSON line must not be parsed or poison following lines.
    writeln!(file,"{}",serde_json::json!({"type":"event_msg","payload":{"type":"user_message","message":"OVERSIZED ".repeat(150000)}})).unwrap();
    writeln!(file,"{}",serde_json::json!({"type":"event_msg","payload":{"type":"user_message","message":"Authored latest after oversized"}})).unwrap();
    write!(file,"{{\"type\":\"event_msg\",\"payload\":{{\"type\":\"user_message\",\"message\":\"partial must be ignored").unwrap();
    drop(file);
    state
        .execute(
            "UPDATE threads SET history_mode='legacy',rollout_path=?1",
            [rollout.to_str().unwrap()],
        )
        .unwrap();
    let (m, incident) = f.incident("source", "turn-1");
    let cp = m.export(&incident).unwrap().checkpoint.unwrap();
    assert!(cp.markdown.contains("Authored legacy original"));
    assert!(cp.markdown.contains("Authored latest after oversized"));
    assert!(cp.markdown.contains("Authored legacy progress"));
    for secret in [
        "SECRET_REASONING",
        "SECRET_TOOL_OUTPUT",
        "OVERSIZED",
        "partial must be ignored",
    ] {
        assert!(!cp.markdown.contains(secret));
    }
    let outside = f.home.join("outside.jsonl");
    fs::write(&outside, "authored unselected file").unwrap();
    state
        .execute(
            "UPDATE threads SET rollout_path=?1",
            [outside.to_str().unwrap()],
        )
        .unwrap();
    assert_eq!(
        m.export(&incident).unwrap_err().0,
        "legacy_path_outside_session_storage"
    );
}

#[test]
fn read_only_queries_preserve_database_wal_bytes_and_no_proxy_files() {
    fn files(home: &Path) -> BTreeMap<String, (u64, String)> {
        fs::read_dir(home)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                let name = e.file_name().to_string_lossy().into_owned();
                let b = fs::read(e.path()).unwrap();
                (name, (b.len() as u64, crate::codex::digest(&b)))
            })
            .collect()
    }
    let f = Fixture::new();
    let (state, history, _goals) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(
        &history,
        "source",
        "user",
        "userMessage",
        "Authored task",
        1,
    );
    let (mut m, incident) = f.incident("source", "turn-1");
    // Warm SQLite reader marks before comparing source SHM contents; read-only
    // WAL readers may change shared-memory read locks, but never DB/WAL bytes.
    let _ = m.export(&incident).unwrap();
    let before = files(&f.home);
    for _ in 0..12 {
        assert!(m.poll().unwrap().is_empty());
        assert_eq!(m.export(&incident).unwrap().status, Eligibility::Eligible);
    }
    let after = files(&f.home);
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    for (name, value) in &before {
        if !name.ends_with("-shm") {
            assert_eq!(Some(value), after.get(name), "source file changed {name}");
        }
    }
    let db = ReadDb::open(&f.home.join("state_5.sqlite")).unwrap();
    assert_eq!(
        sql(db.query_row("PRAGMA query_only", [], |r| r.get::<_, i64>(0))).unwrap(),
        1
    );
    assert!(db.execute("UPDATE threads SET archived=1", []).is_err());
    let integrity: String = state
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
}

#[test]
fn no_plaintext_is_review_and_wrong_home_or_adapter_bindings_reject() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    let (m, incident) = f.incident("source", "turn-1");
    assert_eq!(m.home_id(), incident.home_id);
    assert_eq!(
        m.export(&incident).unwrap().reason.as_deref(),
        Some("plaintext_request_unavailable")
    );
    let other = Fixture::new();
    assert_eq!(
        Monitor::new(&other.home)
            .unwrap()
            .assess(&incident)
            .unwrap_err()
            .0,
        "incident_home_mismatch"
    );
    let mut wrong = incident.to_json();
    wrong["turnId"] = "unbound".into();
    assert!(Incident::from_json(&wrong).is_err());
}

#[test]
fn forged_incident_and_sqlite_temporary_spill_are_rejected() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    let (m, incident) = f.incident("source", "turn-1");
    f.logs
        .execute(
            "UPDATE logs SET feedback_log_body='generic context exhaustion' WHERE id=?1",
            [incident.log_id],
        )
        .unwrap();
    assert!(
        m.assess(&incident).is_err(),
        "serialized incident cannot replace authoritative exact-trigger evidence"
    );
    let db = ReadDb::open(&f.home.join("state_5.sqlite")).unwrap();
    let temp: i64 = db.query_row("PRAGMA temp_store", [], |r| r.get(0)).unwrap();
    assert_eq!(
        temp, 2,
        "read-only sort work must never spill plaintext to SQLite temp files"
    );
}

#[test]
fn projection_does_not_invent_original_outside_first_64_candidates() {
    let f = Fixture::new();
    let (_, history, _) = f.sources();
    for i in 0..64 {
        item(
            &history,
            "source",
            &format!("env-{i}"),
            "userMessage",
            "<environment_context>authored envelope",
            i,
        );
    }
    for i in 0..20 {
        item(
            &history,
            "source",
            &format!("request-{i}"),
            "userMessage",
            &format!("Authored request {i}"),
            64 + i,
        );
    }
    let db = ReadDb::open(&f.home.join("thread_history_1.sqlite")).unwrap();
    let (requests, _) = collect_projection(&db, "source").unwrap();
    assert_eq!(
        requests.len(),
        8,
        "source only searches first64 for the original-human exception"
    );
    assert_eq!(requests[0].text, "Authored request 12");
}

#[test]
fn source_revalidation_preserves_checkpoint_and_obeys_later_explicit_disable() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(
        &history,
        "source",
        "request",
        "userMessage",
        "Authored task",
        1,
    );
    let (mut m, incident) = f.incident("source", "turn-1");
    let sealed = m.export(&incident).unwrap();
    assert_eq!(m.revalidate(&sealed).unwrap().checkpoint, sealed.checkpoint);
    state
        .execute("UPDATE threads SET model='changed-model'", [])
        .unwrap();
    assert_eq!(
        m.revalidate(&sealed).unwrap_err().0,
        "source_settings_changed"
    );
    m.set_policy(ObserverPolicy {
        enabled: false,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(m.revalidate(&sealed).unwrap().status, Eligibility::Disabled);
}

#[test]
fn ancestry_cycles_missing_parents_and_export_depth_are_not_silently_truncated() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    for i in 0..9 {
        let id = format!("chat-{i}");
        f.thread(&state, &id);
        turn(&history, &id, "turn-1", "failed", 1, 1699999800 + i);
        if i > 0 {
            state
                .execute(
                    "INSERT INTO thread_spawn_edges VALUES(?1,?2)",
                    params![format!("chat-{}", i - 1), id],
                )
                .unwrap();
        }
    }
    let (m, incident) = f.incident("chat-8", "turn-1");
    assert_eq!(m.assess(&incident).unwrap().status, Eligibility::Eligible);
    assert_eq!(
        m.export(&incident).unwrap().reason.as_deref(),
        Some("checkpoint_ancestry_depth")
    );
    state
        .execute(
            "INSERT INTO thread_spawn_edges VALUES('chat-8','chat-0')",
            [],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap_err().0,
        "invalid_source_ancestry"
    );
    state
        .execute(
            "DELETE FROM thread_spawn_edges WHERE child_thread_id='chat-0'",
            [],
        )
        .unwrap();
    state
        .execute("DELETE FROM threads WHERE id='chat-0'", [])
        .unwrap();
    assert_eq!(m.assess(&incident).unwrap_err().0, "source_parent_missing");
}

#[test]
fn permission_flags_all_supported_sandbox_kinds_and_redaction_literals() {
    for kind in [
        "read_only",
        "workspaceWrite",
        "danger-full-access",
        "disabled",
    ] {
        let p=normalize_permissions(&serde_json::json!({"type":kind,"network_access":true,"writable_roots":["B","A"],"exclude_slash_tmp":true,"exclude_tmpdir_env_var":true}),"never").unwrap();
        assert!(p.network_access && p.exclude_slash_tmp && p.exclude_tmpdir_env_var);
        assert_eq!(p.writable_roots, vec!["A", "B"]);
    }
    for (input, expected) in [
        ("bearer synthetic-token", "Bearer [REDACTED]"),
        ("sk-proj-abcdefghijklmnop", "[REDACTED_API_KEY]"),
        ("'MY_API_KEY' = 'abcdefghijk'", "'MY_API_KEY' = [REDACTED]"),
        ("access-token: abcdefghijk", "access-token: [REDACTED]"),
        (
            "gAAAAA012345678901234567890123456789012345==",
            "[encrypted content omitted]",
        ),
        ("Authored harmless text 🦀", "Authored harmless text 🦀"),
    ] {
        assert_eq!(redact(input), expected);
    }
    let plan = serde_json::json!({"type":"planUpdate","explanation":"Authored plan","plan":[{"step":"one","status":"completed"},{"step":"two","status":"unexpected"}]});
    assert_eq!(
        item_text(&plan),
        "Authored plan\n[completed] one\n[pending] two"
    );
}

#[test]
fn redaction_source_unicode_whitespace_literals() {
    // Literal expectations from the selected Python Unicode \s grammar, not
    // computed with the production scanner. Include Python's C0 separators.
    for ws in [
        "\u{00a0}", "\u{2003}", "\u{000b}", "\u{000c}", "\u{0085}", "\u{001c}", "\u{001f}",
    ] {
        let input = format!("api_key{ws}={ws}authored_value_123");
        assert_eq!(
            redact(&input),
            format!("api_key{ws}={ws}[REDACTED]"),
            "assignment {ws:?}"
        );
        assert_eq!(
            redact(&format!("Bearer{ws}authored-token")),
            "Bearer [REDACTED]"
        );
    }
    for non_ws in ["\u{200b}", "\u{feff}"] {
        let input = format!("api_key{non_ws}={non_ws}authored_value_123");
        assert_eq!(redact(&input), input, "non-whitespace neighbor");
    }
    assert_eq!(
        redact("api_key\u{00a0}=\u{00a0}abcdefg"),
        "api_key\u{00a0}=\u{00a0}abcdefg"
    );
}

#[test]
fn redaction_source_key_backtracking_literals() {
    for (input, expected) in [
        ("sk-proj-abcdefg", "[REDACTED_API_KEY]"),
        ("sk-svcacct-abcd", "[REDACTED_API_KEY]"),
        ("sk-proj-abcdef", "sk-proj-abcdef"),
        ("sk-svcacct-abc", "sk-svcacct-abc"),
        ("sk-abcdefghijk", "sk-abcdefghijk"),
        ("sk-abcdefghijkl", "[REDACTED_API_KEY]"),
        ("sk-abcdefghijkl--", "[REDACTED_API_KEY]--"),
        ("sk-abcdefghijkl\u{00e9}", "sk-abcdefghijkl\u{00e9}"),
        ("sk-abcdefghijkl-\u{00e9}", "[REDACTED_API_KEY]\u{00e9}"),
        ("word_sk-proj-abcdefg", "word_sk-proj-abcdefg"),
    ] {
        assert_eq!(redact(input), expected, "{input:?}");
    }
}

#[test]
fn export_redacts_source_unicode_and_short_prefix_keys_in_selected_entries() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(&history, "source", "request", "userMessage",
        "Authored request api_key\u{00a0}=\u{2003}authored_value_123 sk-proj-abcdefg sk-svcacct-abcd", 1);
    let (m, incident) = f.incident("source", "turn-1");
    let candidate = m.export(&incident).unwrap();
    assert_eq!(candidate.status, Eligibility::Eligible);
    let checkpoint = candidate.checkpoint.unwrap();
    assert_eq!(
        checkpoint.sources[0].requests[0].text,
        "Authored request api_key\u{00a0}=\u{2003}[REDACTED] [REDACTED_API_KEY] [REDACTED_API_KEY]"
    );
    for secret in ["authored_value_123", "sk-proj-abcdefg", "sk-svcacct-abcd"] {
        assert!(
            !checkpoint.markdown.contains(secret),
            "selected plaintext leaked {secret}"
        );
    }
}

#[test]
fn stale_or_forged_incident_timing_cannot_select_an_older_root() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    for id in ["root", "worker"] {
        f.thread(&state, id);
    }
    state
        .execute("INSERT INTO thread_spawn_edges VALUES('root','worker')", [])
        .unwrap();
    turn(&history, "root", "turn-1", "failed", 1, 1699999800);
    turn(&history, "worker", "turn-1", "failed", 1, 1699999900);
    let (m, mut incident) = f.incident("worker", "turn-1");
    incident.logged_at_ms = Some(1700000001000);
    assert_eq!(
        m.assess(&incident).unwrap_err().0,
        "incident_evidence_mismatch"
    );
    f.logs.execute("UPDATE logs SET ts=1700000001", []).unwrap();
    assert_eq!(m.assess(&incident).unwrap().status, Eligibility::Eligible);
}

#[test]
fn absent_optional_goals_and_edges_are_supported_but_views_are_not() {
    let f = Fixture::new();
    let (state, history, goals) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(
        &history,
        "source",
        "request",
        "userMessage",
        "Authored request",
        1,
    );
    drop(goals);
    fs::remove_file(f.home.join("goals_1.sqlite")).unwrap();
    state.execute("DROP TABLE thread_spawn_edges", []).unwrap();
    let (m, incident) = f.incident("source", "turn-1");
    assert_eq!(m.export(&incident).unwrap().status, Eligibility::Eligible);
    state.execute_batch("ALTER TABLE threads RENAME TO hidden_threads; CREATE VIEW threads AS SELECT * FROM hidden_threads;").unwrap();
    assert!(
        m.assess(&incident).is_err(),
        "unknown source schema view is not the pinned base table contract"
    );
}

#[test]
fn native_resource_limits_refuse_oversize_rows_and_too_many_descendants() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(
        &history,
        "source",
        "request",
        "userMessage",
        "Authored request",
        1,
    );
    let (m, incident) = f.incident("source", "turn-1");
    state.execute_batch("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<1001) INSERT INTO thread_spawn_edges SELECT 'source','child-'||x FROM n;").unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_children_unavailable")
    );
    state.execute("DELETE FROM thread_spawn_edges", []).unwrap();
    history
        .execute(
            "UPDATE thread_items SET item_json=?1",
            ["x".repeat(1024 * 1024 + 1)],
        )
        .unwrap();
    assert!(
        m.export(&incident).is_err(),
        "oversize SQLite text is refused before unbounded JSON parse"
    );
    f.log(
        &"s".repeat(1024),
        Some("turn-1"),
        "ERROR",
        "codex_core::session",
        TRIGGER,
    );
    assert_eq!(
        Monitor::with_existing(&f.home, true)
            .unwrap()
            .poll()
            .unwrap_err()
            .0,
        "incident_ids_too_large"
    );
}

#[test]
fn descendants_reject_invalid_and_long_ids_before_eligibility() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(
        &history,
        "source",
        "request",
        "userMessage",
        "Authored request",
        1,
    );
    let (m, incident) = f.incident("source", "turn-1");
    for child in ["child with spaces", &"x".repeat(102), "child\u{00e9}"] {
        state.execute("DELETE FROM thread_spawn_edges", []).unwrap();
        state
            .execute(
                "INSERT INTO thread_spawn_edges VALUES('source',?1)",
                [child],
            )
            .unwrap();
        let result = m.assess(&incident).unwrap();
        assert_eq!(result.status, Eligibility::Pending, "descendant {child:?}");
        assert_eq!(
            result.reason.as_deref(),
            Some("source_children_unavailable")
        );
    }
    state.execute("DELETE FROM thread_spawn_edges", []).unwrap();
    state
        .execute("INSERT INTO thread_spawn_edges VALUES('source',NULL)", [])
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_children_unavailable")
    );
}

#[test]
fn descendants_keep_valid_boundary_and_refuse_count_neighbor() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    item(
        &history,
        "source",
        "request",
        "userMessage",
        "Authored request",
        1,
    );
    let (m, incident) = f.incident("source", "turn-1");
    for i in 0..1000 {
        state
            .execute(
                "INSERT INTO thread_spawn_edges VALUES('source',?1)",
                [format!("child-{i}")],
            )
            .unwrap();
    }
    assert_eq!(m.assess(&incident).unwrap().status, Eligibility::Eligible);
    state
        .execute(
            "INSERT INTO thread_spawn_edges VALUES('source','child-1000')",
            [],
        )
        .unwrap();
    assert_eq!(
        m.assess(&incident).unwrap().reason.as_deref(),
        Some("source_children_unavailable")
    );
}

#[test]
fn destination_projection_handles_zero_one_two_missing_archived_and_wal() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "destination");
    let m = Monitor::new(&f.home).unwrap();
    let empty = serde_json::json!({"threadId":"destination","archived":false,"turns":[]});
    assert_eq!(m.destination("destination").unwrap(), Some(empty));
    assert_eq!(m.destination("missing").unwrap(), None);

    turn(&history, "destination", "turn-1", "failed", 1, 1699999900);
    assert_eq!(
        m.destination("destination").unwrap(),
        Some(
            serde_json::json!({"threadId":"destination","archived":false,"turns":[{"id":"turn-1","status":"failed"}]})
        )
    );
    // A committed WAL update must be visible on the next independent read.
    turn(
        &history,
        "destination",
        "turn-2",
        "completed",
        2,
        1699999910,
    );
    assert_eq!(
        m.destination("destination").unwrap(),
        Some(
            serde_json::json!({"threadId":"destination","archived":false,"turns":[{"id":"turn-1","status":"failed"},{"id":"turn-2","status":"completed"}]})
        )
    );
    state
        .execute("UPDATE threads SET archived=1 WHERE id='destination'", [])
        .unwrap();
    assert_eq!(
        m.destination("destination").unwrap(),
        Some(
            serde_json::json!({"threadId":"destination","archived":true,"turns":[{"id":"turn-1","status":"failed"},{"id":"turn-2","status":"completed"}]})
        )
    );
}

#[test]
fn destination_projection_refuses_three_duplicates_invalid_unknown_and_long_ids() {
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "destination");
    for (id, status, ordinal) in [
        ("turn-1", "failed", 1),
        ("turn-2", "completed", 2),
        ("turn-3", "inProgress", 3),
    ] {
        turn(
            &history,
            "destination",
            id,
            status,
            ordinal,
            1699999900 + ordinal,
        );
    }
    let m = Monitor::new(&f.home).unwrap();
    assert_eq!(
        m.destination("destination").unwrap_err().0,
        "destination_turns_too_many"
    );

    history.execute("DELETE FROM thread_turns", []).unwrap();
    turn(&history, "destination", "turn-1", "failed", 1, 1699999900);
    turn(
        &history,
        "destination",
        "turn-1",
        "completed",
        2,
        1699999910,
    );
    assert_eq!(
        m.destination("destination").unwrap_err().0,
        "destination_turn_duplicate"
    );

    history.execute("DELETE FROM thread_turns", []).unwrap();
    turn(&history, "destination", "turn-1", "mystery", 1, 1699999900);
    assert_eq!(
        m.destination("destination").unwrap_err().0,
        "destination_turn_status_unknown"
    );

    assert_eq!(
        m.destination("bad id").unwrap_err().0,
        "destination_id_invalid"
    );
    history.execute("DELETE FROM thread_turns", []).unwrap();
    turn(
        &history,
        "destination",
        &"x".repeat(102),
        "failed",
        1,
        1699999900,
    );
    assert_eq!(
        m.destination("destination").unwrap_err().0,
        "destination_turn_id_invalid"
    );
}

#[test]
fn legacy_large_file_keeps_bounded_head_and_tail_not_middle() {
    use std::io::{Seek, SeekFrom, Write};
    let f = Fixture::new();
    let (state, history, _) = f.sources();
    f.thread(&state, "source");
    turn(&history, "source", "turn-1", "failed", 1, 1699999900);
    fs::create_dir(f.home.join("sessions")).unwrap();
    let path = f.home.join("sessions/large-authored.jsonl");
    let mut file = fs::File::create(&path).unwrap();
    let record = |text: &str| {
        serde_json::json!({"type":"event_msg","payload":{"type":"user_message","turn_id":"turn-1","message":text}}).to_string()
    };
    writeln!(file, "{}", record("Authored original from head")).unwrap();
    file.seek(SeekFrom::Start(9 * 1024 * 1024)).unwrap();
    writeln!(file, "\n{}", record("UNSELECTED_MIDDLE_CONTEXT")).unwrap();
    file.seek(SeekFrom::Start(51 * 1024 * 1024)).unwrap();
    writeln!(file, "\n{}", record("Authored latest from tail")).unwrap();
    drop(file);
    state
        .execute(
            "UPDATE threads SET history_mode='legacy',rollout_path=?1",
            [path.to_str().unwrap()],
        )
        .unwrap();
    let (m, incident) = f.incident("source", "turn-1");
    let cp = m.export(&incident).unwrap().checkpoint.unwrap();
    assert!(cp.markdown.contains("Authored original from head"));
    assert!(cp.markdown.contains("Authored latest from tail"));
    assert!(!cp.markdown.contains("UNSELECTED_MIDDLE_CONTEXT"));
}

#[test]
fn exact_trigger_is_observed_from_concurrent_wal_after_baseline() {
    let f = Fixture::new();
    f.log(
        "old",
        Some("old-turn"),
        "WARN",
        "codex_core::responses_retry",
        TRIGGER,
    );
    let mut m = Monitor::new(&f.home).unwrap();
    assert!(
        m.poll().unwrap().is_empty(),
        "fresh monitor baselines existing MAX(id)"
    );
    f.log(
        "source",
        Some("turn-1"),
        "WARN",
        "codex_core::responses_retry::stream",
        TRIGGER,
    );
    let alerts = m.poll().unwrap();
    assert_eq!(
        alerts.len(),
        1,
        "new WAL trigger must not be silently disabled"
    );
    assert_eq!(alerts[0].event_id, "source:turn-1");
    assert_eq!(alerts[0].log_id, 2);
}
