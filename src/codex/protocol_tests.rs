use super::*;
use tokio::io::{duplex, split, DuplexStream, ReadHalf, WriteHalf};

type Peer = (BufReader<ReadHalf<DuplexStream>>, WriteHalf<DuplexStream>);
fn limits() -> Limits {
    Limits {
        rpc_timeout: Duration::from_millis(300),
        ..Limits::default()
    }
}
fn channel() -> (Client, Peer) {
    let (a, b) = duplex(16 * 1024);
    let (ar, aw) = split(a);
    let (br, bw) = split(b);
    (
        Client::from_io(ar, aw, limits()).unwrap(),
        (BufReader::new(br), bw),
    )
}
async fn recv(peer: &mut Peer) -> Value {
    read_frame(&mut peer.0, 2 * 1024 * 1024).await.unwrap()
}
async fn send(peer: &mut Peer, value: Value) {
    let mut raw = serde_json::to_vec(&value).unwrap();
    raw.push(b'\n');
    peer.1.write_all(&raw).await.unwrap();
    peer.1.flush().await.unwrap();
}
async fn result(peer: &mut Peer, request: &Value, value: Value) {
    send(peer, json!({"id":request["id"],"result":value})).await;
}
async fn initialize_peer(peer: &mut Peer) {
    let req = recv(peer).await;
    assert_eq!(req["method"], "initialize");
    assert_eq!(req["params"]["capabilities"]["experimentalApi"], true);
    result(peer, &req, json!({"userAgent":"synthetic"})).await;
    assert_eq!(recv(peer).await, json!({"method":"initialized"}));
}
fn recovery() -> Recovery {
    Recovery::new(
        SourceSettings::from_value(&source_value()).unwrap(),
        "source_1:failed_1",
        "synthetic_claim",
    )
    .unwrap()
}
fn settings() -> Value {
    json!({"thread":{"id":"destination_1"},"cwd":cwd(),"modelProvider":"synthetic-provider",
        "model":"synthetic-model","reasoningEffort":"high","approvalPolicy":"never",
        "sandbox":{"type":"workspaceWrite","networkAccess":true,"writableRoots":["C:/synthetic/extra"],
            "excludeSlashTmp":true,"excludeTmpdirEnvVar":true},"runtimeWorkspaceRoots":[cwd()]})
}
fn evidence(turn: &str, status: TurnStatus) -> DestinationEvidence {
    DestinationEvidence {
        thread_id: "destination_1".to_owned(),
        archived: false,
        turns: vec![TurnEvidence {
            id: turn.to_owned(),
            status,
        }],
    }
}

#[tokio::test]
async fn staged_order_exact_destination_and_acceptance_not_success() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/start");
        assert_eq!(req["params"]["modelProvider"], "synthetic-provider");
        assert_eq!(req["params"]["allowProviderModelFallback"], false);
        assert_eq!(req["params"]["runtimeWorkspaceRoots"], json!([cwd()]));
        result(&mut peer, &req, settings()).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "turn/start");
        assert_eq!(req["params"]["threadId"], "destination_1");
        assert_eq!(req["params"]["effort"], "high");
        assert!(req["params"]["input"][0]["text"]
            .as_str()
            .unwrap()
            .contains("RECOVERY_PREFLIGHT_READY"));
        // Completion may precede its RPC response; only the exact ID counts.
        send(
            &mut peer,
            json!({"method":"turn/completed","params":{"threadId":"other_thread",
            "turn":{"id":"unrelated","status":"failed"}}}),
        )
        .await;
        send(
            &mut peer,
            json!({"method":"turn/completed","params":{"threadId":"destination_1",
            "turn":{"id":"preflight_1","status":"completed"}}}),
        )
        .await;
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"preflight_1","status":"inProgress"}}),
        )
        .await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/resume");
        assert_eq!(
            req["params"],
            json!({"threadId":"destination_1","excludeTurns":true})
        );
        result(&mut peer, &req, settings()).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "turn/start");
        assert_eq!(req["params"]["threadId"], "destination_1");
        let text = req["params"]["input"][0]["text"].as_str().unwrap();
        assert!(text.ends_with("Authored task: inspect the synthetic widget."));
        assert!(text.contains("grants no new permission"));
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"task_1","status":"inProgress"}}),
        )
        .await;
        send(
            &mut peer,
            json!({"method":"turn/completed","params":{"threadId":"destination_1",
            "turn":{"id":"task_1","status":"failed"}}}),
        )
        .await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/set_name");
        assert_eq!(
            req["params"],
            json!({"threadId":"destination_1","name":"Synthetic recovery"})
        );
        result(&mut peer, &req, json!({})).await;
        assert!(read_frame(&mut peer.0, 2 * 1024 * 1024).await.is_err());
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    assert!(rec.start_thread(&mut client, &cancel).await.is_err());
    client.initialize(&cancel).await.unwrap();
    assert_eq!(
        rec.reserve_creation().unwrap()["phase"],
        "creation_reserved"
    );
    assert_eq!(
        rec.start_thread(&mut client, &cancel).await.unwrap(),
        "destination_1"
    );
    assert!(rec.reserve_creation().is_err());
    assert_eq!(
        rec.reserve_preflight().unwrap()["phase"],
        "preflight_reserved"
    );
    let accepted = rec.start_preflight(&mut client, &cancel).await.unwrap();
    assert_eq!(rec.known().preflight_turn_id.as_deref(), Some("preflight_1"));
    assert_eq!(accepted, TurnStatus::InProgress);
    assert_eq!(
        rec.wait_preflight(&mut client, &cancel).await.unwrap(),
        TurnStatus::Completed
    );
    assert!(rec.reserve_continuation(1).is_err());
    rec.verify_destination(
        &mut client,
        &SourceSettings::from_value(&source_value()).unwrap(),
        &evidence("preflight_1", TurnStatus::Completed),
        &cancel,
    )
    .await
    .unwrap();
    assert!(rec.reserve_continuation(0).is_err());
    assert_eq!(
        rec.reserve_continuation(1).unwrap()["phase"],
        "continuation_reserved"
    );
    let accepted = rec
        .start_continuation(
            &mut client,
            "Authored task: inspect the synthetic widget.",
            &cancel,
        )
        .await
        .unwrap();
    assert_eq!(rec.known().continuation_turn_id.as_deref(), Some("task_1"));
    assert_eq!(accepted, TurnStatus::InProgress);
    assert_eq!(rec.phase(), Phase::ContinuationAccepted);
    assert!(rec
        .start_continuation(&mut client, "repeat", &cancel)
        .await
        .is_err());
    assert_eq!(
        rec.wait_continuation(&mut client, &cancel).await.unwrap(),
        TurnStatus::Failed
    );
    assert_eq!(
        rec.reconcile(Some(&evidence("task_1", TurnStatus::Failed)))
            .unwrap(),
        Reconciliation::Terminal(TurnStatus::Failed)
    );
    rec.reserve_name("Synthetic recovery").unwrap();
    rec.name_destination(&mut client, "Synthetic recovery", &cancel)
        .await
        .unwrap();
    assert!(rec
        .name_destination(&mut client, "duplicate", &cancel)
        .await
        .is_err());
    client.shutdown().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn lost_creation_result_fences_same_client_and_restored_receipt() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/start");
        // Synthetic provider accepted a creation, but lost the response.
        peer.1.shutdown().await.unwrap();
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    let mut rec = recovery();
    rec.reserve_creation().unwrap();
    let e = rec.start_thread(&mut client, &cancel).await.unwrap_err();
    assert_eq!(e.kind, ErrorKind::Uncertain);
    assert!(e.uncertain);
    assert!(e.known.destination_thread_id.is_none());
    assert_eq!(rec.phase(), Phase::CreationUnknown);
    assert!(rec.start_thread(&mut client, &cancel).await.is_err());
    let mut restored = Recovery::restore(
        SourceSettings::from_value(&source_value()).unwrap(),
        &rec.receipt(),
    )
    .unwrap();
    assert!(restored.reserve_creation().is_err());
    assert_eq!(restored.reconcile(None).unwrap(), Reconciliation::Unknown);
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[test]
fn positively_unclaimed_receipt_can_be_restored_without_guessing_a_send() {
    let rec = recovery();
    let mut restored = Recovery::restore(
        SourceSettings::from_value(&source_value()).unwrap(),
        &rec.receipt(),
    )
    .unwrap();
    assert!(
        restored.reserve_creation().is_ok(),
        "valid positively Fresh checkpoint must not disable automatic recovery"
    );
}

#[test]
fn inconsistent_fresh_receipt_cannot_erase_known_destination() {
    let mut value = recovery().receipt();
    value["known"]["destinationThreadId"] = json!("destination_1");
    assert!(
        Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &value).is_err(),
        "Fresh with a known destination must fail closed, not authorize a second creation"
    );
}

#[test]
fn reconciliation_of_exact_preflight_id_advances_restored_state_without_send() {
    let mut value = recovery().receipt();
    value["phase"] = json!("preflight_accepted");
    value["known"]["destinationThreadId"] = json!("destination_1");
    value["known"]["preflightTurnId"] = json!("preflight_1");
    let mut rec =
        Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &value).unwrap();
    assert_eq!(rec.reconcile(None).unwrap(), Reconciliation::Unknown);
    assert_eq!(rec.phase(), Phase::PreflightAccepted);
    assert_eq!(
        rec.reconcile(Some(&evidence("preflight_1", TurnStatus::Completed)))
            .unwrap(),
        Reconciliation::PreflightReady
    );
    assert_eq!(
        rec.phase(),
        Phase::PreflightCompleted,
        "authoritative exact known turn can finish preparation after restart"
    );
    assert!(
        rec.reserve_continuation(1).is_err(),
        "readback/settings verification still required"
    );
}

async fn create_peer(peer: &mut Peer) {
    initialize_peer(peer).await;
    let req = recv(peer).await;
    assert_eq!(req["method"], "thread/start");
    result(peer, &req, settings()).await;
}
async fn prepared_peer(peer: &mut Peer) {
    create_peer(peer).await;
    let req = recv(peer).await;
    assert_eq!(req["method"], "turn/start");
    result(
        peer,
        &req,
        json!({"turn":{"id":"preflight_1","status":"completed"}}),
    )
    .await;
}
async fn continued_peer(peer: &mut Peer) {
    prepared_peer(peer).await;
    let req = recv(peer).await;
    assert_eq!(req["method"], "thread/resume");
    assert_eq!(
        req["params"],
        json!({"threadId":"destination_1","excludeTurns":true})
    );
    result(peer, &req, settings()).await;
}
async fn created(client: &mut Client, rec: &mut Recovery, cancel: &Cancellation) {
    client.initialize(cancel).await.unwrap();
    rec.reserve_creation().unwrap();
    rec.start_thread(client, cancel).await.unwrap();
}
async fn prepared(client: &mut Client, rec: &mut Recovery, cancel: &Cancellation) {
    created(client, rec, cancel).await;
    rec.reserve_preflight().unwrap();
    rec.start_preflight(client, cancel).await.unwrap();
    assert_eq!(
        rec.wait_preflight(client, cancel).await.unwrap(),
        TurnStatus::Completed
    );
}
async fn ready_to_continue(client: &mut Client, rec: &mut Recovery, cancel: &Cancellation) {
    prepared(client, rec, cancel).await;
    rec.verify_destination(
        client,
        &SourceSettings::from_value(&source_value()).unwrap(),
        &evidence("preflight_1", TurnStatus::Completed),
        cancel,
    )
    .await
    .unwrap();
    rec.reserve_continuation(1).unwrap();
}

#[tokio::test]
async fn approvals_before_or_after_turn_result_never_synthesize_input() {
    for after_result in [false, true] {
        let (mut client, mut peer) = channel();
        let server = tokio::spawn(async move {
            create_peer(&mut peer).await;
            let req = recv(&mut peer).await;
            assert_eq!(req["method"], "turn/start");
            if after_result {
                result(
                    &mut peer,
                    &req,
                    json!({"turn":{"id":"preflight_1","status":"inProgress"}}),
                )
                .await;
            }
            send(&mut peer,json!({"id":"human_approval_1","method":"item/commandExecution/requestApproval",
                "params":{"threadId":"destination_1","turnId":"preflight_1","command":"synthetic command"}})).await;
            let reply = recv(&mut peer).await;
            assert_eq!(reply["id"], "human_approval_1");
            assert_eq!(reply["error"]["code"], -32000);
            assert!(reply.get("result").is_none());
            assert!(timeout(Duration::from_millis(30), recv(&mut peer))
                .await
                .is_err());
        });
        let cancel = Cancellation::new();
        let mut rec = recovery();
        created(&mut client, &mut rec, &cancel).await;
        rec.reserve_preflight().unwrap();
        let error = if after_result {
            rec.start_preflight(&mut client, &cancel).await.unwrap();
            rec.wait_preflight(&mut client, &cancel).await.unwrap_err()
        } else {
            rec.start_preflight(&mut client, &cancel).await.unwrap_err()
        };
        assert_eq!(error.kind, ErrorKind::Review);
        assert_eq!(error.reason, "human_input_required");
        assert!(error.uncertain);
        assert_eq!(
            error.known.destination_thread_id.as_deref(),
            Some("destination_1")
        );
        assert_eq!(error.known.preflight_turn_id.is_some(), after_result);
        assert!(rec.reserve_continuation(1).is_err());
        assert!(rec.start_preflight(&mut client, &cancel).await.is_err());
        server.await.unwrap();
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn lost_turn_results_and_restart_never_resend() {
    for task in [false, true] {
        let (mut client, mut peer) = channel();
        let server = tokio::spawn(async move {
            if task {
                continued_peer(&mut peer).await;
            } else {
                create_peer(&mut peer).await;
            }
            let req = recv(&mut peer).await;
            assert_eq!(req["method"], "turn/start");
            peer.1.shutdown().await.unwrap();
            assert!(timeout(Duration::from_millis(30), recv(&mut peer))
                .await
                .is_err());
        });
        let cancel = Cancellation::new();
        let mut rec = recovery();
        let error = if task {
            ready_to_continue(&mut client, &mut rec, &cancel).await;
            rec.start_continuation(&mut client, "Authored synthetic checkpoint", &cancel)
                .await
                .unwrap_err()
        } else {
            created(&mut client, &mut rec, &cancel).await;
            rec.reserve_preflight().unwrap();
            rec.start_preflight(&mut client, &cancel).await.unwrap_err()
        };
        assert_eq!(error.kind, ErrorKind::Uncertain);
        assert!(error.uncertain);
        assert_eq!(
            error.known.destination_thread_id.as_deref(),
            Some("destination_1")
        );
        assert!(error.known.continuation_turn_id.is_none());
        assert_eq!(
            rec.phase(),
            if task {
                Phase::ContinuationUnknown
            } else {
                Phase::PreflightUnknown
            }
        );
        let mut restored = Recovery::restore(
            SourceSettings::from_value(&source_value()).unwrap(),
            &rec.receipt(),
        )
        .unwrap();
        assert!(restored
            .start_preflight(&mut client, &cancel)
            .await
            .is_err());
        assert!(restored
            .start_continuation(&mut client, "duplicate", &cancel)
            .await
            .is_err());
        assert!(restored.reserve_creation().is_err());
        assert!(restored.reserve_preflight().is_err());
        assert!(restored.reserve_continuation(1).is_err());
        assert_eq!(
            restored
                .reconcile(Some(&evidence("preflight_1", TurnStatus::Completed)))
                .unwrap(),
            Reconciliation::Unknown
        );
        server.await.unwrap();
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn destination_setting_mismatch_retains_id_without_replacement() {
    for field in [
        "model",
        "modelProvider",
        "reasoningEffort",
        "cwd",
        "sandbox",
        "approvalPolicy",
        "runtimeWorkspaceRoots",
    ] {
        let (mut client, mut peer) = channel();
        let server = tokio::spawn(async move {
            initialize_peer(&mut peer).await;
            let req = recv(&mut peer).await;
            assert_eq!(req["method"], "thread/start");
            let mut effective = settings();
            effective[field] = json!("not-source-effective");
            result(&mut peer, &req, effective).await;
            assert!(timeout(Duration::from_millis(30), recv(&mut peer))
                .await
                .is_err());
        });
        let cancel = Cancellation::new();
        client.initialize(&cancel).await.unwrap();
        let mut rec = recovery();
        rec.reserve_creation().unwrap();
        let error = rec.start_thread(&mut client, &cancel).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Review);
        assert!(error.uncertain);
        assert_eq!(
            error.known.destination_thread_id.as_deref(),
            Some("destination_1")
        );
        assert_eq!(rec.phase(), Phase::Review);
        assert!(rec.reserve_creation().is_err());
        assert!(rec.reserve_preflight().is_err());
        server.await.unwrap();
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn cancel_after_accepted_work_retains_known_id_and_does_not_interrupt() {
    let (mut client, mut peer) = channel();
    let cancel = Cancellation::new();
    let trigger = cancel.clone();
    let server = tokio::spawn(async move {
        continued_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "turn/start");
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"task_1","status":"inProgress"}}),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        trigger.cancel();
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    let mut rec = recovery();
    ready_to_continue(&mut client, &mut rec, &cancel).await;
    rec.start_continuation(&mut client, "Authored checkpoint", &cancel)
        .await
        .unwrap();
    let error = rec
        .wait_continuation(&mut client, &cancel)
        .await
        .unwrap_err();
    assert!(error.uncertain);
    assert_eq!(error.known.continuation_turn_id.as_deref(), Some("task_1"));
    assert_eq!(rec.phase(), Phase::ContinuationAccepted);
    assert!(rec
        .start_continuation(&mut client, "duplicate", &Cancellation::new())
        .await
        .is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancellation_before_write_leaves_sealed_reservation_without_send() {
    let (mut client, mut peer) = channel();
    let cancel = Cancellation::new();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    client.initialize(&cancel).await.unwrap();
    let mut rec = recovery();
    let sealed = rec.reserve_creation().unwrap();
    cancel.cancel();
    let error = rec.start_thread(&mut client, &cancel).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Cancelled);
    assert!(!error.uncertain);
    assert_eq!(rec.receipt(), sealed);
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[test]
fn interactive_and_unsupported_permissions_never_become_automatic() {
    for mode in ["read-only", "workspace-write", "danger-full-access"] {
        for approval in ["never", "on-request", "untrusted"] {
            let mut value = source_value();
            value["permissions"]["sandboxMode"] = json!(mode);
            value["permissions"]["approvalPolicy"] = json!(approval);
            let source = SourceSettings::from_value(&value).unwrap();
            let mut rec = Recovery::new(source, "source_1:failed_1", "synthetic_claim").unwrap();
            assert_eq!(rec.reserve_creation().is_ok(), approval == "never");
        }
    }
    for approval in ["on-failure", "unknown", ""] {
        let mut value = source_value();
        value["permissions"]["approvalPolicy"] = json!(approval);
        assert!(SourceSettings::from_value(&value).is_err());
    }
    assert_eq!(
        normalize_permissions(&json!({"type":"disabled"}), &json!("never"))
            .unwrap()
            .sandbox_mode,
        "danger-full-access"
    );
}

#[tokio::test]
async fn frame_bounds_fragmentation_malformed_and_wrong_rpc_identity() {
    for (raw, reason) in [
        (vec![b'x'; 513], "app_server_frame_too_large"),
        (b"{not json}\n".to_vec(), "app_server_invalid_json"),
        (b"{\"id\":1".to_vec(), "app_server_truncated_frame"),
        (
            b"{\"id\":91,\"result\":{}}\n".to_vec(),
            "rpc_response_identity_invalid",
        ),
        (
            b"{\"id\":1,\"result\":{},\"error\":{}}\n".to_vec(),
            "app_server_result_invalid",
        ),
    ] {
        let (a, b) = duplex(1024);
        let (ar, aw) = split(a);
        let (br, mut bw) = split(b);
        let mut client = Client::from_io(
            ar,
            aw,
            Limits {
                frame_bytes: 512,
                ..limits()
            },
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let mut reader = BufReader::new(br);
            read_frame(&mut reader, 1024).await.unwrap();
            // Fragment every byte, including UTF-8/line boundaries.
            for chunk in raw.chunks(7) {
                bw.write_all(chunk).await.unwrap();
            }
            bw.shutdown().await.unwrap();
        });
        let err = client.initialize(&Cancellation::new()).await.unwrap_err();
        assert_eq!(err.reason, reason);
        server.await.unwrap();
        client.shutdown().await.unwrap();
    }
    let (a, b) = duplex(512);
    let (ar, aw) = split(a);
    let (br, mut bw) = split(b);
    let mut client = Client::from_io(ar, aw, limits()).unwrap();
    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(br);
        let request = read_frame(&mut reader, 1024).await.unwrap();
        let raw =
            serde_json::to_vec(&json!({"id":request["id"],"result":{"synthetic":"準備"}})).unwrap();
        for byte in raw {
            bw.write_all(&[byte]).await.unwrap();
        }
        bw.write_all(b"\r\n").await.unwrap();
        assert_eq!(
            read_frame(&mut reader, 1024).await.unwrap(),
            json!({"method":"initialized"})
        );
    });
    client.initialize(&Cancellation::new()).await.unwrap();
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn queue_and_write_backpressure_are_bounded_and_cancellable() {
    let (a, mut b) = duplex(512);
    let (ar, aw) = split(a);
    let mut client = Client::from_io(
        ar,
        aw,
        Limits {
            queue_frames: 1,
            ..limits()
        },
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let row = b"{\"method\":\"synthetic/noop\",\"params\":{}}\n";
        for _ in 0..2 {
            b.write_all(row).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        b.write_all(row).await.unwrap(); // Reader blocks at queue, not allocation growth.
        tokio::time::sleep(Duration::from_millis(20)).await;
        for writes in 0..100 {
            if timeout(Duration::from_millis(10), b.write_all(row))
                .await
                .is_err()
            {
                return writes;
            }
        }
        panic!("unbounded reader drained all frames");
    });
    assert!(server.await.unwrap() < 100);
    assert_eq!(client.transport.messages.max_capacity(), 1);
    client.shutdown().await.unwrap();

    let (a, _peer_not_reading) = duplex(1);
    let (ar, aw) = split(a);
    let mut client = Client::from_io(ar, aw, limits()).unwrap();
    let cancel = Cancellation::new();
    let trigger = cancel.clone();
    let stop = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        trigger.cancel();
    });
    let err = client.initialize(&cancel).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Cancelled);
    assert!(client.transport.broken);
    stop.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropped_send_future_retains_reservation_and_allows_only_reconciliation() {
    let (mut client, mut peer) = channel();
    let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        continued_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "turn/start");
        arrived_tx.send(()).unwrap();
        finish_rx.await.unwrap();
        // External accepted work is independent of the dropped client future.
        let accepted_work = "synthetic_task_survived";
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"task_late","status":"inProgress"}}),
        )
        .await;
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
        accepted_work
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    ready_to_continue(&mut client, &mut rec, &cancel).await;
    {
        let send = rec.start_continuation(&mut client, "Authored checkpoint", &cancel);
        tokio::pin!(send);
        tokio::select! { r = &mut send => panic!("result unexpectedly arrived: {r:?}"), _ = arrived_rx => () }
    }
    assert_eq!(rec.phase(), Phase::ContinuationUnknown);
    assert!(rec
        .start_continuation(&mut client, "duplicate", &cancel)
        .await
        .is_err());
    finish_tx.send(()).unwrap();
    assert_eq!(
        rec.reconcile(Some(&evidence("task_late", TurnStatus::InProgress)))
            .unwrap(),
        Reconciliation::Unknown,
        "unknown task ID cannot be guessed from latest turn"
    );
    assert_eq!(server.await.unwrap(), "synthetic_task_survived");
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn projection_lag_source_steering_and_resume_mismatch_cannot_start_task() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        prepared_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/resume");
        assert_eq!(req["params"]["threadId"], "destination_1");
        let mut value = settings();
        value["modelProvider"] = json!("wrong-provider");
        result(&mut peer, &req, value).await;
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    prepared(&mut client, &mut rec, &cancel).await;
    let source = SourceSettings::from_value(&source_value()).unwrap();
    let mut missing = evidence("preflight_1", TurnStatus::Completed);
    missing.turns.clear();
    assert_eq!(
        rec.reconcile(Some(&missing)).unwrap(),
        Reconciliation::Unknown
    );
    assert!(rec
        .verify_destination(&mut client, &source, &missing, &cancel)
        .await
        .is_err());
    let mut steered = evidence("preflight_1", TurnStatus::Completed);
    steered.turns.push(TurnEvidence {
        id: "human_steering".to_owned(),
        status: TurnStatus::Completed,
    });
    assert!(rec
        .verify_destination(&mut client, &source, &steered, &cancel)
        .await
        .is_err());
    let mut changed_source = source.clone();
    changed_source.model = "new-human-model".to_owned();
    assert!(rec
        .verify_destination(
            &mut client,
            &changed_source,
            &evidence("preflight_1", TurnStatus::Completed),
            &cancel
        )
        .await
        .is_err());
    let err = rec
        .verify_destination(
            &mut client,
            &source,
            &evidence("preflight_1", TurnStatus::Completed),
            &cancel,
        )
        .await
        .unwrap_err();
    assert_eq!(err.reason, "destination_settings_differ");
    assert_eq!(
        err.known.destination_thread_id.as_deref(),
        Some("destination_1")
    );
    assert!(rec.reserve_continuation(1).is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn restored_presend_reservations_have_no_send_authority() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    for (phase, preflight) in [
        ("creation_reserved", false),
        ("preflight_reserved", false),
        ("continuation_reserved", true),
    ] {
        let mut value = recovery().receipt();
        value["phase"] = json!(phase);
        if phase != "creation_reserved" {
            value["known"]["destinationThreadId"] = json!("destination_1");
        }
        if preflight {
            value["known"]["preflightTurnId"] = json!("preflight_1");
        }
        let mut rec =
            Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &value)
                .unwrap();
        let err = match phase {
            "creation_reserved" => rec.start_thread(&mut client, &cancel).await.unwrap_err(),
            "preflight_reserved" => rec.start_preflight(&mut client, &cancel).await.unwrap_err(),
            _ => rec
                .start_continuation(&mut client, "duplicate", &cancel)
                .await
                .unwrap_err(),
        };
        assert!(err.uncertain);
        assert_eq!(err.kind, ErrorKind::Review);
    }
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn terminal_and_rejected_preflight_do_not_authorize_task() {
    for status in ["failed", "interrupted", "unknown"] {
        let (mut client, mut peer) = channel();
        let status = status.to_owned();
        let status_peer = status.clone();
        let server = tokio::spawn(async move {
            create_peer(&mut peer).await;
            let req = recv(&mut peer).await;
            result(
                &mut peer,
                &req,
                json!({"turn":{"id":"preflight_1","status":status_peer}}),
            )
            .await;
            assert!(timeout(Duration::from_millis(30), recv(&mut peer))
                .await
                .is_err());
        });
        let cancel = Cancellation::new();
        let mut rec = recovery();
        created(&mut client, &mut rec, &cancel).await;
        rec.reserve_preflight().unwrap();
        let result = rec.start_preflight(&mut client, &cancel).await;
        if status == "unknown" {
            let err = result.unwrap_err();
            assert!(err.uncertain);
            assert_eq!(err.known.preflight_turn_id.as_deref(), Some("preflight_1"));
        } else {
            assert_ne!(result.unwrap(), TurnStatus::Completed);
            assert!(rec.wait_preflight(&mut client, &cancel).await.is_err());
        }
        assert_eq!(rec.phase(), Phase::Review);
        assert!(rec.reserve_continuation(1).is_err());
        server.await.unwrap();
        client.shutdown().await.unwrap();
    }
}

#[test]
fn owned_stdio_peer() {
    let Ok(mode) = std::env::var("SOUFFLE_SYNTHETIC_PROTOCOL_PEER") else {
        return;
    };
    // Lifecycle-only synthetic native child. Libtest banners are deliberately
    // rejected by production protocol parsing, never silently skipped there.
    if mode == "hang" {
        std::thread::sleep(Duration::from_secs(30));
    } else {
        use std::io::Read;
        let mut bytes = vec![];
        std::io::stdin().read_to_end(&mut bytes).unwrap();
        assert!(bytes.is_empty());
    }
}

fn peer_command(mode: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "codex::protocol::tests::owned_stdio_peer",
            "--nocapture",
            "--quiet",
        ])
        .env_clear()
        .env("SOUFFLE_SYNTHETIC_PROTOCOL_PEER", mode)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    command
}

#[cfg(windows)]
mod child_handle {
    use std::ffi::c_void;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn DuplicateHandle(
            source_process: *mut c_void,
            source: *mut c_void,
            target_process: *mut c_void,
            target: *mut *mut c_void,
            access: u32,
            inherit: i32,
            options: u32,
        ) -> i32;
        fn WaitForSingleObject(handle: *mut c_void, milliseconds: u32) -> u32;
        fn CloseHandle(handle: *mut c_void) -> i32;
    }
    pub struct Owned(*mut c_void);
    impl Owned {
        pub fn new(child: &tokio::process::Child) -> Self {
            // Duplicate the exact child handle, not a PID lookup vulnerable to reuse.
            let mut handle = std::ptr::null_mut();
            unsafe {
                let process = GetCurrentProcess();
                assert_ne!(
                    DuplicateHandle(
                        process,
                        child.raw_handle().unwrap(),
                        process,
                        &mut handle,
                        0,
                        0,
                        2
                    ),
                    0
                );
            }
            Self(handle)
        }
        pub fn running(&self) -> bool {
            unsafe { WaitForSingleObject(self.0, 0) == 258 }
        }
    }
    impl Drop for Owned {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

#[cfg(windows)]
#[tokio::test]
async fn only_owned_children_exit_on_shutdown_and_drop() {
    let mut unrelated = peer_command("hang").spawn().unwrap();
    let protected = child_handle::Owned::new(&unrelated);
    for mode in ["eof", "hang"] {
        let mut client = Client::spawn_command(
            peer_command(mode),
            Limits {
                shutdown_grace: Duration::from_millis(30),
                ..limits()
            },
        )
        .unwrap();
        let handle = child_handle::Owned::new(client.transport.child.as_ref().unwrap());
        assert!(handle.running());
        client.shutdown().await.unwrap();
        assert!(!handle.running(), "shutdown must reap this exact child");
        assert!(protected.running(), "unrelated synthetic peer must survive");
        assert!(client.transport.reader.is_finished());
    }
    let client = Client::spawn_command(peer_command("hang"), limits()).unwrap();
    let handle = child_handle::Owned::new(client.transport.child.as_ref().unwrap());
    drop(client);
    timeout(Duration::from_secs(2), async {
        while handle.running() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(protected.running());
    unrelated.kill().await.unwrap();
    unrelated.wait().await.unwrap();
}

#[test]
fn oversized_source_settings_are_refused_before_protocol_planning() {
    let mut value = source_value();
    value["model"] = json!("m".repeat(8193));
    assert!(SourceSettings::from_value(&value).is_err());
    let mut value = source_value();
    value["permissions"]["writableRoots"] = json!(vec!["C:/synthetic"; 1025]);
    assert!(SourceSettings::from_value(&value).is_err());
}

#[tokio::test]
async fn approval_review_survives_later_completion_and_restart() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        create_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"preflight_1","status":"inProgress"}}),
        )
        .await;
        send(&mut peer,json!({"id":400,"method":"item/tool/requestUserInput","params":{"threadId":"destination_1"}})).await;
        assert_eq!(recv(&mut peer).await["error"]["code"], -32000);
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    created(&mut client, &mut rec, &cancel).await;
    rec.reserve_preflight().unwrap();
    rec.start_preflight(&mut client, &cancel).await.unwrap();
    assert_eq!(
        rec.wait_preflight(&mut client, &cancel)
            .await
            .unwrap_err()
            .kind,
        ErrorKind::Review
    );
    assert_eq!(
        rec.phase(),
        Phase::Review,
        "approval review must be reflected in the current receipt"
    );
    let mut restored = Recovery::restore(
        SourceSettings::from_value(&source_value()).unwrap(),
        &rec.receipt(),
    )
    .unwrap();
    restored
        .reconcile(Some(&evidence("preflight_1", TurnStatus::Completed)))
        .unwrap();
    assert_eq!(
        restored.phase(),
        Phase::Review,
        "later terminal evidence cannot silently reauthorize reviewed work"
    );
    assert!(restored.reserve_continuation(1).is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn conflicting_terminal_evidence_does_not_turn_failed_preflight_into_ready() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        create_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        send(
            &mut peer,
            json!({"method":"turn/completed","params":{"threadId":"destination_1",
            "turn":{"id":"preflight_1","status":"failed"}}}),
        )
        .await;
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"preflight_1","status":"completed"}}),
        )
        .await;
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    created(&mut client, &mut rec, &cancel).await;
    rec.reserve_preflight().unwrap();
    let error = match rec.start_preflight(&mut client, &cancel).await {
        Ok(_) => rec.wait_preflight(&mut client, &cancel).await.unwrap_err(),
        Err(error) => error,
    };
    assert_eq!(error.kind, ErrorKind::Review, "conflicting terminal receipts must require review");
    assert_eq!(error.reason, "completion_conflicts");
    assert_eq!(error.known.preflight_turn_id.as_deref(), Some("preflight_1"));
    assert_eq!(rec.phase(), Phase::Review);
    assert!(rec.reserve_continuation(1).is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[test]
fn restored_created_thread_requires_fresh_destination_readback_before_preflight() {
    let mut value = recovery().receipt();
    value["phase"] = json!("created");
    value["known"]["destinationThreadId"] = json!("destination_1");
    let mut rec =
        Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &value).unwrap();
    assert!(
        rec.reserve_preflight().is_err(),
        "restart cannot carry a live effective-settings verification capability"
    );
}

#[tokio::test]
async fn rejection_after_send_does_not_invent_another_try() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/start");
        send(
            &mut peer,
            json!({"id":req["id"],"error":{"code":-32002,"message":"synthetic rejection"}}),
        )
        .await;
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    let mut rec = recovery();
    rec.reserve_creation().unwrap();
    let error = rec.start_thread(&mut client, &cancel).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Rejected);
    assert!(rec.reserve_creation().is_err());
    assert!(rec.start_thread(&mut client, &cancel).await.is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn deadline_lost_result_does_not_grant_resend_even_with_open_pipe() {
    let (mut client, mut peer) = channel();
    client.transport.limits.rpc_timeout = Duration::from_millis(20);
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/start");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(timeout(Duration::from_millis(10), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    let mut rec = recovery();
    rec.reserve_creation().unwrap();
    let error = rec.start_thread(&mut client, &cancel).await.unwrap_err();
    assert!(error.uncertain);
    assert_eq!(error.reason, "app_server_timeout");
    assert!(rec.start_thread(&mut client, &cancel).await.is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn restored_created_positive_readback_can_prepare_same_destination_once() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/resume");
        assert_eq!(
            req["params"],
            json!({"threadId":"destination_1","excludeTurns":true})
        );
        result(&mut peer, &req, settings()).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "turn/start");
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"preflight_1","status":"completed"}}),
        )
        .await;
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    let mut value = recovery().receipt();
    value["phase"] = json!("created");
    value["known"]["destinationThreadId"] = json!("destination_1");
    let source = SourceSettings::from_value(&source_value()).unwrap();
    let mut rec = Recovery::restore(source.clone(), &value).unwrap();
    let empty = DestinationEvidence {
        thread_id: "destination_1".to_owned(),
        archived: false,
        turns: vec![],
    };
    rec.verify_created(&mut client, &source, &empty, &cancel)
        .await
        .unwrap();
    rec.reserve_preflight().unwrap();
    rec.start_preflight(&mut client, &cancel).await.unwrap();
    assert!(rec.start_preflight(&mut client, &cancel).await.is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[test]
fn child_incident_can_use_authoritatively_selected_root_settings() {
    let source = SourceSettings::from_value(&source_value()).unwrap();
    let result = Recovery::new(source, "child_1:failed_1", "synthetic_claim");
    assert!(
        result.is_ok(),
        "parent observer owns authoritative ancestry; root may differ from evidence thread"
    );
}

#[test]
fn receipt_restore_is_bound_to_the_exact_source_settings() {
    let receipt = recovery().receipt();
    let mut changed = SourceSettings::from_value(&source_value()).unwrap();
    changed.model = "changed-model".to_owned();
    assert!(
        Recovery::restore(changed, &receipt).is_err(),
        "restoration cannot silently adopt different source settings"
    );
}

#[test]
fn reviewed_preflight_evidence_never_reports_ready() {
    let mut value = recovery().receipt();
    value["phase"] = json!("review");
    value["known"]["destinationThreadId"] = json!("destination_1");
    value["known"]["preflightTurnId"] = json!("preflight_1");
    let mut rec =
        Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &value).unwrap();
    assert_ne!(
        rec.reconcile(Some(&evidence("preflight_1", TurnStatus::Completed)))
            .unwrap(),
        Reconciliation::PreflightReady
    );
}

#[tokio::test]
async fn dropped_rpc_future_permanently_fences_transport_reuse() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "synthetic/read");
        assert!(timeout(Duration::from_millis(50), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    assert!(timeout(
        Duration::from_millis(10),
        client.transport.rpc("synthetic/read", json!({}), &cancel)
    )
    .await
    .is_err());
    let error = client
        .transport
        .rpc("synthetic/second_read", json!({}), &cancel)
        .await
        .unwrap_err();
    assert_eq!(
        error.reason, "rpc_outcome_pending",
        "dropped future must not reuse a partially written stream"
    );
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn uninitialized_client_errors_retain_exact_known_destination() {
    let (mut client, peer) = channel();
    let mut value = recovery().receipt();
    value["phase"] = json!("created");
    value["known"]["destinationThreadId"] = json!("destination_1");
    let mut rec =
        Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &value).unwrap();
    let error = rec
        .read_destination(&mut client, &Cancellation::new())
        .await
        .unwrap_err();
    assert_eq!(error.reason, "initialize_required");
    assert_eq!(
        error.known.destination_thread_id.as_deref(),
        Some("destination_1")
    );
    drop(peer);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancellation_already_set_when_waiting_keeps_accepted_work_uncertain() {
    let (mut client, peer) = channel();
    let mut value = recovery().receipt();
    value["phase"] = json!("continuation_accepted");
    value["known"]["destinationThreadId"] = json!("destination_1");
    value["known"]["preflightTurnId"] = json!("preflight_1");
    value["known"]["continuationTurnId"] = json!("task_1");
    let mut rec =
        Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &value).unwrap();
    let cancel = Cancellation::new();
    cancel.cancel();
    let error = rec
        .wait_continuation(&mut client, &cancel)
        .await
        .unwrap_err();
    assert!(
        error.uncertain,
        "already-set cancellation cannot imply accepted task rollback"
    );
    assert_eq!(error.known.continuation_turn_id.as_deref(), Some("task_1"));
    drop(peer);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn approval_during_created_readback_stays_review_after_restart() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        assert_eq!(req["method"], "thread/resume");
        send(
            &mut peer,
            json!({"id":401,"method":"item/tool/requestUserInput","params":{}}),
        )
        .await;
        assert!(recv(&mut peer).await.get("error").is_some());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    let mut value = recovery().receipt();
    value["phase"] = json!("created");
    value["known"]["destinationThreadId"] = json!("destination_1");
    let source = SourceSettings::from_value(&source_value()).unwrap();
    let mut rec = Recovery::restore(source.clone(), &value).unwrap();
    let empty = DestinationEvidence {
        thread_id: "destination_1".to_owned(),
        archived: false,
        turns: vec![],
    };
    assert_eq!(
        rec.verify_created(&mut client, &source, &empty, &cancel)
            .await
            .unwrap_err()
            .kind,
        ErrorKind::Review
    );
    assert_eq!(
        rec.phase(),
        Phase::Review,
        "readback approval/input cannot be forgotten on restart"
    );
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn worker_evidence_thread_cannot_be_reused_as_a_destination() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        initialize_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        let mut s = settings();
        s["thread"]["id"] = json!("worker_1");
        result(&mut peer, &req, s).await;
        assert!(timeout(Duration::from_millis(30), recv(&mut peer))
            .await
            .is_err());
    });
    let cancel = Cancellation::new();
    client.initialize(&cancel).await.unwrap();
    let mut rec = Recovery::new(
        SourceSettings::from_value(&source_value()).unwrap(),
        "worker_1:failed_1",
        "synthetic_claim",
    )
    .unwrap();
    rec.reserve_creation().unwrap();
    let err = rec.start_thread(&mut client, &cancel).await.unwrap_err();
    assert_eq!(err.known.destination_thread_id.as_deref(), Some("worker_1"));
    assert_eq!(err.kind, ErrorKind::Review);
    assert!(rec.reserve_preflight().is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn reused_preflight_turn_id_is_not_accepted_as_a_task_receipt() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        continued_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        result(
            &mut peer,
            &req,
            json!({"turn":{"id":"preflight_1","status":"completed"}}),
        )
        .await;
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    ready_to_continue(&mut client, &mut rec, &cancel).await;
    let err = rec
        .start_continuation(&mut client, "Authored synthetic checkpoint", &cancel)
        .await
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Review);
    assert!(err.uncertain);
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn naming_without_sealed_reservation_never_sends() {
    let (mut client,mut peer) = channel();
    let server = tokio::spawn(async move { create_peer(&mut peer).await;
        if let Ok(req) = timeout(Duration::from_millis(30),recv(&mut peer)).await {
            assert_eq!(req["method"],"thread/set_name"); result(&mut peer,&req,json!({})).await; 1
        } else { 0 }
    });
    let cancel = Cancellation::new(); let mut rec = recovery(); created(&mut client,&mut rec,&cancel).await;
    let result = rec.name_destination(&mut client,"Synthetic recovery",&cancel).await;
    assert!(result.is_err(),"optional name mutation also needs an explicit pre-send receipt barrier");
    assert_eq!(server.await.unwrap(),0); client.shutdown().await.unwrap();
}

#[tokio::test]
async fn finish_restored_new_client_cannot_ignore_conflicting_preflight_notification() {
    for reconcile_first in [false, true] {
        let (mut original, mut first_peer) = channel();
        let first_server = tokio::spawn(async move { prepared_peer(&mut first_peer).await; });
        let cancel = Cancellation::new();
        let mut rec = recovery();
        prepared(&mut original, &mut rec, &cancel).await;
        first_server.await.unwrap();
        original.shutdown().await.unwrap();
        let mut snapshot = rec.receipt();
        if reconcile_first { snapshot["phase"] = json!("preflight_accepted"); }
        let source = SourceSettings::from_value(&source_value()).unwrap();
        let mut restored = Recovery::restore(source.clone(), &snapshot).unwrap();
        let projection = evidence("preflight_1", TurnStatus::Completed);
        if reconcile_first {
            assert_eq!(restored.reconcile(Some(&projection)).unwrap(), Reconciliation::PreflightReady);
        }
        let (mut client, mut peer) = channel();
        let server = tokio::spawn(async move {
            initialize_peer(&mut peer).await;
            let req = recv(&mut peer).await;
            assert_eq!(req["method"], "thread/resume");
            send(&mut peer, json!({"method":"turn/completed","params":{"threadId":"destination_1",
                "turn":{"id":"preflight_1","status":"failed"}}})).await;
            result(&mut peer, &req, settings()).await;
        });
        client.initialize(&cancel).await.unwrap();
        let verified = restored.verify_destination(&mut client, &source, &projection, &cancel).await;
        assert!(verified.is_err(), "new-client failed evidence must not disappear behind a restored completed projection");
        assert_eq!(restored.phase(), Phase::Review);
        assert!(restored.reserve_continuation(1).is_err());
        server.await.unwrap();
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn finish_failed_preflight_result_cannot_be_reauthorized_by_restart_projection() {
    for status in ["failed", "interrupted", "unknown"] {
        let (mut client, mut peer) = channel();
        let server = tokio::spawn(async move {
            create_peer(&mut peer).await;
            let req = recv(&mut peer).await;
            assert_eq!(req["method"], "turn/start");
            result(&mut peer, &req, json!({"turn":{"id":"preflight_1","status":status}})).await;
        });
        let cancel = Cancellation::new();
        let mut rec = recovery();
        created(&mut client, &mut rec, &cancel).await;
        rec.reserve_preflight().unwrap();
        let _ = rec.start_preflight(&mut client, &cancel).await;
        // This is the exact acceptance receipt the driver seals before waiting.
        let mut restored = Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &rec.receipt()).unwrap();
        assert_eq!(restored.reconcile(Some(&evidence("preflight_1", TurnStatus::Completed))).unwrap(),
            Reconciliation::Unknown, "a failed/invalid RPC result must survive restart even if SQL later conflicts: {status}");
        assert_eq!(restored.phase(), Phase::Review);
        assert!(restored.reserve_continuation(1).is_err());
        server.await.unwrap();
        client.shutdown().await.unwrap();
    }
}

// Finish-pass regressions use authored peers only; no installed Codex.
#[test]
fn finish_restore_errors_retain_each_validated_known_id() {
    for cause in ["source", "version", "phase", "schema", "identity"] {
        let mut value = recovery().receipt();
        value["phase"] = json!("continuation_accepted");
        value["known"] = json!({"destinationThreadId":"destination_1",
            "preflightTurnId":"preflight_1","continuationTurnId":"task_1"});
        let mut source = SourceSettings::from_value(&source_value()).unwrap();
        match cause {
            "source" => source.model = "changed-model".to_owned(),
            "version" => value["version"] = json!(2),
            "phase" => value["phase"] = json!("fresh"),
            "schema" => value["unexpected"] = json!(true),
            "identity" => value["known"]["continuationTurnId"] = json!("invalid turn"),
            _ => unreachable!(),
        }
        let error = Recovery::restore(source, &value).err().expect("restore must reject");
        assert_eq!(error.known.destination_thread_id.as_deref(), Some("destination_1"), "cause={cause}");
        assert_eq!(error.known.preflight_turn_id.as_deref(), Some("preflight_1"), "cause={cause}");
        assert_eq!(error.known.continuation_turn_id.as_deref(), if cause == "identity" { None } else { Some("task_1") }, "cause={cause}");
        assert!(error.uncertain, "a rejected receipt cannot prove rollback");
    }
}

#[tokio::test]
async fn finish_naming_human_input_latches_review_across_restoration() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        prepared_peer(&mut peer).await;
        let name = recv(&mut peer).await;
        assert_eq!(name["method"], "thread/set_name");
        send(&mut peer, json!({"id":402,"method":"item/tool/requestUserInput","params":{}})).await;
        assert_eq!(recv(&mut peer).await["error"]["code"], -32000);
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    prepared(&mut client, &mut rec, &cancel).await;
    rec.reserve_name("Authored recovery").unwrap();
    assert_eq!(rec.name_destination(&mut client, "Authored recovery", &cancel).await.unwrap_err().kind, ErrorKind::Review);
    assert_eq!(rec.phase(), Phase::Review, "naming cannot leave a resumable preflight receipt");
    let mut restored = Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &rec.receipt()).unwrap();
    assert_eq!(restored.reconcile(Some(&evidence("preflight_1", TurnStatus::Completed))).unwrap(), Reconciliation::Unknown);
    assert!(restored.reserve_continuation(1).is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn finish_conflicting_completion_after_result_during_resume_requires_review() {
    let (mut client, mut peer) = channel();
    let server = tokio::spawn(async move {
        prepared_peer(&mut peer).await;
        let resume = recv(&mut peer).await;
        assert_eq!(resume["method"], "thread/resume");
        send(&mut peer, json!({"method":"turn/completed","params":{"threadId":"destination_1",
            "turn":{"id":"preflight_1","status":"failed"}}})).await;
        result(&mut peer, &resume, settings()).await;
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    prepared(&mut client, &mut rec, &cancel).await;
    let source = SourceSettings::from_value(&source_value()).unwrap();
    let verified = rec.verify_destination(&mut client, &source, &evidence("preflight_1", TurnStatus::Completed), &cancel).await;
    assert!(verified.is_err(), "a failed notification after a completed RPC result must not authorize continuation");
    assert_eq!(rec.phase(), Phase::Review);
    assert!(rec.reserve_continuation(1).is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

struct FinishBlockedWriter {
    inner: WriteHalf<DuplexStream>,
    block: Arc<std::sync::atomic::AtomicBool>,
    entered: Arc<std::sync::atomic::AtomicBool>,
}
impl tokio::io::AsyncWrite for FinishBlockedWriter {
    fn poll_write(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, bytes: &[u8]) -> std::task::Poll<std::io::Result<usize>> {
        if self.block.load(std::sync::atomic::Ordering::Acquire) {
            self.entered.store(true, std::sync::atomic::Ordering::Release);
            std::task::Poll::Pending
        } else {
            std::pin::Pin::new(&mut self.inner).poll_write(cx, bytes)
        }
    }
    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn finish_initialize_backpressured_ack_latches_receipt_before_drop() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (a, b) = duplex(16 * 1024);
    let (ar, aw) = split(a);
    let (br, bw) = split(b);
    let block = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));
    let mut client = Client::from_io(ar, FinishBlockedWriter { inner: aw, block: block.clone(), entered: entered.clone() }, limits()).unwrap();
    let mut peer = (BufReader::new(br), bw);
    let server = tokio::spawn(async move {
        assert_eq!(recv(&mut peer).await["method"], "initialize");
        block.store(true, Ordering::Release);
        send(&mut peer, json!({"id":404,"method":"item/tool/requestUserInput","params":{}})).await;
        assert!(timeout(Duration::from_millis(60), recv(&mut peer)).await.is_err());
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    assert!(timeout(Duration::from_millis(20), rec.initialize_client(&mut client, &cancel)).await.is_err());
    assert!(entered.load(Ordering::Acquire), "initialization must reach the blocked rejection write");
    assert_eq!(rec.phase(), Phase::Review, "initialization review cannot live only in disposable transport state");
    let mut restored = Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &rec.receipt()).unwrap();
    assert_eq!(restored.phase(), Phase::Review);
    assert!(restored.reserve_creation().is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn finish_dropped_backpressured_approval_ack_keeps_review_receipt() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (a, b) = duplex(16 * 1024);
    let (ar, aw) = split(a);
    let (br, bw) = split(b);
    let block = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));
    let mut client = Client::from_io(ar, FinishBlockedWriter { inner: aw, block: block.clone(), entered: entered.clone() }, limits()).unwrap();
    let mut peer = (BufReader::new(br), bw);
    let server = tokio::spawn(async move {
        create_peer(&mut peer).await;
        let req = recv(&mut peer).await;
        result(&mut peer, &req, json!({"turn":{"id":"preflight_1","status":"inProgress"}})).await;
        send(&mut peer, json!({"id":403,"method":"item/tool/requestUserInput","params":{}})).await;
        assert!(timeout(Duration::from_millis(60), recv(&mut peer)).await.is_err());
    });
    let cancel = Cancellation::new();
    let mut rec = recovery();
    created(&mut client, &mut rec, &cancel).await;
    rec.reserve_preflight().unwrap();
    rec.start_preflight(&mut client, &cancel).await.unwrap();
    block.store(true, Ordering::Release);
    assert!(timeout(Duration::from_millis(20), rec.wait_preflight(&mut client, &cancel)).await.is_err());
    assert!(entered.load(Ordering::Acquire), "test must reach the actual blocked ACK write");
    assert_eq!(rec.phase(), Phase::Review, "review must be in the current receipt before the ACK await");
    let mut restored = Recovery::restore(SourceSettings::from_value(&source_value()).unwrap(), &rec.receipt()).unwrap();
    assert_eq!(restored.reconcile(Some(&evidence("preflight_1", TurnStatus::Completed))).unwrap(), Reconciliation::Unknown);
    assert!(restored.reserve_continuation(1).is_err());
    server.await.unwrap();
    client.shutdown().await.unwrap();
}

fn cwd() -> String {
    std::env::current_dir()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned()
}

fn source_value() -> Value {
    json!({"threadId":"source_1", "cwd":cwd(), "modelProvider":"synthetic-provider",
        "model":"synthetic-model", "reasoningEffort":"high", "permissions": {
        "sandboxMode":"workspace-write", "approvalPolicy":"never", "networkAccess":true,
        "writableRoots":["C:/synthetic/extra"], "excludeSlashTmp":true, "excludeTmpdirEnvVar":true}})
}

#[test]
fn exact_workspace_plan_and_permissions() {
    let source = SourceSettings::from_value(&source_value()).unwrap();
    let plan = source.start_params().unwrap();
    assert_eq!(plan["ephemeral"], false);
    assert_eq!(plan["allowProviderModelFallback"], false);
    assert_eq!(plan["historyMode"], "paginated");
    assert_eq!(plan["runtimeWorkspaceRoots"], json!([cwd()]));
    assert_eq!(
        plan["config"]["sandbox_workspace_write"],
        json!({
        "writable_roots":["C:/synthetic/extra"], "network_access":true,
        "exclude_slash_tmp":true, "exclude_tmpdir_env_var":true})
    );
    let p = normalize_permissions(&json!({"type":"workspace_write", "network_access":true,
        "writable_roots":["C:/synthetic/extra"], "exclude_slash_tmp":true, "exclude_tmpdir_env_var":true}),
        &json!("never")).unwrap();
    assert_eq!(p, source.permissions);
    assert!(normalize_permissions(
        &json!({"type":"readOnly","network_access":"false"}),
        &json!("never")
    )
    .is_err());
    assert!(normalize_permissions(
        &json!({"type":"readOnly","network_access":true,"networkAccess":false}),
        &json!("never")
    )
    .is_err());
}

#[test]
fn recognized_managed_root_read_is_not_rejected() {
    let policy = json!({"type":"managed", "network":"enabled", "file_system": {
    "type":"restricted", "entries":[
      {"path":{"type":"special","value":{"kind":"root"}}, "access":"read"},
      {"path":{"type":"path","value":"C:/synthetic/repo"}, "access":"read", "missing_path_behavior":"skip"}
    ]}});
    let result = normalize_permissions(&policy, &json!("never"));
    assert!(
        result.is_ok(),
        "source-recognized managed root-read must normalize: {result:?}"
    );
    let result = result.unwrap();
    assert_eq!(result.sandbox_mode, "read-only");
    assert!(result.network_access);
    let mut write = policy.clone();
    write["file_system"]["entries"][1]["access"] = json!("write");
    assert!(normalize_permissions(&write, &json!("never")).is_err());
    let mut deny = policy.clone();
    deny["file_system"]["entries"][1]["access"] = json!("deny");
    assert!(normalize_permissions(&deny, &json!("never")).is_err());
    assert!(normalize_permissions(&policy, &json!("on-failure")).is_err());
}
