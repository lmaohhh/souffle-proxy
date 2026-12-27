//! Scripted loopback peers shared by ordinary and enabled Responses Create.
use super::*;

const DIAGNOSTIC: &str =
    "loop detected: request looped back from upstream ext-channel#26(zoowyoo.xyz)";
const INPUT: &str = r#"{"input":[{"role":"user","content":"authored loop test"}],"session_id":"loop-source","prompt_cache_key":"loop-source"}"#;

fn bad_request(media: &'static str, wire: &str) -> Reply {
    Reply {
        status: 400,
        headers: vec![
            ("content-type", media),
            ("x-request-id", "loop-final"),
            ("retry-after", "9999"),
        ],
        chunks: wire
            .as_bytes()
            .chunks(7)
            .map(Bytes::copy_from_slice)
            .collect(),
    }
}

async fn fixture(
    http3: bool,
    codex: bool,
    replies: Vec<Reply>,
    n: usize,
) -> (Arc<AppState>, Arc<Mutex<Vec<Captured>>>, Option<H3Fixture>) {
    let (mut state, captured, peer) = sequence_fixture(http3, replies, n).await;
    let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
    Arc::get_mut(&mut slot.config).unwrap().codex.enabled = codex;
    (state, captured, peer)
}

async fn recover(codex: bool) {
    for http3 in [false, true] {
        let replies = vec![
            bad_request("application/json", &format!(r#"{{"error":{{"message":"{DIAGNOSTIC}"}}}}"#)),
            bad_request("text/plain", "HTTP 400: loop detected: request looped back from upstream ext-channel#7(node-2.example.org)\r\n"),
            ok_reply(),
        ];
        let (state, captured, _peer) = fixture(http3, codex, replies, 3).await;
        let response = build_router(state.clone())
            .oneshot(request("/v1/responses?case=loop", INPUT))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "codex={codex} h3={http3} submissions={}",
            captured.lock().unwrap().len()
        );
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            r#"{"status":"completed","output":[]}"#
        );
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 3);
        for record in records.iter() {
            assert_eq!(record.path, "/custom/v1/responses?case=loop");
            assert_eq!(record.body, records[0].body);
            let body: Value = serde_json::from_slice(&record.body).unwrap();
            assert_eq!(body["session_id"], "loop-source");
            assert_eq!(body["prompt_cache_key"], "loop-source");
        }
    }
}

#[tokio::test]
async fn native_recovers_h2_h3() {
    recover(false).await;
}

#[tokio::test]
async fn codex_recovers_h2_h3() {
    recover(true).await;
}

const SSE: &str = "text/event-stream; charset=utf-8";
const STREAM: &str = r#"{"input":[{"role":"user","content":"authored streaming loop"}],"stream":true,"session_id":"stream-seed"}"#;

fn loop_frame() -> String {
    format!("event: error\r\ndata: {{\"message\":\"HTTP 400: {DIAGNOSTIC}\"}}\r\n\r\n")
}

async fn stream_recovery(codex: bool) {
    for http3 in [false, true] {
        let success = Reply {
            status: 200,
            headers: vec![("content-type", SSE)],
            chunks: vec![Bytes::from_static(completed().as_bytes())],
        };
        let (state, captured, _peer) = fixture(
            http3,
            codex,
            vec![bad_request(SSE, &loop_frame()), success],
            2,
        )
        .await;
        let response = build_router(state)
            .oneshot(request("/responses", STREAM))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "codex={codex} h3={http3} submissions={}",
            captured.lock().unwrap().len()
        );
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
            completed()
        );
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].body, records[1].body);
    }
}

#[tokio::test]
async fn native_error_only_sse_h2_h3() {
    stream_recovery(false).await;
}

#[tokio::test]
async fn codex_error_only_sse_h2_h3() {
    stream_recovery(true).await;
}

#[tokio::test]
async fn codex_channel_domain_never_requests_session_rotation() {
    // The domain can contain words also used by the session-error fallback.
    let message = DIAGNOSTIC.replace("zoowyoo.xyz", "session-expired.example");
    for http3 in [false, true] {
        for (media, wire) in [
            (
                "application/json",
                format!(r#"{{"error":{{"message":"{message}"}}}}"#),
            ),
            (SSE, loop_frame().replace(DIAGNOSTIC, &message)),
        ] {
            let (state, captured, _peer) =
                fixture(http3, true, vec![bad_request(media, &wire)], 8).await;
            let response = crate::codex::runtime::fast_test_retries(
                build_router(state.clone()).oneshot(request("/v1/responses", INPUT)),
            )
            .await
            .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let records = captured.lock().unwrap();
            assert_eq!(records.len(), 3, "{media} h3={http3}");
            assert!(records.iter().all(|r| r.body == records[0].body));
            assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 3);
        }
    }
}

const DELTA: &str = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"visible\"}\n\n";

async fn assert_last_reply(
    http3: bool,
    codex: bool,
    path: &str,
    input: &str,
    mut replies: Vec<Reply>,
    n: usize,
) {
    let count = replies.len();
    let last = replies.last().unwrap().clone();
    replies.push(ok_reply()); // A hidden extra send must fail the assertion.
    let (state, captured, _peer) = fixture(http3, codex, replies, n).await;
    let response = build_router(state.clone())
        .oneshot(request(path, input))
        .await
        .unwrap();
    assert_eq!(
        response.status().as_u16(),
        last.status,
        "{path} codex={codex} h3={http3} n={n} expected {count} sends"
    );
    for (name, value) in last.headers {
        assert_eq!(response.headers()[name], value, "last {name}");
    }
    let body = axum::body::to_bytes(response.into_body(), 65536)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), last.chunks.concat());
    let records = captured.lock().unwrap();
    assert_eq!(
        records.len(),
        count,
        "{path} codex={codex} h3={http3} n={n}"
    );
    assert!(records.iter().all(|record| record.body == records[0].body));
    assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), count);
    assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
    assert_eq!(state.semaphore.available_permits(), 20);
}

async fn budgets(http3: bool, codex: bool) {
    let first = Reply {
        status: 400,
        headers: vec![("x-request-id", "first"), ("retry-after", "1")],
        chunks: vec![Bytes::from_static(DIAGNOSTIC.as_bytes())],
    };
    let nested = bad_request(
        "application/json",
        &format!(r#"{{"response":{{"error":{{"message":"{DIAGNOSTIC}"}},"output":[]}}}}"#),
    );
    let last = bad_request("application/json; charset=utf-8", &format!(" {{\"type\":\"error\", \"message\":\"HTTP 400: {DIAGNOSTIC}\", \"code\":\"relay_error\"}}\n"));
    let busy = Reply {
        status: 429,
        headers: vec![],
        chunks: vec![Bytes::from_static(b"busy")],
    };
    // Verify both an exhausted total and a smaller per-cause cap, with a
    // non-loop failure consuming the same total and not resetting the cap.
    for (n, sequence) in [
        (1, vec![first.clone()]),
        (2, vec![last.clone(), nested.clone()]),
        (3, vec![busy.clone(), nested.clone(), last.clone()]),
        (8, vec![first, busy, nested, last]),
    ] {
        assert_last_reply(http3, codex, "/v1/responses", INPUT, sequence, n).await;
    }
}

#[tokio::test]
async fn souffle_stubborn_replaces_attempt_count_but_not_loop_cap_h2_h3() {
    for codex in [false, true] {
        for http3 in [false, true] {
            let busy = Reply {
                status: 429,
                headers: vec![],
                chunks: vec![Bytes::from_static(b"busy")],
            };
            let bad = bad_request("text/plain", DIAGNOSTIC);
            let replies = vec![busy, bad.clone(), bad.clone(), bad, ok_reply()];
            let (mut state, captured, _peer) = fixture(http3, codex, replies, 1).await;
            let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
            Arc::get_mut(&mut slot.config).unwrap().souffle_stubborn = true;
            let response = crate::codex::runtime::fast_test_retries(
                build_router(state.clone()).oneshot(request("/v1/responses", INPUT)),
            )
            .await
            .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "codex={codex} h3={http3}");
            assert_eq!(response.headers()["x-request-id"], "loop-final");
            assert_eq!(axum::body::to_bytes(response.into_body(), 1024).await.unwrap(), DIAGNOSTIC);
            assert_eq!(captured.lock().unwrap().len(), 4, "codex={codex} h3={http3}");
            assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 4);
        }
    }
}

#[tokio::test]
async fn exhaustion_and_shared_allowance_h2_h3() {
    tokio::join!(
        budgets(false, false),
        budgets(false, true),
        budgets(true, false),
        budgets(true, true)
    );
}

#[tokio::test]
async fn near_misses_other_operations_and_200_never_gain_a_loop_retry_h2_h3() {
    for http3 in [false, true] {
        for codex in [false, true] {
            let mut encoded = bad_request("text/plain", DIAGNOSTIC);
            encoded.headers.push(("content-encoding", "gzip"));
            let mut failed = bad_request(
                "application/json",
                &format!(r#"{{"status":"failed","error":{{"message":"{DIAGNOSTIC}"}}}}"#),
            );
            failed.status = 200;
            let mut forbidden = bad_request("text/plain", DIAGNOSTIC);
            forbidden.status = 403;
            for reply in [
                bad_request("text/plain", &format!("echoed: {DIAGNOSTIC}")),
                bad_request(
                    "application/json",
                    r#"{"error":{"message":"This conversation has reached 100 model turns."}}"#,
                ),
                bad_request(
                    "application/json",
                    &format!(r#"{{"error":{{"message":"{DIAGNOSTIC} more"}}}}"#),
                ),
                bad_request(
                    "application/json",
                    &format!(r#"{{"metadata":{{"error":{{"message":"{DIAGNOSTIC}"}}}}}}"#),
                ),
                bad_request(
                    "application/json",
                    &format!(
                        r#"{{"response":{{"output":[{{"text":"visible"}}],"error":{{"message":"{DIAGNOSTIC}"}}}}}}"#
                    ),
                ),
                encoded,
                forbidden,
                failed,
            ] {
                let retry_403 = reply.status == 403 && cfg!(feature = "retry-400");
                let replies = if retry_403 {
                    vec![reply, ok_reply()]
                } else {
                    vec![reply]
                };
                assert_last_reply(http3, codex, "/responses", INPUT, replies, 4).await;
            }
            for path in ["/responses/compact", "/v1/responses/input_tokens"] {
                assert_last_reply(
                    http3,
                    codex,
                    path,
                    r#"{"input":"authored"}"#,
                    vec![bad_request("text/plain", DIAGNOSTIC)],
                    4,
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn no_replay_of_mixed_or_generated_streams_h2_h3() {
    for http3 in [false, true] {
        for codex in [false, true] {
            let error = loop_frame();
            for wire in [
                format!("{DELTA}{error}"),
                format!("{error}{DELTA}"),
                format!("{error}data: partial"),
                format!("{error}data: not-json\n\n"),
                format!("data: {{\"type\":\"error\",\"message\":\"other\"}}\n\n{error}"),
                format!(
                    "event: unknown\ndata: {{\"type\":\"error\",\"message\":\"{DIAGNOSTIC}\"}}\n\n"
                ),
            ] {
                assert_last_reply(
                    http3,
                    codex,
                    "/responses",
                    STREAM,
                    vec![bad_request(SSE, &wire)],
                    3,
                )
                .await;
            }
            let mut reply = bad_request(SSE, &format!("{DELTA}{error}"));
            reply.status = 200;
            assert_last_reply(http3, codex, "/v1/responses", STREAM, vec![reply], 3).await;
        }
    }
}

async fn cancel_during_backoff(http3: bool, codex: bool) {
    let sent = Arc::new(tokio::sync::Notify::new());
    let controls = PeerControls {
        body_sent: Some(sent.clone()),
        ..Default::default()
    };
    let (mut state, captured, _peer) = sequence_fixture_controlled(
        http3,
        vec![bad_request("text/plain", DIAGNOSTIC), ok_reply()],
        3,
        controls,
    )
    .await;
    let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
    Arc::get_mut(&mut slot.config).unwrap().codex.enabled = codex;
    let mut pending =
        Box::pin(build_router(state.clone()).oneshot(request("/v1/responses", INPUT)));
    tokio::select! {
        reply = &mut pending => panic!("unexpected early response {reply:?}"),
        () = sent.notified() => {},
        () = tokio::time::sleep(Duration::from_secs(3)) => panic!("peer did not send 400"),
    }
    // Real first delay is 750–1250 ms. Poll through receipt, cancel the
    // owning future, and keep the peer up past the entire retry window.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err()
    );
    assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 1);
    drop(pending);
    assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
    assert_eq!(state.semaphore.available_permits(), 20);
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert_eq!(captured.lock().unwrap().len(), 1);
    assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn cancellation_during_real_backoff_releases_permit_h2_h3() {
    tokio::join!(
        cancel_during_backoff(false, false),
        cancel_during_backoff(false, true),
        cancel_during_backoff(true, false),
        cancel_during_backoff(true, true)
    );
}
