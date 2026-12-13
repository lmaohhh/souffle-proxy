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
