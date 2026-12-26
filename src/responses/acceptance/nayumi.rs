//! Synthetic end-to-end contracts for the opt-in request filter.
use super::*;

mod extended;

fn configure_filter(state: &mut Arc<AppState>, value: Value) {
    let slot = Arc::get_mut(&mut Arc::get_mut(state).unwrap().slots[0]).unwrap();
    let config = Arc::get_mut(&mut slot.config).unwrap();
    config.session_filter =
        crate::session_filter::SessionFilterConfig::parse("acceptance", Some(&value)).unwrap();
    slot.session_filter = crate::session_filter::SessionFilter::new(config.session_filter);
}

pub(super) async fn native_fixture(
    http3: bool,
    reply: Reply,
) -> (Arc<AppState>, Arc<Mutex<Vec<Captured>>>, Option<H3Fixture>) {
    if http3 {
        let fixture = h3_server(reply, None);
        let state = h3_state(fixture.addr);
        (state, fixture.captured.clone(), Some(fixture))
    } else {
        let (addr, captured) = server(reply).await;
        (
            native_state(&format!("http://{addr}/custom/v1")),
            captured,
            None,
        )
    }
}

pub(super) fn ok_reply() -> Reply {
    Reply {
        status: 200,
        headers: vec![("content-type", "application/json")],
        chunks: vec![Bytes::from_static(br#"{"status":"completed","output":[]}"#)],
    }
}

#[tokio::test]
async fn nayumi_strip_runs_after_injection_and_header_overrides_on_h2_and_h3() {
    let source = r#"{"model":"wrong","input":[ {"type":"reasoning","encrypted_content":"OPAQUE\\\u0041","summary":[]}, {"role":"user","content":"session_id must stay in content"}, {"type":"function_call_output","call_id":"call_keep","output":"tool output stays"} ],"tools":[ {"type":"function","name":"fixture","parameters":{"type":"object","properties":{"session_id":{"type":"string"},"status":{"type":"string"}}}} ],"text":{"format":{"type":"json_schema","name":"fixture","schema":{"properties":{"thread_id":{"type":"string"}}}}},"prompt_cache_key":"client-cache","thread_id":"remove","reasoning_effort":"remove","safe":{"session_id":"remove","keep":9007199254740993123456}}"#;
    let original: BTreeMap<String, Box<RawValue>> = serde_json::from_str(source).unwrap();
    for http3 in [false, true] {
        let (mut state, captured, _fixture) = native_fixture(http3, ok_reply()).await;
        configure_filter(&mut state, json!(true));
        {
            let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
            let config = Arc::get_mut(&mut slot.config).unwrap();
            config.extra_headers = HeaderOverrides::parse(
                "fixture", &json!({"User-Agent":"keep-this-agent","originator":"configured-remove","x-session-id":"configured-session"}),
            ).unwrap();
            config.inject = json!({"originator":"injected-remove","reasoning":{"effort":"max"}})
                .as_object()
                .unwrap()
                .clone();
            config.inject_raw = inject_to_raw(&config.inject).unwrap();
        }
        let mut incoming = request(
            "/v1/responses?keep=a%20b&session%5Fid=query-remove&keep=c",
            source,
        );
        incoming
            .headers_mut()
            .insert("originator", HeaderValue::from_static("caller-remove"));
        incoming.headers_mut().insert(
            "x-client-request-id",
            HeaderValue::from_static("caller-remove"),
        );
        let response = build_router(state.clone()).oneshot(incoming).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap(),
            br#"{"status":"completed","output":[]}"#.as_slice()
        );
        {
            let records = captured.lock().unwrap();
            assert_eq!(records.len(), 1);
            let record = &records[0];
            assert_eq!(record.path, "/custom/v1/responses?keep=a%20b&keep=c");
            for name in ["originator", "x-session-id", "x-client-request-id"] {
                assert!(
                    !record.headers.contains_key(name),
                    "{name} survived final filtering"
                );
            }
            assert_eq!(record.headers[header::USER_AGENT], "keep-this-agent");
            assert_eq!(record.headers[header::AUTHORIZATION], "Bearer sk-test");
            assert_eq!(
                record.headers[header::CONTENT_LENGTH],
                record.body.len().to_string()
            );
            let body: BTreeMap<String, Box<RawValue>> =
                serde_json::from_slice(&record.body).unwrap();
            for key in [
                "prompt_cache_key",
                "thread_id",
                "reasoning_effort",
                "originator",
            ] {
                assert!(!body.contains_key(key), "{key} survived body filtering");
            }
            for key in ["input", "tools", "text"] {
                assert_eq!(
                    body[key].get(),
                    original[key].get(),
                    "protected {key} changed"
                );
            }
            let safe: BTreeMap<String, Box<RawValue>> =
                serde_json::from_str(body["safe"].get()).unwrap();
            assert!(!safe.contains_key("session_id"));
            assert_eq!(safe["keep"].get(), "9007199254740993123456");
            let fields: Value = serde_json::from_slice(&record.body).unwrap();
            assert_eq!(fields["model"], "Souffle-6.1");
            assert_eq!(fields["reasoning"]["effort"], "max");
            assert_eq!(fields["reasoning"]["summary"], "detailed");
            assert_eq!(fields["store"], false);
            assert!(fields["include"]
                .as_array()
                .unwrap()
                .contains(&json!("reasoning.encrypted_content")));
        }
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.semaphore.available_permits(), 20);
    }
}

#[tokio::test]
async fn nayumi_default_off_preserves_identifiers_and_raw_query() {
    let (state, captured, _fixture) = native_fixture(false, ok_reply()).await;
    let source = r#"{"input":"fixture","prompt_cache_key":"keep-cache","thread_id":"keep-thread","safe":{"session_id":"keep-nested"}}"#;
    let mut incoming = request("/v1/responses?session%5Fid=keep&a=b%20c&a=d", source);
    incoming
        .headers_mut()
        .insert("originator", HeaderValue::from_static("keep-originator"));
    let response = build_router(state).oneshot(incoming).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let records = captured.lock().unwrap();
    assert_eq!(
        records[0].path,
        "/custom/v1/responses?session%5Fid=keep&a=b%20c&a=d"
    );
    assert_eq!(records[0].headers["originator"], "keep-originator");
    let body: Value = serde_json::from_slice(&records[0].body).unwrap();
    assert_eq!(body["prompt_cache_key"], "keep-cache");
    assert_eq!(body["thread_id"], "keep-thread");
    assert_eq!(body["safe"]["session_id"], "keep-nested");
}

#[tokio::test]
async fn nayumi_rotation_changes_on_89_and_177_and_aligns_carriers_on_h2_and_h3() {
    for http3 in [false, true] {
        let (mut state, captured, _fixture) = native_fixture(http3, ok_reply()).await;
        configure_filter(&mut state, json!({"mode":"rotate","rotate_every":88}));
        let router = build_router(state.clone());
        for _ in 1..=177 {
            let mut incoming = request(
                "/v1/responses?session_id=query-session&keep=a%20b",
                r#"{"input":"synthetic","prompt_cache_key":"hermes-logical-scope","thread_id":"remove"}"#,
            );
            incoming
                .headers_mut()
                .insert("session_id", HeaderValue::from_static("header-session"));
            incoming.headers_mut().insert(
                "x-client-request-id",
                HeaderValue::from_static("header-request"),
            );
            let response = router.clone().oneshot(incoming).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
        }
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 177);
        let keys: Vec<String> = records
            .iter()
            .map(|record| {
                let body: Value = serde_json::from_slice(&record.body).unwrap();
                assert!(body.get("thread_id").is_none());
                let key = body["prompt_cache_key"].as_str().unwrap().to_owned();
                assert_ne!(key, "hermes-logical-scope");
                assert_eq!(record.headers["session_id"], key);
                assert_eq!(record.headers["x-client-request-id"], key);
                assert_eq!(
                    record.path,
                    format!("/custom/v1/responses?session_id={key}&keep=a%20b")
                );
                key
            })
            .collect();
        assert!(keys[..88].iter().all(|key| key == &keys[0]));
        assert!(keys[88..176].iter().all(|key| key == &keys[88]));
        assert_ne!(keys[0], keys[88]);
        assert_ne!(keys[88], keys[176]);
        assert_ne!(keys[0], keys[176]);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn nayumi_rotation_reuses_one_reservation_for_chat_429_and_500_retries() {
    for status in [429, 500] {
        let (addr, captured) = server(Reply {
            status,
            headers: vec![("content-type", "application/json")],
            chunks: vec![Bytes::from_static(
                br#"{"error":{"message":"synthetic retry fixture"}}"#,
            )],
        })
        .await;
        let mut state = crate::tests::make_test_app_state(&format!("http://{addr}/v1"), false, 2);
        configure_filter(&mut state, json!({"mode":"rotate","rotate_every":1}));
        for _ in 0..2 {
            let response = build_router(state.clone()).oneshot(request(
                "/v1/chat/completions",
                r#"{"model":"deepseek-souffle","messages":[{"role":"user","content":"synthetic"}],"prompt_cache_key":"same-session"}"#,
            )).await.unwrap();
            assert_eq!(response.status().as_u16(), status);
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
        }
        let records = captured.lock().unwrap();
        assert_eq!(
            records.len(),
            4,
            "both requests retain their two-attempt retry budget"
        );
        assert_eq!(records[0].body, records[1].body);
        assert_eq!(records[2].body, records[3].body);
        let first: Value = serde_json::from_slice(&records[0].body).unwrap();
        let next: Value = serde_json::from_slice(&records[2].body).unwrap();
        assert_ne!(first["prompt_cache_key"], "same-session");
        assert_ne!(first["prompt_cache_key"], next["prompt_cache_key"]);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn nayumi_filter_does_not_erase_unsupported_native_continuation_before_validation() {
    let (mut state, captured, _fixture) = native_fixture(false, ok_reply()).await;
    configure_filter(&mut state, json!(true));
    for source in [
        r#"{"input":"fixture","previous_response_id":"resp_existing"}"#,
        r#"{"input":[{"type":"item_reference","id":"item_existing"}]}"#,
    ] {
        let response = build_router(state.clone())
            .oneshot(request("/v1/responses", source))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
    }
    assert!(captured.lock().unwrap().is_empty());
}

#[tokio::test]
async fn nayumi_rotation_covers_auxiliary_operations_without_adding_generation_fields() {
    let (mut state, captured, _fixture) = native_fixture(false, ok_reply()).await;
    configure_filter(&mut state, json!({"mode":"rotate","rotate_every":2}));
    for suffix in ["", "/compact", "/input_tokens"] {
        let response = build_router(state.clone())
            .oneshot(request(
                &format!("/v1/responses{suffix}"),
                r#"{"input":"fixture","prompt_cache_key":"scope","originator":"remove"}"#,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
    }
    let records = captured.lock().unwrap();
    assert_eq!(records.len(), 3);
    let bodies: Vec<Value> = records
        .iter()
        .map(|record| serde_json::from_slice(&record.body).unwrap())
        .collect();
    assert_eq!(bodies[0]["prompt_cache_key"], bodies[1]["prompt_cache_key"]);
    assert_ne!(bodies[1]["prompt_cache_key"], bodies[2]["prompt_cache_key"]);
    for body in &bodies[1..] {
        for key in ["reasoning", "store", "include", "originator"] {
            assert!(body.get(key).is_none(), "auxiliary endpoint gained {key}");
        }
    }
}

#[tokio::test]
async fn nayumi_native_status_retries_reuse_one_reservation_on_h2_and_h3() {
    for http3 in [false, true] {
        let (mut state, captured, _fixture) = native_fixture(http3, Reply {
            status: 429,
            headers: vec![("content-type", "application/json")],
            chunks: vec![Bytes::from_static(br#"{"error":{"message":"synthetic rate limit"}}"#)],
        }).await;
        configure_filter(&mut state, json!({"mode":"rotate","rotate_every":1}));
        let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
        Arc::get_mut(&mut slot.config).unwrap().max_retry = 2;
        for _ in 0..2 {
            let response = build_router(state.clone()).oneshot(request(
                "/v1/responses?session_id=synthetic-scope",
                r#"{"input":"synthetic fixture","prompt_cache_key":"synthetic-scope"}"#,
            )).await.unwrap();
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        }
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 4);
        assert_eq!(records[0].body, records[1].body);
        assert_eq!(records[2].body, records[3].body);
        assert_eq!(records[0].path, records[1].path);
        assert_eq!(records[2].path, records[3].path);
        let keys: Vec<String> = records.iter().map(|record| {
            let payload: Value = serde_json::from_slice(&record.body).unwrap();
            payload["prompt_cache_key"].as_str().unwrap().to_owned()
        }).collect();
        assert_ne!(keys[0], "synthetic-scope");
        assert_ne!(keys[0], keys[2]);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 2);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.semaphore.available_permits(), 20);
    }
}

#[tokio::test]
async fn nayumi_enabled_keeps_native_sse_bytes_and_respects_404_retry_policy() {
    for (status, streaming, content_type, wire) in [
        (200, true, "text/event-stream", format!("event: future.event\ndata: {{\"type\":\"future.event\",\"status\":\"opaque\"}}\n\n{}", completed())),
        (404, false, "application/json", r#"{"error":{"code":"not_found","message":"synthetic"}}"#.to_owned()),
    ] {
        let (mut state, captured, _fixture) = native_fixture(true, Reply {
            status,
            headers: vec![("content-type", content_type)],
            chunks: wire.as_bytes().chunks(7).map(Bytes::copy_from_slice).collect(),
        }).await;
        configure_filter(&mut state, json!({"mode":"rotate","rotate_every":88}));
        let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
        Arc::get_mut(&mut slot.config).unwrap().max_retry = 2;
        let source = format!(r#"{{"input":"synthetic","prompt_cache_key":"scope","stream":{streaming}}}"#);
        let response = build_router(state).oneshot(request("/v1/responses", &source)).await.unwrap();
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(axum::body::to_bytes(response.into_body(), 16384).await.unwrap(), wire);

        // A pre-commit 404 can consume the retry budget. A successful stream
        // must never be replayed, and retries must reuse the same filtered body.
        let records = captured.lock().unwrap();
        let retry = status == 404 && cfg!(feature = "retry-400");
        assert_eq!(records.len(), if retry { 2 } else { 1 });
        let payload: Value = serde_json::from_slice(&records[0].body).unwrap();
        let key = payload["prompt_cache_key"].as_str().unwrap();
        assert!(!key.is_empty() && key != "scope");
        if retry {
            assert_eq!(records[0].path, records[1].path);
            assert_eq!(records[0].body, records[1].body);
        }
    }
}
