//! Authored synthetic mounted-router contracts for the separate Codex mode.
use super::nayumi::{native_fixture, ok_reply};
use super::*;
use crate::codex::RawMap;

mod upstream_loop;

// Exercise the real stdout sink in isolation: concurrent tests must not
// contribute unrelated request lines to this assertion.
#[test]
fn codex_retry_log_reports_fragmented_upstream_error() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "responses::acceptance::codex_mode::codex_residual_f2_error_only_429_h2", "--nocapture"])
        .output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let line = stdout.lines().find(|line| line.contains("physical submission 1/2"))
        .expect("missing Codex retry log");
    assert!(line.contains("Upstream HTTP 429:") && line.contains("rate_limit_exceeded"), "{line}");
    assert!(line.contains("Auto-retry in ") && line.contains("Retry-After ignored"), "{line}");
}

fn configure_codex(state: &mut Arc<AppState>, rotate_after: u64) {
    let slot = Arc::get_mut(&mut Arc::get_mut(state).unwrap().slots[0]).unwrap();
    let config = Arc::get_mut(&mut slot.config).unwrap();
    config.codex = crate::codex::config::CodexConfig {
        enabled: true,
        rotate_after,
        keep_turns: Some(100),
    };
}

#[tokio::test]
async fn codex_maximal_raw_native_alias_boundary_and_auxiliary_exclusion_h2_h3() {
    let input = r#"[{"role":"user","content":"older authored requirement"},{"role":"assistant","content":"older authored answer"},{"role":"user","content":"latest authored request"},{"type":"reasoning","encrypted_content":"OPAQUE","opaque":9007199254740993123456,"opaque":1e9999}]"#;
    let source = format!(
        r#"{{"model":"wrong","input":{input},"session_id":"original","prompt_cache_key":"original","safe":{{"session_id":"stay"}}}}"#
    );
    for http3 in [false, true] {
        let (mut state, captured, _fixture) = native_fixture(http3, ok_reply()).await;
        configure_codex(&mut state, 1);
        for _ in 0..2 {
            let response = build_router(state.clone())
                .oneshot(request("/v1/responses?session_id=query-stays", &source))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
        }
        let records = std::mem::take(&mut *captured.lock().unwrap());
        assert_eq!(records.len(), 2);
        for record in records.iter() {
            let fields: BTreeMap<String, Box<RawValue>> =
                serde_json::from_slice(&record.body).unwrap();
            let items: Vec<Box<RawValue>> = serde_json::from_str(fields["input"].get()).unwrap();
            assert_eq!(items.len(), 3, "old user+assistant should be one archive");
            assert!(items[0].get().contains("[Conversation archive:"));
            assert_eq!(
                items[1].get(),
                r#"{"role":"user","content":"latest authored request"}"#
            );
            assert_eq!(
                items[2].get(),
                r#"{"type":"reasoning","encrypted_content":"OPAQUE","opaque":9007199254740993123456,"opaque":1e9999}"#
            );
            assert_eq!(fields["safe"].get(), r#"{"session_id":"stay"}"#);
            assert_eq!(fields["session_id"].get(), fields["prompt_cache_key"].get());
            assert_eq!(record.path, "/custom/v1/responses?session_id=query-stays");
        }
        let first: RawMap = serde_json::from_slice(&records[0].body).unwrap();
        let second: RawMap = serde_json::from_slice(&records[1].body).unwrap();
        assert_eq!(first["session_id"].get(), "\"original\"");
        assert_ne!(second["session_id"].get(), "\"original\"");
        assert_eq!(
            records[1].headers["session_id"].to_str().unwrap(),
            serde_json::from_str::<String>(second["session_id"].get()).unwrap()
        );
        drop(records);
        for suffix in ["input_tokens", "compact"] {
            let response = build_router(state.clone())
                .oneshot(request(&format!("/v1/responses/{suffix}"), &source))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
        }
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 2);
        for (record, suffix) in records.iter().zip(["input_tokens", "compact"]) {
            let raw: RawMap = serde_json::from_slice(&record.body).unwrap();
            assert_eq!(raw["input"].get(), input);
            assert_eq!(raw["session_id"].get(), "\"original\"");
            assert!(!record.headers.contains_key("session_id"));
            assert_eq!(record.path, format!("/custom/v1/responses/{suffix}"));
        }
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn codex_duplicate_routing_is_rejected_before_any_selected_slot_send() {
    let (mut state, captured, _fixture) = native_fixture(false, ok_reply()).await;
    configure_codex(&mut state, 0);
    for body in [
        r#"{"model":"x","model":"y","input":[]}"#,
        r#"{"input":[],"input":[]}"#,
        r#"{"store":true,"store":false,"input":[]}"#,
    ] {
        let response = build_router(state.clone())
            .oneshot(request("/v1/responses", body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    assert!(captured.lock().unwrap().is_empty());
    assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 0);
}
#[tokio::test]
async fn codex_selected_controls_preserve_off_slot_in_both_orders_h2_h3() {
    for http3 in [false, true] {
        for enabled_index in [0, 1] {
            let (mut state, first_calls, _first) = native_fixture(http3, ok_reply()).await;
            let (mut second, second_calls, _second) = native_fixture(http3, ok_reply()).await;
            if enabled_index == 0 {
                configure_codex(&mut state, 0);
            } else {
                configure_codex(&mut second, 0);
            }
            Arc::get_mut(&mut state)
                .unwrap()
                .slots
                .push(second.slots[0].clone());
            drop(second);
            let off_model = if enabled_index == 0 {
                "deepseek-sol"
            } else {
                "deepseek-souffle"
            };
            let enabled_model = if enabled_index == 0 {
                "deepseek-souffle"
            } else {
                "deepseek-sol"
            };
            let off_source = format!(
                r#"{{"model":"{off_model}","input":[],"session_id":"first","session_id":"last","prompt_cache_key":"first","prompt_cache_key":"last"}}"#
            );
            let response = build_router(state.clone())
                .oneshot(request("/v1/responses", &off_source))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::OK,
                "selected Off compatibility transport={http3} enabled={enabled_index}"
            );
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            for (index, calls) in [&first_calls, &second_calls].into_iter().enumerate() {
                let records = calls.lock().unwrap();
                assert_eq!(records.len(), usize::from(index != enabled_index));
                if let Some(record) = records.first() {
                    let body: RawMap = serde_json::from_slice(&record.body).unwrap();
                    assert_eq!(body["session_id"].get(), "\"last\"");
                    assert_eq!(body["prompt_cache_key"].get(), "\"last\"");
                    assert!(!record.headers.contains_key("session_id"));
                }
            }
            for duplicate in [
                r#""session_id":"first","session_id":"last""#,
                r#""prompt_cache_key":"first","prompt_cache_key":"last""#,
                r#""input":[],"input":[]"#,
                r#""store":true,"store":false"#,
            ] {
                let source = format!(r#"{{"model":"{enabled_model}",{duplicate}}}"#);
                let response = build_router(state.clone())
                    .oneshot(request("/v1/responses", &source))
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::BAD_REQUEST,
                    "enabled duplicate {duplicate}"
                );
            }
            for (a, b) in [
                (off_model, off_model),
                (off_model, enabled_model),
                (enabled_model, off_model),
            ] {
                let source = format!(r#"{{"model":"{a}","mo\u0064el":"{b}","input":[]}}"#);
                let response = build_router(state.clone())
                    .oneshot(request("/v1/responses", &source))
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::BAD_REQUEST,
                    "global routing duplicate"
                );
            }
            assert_eq!(
                first_calls.lock().unwrap().len() + second_calls.lock().unwrap().len(),
                1
            );
            assert_eq!(
                state.slots[enabled_index].key_index.load(Ordering::Relaxed),
                0
            );
            assert_eq!(state.semaphore.available_permits(), 20);
        }
    }
}

#[tokio::test]
async fn codex_response_framing_200_json_recovers_h2_h3() {
    for http3 in [false, true] {
        let mut error = limit_reply("session_expired");
        error.status = 200;
        response_framing_recovers(http3, error).await;
    }
}

#[tokio::test]
async fn codex_response_framing_400_sse_recovers_h2_h3() {
    for http3 in [false, true] {
        let error = Reply {
            status: 400,
            headers: vec![("content-type", "Text/Event-Stream; charset=utf-8")],
            chunks: b"event: error\r\ndata: {\"code\":\"session_expired\"}\r\n\r\n"
                .chunks(3)
                .map(Bytes::copy_from_slice)
                .collect(),
        };
        response_framing_recovers(http3, error).await;
    }
}

async fn response_framing_recovers(http3: bool, error: Reply) {
    let final_wire = completed();
    let success = Reply {
        status: 200,
        headers: vec![("content-type", "text/event-stream")],
        chunks: final_wire
            .as_bytes()
            .chunks(7)
            .map(Bytes::copy_from_slice)
            .collect(),
    };
    let (state, captured, _fixture) = sequence_fixture(http3, vec![error, success], 3).await;
    let source = r#"{"input":[{"role":"user","content":"old authored task"},{"role":"assistant","content":"old authored answer"},{"role":"user","content":"new authored task"}],"session_id":"source","prompt_cache_key":"source","stream":true}"#;
    let response = crate::codex::runtime::fast_test_retries(
        build_router(state.clone()).oneshot(request("/v1/responses?fixture=framing", source)),
    )
    .await
    .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "framing transport={http3}"
    );
    assert_eq!(
        captured.lock().unwrap().len(),
        2,
        "recover structured error using response grammar transport={http3}"
    );
    let wire = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    assert_eq!(
        wire.as_ref(),
        final_wire.as_bytes(),
        "only final generation transport={http3}"
    );
    let records = captured.lock().unwrap();
    assert_eq!(
        records.len(),
        2,
        "two physical submissions transport={http3}"
    );
    let first: RawMap = serde_json::from_slice(&records[0].body).unwrap();
    let second: RawMap = serde_json::from_slice(&records[1].body).unwrap();
    assert_eq!(
        first["input"].get(),
        second["input"].get(),
        "history rebuilt from immutable original"
    );
    assert_eq!(first["session_id"].get(), "\"source\"");
    assert_ne!(first["session_id"].get(), second["session_id"].get());
    assert_eq!(second["session_id"].get(), second["prompt_cache_key"].get());
    assert_eq!(
        records[1].headers["session_id"],
        serde_json::from_str::<String>(second["session_id"].get()).unwrap()
    );
    for record in records.iter() {
        assert_eq!(record.headers[header::AUTHORIZATION], "Bearer sk-test");
        assert_eq!(record.path, "/custom/v1/responses?fixture=framing");
    }
    assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 2);
    assert_eq!(state.semaphore.available_permits(), 20);
    assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn codex_substantive_unknown_and_malformed_preludes_close_replay_h2_h3() {
    let error = "event: error\ndata: {\"code\":\"session_expired\"}\n\n";
    for http3 in [false, true] {
        for status in [200, 400, 429, 500] {
            for prefix in [
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"authored visible\"}\n\n",
            "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"authored thought\"}\n\n",
            "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"arguments\":\"{}\"}}\n\n",
            "data: {\"type\":\"future.provider.event\",\"raw\":\"\\u0041\"}\n\n",
            "data: not-json\n\n",
        ] {
            let wire=format!("{prefix}{error}");
            let reply=Reply {status,headers:vec![("content-type","text/event-stream")],
                chunks:wire.as_bytes().chunks(11).map(Bytes::copy_from_slice).collect()};
            let (state,captured,_fixture)=sequence_fixture(http3,vec![reply],3).await;
            let response=build_router(state.clone()).oneshot(request("/v1/responses",r#"{"input":[{"role":"user","content":"authored"}],"session_id":"source","stream":true}"#)).await.unwrap();
            assert_eq!(response.status().as_u16(),status);
            assert_eq!(axum::body::to_bytes(response.into_body(),8192).await.unwrap(),wire);
            assert_eq!(captured.lock().unwrap().len(),1,"no replay prefix={prefix} status={status} transport={http3}");
            assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed),1);
            assert_eq!(state.semaphore.available_permits(),20);
            assert_eq!(state.stats.success_count.load(Ordering::Relaxed),0);
            assert_eq!(state.stats.error_count.load(Ordering::Relaxed),1);
        }
        }
    }
}

#[tokio::test]
async fn codex_prefix_overflow_and_raw_tail_are_forwarded_without_replay_h2_h3() {
    for http3 in [false, true] {
        let prefix = format!(
            ":{}\n\n",
            "authored-comment".repeat(crate::codex::preflight::PREFIX_CAP / 15 + 2)
        );
        let raw_event =
            "event: future.event\r\ndata: {\"type\":\"future.event\",\"raw\":\"\\u0041\"}\r\n\r\n";
        let tail = format!("{raw_event}event: error\ndata: {{\"code\":\"session_expired\"}}\n\n");
        let wire = format!("{prefix}{tail}");
        let reply = Reply {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            chunks: vec![
                Bytes::copy_from_slice(&prefix.as_bytes()[..17]),
                Bytes::copy_from_slice(&prefix.as_bytes()[17..]),
                Bytes::from(tail),
            ],
        };
        let (state, captured, _fixture) = sequence_fixture(http3, vec![reply], 3).await;
        let response=build_router(state.clone()).oneshot(request("/v1/responses",r#"{"input":[{"role":"user","content":"authored"}],"session_id":"source","stream":true}"#)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), wire.len() + 1)
                .await
                .unwrap(),
            wire
        );
        assert_eq!(
            captured.lock().unwrap().len(),
            1,
            "prefix/overflow/remainder transport={http3}"
        );
        assert_eq!(state.semaphore.available_permits(), 20);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn codex_eof_after_safe_prelude_is_honest_incomplete_and_never_replayed_h2_h3() {
    for http3 in [false, true] {
        let wire = "data: {\"type\":\"response.created\"}\n\n";
        let reply = Reply {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            chunks: vec![Bytes::from_static(wire.as_bytes())],
        };
        let (state, captured, _fixture) = sequence_fixture(http3, vec![reply], 3).await;
        let response=build_router(state.clone()).oneshot(request("/v1/responses",r#"{"input":[{"role":"user","content":"authored"}],"session_id":"source","stream":true}"#)).await.unwrap();
        let mut body = response.into_body().into_data_stream();
        let mut bytes = Vec::new();
        let mut failed = false;
        while let Some(chunk) = body.next().await {
            match chunk {
                Ok(chunk) => bytes.extend_from_slice(&chunk),
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        drop(body);
        assert!(failed, "EOF must not invent completion transport={http3}");
        assert_eq!(bytes, wire.as_bytes());
        assert_eq!(captured.lock().unwrap().len(), 1);
        assert_eq!(state.semaphore.available_permits(), 20);
        assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 0);
        assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn codex_zstd_reencodes_each_alias_revision_and_threshold_neighbors_h2_h3() {
    for http3 in [false, true] {
        let (mut state, captured, _fixture) =
            sequence_fixture(http3, vec![limit_reply("session_expired"), ok_reply()], 3).await;
        let config = Arc::get_mut(
            &mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0])
                .unwrap()
                .config,
        )
        .unwrap();
        config.zstd_enabled = true;
        config.zstd_min_bytes = 1024;
        let content = "authored protected latest user ".repeat(300);
        let source=json!({"input":[{"role":"user","content":content}],"session_id":"source","prompt_cache_key":"source"}).to_string();
        let response = crate::codex::runtime::fast_test_retries(
            build_router(state.clone()).oneshot(request("/v1/responses?fixture=zstd", &source)),
        )
        .await
        .unwrap();
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let records = std::mem::take(&mut *captured.lock().unwrap());
        assert_eq!(records.len(), 2);
        let mut aliases = Vec::new();
        for record in records.iter() {
            assert_eq!(record.headers[header::CONTENT_ENCODING], "zstd");
            assert_eq!(
                record.headers[header::CONTENT_LENGTH]
                    .to_str()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap(),
                record.body.len()
            );
            assert_eq!(record.headers[header::ACCEPT_ENCODING], "identity");
            assert_eq!(record.headers[header::AUTHORIZATION], "Bearer sk-test");
            assert_eq!(record.path, "/custom/v1/responses?fixture=zstd");
            let decoded = mzstd::Decompressor::default()
                .decompress(&record.body)
                .unwrap();
            assert!(decoded.len() > record.body.len());
            let body: Value = serde_json::from_slice(&decoded).unwrap();
            assert_eq!(body["model"], "Souffle-6.1");
            assert_eq!(body["input"][0]["content"], content);
            assert_eq!(body["session_id"], body["prompt_cache_key"]);
            aliases.push(body["session_id"].as_str().unwrap().to_owned());
        }
        assert_eq!(aliases[0], "source");
        assert_ne!(aliases[0], aliases[1]);
        assert_eq!(records[1].headers["session_id"], aliases[1]);
        assert_ne!(
            records[0].body, records[1].body,
            "compressed body must reflect rotated aliases"
        );

        // Measure native serialized revision once, then place the configured
        // threshold exactly at its admitted size and one byte above it.
        let small = r#"{"input":[{"role":"user","content":"authored threshold neighbor"}]}"#;
        let (mut state, captured, _fixture) = sequence_fixture(http3, vec![ok_reply()], 1).await;
        Arc::get_mut(
            &mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0])
                .unwrap()
                .config,
        )
        .unwrap()
        .zstd_enabled = false;
        let response = build_router(state)
            .oneshot(request("/v1/responses", small))
            .await
            .unwrap();
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let baseline = std::mem::take(&mut *captured.lock().unwrap())
            .pop()
            .unwrap()
            .body;
        for threshold in [baseline.len(), baseline.len() + 1] {
            let (mut state, captured, _fixture) =
                sequence_fixture(http3, vec![ok_reply()], 1).await;
            let config = Arc::get_mut(
                &mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0])
                    .unwrap()
                    .config,
            )
            .unwrap();
            config.zstd_enabled = true;
            config.zstd_min_bytes = threshold;
            let response = build_router(state)
                .oneshot(request("/v1/responses", small))
                .await
                .unwrap();
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            let records = captured.lock().unwrap();
            let record = &records[0];
            assert_eq!(
                record.headers[header::CONTENT_LENGTH]
                    .to_str()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap(),
                record.body.len()
            );
            if threshold == baseline.len() {
                assert_eq!(record.headers[header::CONTENT_ENCODING], "zstd");
                assert_eq!(
                    mzstd::Decompressor::default()
                        .decompress(&record.body)
                        .unwrap(),
                    baseline
                );
            } else {
                assert!(!record.headers.contains_key(header::CONTENT_ENCODING));
                assert_eq!(record.body, baseline);
            }
        }
    }
}

// Frozen reviewer F1: an ordinary failure still observes the prepared B epoch.
#[tokio::test]
async fn codex_residual_f1_mixed_accounts_h2() {
    mixed_accounts_observe_each_preparation(false).await;
}
#[tokio::test]
async fn codex_residual_f1_mixed_accounts_h3() {
    mixed_accounts_observe_each_preparation(true).await;
}
async fn mixed_accounts_observe_each_preparation(http3: bool) {
    let ordinary = Reply {
        status: 429,
        headers: vec![("content-type", "application/json")],
        chunks: vec![Bytes::from_static(br#"{"error":{"code":"rate_limit_exceeded"}}"#)],
    };
    let final_reply = ok_reply();
    let final_wire = final_reply.chunks.concat();
    let (mut state, captured, _fixture) = sequence_fixture(
        http3,
        vec![limit_reply("session_expired"), ordinary, limit_reply("session_expired"), final_reply],
        4,
    ).await;
    let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
    Arc::get_mut(&mut slot.config).unwrap().auth_headers = vec![
        HeaderValue::from_static("Bearer authored-A"),
        HeaderValue::from_static("Bearer authored-B"),
    ];
    let input = r#"[{"role":"user","content":"authored mixed account cause"}]"#;
    let source = format!(r#"{{"input":{input},"session_id":"source","prompt_cache_key":"source"}}"#);
    let response = crate::codex::runtime::fast_test_retries(
        build_router(state.clone()).oneshot(request("/v1/responses?fixture=mixed-accounts", &source)),
    ).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(axum::body::to_bytes(response.into_body(), 8192).await.unwrap().as_ref(), final_wire);
    let records = captured.lock().unwrap();
    assert_eq!(records.len(), 4, "physical N includes every mixed cause");
    let aliases: Vec<String> = records.iter().enumerate().map(|(i, record)| {
        assert_eq!(record.headers[header::AUTHORIZATION], if i % 2 == 0 { "Bearer authored-A" } else { "Bearer authored-B" });
        assert_eq!(record.path, "/custom/v1/responses?fixture=mixed-accounts");
        let fields: RawMap = serde_json::from_slice(&record.body).unwrap();
        assert_eq!(fields["input"].get(), input);
        assert_eq!(fields["session_id"].get(), fields["prompt_cache_key"].get());
        let alias: String = serde_json::from_str(fields["session_id"].get()).unwrap();
        if i % 2 == 1 { assert_eq!(record.headers["session_id"], alias); }
        alias
    }).collect();
    assert_eq!(aliases[0], "source");
    assert_ne!(aliases[1], "source");
    assert_eq!(aliases[2], "source", "ordinary429 carries no force onto A");
    assert_ne!(aliases[3], aliases[1], "F1 B must not reuse its own observed ordinary429 epoch as concurrent progress transport={http3}");
    assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 4);
    assert_eq!(state.semaphore.available_permits(), 20);
    assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 1);
    assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn codex_residual_f2_error_only_429_h2() { ordinary_error_only_sse_retries(false, 429, "rate_limit_exceeded").await; }
#[tokio::test]
async fn codex_residual_f2_error_only_429_h3() { ordinary_error_only_sse_retries(true, 429, "rate_limit_exceeded").await; }
#[tokio::test]
async fn codex_residual_f2_error_only_500_h2() { ordinary_error_only_sse_retries(false, 500, "upstream_error").await; }
#[tokio::test]
async fn codex_residual_f2_error_only_500_h3() { ordinary_error_only_sse_retries(true, 500, "upstream_error").await; }
#[tokio::test]
async fn codex_residual_f2_native_status_retry_has_no_added_sse_error_code_blacklist_h2_h3() {
    for http3 in [false, true] {
        for code in ["authored_arbitrary_provider_code", "invalid_api_key"] {
            ordinary_error_only_sse_retries(http3, 500, code).await;
        }
    }
}
async fn ordinary_error_only_sse_retries(http3: bool, status: u16, code: &str) {
    let error_wire = format!("event: error\r\ndata: {{\"code\":\"{code}\"}}\r\n\r\n");
    let final_wire = completed();
    let replies = vec![
        Reply { status, headers: vec![("content-type", "text/event-stream")], chunks: error_wire.as_bytes().chunks(3).map(Bytes::copy_from_slice).collect() },
        Reply { status: 200, headers: vec![("content-type", "text/event-stream")], chunks: vec![Bytes::from_static(final_wire.as_bytes())] },
    ];
    let (state, captured, _fixture) = sequence_fixture(http3, replies, 2).await;
    let source = r#"{"input":[{"role":"user","content":"authored ordinary SSE error"}],"session_id":"source","prompt_cache_key":"source","stream":true}"#;
    let response = crate::codex::runtime::fast_test_retries(
        build_router(state.clone()).oneshot(request("/v1/responses?fixture=error-only", source)),
    ).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK, "F2 complete recognized error-only SSE retains native status retry status={status} transport={http3}");
    assert_eq!(axum::body::to_bytes(response.into_body(), 8192).await.unwrap().as_ref(), final_wire.as_bytes(), "only final generation");
    let records = captured.lock().unwrap();
    assert_eq!(records.len(), 2, "exact physical status retries");
    for record in records.iter() {
        let fields: RawMap = serde_json::from_slice(&record.body).unwrap();
        assert_eq!(fields["session_id"].get(), "\"source\"", "ordinary status retry is not a reactive force");
        assert_eq!(fields["prompt_cache_key"].get(), "\"source\"");
        assert!(!record.headers.contains_key("session_id"));
        assert_eq!(record.headers[header::AUTHORIZATION], "Bearer sk-test");
        assert_eq!(record.path, "/custom/v1/responses?fixture=error-only");
    }
    assert_eq!(records[0].body, records[1].body);
    assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 2);
    assert_eq!(state.semaphore.available_permits(), 20);
    assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 1);
    assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn codex_residual_f2_error_before_substantive_unknown_malformed_and_partial_tail_h2_h3() {
    let error = "event: error\ndata: {\"code\":\"rate_limit_exceeded\"}\n\n";
    for http3 in [false, true] {
        for status in [429, 500] {
            for tail in [
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"authored visible\"}\n\n",
                "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"authored thought\"}\n\n",
                "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"arguments\":\"{}\"}}\n\n",
                "data: {\"type\":\"future.provider.event\"}\n\n",
                "data: not-json\n\n",
                "data: {\"type\":\"response.completed\"}\n\n",
                "data: {",
            ] {
                let wire = format!("{error}{tail}");
                for chunks in [vec![Bytes::from(wire.clone())], wire.as_bytes().chunks(7).map(Bytes::copy_from_slice).collect()] {
                    assert_error_sse_not_replayed(http3, status, wire.clone(), chunks, None).await;
                }
            }
        }
    }
}

#[tokio::test]
async fn codex_residual_f2_unfamiliar_named_safe_payload_never_proves_error_only_h2_h3() {
    let error="event: error\ndata: {\"code\":\"rate_limit_exceeded\"}\n\n";
    let preludes=[
        r#"{"type":"response.created"}"#,
        r#"{"type":"response.in_progress"}"#,
        r#"{"type":"response.queued"}"#,
        r#"{"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[]}}"#,
        r#"{"type":"response.output_item.done","item":{"type":"message","role":"assistant","content":[]}}"#,
        r#"{"type":"response.content_part.added","part":{"type":"output_text","text":""}}"#,
    ];
    for http3 in [false,true] {
        for status in [429,500] {
            for payload in preludes {
                for name in ["future.provider.event","response.completed"] {
                    let unfamiliar=format!("event: {name}\ndata: {payload}\n\n");
                    for wire in [format!("{error}{unfamiliar}"),format!("{unfamiliar}{error}")] {
                        for chunks in [vec![Bytes::from(wire.clone())],wire.as_bytes().chunks(7).map(Bytes::copy_from_slice).collect()] {
                            assert_error_sse_not_replayed(http3,status,wire.clone(),chunks,None).await;
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn codex_residual_f2_unknown_error_shapes_and_native_policy_stay_closed_h2_h3() {
    for http3 in [false, true] {
        for wire in [
            "data: {\"type\":\"future.provider.event\",\"error\":{\"code\":\"rate_limit_exceeded\"}}\n\n",
            "event: future.provider.event\ndata: {\"type\":\"error\",\"code\":\"upstream_error\"}\n\n",
            "event: error\ndata: {\"type\":\"future.provider.event\",\"error\":{\"code\":\"upstream_error\"}}\n\n",
            "event: error\ndata: {}\n\n",
            "event: error\ndata: {\"code\":7}\n\n",
            "event: error\ndata: {\"code\":\"upstream_error\",\"output\":[\"authored substantive\"]}\n\n",
            "event: error\ndata: {\"error\":{\"code\":\"upstream_error\"},\"output\":[\"authored substantive\"]}\n\n",
        ] {
            assert_error_sse_not_replayed(http3, 429, wire.to_owned(), vec![Bytes::from_static(wire.as_bytes())], None).await;
        }
        let wire = "event: error\ndata: {\"code\":\"upstream_error\"}\n\n";
        assert_error_sse_not_replayed(http3, 400, wire.to_owned(), vec![Bytes::from_static(wire.as_bytes())], None).await;
    }
}

#[tokio::test]
async fn codex_residual_f2_prefix_cap_after_error_still_closes_status_retry_h2_h3() {
    let error = "event: error\ndata: {\"code\":\"upstream_error\"}\n\n";
    for http3 in [false, true] {
        for status in [429, 500] {
            let wire = format!("{error}:{}\n\n", "authored".repeat(40));
            assert_error_sse_not_replayed(http3, status, wire.clone(), vec![Bytes::from(wire)], Some(256)).await;
        }
    }
}

async fn assert_error_sse_not_replayed(http3: bool, status: u16, wire: String, chunks: Vec<Bytes>, cap: Option<usize>) {
    let reply = Reply { status, headers: vec![("content-type", "text/event-stream")], chunks };
    let (mut state, captured, _fixture) = sequence_fixture(http3, vec![reply, ok_reply()], 3).await;
    if let Some(cap) = cap {
        Arc::get_mut(&mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap().config).unwrap().max_body_bytes = cap;
    }
    let response = crate::codex::runtime::fast_test_retries(build_router(state.clone()).oneshot(request(
        "/v1/responses", r#"{"input":[{"role":"user","content":"authored"}],"session_id":"source","stream":true}"#,
    ))).await.unwrap();
    assert_eq!(response.status().as_u16(), status, "closed status={status} transport={http3}");
    assert_eq!(axum::body::to_bytes(response.into_body(), wire.len() + 1).await.unwrap(), wire);
    assert_eq!(captured.lock().unwrap().len(), 1, "no status bypass after closed replay");
    assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 1);
    assert_eq!(state.semaphore.available_permits(), 20);
    assert_eq!(state.stats.success_count.load(Ordering::Relaxed), 0);
    assert_eq!(state.stats.error_count.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn codex_residual_f2_ordinary_sse_status_exhaustion_uses_physical_n_above_fifteen_h2_h3() {
    let wire = "event: error\ndata: {\"code\":\"rate_limit_exceeded\"}\n\n";
    for http3 in [false, true] {
        for n in [1, 15, 20, 37] {
            let reply = Reply { status: 429, headers: vec![("content-type", "text/event-stream")], chunks: vec![Bytes::from_static(wire.as_bytes())] };
            let (state, captured, _fixture) = sequence_fixture(http3, vec![reply], n).await;
            let response = crate::codex::runtime::fast_test_retries(build_router(state.clone()).oneshot(request(
                "/v1/responses", r#"{"input":[{"role":"user","content":"authored"}],"session_id":"source","stream":true}"#,
            ))).await.unwrap();
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(axum::body::to_bytes(response.into_body(), 8192).await.unwrap(), wire);
            assert_eq!(captured.lock().unwrap().len(), n, "physical N={n} transport={http3}");
            assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), n);
            assert_eq!(state.semaphore.available_permits(), 20);
        }
    }
}

#[tokio::test]
async fn codex_residual_f1_two_real_stale_requests_coalesce_h2_h3() {
    for http3 in [false, true] {
        let controls = PeerControls { failed_pair: Some(Arc::new(tokio::sync::Barrier::new(2))), ..Default::default() };
        let final_reply = ok_reply();
        let final_wire = final_reply.chunks.concat();
        let (state, captured, _fixture) = sequence_fixture_controlled(http3,
            vec![limit_reply("session_expired"), limit_reply("session_expired"), final_reply], 2, controls).await;
        let send = || {
            let router = build_router(state.clone());
            async move {
                let response = crate::codex::runtime::fast_test_retries(router.oneshot(request("/v1/responses",
                    r#"{"input":[{"role":"user","content":"authored stale pair"}],"session_id":"source","prompt_cache_key":"source"}"#))).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                axum::body::to_bytes(response.into_body(), 8192).await.unwrap()
            }
        };
        let (a, b) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(send(), send()) }).await.expect("both authored stale requests finish");
        assert_eq!(a.as_ref(), final_wire);
        assert_eq!(b.as_ref(), final_wire);
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 4, "physical2 each request");
        let aliases: Vec<String> = records.iter().enumerate().map(|(i, record)| {
            let fields: RawMap = serde_json::from_slice(&record.body).unwrap();
            assert_eq!(fields["session_id"].get(), fields["prompt_cache_key"].get());
            assert_eq!(record.headers[header::AUTHORIZATION], "Bearer sk-test");
            let alias: String = serde_json::from_str(fields["session_id"].get()).unwrap();
            if i >= 2 { assert_eq!(record.headers["session_id"], alias); }
            alias
        }).collect();
        assert_eq!(aliases[..2], ["source", "source"], "barrier admits both before failure");
        assert_ne!(aliases[2], "source");
        assert_eq!(aliases[2], aliases[3], "genuine same-account stale progress coalesces transport={http3}");
        assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 4);
        assert_eq!(state.semaphore.available_permits(), 20);
    }
}

#[tokio::test]
async fn codex_residual_f2_error_frame_without_eof_neither_retries_nor_commits_h2_h3() {
    for http3 in [false, true] {
        let sent = Arc::new(tokio::sync::Notify::new());
        let eof = Arc::new(tokio::sync::Notify::new());
        let controls = PeerControls { before_eof: Some(eof.clone()), body_sent: Some(sent.clone()), ..Default::default() };
        let wire = "event: error\ndata: {\"code\":\"upstream_error\"}\n\n";
        let reply = Reply { status: 500, headers: vec![("content-type", "text/event-stream")], chunks: vec![Bytes::from_static(wire.as_bytes())] };
        let (state, captured, _fixture) = sequence_fixture_controlled(http3, vec![reply, ok_reply()], 2, controls).await;
        let mut pending = Box::pin(crate::codex::runtime::fast_test_retries(build_router(state.clone()).oneshot(request("/v1/responses",
            r#"{"input":[{"role":"user","content":"authored waiting for EOF"}],"stream":true}"#))));
        tokio::select! {
            biased;
            response = &mut pending => panic!("must wait for EOF, got {response:?}"),
            () = sent.notified() => {}
            () = tokio::time::sleep(Duration::from_secs(2)) => panic!("authored error frame not sent"),
        }
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut pending).await.is_err(), "a complete error frame alone is not error-only");
        assert_eq!(captured.lock().unwrap().len(), 1);
        drop(pending); // Drop the owned future, not merely a pinned reference.
        assert_eq!(state.semaphore.available_permits(), 20);
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed), 0);
        eof.notify_one();
    }
}

#[tokio::test]
async fn codex_residual_f2_idle_timeout_after_error_closes_status_retry_h2_h3() {
    for http3 in [false, true] {
        for status in [429, 500] {
            let sent = Arc::new(tokio::sync::Notify::new());
            let eof = Arc::new(tokio::sync::Notify::new());
            let controls = PeerControls { before_eof: Some(eof.clone()), body_sent: Some(sent.clone()), ..Default::default() };
            let wire = "event: error\ndata: {\"code\":\"upstream_error\"}\n\n";
            let reply = Reply { status, headers: vec![("content-type", "text/event-stream")], chunks: vec![Bytes::from_static(wire.as_bytes())] };
            let (mut state, captured, _fixture) = sequence_fixture_controlled(http3, vec![reply, ok_reply()], 2, controls).await;
            Arc::get_mut(&mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap().config).unwrap().read_timeout = Duration::from_millis(250);
            let pending = crate::codex::runtime::fast_test_retries(build_router(state.clone()).oneshot(request("/v1/responses",
                r#"{"input":[{"role":"user","content":"authored error idle timeout"}],"stream":true}"#)));
            tokio::pin!(pending);
            tokio::select! {
                biased;
                response = &mut pending => panic!("must reach authored error-frame boundary before timeout, got {response:?}"),
                () = sent.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(2)) => panic!("authored error frame not sent"),
            }
            // peek_stream times out, then forward owns the non-success body and
            // waits for its EOF. Release EOF only after that timeout boundary.
            assert!(tokio::time::timeout(Duration::from_millis(350), &mut pending).await.is_err());
            assert_eq!(captured.lock().unwrap().len(), 1);
            eof.notify_one();
            let response = tokio::time::timeout(Duration::from_secs(2), &mut pending).await.unwrap().unwrap();
            assert_eq!(response.status().as_u16(), status, "timeout is not retry permission");
            assert_eq!(axum::body::to_bytes(response.into_body(), 8192).await.unwrap(), wire);
            assert_eq!(captured.lock().unwrap().len(), 1);
            assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 1);
            assert_eq!(state.semaphore.available_permits(), 20);
        }
    }
}

#[tokio::test]
async fn codex_header_only_timeout_flushes_original_head_without_data_or_replay_h2_h3() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for http3 in [false,true] {
        let sent=Arc::new(tokio::sync::Notify::new());
        let eof=Arc::new(tokio::sync::Notify::new());
        let controls=PeerControls { before_eof:Some(eof.clone()),body_sent:Some(sent.clone()),..Default::default() };
        let reply=Reply { status:200,headers:vec![("content-type","text/event-stream")],chunks:vec![] };
        let (mut state,captured,_fixture)=sequence_fixture_controlled(http3,vec![reply,ok_reply()],2,controls).await;
        Arc::get_mut(&mut Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap().config).unwrap().read_timeout=Duration::from_millis(80);
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address=listener.local_addr().unwrap();
        let app=build_router(state.clone());
        let server=tokio::spawn(async move { axum::serve(listener,app).await.unwrap(); });
        let mut downstream=tokio::net::TcpStream::connect(address).await.unwrap();
        let body=r#"{"input":[{"role":"user","content":"authored zero-DATA finality"}],"session_id":"header-only","stream":true}"#;
        let request=format!("POST /v1/responses HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len());
        downstream.write_all(request.as_bytes()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2),sent.notified()).await.unwrap();
        let head=tokio::time::timeout(Duration::from_secs(2),async {
            let mut head=Vec::new();
            loop {
                let mut byte=[0];
                if downstream.read(&mut byte).await.unwrap_or(0)==0 { break; }
                head.push(byte[0]);
                if head.ends_with(b"\r\n\r\n") || head.len()>8192 { break; }
            }
            head
        }).await.unwrap();
        // The upstream has sent no DATA and its EOF is still withheld. The
        // timed-out body must not let HTTP/1 discard the original response head.
        assert!(head.starts_with(b"HTTP/1.1 200") && head.ends_with(b"\r\n\r\n"),
            "header-only timeout must flush original head before failing the body transport={http3} bytes={}",head.len());
        assert_eq!(captured.lock().unwrap().len(),1);
        eof.notify_one();
        let mut tail=Vec::new();
        let _=tokio::time::timeout(Duration::from_secs(2),downstream.read_to_end(&mut tail)).await.unwrap();
        assert!(tail.is_empty(),"no DATA, chunk terminator, DONE or generated completion on timed-out head-only stream");
        assert_eq!(captured.lock().unwrap().len(),1,"no send after downstream HEADERS");
        assert_eq!(state.stats.active_requests.load(Ordering::Relaxed),0);
        assert_eq!(state.semaphore.available_permits(),20);
        server.abort();
        let _=server.await;
    }
}

// Authored sequence peers for physical wire and selected-credential assertions.
type Sequence = Arc<Mutex<std::collections::VecDeque<Reply>>>;
#[derive(Clone, Default)]
struct PeerControls {
    failed_pair: Option<Arc<tokio::sync::Barrier>>,
    before_eof: Option<Arc<tokio::sync::Notify>>,
    body_sent: Option<Arc<tokio::sync::Notify>>,
}
async fn h2_sequence(replies: Vec<Reply>, controls: PeerControls) -> (SocketAddr, Arc<Mutex<Vec<Captured>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let records = captured.clone();
    let sequence: Sequence = Arc::new(Mutex::new(replies.into()));
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let records = records.clone();
            let sequence = sequence.clone();
            let controls = controls.clone();
            tokio::spawn(async move {
                let Ok(mut connection) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((request, mut respond))) = connection.accept().await {
                    let records = records.clone();
                    let sequence = sequence.clone();
                    let controls = controls.clone();
                    tokio::spawn(async move {
                        let (parts, mut body) = request.into_parts();
                        let mut bytes = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            bytes.extend_from_slice(&chunk);
                        }
                        records.lock().unwrap().push(Captured {
                            path: parts.uri.path_and_query().unwrap().to_string(),
                            headers: parts.headers,
                            body: bytes,
                        });
                        let reply = {
                            let mut q = sequence.lock().unwrap();
                            if q.len() > 1 {
                                q.pop_front().unwrap()
                            } else {
                                q.front().unwrap().clone()
                            }
                        };
                        if reply.status == 400 {
                            if let Some(pair) = &controls.failed_pair { pair.wait().await; }
                        }
                        if reply.status == 0 {
                            respond.send_reset(h2::Reason::REFUSED_STREAM);
                            return;
                        }
                        let mut response = http::Response::builder().status(reply.status);
                        for (k, v) in &reply.headers {
                            response = response.header(*k, *v);
                        }
                        let Ok(mut send) = respond
                            .send_response(response.body(()).unwrap(), reply.chunks.is_empty() && controls.before_eof.is_none())
                        else {
                            return;
                        };
                        for (i, chunk) in reply.chunks.iter().enumerate() {
                            if send
                                .send_data(chunk.clone(), i + 1 == reply.chunks.len() && controls.before_eof.is_none())
                                .is_err()
                            {
                                break;
                            }
                        }
                        if let Some(sent) = &controls.body_sent { sent.notify_one(); }
                        if let Some(before_eof) = &controls.before_eof {
                            before_eof.notified().await;
                            let _ = send.send_data(Bytes::new(), true);
                        }
                    });
                }
            });
        }
    });
    (addr, captured)
}
fn h3_sequence(replies: Vec<Reply>, controls: PeerControls) -> H3Fixture {
    let endpoint = quinn::Endpoint::server(
        upstream::tests::h3_server_config(),
        "127.0.0.1:0".parse().unwrap(),
    )
    .unwrap();
    let addr = endpoint.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let records = captured.clone();
    let listener = endpoint.clone();
    let sequence: Sequence = Arc::new(Mutex::new(replies.into()));
    let task = tokio::spawn(async move {
        while let Some(incoming) = listener.accept().await {
            let records = records.clone();
            let sequence = sequence.clone();
            let controls = controls.clone();
            tokio::spawn(async move {
                let Ok(connection) = incoming.await else {
                    return;
                };
                let Ok(mut connection) =
                    h3::server::Connection::new(h3_quinn::Connection::new(connection)).await
                else {
                    return;
                };
                while let Ok(Some(resolver)) = connection.accept().await {
                    let records = records.clone();
                    let sequence = sequence.clone();
                    let controls = controls.clone();
                    tokio::spawn(async move {
                        let Ok((request, mut stream)) = resolver.resolve_request().await else {
                            return;
                        };
                        let mut body = Vec::new();
                        while let Ok(Some(mut chunk)) = stream.recv_data().await {
                            body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
                        }
                        records.lock().unwrap().push(Captured {
                            path: request.uri().path_and_query().unwrap().to_string(),
                            headers: request.into_parts().0.headers,
                            body,
                        });
                        let reply = {
                            let mut q = sequence.lock().unwrap();
                            if q.len() > 1 {
                                q.pop_front().unwrap()
                            } else {
                                q.front().unwrap().clone()
                            }
                        };
                        if reply.status == 400 {
                            if let Some(pair) = &controls.failed_pair { pair.wait().await; }
                        }
                        if reply.status == 0 {
                            stream.stop_stream(h3::error::Code::H3_REQUEST_REJECTED);
                            return;
                        }
                        let mut response = http::Response::builder().status(reply.status);
                        for (k, v) in &reply.headers {
                            response = response.header(*k, *v);
                        }
                        if stream
                            .send_response(response.body(()).unwrap())
                            .await
                            .is_err()
                        {
                            return;
                        }
                        for chunk in reply.chunks {
                            if stream.send_data(chunk).await.is_err() {
                                return;
                            }
                        }
                        if let Some(sent) = &controls.body_sent { sent.notify_one(); }
                        if let Some(before_eof) = &controls.before_eof { before_eof.notified().await; }
                        let _ = stream.finish().await;
                    });
                }
            });
        }
    });
    H3Fixture {
        addr,
        captured,
        endpoint,
        task,
    }
}
async fn sequence_fixture(
    http3: bool,
    replies: Vec<Reply>,
    max_retry: usize,
) -> (Arc<AppState>, Arc<Mutex<Vec<Captured>>>, Option<H3Fixture>) {
    sequence_fixture_controlled(http3, replies, max_retry, PeerControls::default()).await
}
async fn sequence_fixture_controlled(
    http3: bool,
    replies: Vec<Reply>,
    max_retry: usize,
    controls: PeerControls,
) -> (Arc<AppState>, Arc<Mutex<Vec<Captured>>>, Option<H3Fixture>) {
    let (mut state, captured, fixture) = if http3 {
        let fixture = h3_sequence(replies, controls);
        (
            h3_state(fixture.addr),
            fixture.captured.clone(),
            Some(fixture),
        )
    } else {
        let (addr, captured) = h2_sequence(replies, controls).await;
        (
            native_state(&format!("http://{addr}/custom/v1")),
            captured,
            None,
        )
    };
    configure_codex(&mut state, 0);
    let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
    Arc::get_mut(&mut slot.config).unwrap().max_retry = max_retry;
    (state, captured, fixture)
}
fn limit_reply(code: &str) -> Reply {
    Reply {
        status: 400,
        headers: vec![
            ("content-type", "application/json"),
            ("retry-after", "9999"),
        ],
        chunks: vec![Bytes::from(
            serde_json::json!({"error":{"code":code}}).to_string(),
        )],
    }
}

#[tokio::test]
async fn codex_reactive_force_follows_actual_key_not_old_account_and_stops_at_five() {
    for http3 in [false, true] {
        let (mut state, captured, _fixture) =
            sequence_fixture(http3, vec![limit_reply("session_expired")], 20).await;
        let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
        Arc::get_mut(&mut slot.config).unwrap().auth_headers = vec![
            HeaderValue::from_static("Bearer authored-A"),
            HeaderValue::from_static("Bearer authored-B"),
        ];
        let response=crate::codex::runtime::fast_test_retries(build_router(state.clone()).oneshot(request("/v1/responses",r#"{"input":[{"role":"user","content":"authored"}],"session_id":"source","prompt_cache_key":"source"}"#))).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 6);
        let aliases: Vec<String> = records
            .iter()
            .enumerate()
            .map(|(i, r)| {
                assert_eq!(
                    r.headers[header::AUTHORIZATION],
                    if i % 2 == 0 {
                        "Bearer authored-A"
                    } else {
                        "Bearer authored-B"
                    }
                );
                let fields: Value = serde_json::from_slice(&r.body).unwrap();
                assert_eq!(fields["session_id"], fields["prompt_cache_key"]);
                let alias = fields["session_id"].as_str().unwrap();
                if i > 0 {
                    assert_eq!(
                        r.headers["session_id"], alias,
                        "header/body epoch transport={http3} attempt={i}"
                    );
                }
                alias.to_owned()
            })
            .collect();
        assert_eq!(aliases[0], "source");
        assert_ne!(aliases[1], "source");
        assert_ne!(aliases[2], "source");
        for pair in aliases.windows(2) {
            assert_ne!(pair[0], pair[1]);
        }
        for i in 3..6 {
            assert_ne!(
                aliases[i],
                aliases[i - 2],
                "must not reuse failed epoch for same account transport={http3} attempt={i}"
            );
        }
        assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), 6);
    }
}

#[tokio::test]
async fn codex_configured_total_mixes_refusal_http_and_rotation_no_hidden_send_h2_h3() {
    for http3 in [false, true] {
        for n in [1, 15, 20, 37] {
            let replies = vec![
                Reply {
                    status: 0,
                    headers: vec![],
                    chunks: vec![],
                },
                limit_reply("session_expired"),
                Reply {
                    status: 429,
                    headers: vec![("content-type", "application/json")],
                    chunks: vec![Bytes::from_static(
                        br#"{"error":{"code":"rate_limit_exceeded"}}"#,
                    )],
                },
            ];
            let (state, captured, _fixture) = sequence_fixture(http3, replies, n).await;
            let response = crate::codex::runtime::fast_test_retries(
                build_router(state.clone()).oneshot(request(
                    "/v1/responses",
                    r#"{"input":[{"role":"user","content":"authored"}],"session_id":"source"}"#,
                )),
            )
            .await
            .unwrap();
            assert_eq!(
                response.status(),
                if n == 1 {
                    StatusCode::BAD_GATEWAY
                } else if n == 2 {
                    StatusCode::BAD_REQUEST
                } else {
                    StatusCode::TOO_MANY_REQUESTS
                }
            );
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            assert_eq!(
                captured.lock().unwrap().len(),
                n,
                "transport={http3} budget={n}"
            );
            assert_eq!(state.slots[0].key_index.load(Ordering::Relaxed), n);
            assert_eq!(state.semaphore.available_permits(), 20);
        }
    }
}
