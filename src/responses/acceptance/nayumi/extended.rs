//! Cross-feature regression gates using only synthetic loopback traffic.
use super::*;

#[tokio::test]
async fn nayumi_zstd_filters_before_encoding_and_preserves_large_raw_input_on_h2_and_h3() {
    let text = "synthetic compressible fixture; not production performance evidence. ".repeat(8192);
    let source = format!(
        r#"{{"input":[ {{"role":"user","content":{}}}, {{"type":"reasoning","encrypted_content":"OPAQUE\\\u0041","summary":[]}} ],"prompt_cache_key":"scope","thread_id":"remove"}}"#,
        json!(text)
    );
    assert!(source.len() > 256 * 1024);
    let original: BTreeMap<String, Box<RawValue>> = serde_json::from_str(&source).unwrap();
    for http3 in [false, true] {
        for mode in [json!(true), json!({"mode":"rotate","rotate_every":88})] {
            let rotate = mode.is_object();
            let (mut state, captured, _fixture) = native_fixture(http3, ok_reply()).await;
            configure_filter(&mut state, mode);
            {
                let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
                let config = Arc::get_mut(&mut slot.config).unwrap();
                config.zstd_enabled = true;
                config.zstd_min_bytes = ZSTD_MIN_BYTES;
            }
            let response = build_router(state)
                .oneshot(request("/responses", &source))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            let records = captured.lock().unwrap();
            assert_eq!(records.len(), 1);
            let record = &records[0];
            assert_eq!(record.headers[header::CONTENT_ENCODING], "zstd");
            assert_eq!(record.headers[header::ACCEPT_ENCODING], "identity");
            assert_eq!(
                record.headers[header::CONTENT_LENGTH],
                record.body.len().to_string()
            );
            let mut decoder = mzstd::Decompressor::default();
            let decoded = decoder.decompress(&record.body).unwrap();
            let body: BTreeMap<String, Box<RawValue>> = serde_json::from_slice(&decoded).unwrap();
            let mut expected = original.clone();
            expected.remove("thread_id");
            if rotate {
                let key: String = serde_json::from_str(body["prompt_cache_key"].get()).unwrap();
                assert_ne!(key, "scope");
                assert!(!key.is_empty());
                expected.insert("prompt_cache_key".into(), body["prompt_cache_key"].clone());
            } else {
                expected.remove("prompt_cache_key");
            }
            expected.insert("model".into(), RawValue::from_string("\"Souffle-6.1\"".into()).unwrap());
            for (key, value) in [
                ("include", json!(["reasoning.encrypted_content"])),
                ("reasoning", json!({"summary":"detailed"})),
                ("store", json!(false)),
            ] {
                expected.insert(key.into(), RawValue::from_string(value.to_string()).unwrap());
            }
            let mut expected_body = Vec::new();
            serde_json::to_writer(&mut expected_body, &expected).unwrap();
            assert!(decoded == expected_body, "decoded native JSON must match exact expected body");
        }
    }
}

#[tokio::test]
async fn nayumi_zstd_minimum_keeps_small_native_body_raw_on_h2_and_h3() {
    let source = r#"{"input":"tiny","model":"wrong"}"#;
    for http3 in [false, true] {
        let (mut state, captured, _fixture) = native_fixture(http3, ok_reply()).await;
        {
            let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
            let config = Arc::get_mut(&mut slot.config).unwrap();
            config.zstd_enabled = true;
            config.zstd_min_bytes = ZSTD_MIN_BYTES;
        }
        let response = build_router(state)
            .oneshot(request("/responses", source))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert!(!records[0].headers.contains_key(header::CONTENT_ENCODING));
        let body: Value = serde_json::from_slice(&records[0].body).unwrap();
        assert_eq!(body, json!({
            "input":"tiny","model":"Souffle-6.1","store":false,
            "include":["reasoning.encrypted_content"],"reasoning":{"summary":"detailed"}
        }));
    }
}

#[tokio::test]
async fn nayumi_zstd_native_retry_reuses_identical_frame_and_keeps_400_terminal_on_h2_and_h3() {
    let source = json!({"input":"synthetic native retry input ".repeat(256)}).to_string();
    for http3 in [false, true] {
        for (status, attempts) in [(500, 2), (400, 1)] {
            let (mut state, captured, _fixture) = native_fixture(http3, Reply {
                status,
                headers: vec![("content-type", "application/json")],
                chunks: vec![Bytes::from_static(br#"{"error":{"message":"synthetic retry"}}"#)],
            }).await;
            {
                let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
                let config = Arc::get_mut(&mut slot.config).unwrap();
                config.zstd_enabled = true;
                config.zstd_min_bytes = ZSTD_MIN_BYTES;
                config.max_retry = 2;
            }
            let response = build_router(state)
                .oneshot(request("/responses", &source)).await.unwrap();
            assert_eq!(response.status().as_u16(), status);
            axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
            let records = captured.lock().unwrap();
            assert_eq!(records.len(), attempts);
            for record in records.iter() {
                assert_eq!(record.headers[header::CONTENT_ENCODING], "zstd");
                assert_eq!(record.headers[header::CONTENT_LENGTH], record.body.len().to_string());
                assert_eq!(record.headers[header::ACCEPT_ENCODING], "identity");
                assert_eq!(record.body, records[0].body, "native retry reuses its exact frame");
                let decoded = mzstd::Decompressor::default().decompress(&record.body).unwrap();
                assert_eq!(serde_json::from_slice::<Value>(&decoded).unwrap(), json!({
                    "input":"synthetic native retry input ".repeat(256),"model":"Souffle-6.1",
                    "store":false,"include":["reasoning.encrypted_content"],"reasoning":{"summary":"detailed"}
                }));
            }
        }
    }
}

#[tokio::test]
async fn nayumi_filter_follows_selected_native_slot_and_does_not_touch_chat_slot() {
    for native_first in [false, true] {
        let (chat_addr, chat_calls) = server(Reply {
            status: 200,
            headers: vec![("content-type", "application/json")],
            chunks: vec![Bytes::from_static(
                br#"{"choices":[{"message":{"content":"synthetic"},"finish_reason":"stop"}]}"#,
            )],
        })
        .await;
        let (mut native, native_calls, _fixture) = native_fixture(false, ok_reply()).await;
        configure_filter(&mut native, json!(true));
        let mut state =
            crate::tests::make_test_app_state(&format!("http://{chat_addr}/v1"), false, 1);
        {
            let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
            Arc::get_mut(&mut slot.config).unwrap().extra_headers =
                HeaderOverrides::parse("chat", &json!({"originator":"keep-chat-originator"}))
                    .unwrap();
        }
        let native_slot = native.slots[0].clone();
        if native_first {
            Arc::get_mut(&mut state)
                .unwrap()
                .slots
                .insert(0, native_slot);
        } else {
            Arc::get_mut(&mut state).unwrap().slots.push(native_slot);
        }
        let chat_model = if native_first {
            "deepseek-sol"
        } else {
            "deepseek-souffle"
        };
        let router = build_router(state);
        let response = router.clone().oneshot(request("/chat/completions", &format!(
            r#"{{"model":"{chat_model}","messages":[{{"role":"user","content":"synthetic"}}],"prompt_cache_key":"keep-chat-key"}}"#,
        ))).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let mut incoming = request(
            "/responses",
            &format!(
                r#"{{"model":"{chat_model}","input":"synthetic","prompt_cache_key":"remove-native-key"}}"#,
            ),
        );
        incoming.headers_mut().insert(
            "originator",
            HeaderValue::from_static("remove-native-originator"),
        );
        let response = router.oneshot(incoming).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let chat = chat_calls.lock().unwrap();
        let native = native_calls.lock().unwrap();
        assert_eq!(chat.len(), 1);
        assert_eq!(native.len(), 1);
        assert_eq!(chat[0].headers["originator"], "keep-chat-originator");
        assert!(!native[0].headers.contains_key("originator"));
        let chat_body: Value = serde_json::from_slice(&chat[0].body).unwrap();
        let native_body: Value = serde_json::from_slice(&native[0].body).unwrap();
        assert_eq!(chat_body["prompt_cache_key"], "keep-chat-key");
        assert!(native_body.get("prompt_cache_key").is_none());
        assert_eq!(native_body["model"], "Souffle-6.1");
    }
}

#[tokio::test]
async fn chat_filter_uses_configured_header_view_without_forwarding_caller_metadata() {
    let (addr, captured) = server(Reply {
        status: 200,
        headers: vec![("content-type", "application/json")],
        chunks: vec![Bytes::from_static(
            br#"{"choices":[{"message":{"content":"synthetic"},"finish_reason":"stop"}]}"#,
        )],
    })
    .await;
    let overrides = HeaderOverrides::parse(
        "chat-filter",
        &json!({"originator":"configured-session-origin","User-Agent":"preserved-agent"}),
    )
    .unwrap();
    let mut state = crate::tests::make_test_app_state_with_headers(
        &format!("http://{addr}/v1"),
        false,
        1,
        overrides,
        crate::session_filter::SessionFilterConfig::Rotate { rotate_every: 88 },
    );
    let runtime = &mut Arc::get_mut(&mut state).unwrap().slots[0];
    let runtime = Arc::get_mut(runtime).unwrap();
    runtime.session_filter =
        crate::session_filter::SessionFilter::new(runtime.config.session_filter);
    let mut incoming = request(
        "/v1/chat/completions?thread_id=must-not-be-forwarded",
        r#"{"model":"deepseek-souffle","messages":[{"role":"user","content":"synthetic"}],"prompt_cache_key":"logical-scope"}"#,
    );
    incoming.headers_mut().insert(
        "originator",
        HeaderValue::from_static("caller-session-origin"),
    );
    incoming
        .headers_mut()
        .insert(header::USER_AGENT, HeaderValue::from_static("caller-agent"));
    let response = build_router(state).oneshot(incoming).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let records = captured.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].path, "/v1/chat/completions");
    assert!(!records[0].headers.contains_key("originator"));
    assert_eq!(records[0].headers[header::USER_AGENT], "preserved-agent");
    let body: Value = serde_json::from_slice(&records[0].body).unwrap();
    assert_ne!(body["prompt_cache_key"], "logical-scope");
    assert_eq!(body["model"], "test-model");
}

#[tokio::test]
async fn chat_session_filter_runs_on_real_h3_transport_too() {
    let (mut state, captured, _fixture) = native_fixture(
        true,
        Reply {
            status: 200,
            headers: vec![("content-type", "application/json")],
            chunks: vec![Bytes::from_static(
                br#"{"choices":[{"message":{"content":"synthetic"},"finish_reason":"stop"}]}"#,
            )],
        },
    )
    .await;
    {
        let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
        let config = Arc::get_mut(&mut slot.config).unwrap();
        config.api_mode = ApiMode::ChatCompletions;
        config.models = vec!["test-model".into()];
        config.models_raw = models_to_raw(&config.models).unwrap();
        config.extra_headers =
            HeaderOverrides::parse("chat-h3", &json!({"originator":"remove-h3"})).unwrap();
        config.session_filter =
            crate::session_filter::SessionFilterConfig::Rotate { rotate_every: 88 };
        slot.session_filter = crate::session_filter::SessionFilter::new(config.session_filter);
    }
    let response = build_router(state).oneshot(request(
        "/v1/chat/completions",
        r#"{"model":"deepseek-souffle","messages":[{"role":"user","content":"synthetic"}],"prompt_cache_key":"scope-h3"}"#,
    )).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let records = captured.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert!(!records[0].headers.contains_key("originator"));
    let body: Value = serde_json::from_slice(&records[0].body).unwrap();
    assert_ne!(body["prompt_cache_key"], "scope-h3");
}

#[tokio::test]
async fn nayumi_retry_on_logical_request_88_keeps_a_and_request_89_gets_b() {
    let (addr, captured) = server(Reply {
        status: 500,
        headers: vec![("content-type", "application/json")],
        chunks: vec![Bytes::from_static(
            br#"{"error":{"message":"synthetic boundary retry"}}"#,
        )],
    })
    .await;
    let mut state = crate::tests::make_test_app_state(&format!("http://{addr}/v1"), false, 2);
    configure_filter(&mut state, json!({"mode":"rotate","rotate_every":88}));
    // Real core reservations prime requests 1..87; actual HTTP retries exercise 88/89.
    let mut epoch_a = None;
    for _ in 1..=87 {
        let mut body: BTreeMap<String, Box<RawValue>> =
            serde_json::from_str(r#"{"prompt_cache_key":"scope"}"#).unwrap();
        state.slots[0]
            .session_filter
            .prepare(&mut body, &HeaderMap::new(), &mut None)
            .unwrap();
        let id: String = serde_json::from_str(body["prompt_cache_key"].get()).unwrap();
        if let Some(first) = &epoch_a {
            assert_eq!(&id, first);
        } else {
            epoch_a = Some(id);
        }
    }
    for _ in [88, 89] {
        let response = build_router(state.clone()).oneshot(request(
            "/v1/chat/completions",
            r#"{"model":"deepseek-souffle","messages":[{"role":"user","content":"synthetic"}],"prompt_cache_key":"scope"}"#,
        )).await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
    }
    let records = captured.lock().unwrap();
    assert_eq!(records.len(), 4);
    let values: Vec<Value> = records
        .iter()
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect();
    assert_eq!(values[0]["prompt_cache_key"], epoch_a.unwrap());
    assert_eq!(values[0]["prompt_cache_key"], values[1]["prompt_cache_key"]);
    assert_ne!(values[1]["prompt_cache_key"], values[2]["prompt_cache_key"]);
    assert_eq!(values[2]["prompt_cache_key"], values[3]["prompt_cache_key"]);
}

#[tokio::test]
async fn nayumi_all_native_auxiliary_aliases_filter_on_h3_without_inheriting_generation_fields() {
    for prefix in ["/v1/responses", "/responses"] {
        let (mut state, captured, _fixture) = native_fixture(true, ok_reply()).await;
        configure_filter(&mut state, json!({"mode":"rotate","rotate_every":2}));
        for suffix in ["", "/compact", "/input_tokens"] {
            let response = build_router(state.clone())
                .oneshot(request(
                    &format!("{prefix}{suffix}"),
                    r#"{"input":"synthetic","prompt_cache_key":"scope","originator":"remove"}"#,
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
        let values: Vec<Value> = records
            .iter()
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect();
        assert_eq!(values[0]["prompt_cache_key"], values[1]["prompt_cache_key"]);
        assert_ne!(values[1]["prompt_cache_key"], values[2]["prompt_cache_key"]);
        for (index, suffix) in ["", "/compact", "/input_tokens"].iter().enumerate() {
            assert_eq!(records[index].path, format!("/custom/v1/responses{suffix}"));
            assert!(values[index].get("originator").is_none());
            if index > 0 {
                for key in ["reasoning", "store", "include"] {
                    assert!(values[index].get(key).is_none());
                }
            }
        }
    }
}
