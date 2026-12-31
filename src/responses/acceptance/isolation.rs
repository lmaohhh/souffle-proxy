//! Authored regressions: never use captured provider histories here.
use super::*;
fn enable(state: &mut Arc<AppState>, codex: bool) {
    let slot = Arc::get_mut(&mut Arc::get_mut(state).unwrap().slots[0]).unwrap();
    let cfg = Arc::get_mut(&mut slot.config).unwrap();
    cfg.souffle_session_isolation = true;
    cfg.codex.enabled = codex;
    cfg.max_retry = 3;
}

async fn send(state: &Arc<AppState>, body: &str) -> (StatusCode, Bytes) {
    let mut req = request("/v1/responses", body);
    req.headers_mut()
        .insert("x-session-id", HeaderValue::from_static("shared-header"));
    req.headers_mut().insert(
        "x-client-request-id",
        HeaderValue::from_static("request-not-session"),
    );
    let response = build_router(state.clone()).oneshot(req).await.unwrap();
    (
        response.status(),
        axum::body::to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
}

fn fields(record: &Captured) -> BTreeMap<String, Box<RawValue>> {
    serde_json::from_slice(&record.body).unwrap()
}
fn key(record: &Captured) -> String {
    serde_json::from_str(fields(record)["prompt_cache_key"].get()).unwrap()
}

#[tokio::test]
async fn isolation_disambiguates_shared_keys_and_keeps_append_only_identity_h2_h3() {
    for http3 in [false, true] {
        let (mut state, captured, _fixture) =
            super::nayumi::native_fixture(http3, super::nayumi::ok_reply()).await;
        enable(&mut state, false);
        let a = r#"{"input":[{"role":"user","content":[{"type":"input_text","text":"ab"}]}],"prompt_cache_key":"shared","session_id":"body-old"}"#;
        let same = r#"{"input":[{"content":[{ "text":"a\u0062", "type":"input_text"}],"role":"user"},{"role":"assistant","content":"later"},{"role":"user","content":"next"}],"prompt_cache_key":"shared","session_id":"body-old"}"#;
        let b = a.replace("\"ab\"", "\"compacted different summary\"");
        for body in [a, same, &b] {
            assert_eq!(send(&state, body).await.0, StatusCode::OK);
        }
        let rows = captured.lock().unwrap();
        assert_eq!(rows.len(), 3);
        assert!(
            key(&rows[0]).starts_with("sp-si-v1-"),
            "new switch was ignored"
        );
        assert_eq!(key(&rows[0]), key(&rows[1]));
        assert_ne!(key(&rows[0]), key(&rows[2]));
        for row in rows.iter() {
            let id = key(row);
            assert_eq!(row.headers["x-session-id"], id);
            assert_eq!(
                serde_json::from_str::<String>(fields(row)["session_id"].get()).unwrap(),
                id
            );
            assert_eq!(row.headers["x-client-request-id"], "request-not-session");
        }
    }
}

#[tokio::test]
async fn isolation_one_send_budget_does_not_grant_free_guard_submission() {
    let (mut state, captured, _fixture) = super::nayumi::native_fixture(false, guard_reply()).await;
    enable(&mut state, false);
    let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
    Arc::get_mut(&mut slot.config).unwrap().max_retry = 1;
    let (status, _) = send(
        &state,
        r#"{"input":"AUTHORED one physical send","prompt_cache_key":"K"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(captured.lock().unwrap().len(), 1);
}

const GUARD: &str = "session history turn regression or sliding-window prefix rewrite detected; history-rewriting proxies are not supported, please use /new";
fn guard_reply() -> Reply {
    Reply {
        status: 400,
        headers: vec![("content-type", "application/json")],
        chunks: vec![Bytes::from(
            json!({"error":{"code":"session_turn_limit_exceeded","message":GUARD}}).to_string(),
        )],
    }
}

#[tokio::test]
async fn isolation_guard_exhaustion_is_one_retry_even_with_codex_and_stubborn() {
    for codex in [false, true] {
        let (mut state, captured, _fixture) =
            super::nayumi::native_fixture(false, guard_reply()).await;
        enable(&mut state, codex);
        {
            let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
            Arc::get_mut(&mut slot.config).unwrap().souffle_stubborn = true;
        }
        let (status, bytes) = send(&state, r#"{"input":[{"role":"user","content":"authored recovery"}],"prompt_cache_key":"same"}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["error"]["message"],
            GUARD
        );
        let rows = captured.lock().unwrap();
        assert_eq!(rows.len(), 2, "one feature retry, no other rotation owner");
        assert_ne!(key(&rows[0]), key(&rows[1]));
        let mut first = fields(&rows[0]);
        let mut second = fields(&rows[1]);
        first.remove("prompt_cache_key");
        second.remove("prompt_cache_key");
        assert_eq!(
            serde_json::to_vec(&first).unwrap(),
            serde_json::to_vec(&second).unwrap()
        );
        assert_eq!(
            rows[0].headers[header::AUTHORIZATION],
            rows[1].headers[header::AUTHORIZATION]
        );
    }
}

#[test]
fn isolation_config_admission_is_typed_duplicate_aware_and_preset_only() {
    let preset = r#""api_mode":"responses","model":"authored","key_env":"AUTHORED","upstream_bases":["http://127.0.0.1:1/v1"]"#;
    for value in ["true", "false"] {
        let text =
            format!(r#"{{"presets":{{"one":{{{preset},"souffle_session_isolation":{value}}}}}}}"#);
        assert!(parse_config_text(&text).is_ok(), "valid {value}");
    }
    for value in ["null", "0", "1", "\"true\"", "{}", "[]"] {
        let text =
            format!(r#"{{"presets":{{"one":{{{preset},"souffle_session_isolation":{value}}}}}}}"#);
        assert!(
            parse_config_text(&text).is_err(),
            "silently ignored malformed switch {value}"
        );
    }
    for text in [
        format!(
            r#"{{"presets":{{"one":{{{preset},"souffle_session_isolation":false,"souffle_session_isolation":true}}}}}}"#
        ),
        format!(r#"{{"souffle_session_isolation":true,"presets":{{"one":{{{preset}}}}}}}"#),
        format!(
            r#"{{"presets":{{"one":{{{preset},"inject":{{"souffle_session_isolation":true}}}}}}}}"#
        ),
        format!(r#"{{"presets":{{"one":{{{preset},"souffle-session-isolation":true}}}}}}"#),
        format!(r#"{{"presets":{{"one":{{{preset},"Souffle_Session_Isolation":true}}}}}}"#),
    ] {
        assert!(
            parse_config_text(&text).is_err(),
            "ambiguous/misplaced/lookalike control accepted"
        );
    }
    for api in ["messages", "chat_completions"] {
        let text = format!(
            r#"{{"presets":{{"one":{{"api_mode":"{api}","model":"authored","key_env":"AUTHORED","souffle_session_isolation":true}}}}}}"#
        );
        assert!(
            parse_config_text(&text).is_err(),
            "enabled outside Responses"
        );
    }
}
