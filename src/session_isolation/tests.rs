use super::*;

// Explicit opt-in: <30s wall cap, <1MiB authored data, stdout aggregates only.
// Measures parsed-map preparation, NOT parsing/network/Zstd or production load.
#[test]
#[ignore = "bounded opt3 allocation/time probe; run explicitly"]
fn isolation_preparation_microbench() {
    use std::hint::black_box;
    let deadline = Instant::now() + Duration::from_secs(30);
    let state = crate::tests::make_test_app_state("http://127.0.0.1:1/v1", false, 3);
    for (tier, first, later, iterations) in [("small", 128, 128, 100), ("large", 65536, 524288, 20)]
    {
        let fixture=serde_json::json!({"input":[{"role":"user","content":"AUTHORED complete first content. ".repeat(first/32+1)},
            {"role":"assistant","content":"AUTHORED deterministic later history. ".repeat(later/40+1)}],"prompt_cache_key":"AUTHORED-K","model":"authored"}).to_string();
        let original = map(&fixture);
        for round in 0..5 {
            for on in if round % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let mut ns = 0;
                let mut count = 0;
                let mut requested = 0;
                for _ in 0..iterations {
                    assert!(Instant::now() < deadline, "bounded probe exceeded 30s");
                    let payload = UpstreamPayload::new(original.clone());
                    let (wire, alloc, time) = crate::allocation_probe::measure(|| {
                        if on {
                            let anchor =
                                Anchor::ingress(&payload.map, &HeaderMap::new(), 0).unwrap();
                            let scope = anchor.scope(
                                &state.slots[0],
                                &HeaderMap::new(),
                                "https://authored.invalid/v1",
                            );
                            let snapshot = Generations::default().current(scope, Instant::now());
                            Replay::prepare(payload, &mut HeaderMap::new(), &snapshot.identity())
                                .unwrap()
                                .bytes
                        } else {
                            let mut wire = Vec::with_capacity(payload.estimated_capacity(false));
                            payload.serialize_into(&mut wire).unwrap();
                            Bytes::from(wire)
                        }
                    });
                    black_box(wire);
                    ns += time;
                    count += alloc.allocations;
                    requested += alloc.requested_bytes;
                }
                println!(
                    "ISOLATION_BENCH {}",
                    serde_json::json!({"tier":tier,"round":round,"on":on,"mode":"prepare","iterations":iterations,
                    "payload_bytes":fixture.len(),"nanos_total":ns,"allocation_calls":count,"requested_bytes":requested})
                );
            }
            let anchor = Anchor::ingress(&original, &HeaderMap::new(), 0).unwrap();
            let scope = anchor.scope(
                &state.slots[0],
                &HeaderMap::new(),
                "https://authored.invalid/v1",
            );
            let mut ns = 0;
            let mut count = 0;
            let mut requested = 0;
            for i in 0..iterations {
                let now = Instant::now();
                let mut table = Generations::default();
                let base = table.current(scope, now);
                let mut headers = HeaderMap::new();
                let mut replay = Replay::prepare(
                    UpstreamPayload::new(original.clone()),
                    &mut headers,
                    &base.identity(),
                )
                .unwrap();
                let in_flight = replay.bytes.clone();
                let (_, alloc, time) = crate::allocation_probe::measure(|| {
                    let next = table.rotate(base, now, [i as u8; 16]);
                    let id = next.identity();
                    replay.rekey(&id);
                    rewrite_headers(&mut headers, &id);
                    black_box(&replay.bytes);
                });
                black_box(in_flight);
                ns += time;
                count += alloc.allocations;
                requested += alloc.requested_bytes;
            }
            println!(
                "ISOLATION_BENCH {}",
                serde_json::json!({"tier":tier,"round":round,"on":true,"mode":"cold-rekey","iterations":iterations,
                "payload_bytes":fixture.len(),"nanos_total":ns,"allocation_calls":count,"requested_bytes":requested})
            );
        }
    }
}

fn map(raw: &str) -> RawMap {
    serde_json::from_str(raw).unwrap()
}
fn anchor(raw: &str) -> Anchor {
    Anchor::ingress(&map(raw), &HeaderMap::new(), 0).unwrap()
}

#[test]
fn isolation_anchor_canonical_complete_and_append_stable() {
    let a = anchor(
        r#"{"prompt_cache_key":"K","input":[{"role":"user","content":[{"type":"input_text","text":"café"}]}]}"#,
    );
    let b = anchor(
        r#"{"prompt_cache_key":"K","input":[{"content":[{ "text":"caf\u00e9", "type":"input_text" }],"role":"user"},{"role":"user","content":"appended"}]}"#,
    );
    assert_eq!(a.digest, b.digest);
    let prefix = "AUTHORED common prefix ".repeat(256);
    let make = |suffix: &str| {
        anchor(&serde_json::json!({"prompt_cache_key":"K","input":[{"role":"user","content":format!("{prefix}{suffix}")}]}).to_string()).digest
    };
    assert_ne!(make("A"), make("B"), "must hash past 1-2KiB");
    assert_ne!(
        a.digest,
        anchor(r#"{"prompt_cache_key":"K","input":[{"role":"user","content":"new summary"}]}"#)
            .digest
    );
}

#[test]
fn isolation_explicit_header_precedence_and_anonymous_namespacing() {
    let source = r#"{"prompt_cache_key":"K","input":[{"role":"user","content":"AUTHORED"}]}"#;
    let mut h = HeaderMap::new();
    h.insert("x-session-id", HeaderValue::from_static("H"));
    let a = Anchor::ingress(&map(source), &h, 0).unwrap();
    let b = Anchor::ingress(&map(&source.replace("\"K\"", "\"L\"")), &h, 0).unwrap();
    assert_eq!(a.digest, b.digest);
    h.insert("session_id", HeaderValue::from_static("higher"));
    assert_ne!(
        a.digest,
        Anchor::ingress(&map(source), &h, 0).unwrap().digest
    );
    let anon = anchor(r#"{"input":"AUTHORED"}"#);
    assert_ne!(anon.digest, anchor(source).digest);
    assert_ne!(anon.digest, anchor(r#"{"input":"AUTHORED other"}"#).digest);
}

#[test]
fn isolation_unsupported_controls_and_no_anchor_bypass_without_shared_bucket() {
    for input in [
        "null",
        "[]",
        "\"\"",
        "\"   \"",
        r#"[{"role":"assistant","content":"none"}]"#,
        r#"[{"role":"user","content":[]}]"#,
        r#"[{"role":"user","content":[{}]}]"#,
        r#"[{"role":"user","role":"user","content":"ambiguous"}]"#,
        r#"[{"role":"user","content":"valid"},{"type":"item_reference","id":"x"}]"#,
        r#"[{"role":"user","content":null},{"role":"user","content":"not first"}]"#,
    ] {
        assert!(
            Anchor::ingress(
                &map(&format!(r#"{{"input":{input}}}"#)),
                &HeaderMap::new(),
                0
            )
            .is_none(),
            "{input}"
        );
    }
    for control in [
        r#""session_id":null"#,
        r#""conversation_id":{}"#,
        r#""prompt_cache_key":"""#,
        r#""previous_response_id":"stored""#,
        r#""conversation":"stored""#,
        r#""stream":"true""#,
        r#""background":true"#,
    ] {
        assert!(Anchor::ingress(
            &map(&format!(r#"{{"input":"AUTHORED",{control}}}"#)),
            &HeaderMap::new(),
            0
        )
        .is_none());
    }
    let mut h = HeaderMap::new();
    h.append("session_id", HeaderValue::from_static("a"));
    h.append("session_id", HeaderValue::from_static("b"));
    assert!(Anchor::ingress(&map(r#"{"input":"AUTHORED"}"#), &h, 0).is_none());
    let (original, ambiguous) =
        parse_ingress(br#"{"input":"a","input":"b","opaque":90071992547409931234567890e+09}"#)
            .unwrap();
    assert!(ambiguous);
    assert_eq!(original["opaque"].get(), "90071992547409931234567890e+09");
}

#[test]
fn isolation_effective_slot_preset_provider_model_and_auth_scopes() {
    let mut state = crate::tests::make_test_app_state("http://127.0.0.1:1/v1", true, 3);
    let initial_model = state.slots[0].config.models[0].clone();
    let a = anchor(r#"{"input":"AUTHORED"}"#);
    let mut h = HeaderMap::new();
    h.insert(
        "authorization",
        HeaderValue::from_static("Bearer authored-A"),
    );
    let base = a.scope(&state.slots[0], &h, "https://one.invalid/v1");
    for name in AUTH {
        let mut other = h.clone();
        other.insert(name, HeaderValue::from_static("authored-B"));
        assert_ne!(
            base,
            a.scope(&state.slots[0], &other, "https://one.invalid/v1"),
            "{name}"
        );
    }
    assert_ne!(base, a.scope(&state.slots[0], &h, "https://two.invalid/v1"));
    assert_ne!(
        base,
        Anchor { slot: 1, ..a }.scope(&state.slots[0], &h, "https://one.invalid/v1")
    );
    let slot = Arc::get_mut(&mut Arc::get_mut(&mut state).unwrap().slots[0]).unwrap();
    Arc::get_mut(&mut slot.config).unwrap().models[0] = "other-model".into();
    assert_ne!(base, a.scope(slot, &h, "https://one.invalid/v1"));
    Arc::get_mut(&mut slot.config).unwrap().models[0] = initial_model;
    Arc::get_mut(&mut slot.config).unwrap().preset_name = "another-preset".into();
    assert_ne!(base, a.scope(slot, &h, "https://one.invalid/v1"));
}

#[test]
fn isolation_generation_cas_expiry_capacity_and_restart() {
    let mut table = Generations::default();
    let now = Instant::now();
    let base = table.current([0; 32], now);
    assert!(
        table.entries.is_empty(),
        "unrotated sessions use no retained entry"
    );
    let one = table.rotate(base, now, [1; 16]);
    assert_eq!(
        table.rotate(base, now, [2; 16]),
        one,
        "stale base joins newer epoch"
    );
    let two = table.rotate(one, now, [2; 16]);
    assert_eq!(
        table.rotate(one, now, [3; 16]),
        two,
        "late rejection cannot advance twice"
    );
    assert_eq!(table.current([0; 32], now + TTL), base, "24h idle expiry");
    for i in 0..MAX_ENTRIES + 1 {
        let mut scope = [0; 32];
        scope[..8].copy_from_slice(&(i as u64).to_le_bytes());
        table.rotate(
            Snapshot {
                scope,
                generation: None,
            },
            now + Duration::from_millis(i as u64),
            [1; 16],
        );
    }
    assert_eq!(table.entries.len(), MAX_ENTRIES);
    assert!(!table.entries.contains_key(&[0; 32]));
    assert_eq!(
        Generations::default().current([0; 32], now).identity(),
        base.identity()
    );
    assert_ne!(one.identity(), base.identity());
    assert_eq!(one.identity().len(), base.identity().len());
}

#[test]
fn isolation_concurrent_failures_coalesce_and_unrelated_scopes_progress() {
    let state = Arc::new(Mutex::new(Generations::default()));
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let now = Instant::now();
    let handles: Vec<_> = (0..8)
        .map(|i| {
            let (state, barrier) = (state.clone(), barrier.clone());
            std::thread::spawn(move || {
                let base = Snapshot {
                    scope: [0; 32],
                    generation: None,
                };
                barrier.wait();
                state.lock().unwrap().rotate(base, now, [i + 1; 16])
            })
        })
        .collect();
    let values: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert!(values.iter().all(|v| *v == values[0]));
    assert_eq!(state.lock().unwrap().entries.len(), 1);
    assert_eq!(state.lock().unwrap().current([1; 32], now).generation, None);
}

#[test]
fn isolation_error_requires_exact_code_meaning_and_envelope_not_prose() {
    let valid =
        serde_json::json!({"error":{"code":"session_turn_limit_exceeded","message":GUARD_ENGLISH}});
    assert!(guard_envelope(&valid));
    assert!(guard_envelope(
        &serde_json::json!({"error":{"code":"session_turn_limit_exceeded","message":format!("{GUARD_CHINESE}{GUARD_ENGLISH}")}})
    ));
    for message in [
        "Session reached 100 model turns",
        "Session reached 105 model turns",
        "history regression",
        "sliding-window",
        &format!("quoted: {GUARD_ENGLISH}"),
    ] {
        assert!(!guard_envelope(
            &serde_json::json!({"error":{"code":"session_turn_limit_exceeded","message":message}})
        ));
    }
    for invalid in [
        serde_json::json!({"error":{"code":"other","message":GUARD_ENGLISH}}),
        serde_json::json!({"type":"response.output_text.delta","error":valid["error"]}),
        serde_json::json!({"output_text":"visible","error":valid["error"]}),
        serde_json::json!({"input":valid,"error":valid["error"]}),
        serde_json::json!({"type":"response.failed","response":{"output":[{"type":"reasoning"}],"error":valid["error"]}}),
        serde_json::json!({"message":valid.to_string()}),
    ] {
        assert!(!guard_envelope(&invalid));
    }
}

#[test]
fn isolation_replay_patches_only_recorded_affinity_without_reserializing_history() {
    let source = r#"{"input":[ {"role":"user","content":"AUTHORED"}, {"type":"reasoning","encrypted_content":"AA\\u0041","opaque":90071992547409931234567890e+09} ],"session_id":"old","conversation_id":"another","prompt_cache_key":"K","instructions":"immutable","tools":[ {"type":"function","name":"safe"} ],"call_id":"c"}"#;
    let original = map(source);
    let mut headers = HeaderMap::new();
    headers.insert("x-session-id", HeaderValue::from_static("old"));
    headers.insert("x-client-request-id", HeaderValue::from_static("untouched"));
    let id = Snapshot {
        scope: [0; 32],
        generation: None,
    };
    let mut replay = Replay::prepare(
        UpstreamPayload::new(map(source)),
        &mut headers,
        &id.identity(),
    )
    .unwrap();
    assert_eq!(replay.spans.len(), 3);
    replay.rekey(
        &Snapshot {
            generation: Some([1; 16]),
            ..id
        }
        .identity(),
    );
    let result: RawMap = serde_json::from_slice(&replay.bytes).unwrap();
    for (key, value) in &original {
        if !FIELDS.contains(&key.as_str()) {
            assert_eq!(value.get(), result[key].get(), "{key}");
        }
    }
    assert_eq!(headers["x-client-request-id"], "untouched");
}
