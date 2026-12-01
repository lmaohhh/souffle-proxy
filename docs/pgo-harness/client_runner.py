"""
client_runner.py - Authentic Workload Generator & PGO Profile Driver
=====================================================================
Generates realistic multi-pattern load against souffle-proxy, one PHASE per
invocation (SOUFFLE_RUNNER_PHASE, default "mock"):
  mock      - workhorse: stream short/long (30k), non-stream, repetition guard
              (degen_stream -> chunk-1 retry -> 502; degen_midstream -> mid-stream
              abort), fault injections (502, 503, RST mid-stream), C=20 burst
  multi     - multi-model round-robin: every retry rotates model and
              re-serializes the whole body (serde_json::to_vec)
  prepend   - prepend/append_messages splices (fired + skipped branches)
Feeds deterministic synthetic conversation fixtures (never the live Hermes
session store; see hermes_dataset.py).

Scenario channel: X-Mock-Scenario / X-Mock-TTFT headers (direct-to-mock
debugging) AND mock_scenario / mock_ttft body keys (non-structural body keys
pass through the proxy's inject merge verbatim - this is the channel that
drives fault/degen scenarios THROUGH the proxy, which forwards no client
headers). SOUFFLE_RUNNER_DRY_RUN=1 prints the scenario table and exits.
"""

import asyncio
import json
import os
import random
import sys
import time

try:
    import httpx
except ImportError:  # dry-run works without httpx; execution requires it
    httpx = None

from hermes_dataset import HermesDataset

sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)

PROXY_PORT = int(os.environ.get("SOUFFLE_PROXY_PORT", "18798"))
PROXY_URL = f"http://127.0.0.1:{PROXY_PORT}/v1/chat/completions"
RUNNER_PHASE = os.environ.get("SOUFFLE_RUNNER_PHASE", "mock")
DRY_RUN = os.environ.get("SOUFFLE_RUNNER_DRY_RUN", "") == "1" or "--dry-run" in sys.argv
FILTER_BOUNDARY_COUNT = 177
ROTATION_PERIOD = 88

# Synthetic opaque values only; raw escapes/spacing must survive proxy forwarding.
NATIVE_RAW_INPUT = r'[ {"type":"reasoning","encrypted_content":"PGO\\opaque\u0041","summary":[]}, {"type":"function_call","call_id":"call_prior","name":"read_file","arguments":"{}"}, {"type":"function_call_output","call_id":"call_prior","output":"synthetic fixture"}, {"role":"user","content":"PGO fixture \\u0061"} ]'
NATIVE_PLAN = [
    ("native_buffered", False, "short", 4, 2),
    ("native_buffered", False, "medium", 2, 2),
    ("native_stream", True, "short", 4, 2),
    ("native_stream", True, "giant", 2, 2),
    ("native_compact", False, "short", 2, 2),
    ("native_input_tokens", False, "short", 2, 2),
    ("native_error_400", True, "short", 2, 2),
    ("native_error_429", False, "short", 2, 2),
    ("native_retry_429_500", False, "short", 2, 2),
]


def session_filter_mode(scenario=""):
    if RUNNER_PHASE in {"mock", "h3"}:
        return "strip"
    if RUNNER_PHASE in {"multi", "native_h2", "native_h3"}:
        return "rotate"
    if RUNNER_PHASE == "dual":
        return "rotate" if scenario.startswith("dual_slot2") else "strip"
    return "off"


def logical_session_key(boundary=False):
    suffix = "-boundary" if boundary else ""
    return f"pgo-{RUNNER_PHASE}-logical-session{suffix}"


def filter_expectation(index, scenario=""):
    mode = session_filter_mode(scenario)
    if mode == "off":
        return None
    return {"mode": mode, "phase": RUNNER_PHASE, "index": index, "scope": logical_session_key(True)}


def expected_header_identity(scenario=""):
    configured = (RUNNER_PHASE in {"mock", "h3", "native_h2", "native_h3"}
                  or (RUNNER_PHASE == "dual" and not scenario.startswith("dual_slot2")))
    return {"user-agent": "codex_cli_rs/0.87.0" if configured else "curl/8.0.0",
            "originator": "codex_cli_rs" if configured and session_filter_mode(scenario) == "off" else None,
            "x-pgo-extra-headers": "configured" if configured else None}


def native_request(task_id, scenario, is_stream, prompt_tier, filter_index=None):
    suffix = {"native_compact": "/compact", "native_input_tokens": "/input_tokens"}.get(scenario, "")
    payload = {"mock_scenario": scenario, "mock_expected_headers": expected_header_identity(scenario),
               "mock_request_id": f"pgo-{RUNNER_PHASE}-{task_id}"}
    if session_filter_mode(scenario) != "off":
        payload["prompt_cache_key"] = logical_session_key(filter_index is not None)
        if filter_index is not None:
            payload["mock_filter_expectation"] = filter_expectation(filter_index, scenario)
    requested_model = (None, "wrong-caller-model", "deepseek-souffle", "deepseek-sol")[task_id % 4]
    if requested_model is not None:
        payload["model"] = requested_model
    if not suffix:
        payload.update(stream=is_stream, store=True, reasoning={"effort": "low"}, include=["fixture.extra"])
    size = {"short": 256, "medium": 16384, "giant": 131072}[prompt_tier]
    generator = random.Random(task_id)
    payload["fixture_padding"] = "".join(generator.choices("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", k=size))
    # Append input as a raw fragment, not a parsed/re-serialized approximation.
    wire = json.dumps(payload, separators=(",", ":"))[:-1] + ',"input":' + NATIVE_RAW_INPUT + "}"
    prefix = "/v1" if task_id % 2 else ""
    return f"http://127.0.0.1:{PROXY_PORT}{prefix}/responses{suffix}", wire.encode("utf-8")


async def execute_native_task(client, task_id, scenario, is_stream, prompt_tier, filter_index=None):
    url, wire = native_request(task_id, scenario, is_stream, prompt_tier, filter_index)
    t0 = time.perf_counter()
    headers = {"Content-Type": "application/json", "User-Agent": "souffle-pgo-synthetic-fixture",
               "originator": "sdk-fixture-must-be-overridden", "x-pgo-extra-headers": "wrong-caller-value"}
    async with client.stream("POST", url, content=wire, headers=headers, timeout=120.0) as response:
        header_seconds = time.perf_counter() - t0
        expected_status = int(scenario.rsplit("_", 1)[1]) if scenario.startswith("native_error_") else 200
        assert response.status_code == expected_status, (scenario, response.status_code, await response.aread())
        expected_attempts = 3 if scenario in {"native_error_429", "native_retry_429_500"} else 1
        assert response.headers.get("x-mock-attempts") == str(expected_attempts), (scenario, response.headers)
        assert response.headers.get("x-request-id") == f"pgo-{RUNNER_PHASE}-{task_id}"
        chunks = 0
        collected = bytearray()
        async for chunk in response.aiter_bytes():
            chunks += 1
            collected.extend(chunk)
        if expected_status != 200:
            error = json.loads(collected)
            assert error["error"]["code"] == f"fixture_{expected_status}"
            assert error["mock_attempts"] == expected_attempts and response.headers.get("retry-after") == "7"
        elif is_stream:
            events = [json.loads(line[6:]) for line in bytes(collected).splitlines() if line.startswith(b"data: ")]
            kinds = [event["type"] for event in events]
            assert "fixture.future.event" in kinds and "response.function_call_arguments.delta" in kinds
            assert kinds[-1] == "response.completed"
            assert events[-1]["response"]["model"] == "Souffle-6.1"
            assert events[-1]["response"]["output"][0]["encrypted_content"] == "SYNTHETIC_PGO_OUTPUT_OPAQUE"
            assert events[-1]["response"]["usage"]["input_tokens_details"]["cached_tokens"] == 64
        else:
            result = json.loads(collected)
            if scenario == "native_compact":
                assert result["object"] == "response.compaction" and result["output"][0]["type"] == "compaction"
            elif scenario == "native_input_tokens":
                assert result["object"] == "response.input_tokens" and result["input_tokens"] == 128
            else:
                assert result["model"] == "Souffle-6.1"
                assert result["status"] == "completed" and result["output"][1]["type"] == "function_call"
                assert result["output"][0]["encrypted_content"] == "SYNTHETIC_PGO_OUTPUT_OPAQUE"
    elapsed = time.perf_counter() - t0
    return {"task_id": task_id, "scenario": scenario, "status": "OK", "attempts": expected_attempts,
            "chunks": chunks, "bytes": len(collected), "header_seconds": header_seconds, "elapsed": elapsed,
            "recovered_from": None}


async def execute_task(client, dataset, task_id, scenario, is_stream, prompt_tier, max_retries=3, filter_index=None):
    url = PROXY_URL
    if scenario.startswith("pout_"):
        messages = dataset.get_reasoning_sample(prompt_tier)
    else:
        messages = dataset.get_sample(prompt_tier)
    ttft_header = "0.02" if is_stream else "0.05"
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "sdk-fixture-must-not-escape",
        "originator": "sdk-fixture-must-not-escape",
        # Direct-to-mock channel: only read when pointing straight at the mock.
        # The proxy builds upstream headers from scratch and forwards none of
        # these - see the body-marker channel below.
        "X-Mock-Scenario": scenario,
        "X-Mock-TTFT": ttft_header,
    }
    model_name = "z-ai/glm-5.3"
    if scenario.startswith("dual_slot1"):
        model_name = "deepseek-souffle"
    elif scenario.startswith("dual_slot2"):
        model_name = "deepseek-sol"
    elif scenario.startswith("dual_unknown"):
        model_name = "unknown-model-fallback"

    payload = {
        "model": model_name,
        # Scenario rides in the BODY: non-structural body keys pass through the
        # proxy's inject merge verbatim, so mock_scenario/mock_ttft are the
        # channel that actually drives fault/degen scenarios THROUGH the proxy.
        "mock_scenario": scenario,
        "mock_expected_headers": expected_header_identity(scenario),
        "mock_ttft": ttft_header,
        "messages": list(messages),
        "stream": is_stream,
        "temperature": 0.7,
        "max_tokens": 32768 if "30k" in scenario else 2048,
    }
    if session_filter_mode(scenario) != "off":
        payload["prompt_cache_key"] = logical_session_key(filter_index is not None)
        if filter_index is not None:
            payload["mock_filter_expectation"] = filter_expectation(filter_index, scenario)
    if scenario == "append_skip_last_assistant":
        # Last item is from the assistant -> the proxy's append_messages splice
        # is skipped (prepend still fires). Exercises the append skip-branch.
        payload["messages"].append({
            "role": "assistant",
            "content": "Synthetic trailing assistant turn for the append skip-branch.",
        })
    elif scenario == "empty_messages":
        # Empty client messages array -> exercises the empty-array splice branch
        # (scan.element_count == 0 producing [<prepend>]).
        payload["messages"] = []

    def set_scenario(new_scenario):
        """Flip the scenario for the next attempt: header (direct-mock channel)
        AND body marker (the channel that survives the proxy)."""
        headers["X-Mock-Scenario"] = new_scenario
        payload["mock_scenario"] = new_scenario

    recovered_from = None
    t0 = time.perf_counter()
    attempts = 0
    total_bytes = 0
    chunks = 0
    ttft = None

    for attempt in range(1, max_retries + 1):
        attempts = attempt
        try:
            if is_stream:
                async with client.stream("POST", url, json=payload, headers=headers, timeout=120.0) as resp:
                    if resp.status_code in (502, 503):
                        # Upstream error (fault, or the proxy's degenerate-output
                        # 502 after its own retries). Wait and retry as Hermes does.
                        recovered_from = recovered_from or scenario
                        set_scenario("stream_short")  # recover on retry
                        await asyncio.sleep(0.2)
                        continue

                    if resp.status_code != 200:
                        err_body = await resp.aread()
                        recovered_from = recovered_from or scenario
                        set_scenario("stream_short")
                        await asyncio.sleep(0.2)
                        continue

                    seen_done = False
                    async for line in resp.aiter_lines():
                        if not line:
                            continue
                        if ttft is None:
                            ttft = time.perf_counter() - t0
                        total_bytes += len(line)
                        chunks += 1
                        if line.strip() == "data: [DONE]":
                            seen_done = True

                    if not seen_done and scenario in ("stream_reset_midway", "degen_midstream"):
                        # Expected disconnect on fault injection or mid-stream repetition abort, recover on retry
                        recovered_from = recovered_from or scenario
                        set_scenario("stream_short")
                        await asyncio.sleep(0.2)
                        continue

                    elapsed = time.perf_counter() - t0
                    return {
                        "task_id": task_id,
                        "scenario": scenario,
                        "status": "OK",
                        "attempts": attempts,
                        "chunks": chunks,
                        "bytes": total_bytes,
                        "ttft": ttft or elapsed,
                        "elapsed": elapsed,
                        "recovered_from": recovered_from,
                    }
            else:
                resp = await client.post(url, json=payload, headers=headers, timeout=120.0)
                if resp.status_code in (400, 502, 503):
                    recovered_from = recovered_from or scenario
                    set_scenario("non_stream_short")
                    await asyncio.sleep(0.2)
                    continue

                total_bytes = len(resp.content)
                elapsed = time.perf_counter() - t0
                if resp.status_code == 200:
                    return {
                        "task_id": task_id,
                        "scenario": scenario,
                        "status": "OK",
                        "attempts": attempts,
                        "chunks": 1,
                        "bytes": total_bytes,
                        "ttft": elapsed,
                        "elapsed": elapsed,
                        "recovered_from": recovered_from,
                    }
                else:
                    return {
                        "task_id": task_id,
                        "scenario": scenario,
                        "status": f"HTTP_{resp.status_code}",
                        "attempts": attempts,
                        "chunks": 0,
                        "bytes": total_bytes,
                        "ttft": elapsed,
                        "elapsed": elapsed,
                        "recovered_from": recovered_from,
                    }
        except (httpx.RemoteProtocolError, httpx.ReadError, httpx.ConnectError) as exc:
            recovered_from = recovered_from or scenario
            set_scenario("stream_short" if is_stream else "non_stream_short")
            await asyncio.sleep(0.2)

    elapsed = time.perf_counter() - t0
    return {
        "task_id": task_id,
        "scenario": scenario,
        "status": "RETRY_EXHAUSTED",
        "attempts": attempts,
        "chunks": chunks,
        "bytes": total_bytes,
        "ttft": ttft or elapsed,
        "elapsed": elapsed,
        "recovered_from": recovered_from,
    }


# Anthropic Messages wire. Its own plan because the request shape is not chat:
# a top-level `system`, a required `max_tokens`, and Anthropic SSE event names.
# Tiers come from the same fixtures as the chat phases, so byte-for-byte size
# comparisons across wires stay honest.
MESSAGES_PLAN = [
    ("messages_stream", True, "short", 4, 2),
    ("messages_stream", True, "medium", 3, 2),
    ("messages_stream", True, "giant", 2, 2),
    ("messages_buffered", False, "short", 4, 2),
    ("messages_buffered", False, "medium", 2, 2),
    ("messages_buffered", False, "giant", 2, 2),
    # Transient 400 x2 then serve: the retry-400 feature's whole reason to exist.
    ("messages_retry_400", True, "short", 2, 2),
    # Terminal 400/500: the give-up branch, so the retry loop's exit path is sampled.
    ("messages_error_400", True, "short", 1, 2),
    ("messages_error_500", False, "short", 1, 2),
    # Concurrency burst at the proxy's semaphore capacity.
    ("messages_stream", True, "short", 20, 20),
    ("messages_buffered", False, "medium", 20, 20),
]

# Appended to the body as RAW JSON, never through json.dumps: the escape \u0041 and
# the spelling 1.0e2 must reach the upstream untouched, so this span is the
# passthrough assertion. A parse-and-rebuild anywhere rewrites both. This line
# follows the constants below; see messages_request().
# spacing in caller JSON that a rebuild would normalize away.
# Values appended as RAW JSON. The proxy preserves values byte-for-byte but
# re-sorts key order, so these are asserted per value, never as one span.
MESSAGES_OPAQUE_VALUES = ('"MESSAGES\\\\opaque\\u0041"', '1.0e2', '"  keep  "')
MESSAGES_OPAQUE = ('"opaque_pgo_fragment":' + MESSAGES_OPAQUE_VALUES[0]
                   + ',"n":' + MESSAGES_OPAQUE_VALUES[1]
                   + ',"pad":' + MESSAGES_OPAQUE_VALUES[2])
MESSAGES_SYSTEM = "You are Claude Code, Anthropic's official CLI for Claude."


def messages_request(task_id, scenario, is_stream, prompt_tier):
    """Build an Anthropic Messages request. `model` is deliberately junk: the
    proxy must overwrite it from the preset, and the mock asserts that it did."""
    messages = HermesDataset().get_sample(prompt_tier)
    converted = []
    for index, message in enumerate(messages):
        converted.append({"role": message.get("role"), "content": message.get("content")})
    payload = {
        "model": "caller-model-must-be-overwritten",
        "mock_scenario": scenario,
        "mock_request_id": f"pgo-messages-{task_id}",
        "system": MESSAGES_SYSTEM,
        "messages": converted,
        "max_tokens": 8192,
        "stream": is_stream,
        "temperature": 0.7,
    }
    # Raw-append the opaque span so no serializer can launder it.
    wire = json.dumps(payload, separators=(",", ":"))[:-1] + "," + MESSAGES_OPAQUE + "}"
    prefix = "/v1" if task_id % 2 else ""
    return f"http://127.0.0.1:{PROXY_PORT}{prefix}/messages", wire.encode("utf-8")


async def execute_messages_task(client, task_id, scenario, is_stream, prompt_tier, max_retries=3):
    url, wire = messages_request(task_id, scenario, is_stream, prompt_tier)
    headers = {"Content-Type": "application/json", "x-api-key": "synthetic-messages-fixture-key",
               "anthropic-version": "2023-06-01", "User-Agent": "souffle-pgo-synthetic-fixture"}
    expected_status = {"messages_error_400": 400, "messages_error_500": 500}.get(scenario, 200)
    expected_attempts = 3 if scenario == "messages_retry_400" else 1
    t0 = time.perf_counter()
    ttft = None
    chunks = 0
    total = 0
    attempts = 0
    recovered_from = None
    for attempt in range(1, max_retries + 1):
        attempts = attempt
        try:
            if is_stream:
                async with client.stream("POST", url, content=wire, headers=headers, timeout=120.0) as response:
                    if response.status_code != expected_status:
                        recovered_from = recovered_from or response.status_code
                        await response.aread()
                        await asyncio.sleep(0.2)
                        continue
                    kinds, last = [], None
                    async for line in response.aiter_lines():
                        if not line:
                            continue
                        if ttft is None and line.startswith("data:"):
                            ttft = time.perf_counter() - t0
                        total += len(line)
                        chunks += 1
                        if line.startswith("event:"):
                            last = line.split(":", 1)[1].strip()
                            kinds.append(last)
                    if expected_status == 200:
                        assert kinds and kinds[0] == "message_start", kinds[:3]
                        assert kinds[-1] == "message_stop", kinds[-3:]
                        assert "content_block_delta" in kinds, kinds
                        assert response.headers.get("x-mock-attempts") == str(expected_attempts), response.headers
                    break
            else:
                response = await client.post(url, content=wire, headers=headers, timeout=120.0)
                total = len(response.content)
                chunks = 1
                if response.status_code != expected_status:
                    recovered_from = recovered_from or response.status_code
                    await asyncio.sleep(0.2)
                    continue
                if expected_status == 200:
                    result = response.json()
                    assert result["type"] == "message" and result["role"] == "assistant", result
                    assert result["content"] and result["content"][0]["type"] == "text", result
                    assert response.headers.get("x-mock-attempts") == str(expected_attempts), response.headers
                break
        except (httpx.RemoteProtocolError, httpx.ReadError, httpx.ConnectError) as exc:
            recovered_from = recovered_from or repr(exc)[:60]
            await asyncio.sleep(0.2)
    elapsed = time.perf_counter() - t0
    return {"task_id": task_id, "scenario": scenario, "status": "OK", "attempts": attempts,
            "chunks": chunks, "bytes": total, "ttft": ttft or elapsed, "elapsed": elapsed,
            "recovered_from": recovered_from}


# One phase per proxy preset (run_pgo_cycle.py sets SOUFFLE_RUNNER_PHASE and
# starts the proxy with the matching --preset). Plan entries:
#   (scenario, is_stream, prompt_tier, repetitions, concurrency)
PHASES = {
    "native_h2": NATIVE_PLAN,
    # Native Anthropic Messages passthrough (its own wire family).
    "messages": MESSAGES_PLAN,
    "native_h3": NATIVE_PLAN,
    # Workhorse preset: degen_repeat=true + TLS upstream. RepeatWatch runs
    # across streamed & buffered replies: degen_stream trips chunk-1 retry ->
    # 502 -> runner recovers; degen_midstream trips mid-stream abort -> recovers.
    "mock": [
        ("error_400", True, "short", 2, 2),
        ("error_400", False, "short", 2, 2),
        ("stream_short", True, "short", 6, 2),
        ("stream_short", True, "medium", 6, 2),
        ("stream_short", True, "giant", 4, 2),
        ("stream_long_30k", True, "short", 2, 2),
        ("stream_long_30k", True, "giant", 2, 2),
        ("non_stream_short", False, "short", 6, 2),
        ("non_stream_short", False, "medium", 4, 2),
        ("non_stream_long_30k", False, "giant", 2, 2),
        ("degen_stream", True, "short", 3, 2),
        ("degen_midstream", True, "short", 3, 2),
        ("degen_nonstream", False, "short", 2, 2),
        ("error_502", True, "short", 2, 2),
        ("error_503", False, "short", 2, 2),
        ("stream_reset_midway", True, "medium", 3, 2),
        ("empty_stream", True, "short", 2, 2),
        ("stream_reset_refused", True, "short", 2, 2),
        # Concurrency burst around C=20 (the proxy's semaphore capacity):
        # saturates it so acquire/queuing paths get profile samples.
        ("stream_short", True, "short", 20, 20),
        ("non_stream_short", False, "medium", 20, 20),
    ],
    # Multi-model preset (2 models): per-request round-robin; every fault retry
    # rotates to the next model and re-serializes the WHOLE body (giant tier
    # maximizes the measured 23-42 ms JSON CPU path at 4 MB).
    "multi": [
        ("stream_short", True, "short", 4, 2),
        ("non_stream_short", False, "short", 4, 2),
        ("error_502", False, "giant", 4, 2),
        ("error_503", True, "medium", 3, 2),
        ("non_stream_long_30k", False, "giant", 2, 2),
    ],
    # Prepend/append splices on the chat messages array: prepend always fires;
    # append fires when the final message is from the user, skipped otherwise
    # (append_skip_last_assistant drives the skipped branch).
    "prepend": [
        ("stream_short", True, "short", 4, 2),
        ("non_stream_short", False, "medium", 4, 2),
        ("stream_short", True, "giant", 2, 2),
        ("append_skip_last_assistant", True, "short", 2, 2),
        ("empty_messages", False, "short", 2, 2),
    ],
    # Failover preset: DEAD first base (nothing on UPSTREAM_PORT+1) forces the
    # connect-time rotate path on this phase's FIRST request (each phase starts
    # a fresh proxy process => active_idx=0); the live base then serves and the
    # pooled connection sticks to it for the remaining requests.
    "failover": [
        ("stream_short", True, "short", 3, 2),
        ("non_stream_short", False, "short", 3, 2),
    ],
    # HTTP/3 Quinn preset: Quinn QUIC state machine, UDP socket buffers,
    # 1024KB receive windows, Brotli upload, degen sniff, faults, and C=20 burst.
    "h3": [
        ("error_400", True, "short", 2, 2),
        ("error_400", False, "short", 2, 2),
        ("stream_short", True, "short", 6, 2),
        ("stream_short", True, "medium", 6, 2),
        ("stream_short", True, "giant", 4, 2),
        ("stream_long_30k", True, "short", 2, 2),
        ("stream_long_30k", True, "giant", 2, 2),
        ("non_stream_short", False, "short", 6, 2),
        ("non_stream_short", False, "medium", 4, 2),
        ("non_stream_long_30k", False, "giant", 2, 2),
        ("degen_stream", True, "short", 3, 2),
        ("degen_midstream", True, "short", 3, 2),
        ("degen_nonstream", False, "short", 2, 2),
        ("error_502", True, "short", 2, 2),
        ("error_503", False, "short", 2, 2),
        ("stream_reset_midway", True, "medium", 3, 2),
        ("empty_stream", True, "short", 2, 2),
        ("stream_reset_refused", True, "short", 2, 2),
        ("stream_short", True, "short", 20, 20),
        ("non_stream_short", False, "medium", 20, 20),
    ],
    # HTTP/3 with In-Content CoT folding (souffle_pout: true):
    # exercises XML tag parsing, multi-turn reasoning stripping, and folded markdown formatting
    # with authentic multi-turn production reasoning history (1-16KB short, 30-240KB medium, 260KB-2.7MB giant).
    "h3_pout": [
        ("pout_stream_short", True, "short", 6, 2),
        ("pout_stream_medium", True, "medium", 6, 2),
        ("pout_stream_giant", True, "giant", 4, 2),
        ("pout_non_stream_short", False, "short", 6, 2),
        ("pout_non_stream_long", False, "medium", 4, 2),
    ],
    # Dual-slot preset mode: proxy loaded with --preset mock --preset mock-multi.
    # deepseek-souffle routes to slot 1 (mock); deepseek-sol routes to slot 2 (mock-multi);
    # unknown model routes to slot 1 fallback.
    "dual": [
        ("dual_slot1_stream", True, "short", 4, 2),
        ("dual_slot2_stream", True, "short", 4, 2),
        ("dual_unknown_stream", True, "short", 4, 2),
        ("dual_slot1_nonstream", False, "medium", 4, 2),
        ("dual_slot2_nonstream", False, "medium", 4, 2),
        ("dual_unknown_nonstream", False, "medium", 4, 2),
        ("dual_slot1_burst", True, "short", 10, 10),
        ("dual_slot2_burst", True, "short", 10, 10),
    ],
}


def print_plan_table():
    """Dry-run mode: list the scenario mix WITHOUT executing anything."""
    print("=" * 70)
    print(f"  DRY RUN - scenario mix for phase '{RUNNER_PHASE}' (no requests sent)")
    print("=" * 70)
    if RUNNER_PHASE not in PHASES:
        print(f"  Unknown phase '{RUNNER_PHASE}'. Valid: {', '.join(PHASES)}")
        return 1
    plan = PHASES[RUNNER_PHASE]
    print(f"  {'scenario':<26} {'stream':<7} {'tier':<7} {'reps':>4} {'C':>3}")
    print("  " + "-" * 50)
    total = 0
    for scenario, is_stream, tier, reps, conc in plan:
        total += reps
        print(f"  {scenario:<26} {str(is_stream):<7} {tier:<7} {reps:>4} {conc:>3}")
    print("  " + "-" * 50)
    boundary = FILTER_BOUNDARY_COUNT if RUNNER_PHASE in {"mock", "multi", "h3", "native_h2", "native_h3"} else 0
    print(f"  Requests per iteration: {total} + {boundary} sequential filter-boundary requests")
    print("  Channel: X-Mock-Scenario header + mock_scenario body key")
    print("           (the body key survives the proxy; the header does not)")
    return 0


async def run_pgo_workload(iterations=2):
    if httpx is None:
        raise RuntimeError("httpx is required to execute (dry-run needs no httpx)")
    if RUNNER_PHASE not in PHASES:
        raise SystemExit(
            f"Unknown runner phase '{RUNNER_PHASE}'. Valid: {', '.join(PHASES)}"
        )
    plan = PHASES[RUNNER_PHASE]
    print("=" * 70)
    print("  AUTHENTIC PGO PROFILE WORKLOAD RUNNER")
    print(f"  Target: {PROXY_URL}")
    print(f"  Phase: {RUNNER_PHASE} | Iterations: {iterations} rounds")
    print("=" * 70)

    dataset = HermesDataset()

    boundary_count = FILTER_BOUNDARY_COUNT if RUNNER_PHASE in {"mock", "multi", "h3", "native_h2", "native_h3"} else 0
    total_tasks = sum(rep for _, _, _, rep, _ in plan) * iterations + boundary_count
    print(f"[Runner] Total requests to execute: {total_tasks}")

    tasks_queue = []
    tid = 1
    for round_num in range(1, iterations + 1):
        for scenario, is_stream, prompt_tier, reps, conc in plan:
            for _ in range(reps):
                tasks_queue.append((tid, scenario, is_stream, prompt_tier, conc))
                tid += 1

    # One semaphore per concurrency value (burst entries run at C=10 while the
    # rest of the phase stays at C=2).
    sems = {}

    def sem_for(c):
        if c not in sems:
            sems[c] = asyncio.Semaphore(c)
        return sems[c]

    results = []

    async with httpx.AsyncClient(limits=httpx.Limits(max_connections=32, max_keepalive_connections=16)) as client:
        async def worker(task_info):
            t_id, scen, stream_flag, tier, conc = task_info
            async with sem_for(conc):
                if scen.startswith("native_"):
                    res = await execute_native_task(client, t_id, scen, stream_flag, tier)
                    timing = f"headers={res['header_seconds']:.3f}s"
                elif scen.startswith("messages_"):
                    res = await execute_messages_task(client, t_id, scen, stream_flag, tier)
                    timing = f"first-event={res['ttft']:.3f}s"
                else:
                    res = await execute_task(client, dataset, t_id, scen, stream_flag, tier)
                    timing = f"first-event={res['ttft']:.3f}s"
                status_mark = "✓" if res["status"] == "OK" else "✗"
                print(
                    f"  [{status_mark}] #{res['task_id']:03d} {res['scenario']:<26} | "
                    f"tier={tier:<6} | C={conc:<2} | {res['chunks']:>5} chunks | "
                    f"{res['bytes'] / 1024:>7.1f} KB | "
                    f"{timing} | elapsed={res['elapsed']:.2f}s | "
                    f"attempts={res['attempts']}"
                )
                results.append(res)

        await asyncio.gather(*(worker(t) for t in tasks_queue))
        if boundary_count:
            print(f"[Filter] Sequential boundary validation: 1..{FILTER_BOUNDARY_COUNT} (period={ROTATION_PERIOD})")
            for index in range(1, FILTER_BOUNDARY_COUNT + 1):
                if RUNNER_PHASE.startswith("native_"):
                    res = await execute_native_task(
                        client, 1000 + index, "native_buffered", False, "short", filter_index=index
                    )
                else:
                    res = await execute_task(
                        client, dataset, 1000 + index, "non_stream_short", False, "short", filter_index=index
                    )
                assert res["status"] == "OK", res
                results.append(res)
        if RUNNER_PHASE.startswith("native_"):
            stats = (await client.get(f"http://127.0.0.1:{PROXY_PORT}/stats")).json()
            errors = sum(rep for scen, _, _, rep, _ in plan if scen.startswith("native_error_")) * iterations
            samples = sum(rep for scen, stream, _, rep, _ in plan if stream and not scen.startswith("native_error_")) * iterations
            assert stats["total_requests"] == total_tasks, stats
            assert stats["success_count"] == total_tasks - errors and stats["error_count"] == errors, stats
            assert stats["active_requests"] == 0 and stats["ttft_samples"] == samples, stats
            print("NATIVE STATS VERIFIED: " + json.dumps(stats, sort_keys=True))
        elif RUNNER_PHASE == "messages":
            # The Messages wire shares raw_path/NativeStreamGuard, so the same
            # request accounting must hold. The success/error split is deliberately
            # NOT asserted: a forwarded upstream 4xx/5xx leaves the proxy's terminal
            # state Pending, which is a wire-semantics question this phase is not the
            # place to pin. Total + drain invariants are real and hold on both wires.
            stats = (await client.get(f"http://127.0.0.1:{PROXY_PORT}/stats")).json()
            # NOT an equality: messages_retry_400 is retried by this CLIENT, so one
            # task legitimately produces three inbound requests (400, 400, 200).
            # Only the Responses phases retry inside the proxy, where one task is
            # always exactly one inbound request.
            retry_tasks = sum(rep for scen, _, _, rep, _ in plan
                              if scen == "messages_retry_400") * iterations
            assert stats["total_requests"] == total_tasks + retry_tasks * 2, (
                "inbound request count should be tasks + 2 extra client retries "
                "per retry-400 task", stats, total_tasks, retry_tasks)
            assert stats["active_requests"] == 0, stats
            assert stats["error_count"] > 0, ("retry/error scenarios never failed?", stats)
            print("MESSAGES STATS VERIFIED: " + json.dumps(stats, sort_keys=True))
            artifact_dir = os.environ.get("SOUFFLE_PGO_ARTIFACT_DIR")
            if artifact_dir:
                from pathlib import Path
                (Path(artifact_dir) / f"training_{RUNNER_PHASE}.json").write_text(
                    json.dumps({"phase": RUNNER_PHASE, "stats": stats, "requests": results}, indent=2), encoding="utf-8")

    # Preserve evidence for every phase, not only the native phases.
    artifact_dir = os.environ.get("SOUFFLE_PGO_ARTIFACT_DIR")
    if artifact_dir:
        from pathlib import Path
        stats_record = stats if (RUNNER_PHASE.startswith("native_") or RUNNER_PHASE == "messages") else None
        (Path(artifact_dir) / f"training_{RUNNER_PHASE}.json").write_text(json.dumps({
            "phase": RUNNER_PHASE, "stats": stats_record, "requests": results,
            "header_expectations_enforced": True,
            "dataset_seed": os.environ.get("SOUFFLE_PGO_DATASET_SEED", "20261128"),
            "dataset_selections": dataset.sample_selections,
            "payload_kind": "synthetic native fixtures" if RUNNER_PHASE.startswith("native_") else "synthetic loopback conversation fixtures"}, indent=2), encoding="utf-8")

    # Print summary
    ok_count = sum(1 for r in results if r["status"] == "OK")
    total_bytes = sum(r["bytes"] for r in results)
    total_chunks = sum(r["chunks"] for r in results)
    faults_exercised = sum(1 for r in results if r.get("recovered_from"))
    print("\n" + "=" * 70)
    print("  WORKLOAD EXECUTION SUMMARY")
    print(f"  Total Requests Executed : {len(results)}")
    print(f"  Successful (with retries): {ok_count} / {len(results)} ({(ok_count / len(results) * 100):.1f}%)")
    print(f"  Fault/degen paths exercised & recovered: {faults_exercised}")
    print(f"  Total SSE Chunks Forwarded: {total_chunks}")
    print(f"  Total Payload Streamed   : {total_bytes / (1024 * 1024):.2f} MB")
    print("=" * 70)
    if ok_count != len(results):
        raise RuntimeError(f"PGO phase {RUNNER_PHASE} failed: {ok_count}/{len(results)} successful")


if __name__ == "__main__":
    if DRY_RUN:
        sys.exit(print_plan_table())
    asyncio.run(run_pgo_workload(iterations=2))
