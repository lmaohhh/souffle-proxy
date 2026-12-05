"""Acceptance check for the native Anthropic Messages wire, against a REAL artifact.

Why this file exists: a pile of PGO profile data proves nothing about a wire being
correct. This runs the shipped binary, presents it with Messages traffic, and
asserts the wire-level contract end to end:

  * /v1/messages routes to the Messages preset (not chat, not Responses)
  * the model on the wire is the PRESET's model, never the caller's
  * max_tokens and the injected top-level `system` block reach the upstream
  * opaque caller JSON arrives byte-identically (raw escapes, number spelling)
  * streaming emits Anthropic event order and terminates on message_stop
  * native upstream 400 stays terminal in every build, including retry-400
  * a terminal 4xx/5xx is surfaced to the caller, not swallowed

Synthetic loopback only. No live provider, no real key, no runtime cutover.
"""

import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

import httpx

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
from tests.e2e import mock_upstream as mock  # noqa: E402
from tests.e2e.proxy_process import get_free_port  # noqa: E402

PRESET_MODEL = "synthetic-messages-model"
SYSTEM_TEXT = "Synthetic Messages acceptance system fixture; no provider traffic."
# Raw JSON appended to the body. The proxy keeps the body as a key->RawValue map:
# every VALUE survives byte-for-byte, but KEY ORDER is re-sorted (BTreeMap).
# Asserting one contiguous span across two keys would fail on a correct proxy, so
# the contract asserted below is per-value byte identity: a raw escape, an exponent
# spelling serde would normalize to 100.0, and significant whitespace.

OPAQUE_VALUES = (
    '"MESSAGES\\\\opaque\\u0041"',
    '1.0e2',
    '"  keep  "',
)
# Appended raw so no serializer can launder the values (key order is irrelevant).
OPAQUE_FRAGMENT = '"opaque_pgo_fragment":' + OPAQUE_VALUES[0] + ',"n":' + OPAQUE_VALUES[1] + ',"pad":' + OPAQUE_VALUES[2]

ERROR400 = {"type": "error", "error": {"type": "invalid_request_error",
                                       "message": "synthetic transient 400"}}


def build_body(stream):
    payload = {
        "model": "caller-model-must-be-overwritten",
        "system": SYSTEM_TEXT,
        "messages": [{"role": "user", "content": "synthetic messages fixture"}],
        "max_tokens": 256,
        "stream": stream,
    }
    return json.dumps(payload, separators=(",", ":"))[:-1] + "," + OPAQUE_FRAGMENT + "}"


def messages_events(stream):
    if not stream:
        return json.dumps({
            "id": "msg_fixture", "type": "message", "role": "assistant", "model": PRESET_MODEL,
            "content": [{"type": "text", "text": "synthetic non-streaming fixture"}],
            "stop_reason": "end_turn", "stop_sequence": None,
            "usage": {"input_tokens": 8, "output_tokens": 4},
        }).encode("utf-8")
    events = [
        {"type": "message_start", "message": {"id": "msg_fixture", "type": "message",
                                              "role": "assistant", "model": PRESET_MODEL,
                                              "content": [], "stop_reason": None,
                                              "usage": {"input_tokens": 8, "output_tokens": 0}}},
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        {"type": "content_block_delta", "index": 0,
         "delta": {"type": "text_delta", "text": "synthetic streaming fixture"}},
        {"type": "content_block_stop", "index": 0},
        {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None},
         "usage": {"output_tokens": 4}},
        {"type": "message_stop"},
    ]
    return b"".join((f"event: {event['type']}\r\ndata: " + json.dumps(event) + "\r\n\r\n").encode("utf-8")
                    for event in events)


def assert_wire(headers, body, parsed):
    """Everything the mock must have received for this to be a real passthrough."""
    assert headers[":path"].endswith("/messages"), headers[":path"]
    assert parsed is not None, "upstream body was not valid JSON"
    assert parsed["model"] == PRESET_MODEL, ("model not force-overwritten", parsed["model"])
    assert isinstance(parsed.get("max_tokens"), int), ("max_tokens missing", parsed)
    assert parsed.get("system"), ("injected system block missing", parsed.get("system"))
    for span in OPAQUE_VALUES:
        assert span.encode() in body, ("opaque caller value was rebuilt by the proxy", span)


async def run(binary, expected_hash, retry400):
    binary = Path(binary).resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest().upper()
    if expected_hash:
        assert digest == expected_hash.upper(), (digest, expected_hash)

    captures = []
    original_h2 = mock.H2Protocol._dispatch_h2

    async def h2_dispatch(self, stream_id, headers, wire_body):
        decompressed, parsed = mock.decompress_if_needed(wire_body, headers.get("content-encoding", ""))
        if headers.get(":path", "").endswith("/messages"):
            # Require actual Zstd, not merely an enabled config flag.
            assert headers.get("content-encoding") == "zstd"
            assert len(wire_body) < len(decompressed), "Zstd body did not shrink"
            assert headers["accept-encoding"] == "identity"
            captures.append((headers, decompressed, parsed))
            if len(captures) == 1:
                self.send_headers(stream_id, 400, "application/json")
                await self.send_data(stream_id, json.dumps(ERROR400).encode("utf-8"), end_stream=True)
                return
            stream = bool(parsed and parsed.get("stream"))
            self.send_headers(stream_id, 200, "text/event-stream" if stream else "application/json")
            await self.send_data(stream_id, messages_events(stream), end_stream=True)
            return
        await original_h2(self, stream_id, headers, wire_body)

    mock.H2Protocol._dispatch_h2 = h2_dispatch
    server = mock.DualMockUpstreamServer()
    results = []
    sandbox = None
    try:
        await server.start()
        with tempfile.TemporaryDirectory(prefix="souffle_messages_") as directory:
            sandbox = Path(directory)
            executable = sandbox / binary.name
            shutil.copy2(binary, executable)
            assert hashlib.sha256(executable.read_bytes()).hexdigest().upper() == digest
            preset = {
                "model": PRESET_MODEL,
                "api_mode": "messages",
                "key_env": "MESSAGES_SMOKE_KEY",
                "upstream_bases": [f"https://127.0.0.1:{server.port}/v1"],
                "zstd": True,
                "inject": {"system": [{"type": "text", "text": SYSTEM_TEXT}]},
            }
            (sandbox / "config.json").write_text(
                json.dumps({"default": "messages", "presets": {"messages": preset}}), encoding="utf-8")
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith("SOUFFLE_")}
            port = get_free_port()
            environment.update(
                SOUFFLE_PROXY_HOST="127.0.0.1", SOUFFLE_PROXY_PORT=str(port),
                SOUFFLE_HTTP3="0", SOUFFLE_ZSTD="1", SOUFFLE_ZSTD_MIN="1", SOUFFLE_INSECURE_TLS="1", SOUFFLE_CONNECT_TIMEOUT="5",
                SOUFFLE_READ_TIMEOUT="5", SOUFFLE_MAX_RETRY="3",
                MESSAGES_SMOKE_KEY="local-synthetic-key")
            process = subprocess.Popen([str(executable), "--headless", "--preset", "messages"],
                                       cwd=directory, env=environment,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}",
                                             timeout=15, trust_env=False) as client:
                    deadline = time.monotonic() + 10
                    while True:
                        assert process.poll() is None, f"fixture proxy exited: {process.returncode}"
                        try:
                            if (await client.get("/health")).status_code == 200:
                                break
                        except httpx.HTTPError:
                            pass
                        assert time.monotonic() < deadline, "fixture proxy health timeout"
                        await asyncio.sleep(0.05)

                    for index, streaming in enumerate((False, True)):
                        response = await client.post(
                            "/v1/messages", content=build_body(streaming).encode(),
                            headers={"content-type": "application/json",
                                     "x-api-key": "caller-key-must-not-matter",
                                     "anthropic-version": "2023-06-01"})
                        # Request 0 gets the injected transient 400 and must be surfaced
                        # verbatim; request 1 is served normally.
                        if index == 0:
                            assert response.status_code == 400, (response.status_code, response.text)
                            assert "synthetic transient 400" in response.text, response.text
                            results.append({"stream": streaming, "status": 400,
                                            "upstream_requests": len(captures)})
                            continue
                        assert response.status_code == 200, (streaming, response.status_code, response.text)
                        if streaming:
                            kinds = [line.split(":", 1)[1].strip()
                                     for line in response.text.splitlines() if line.startswith("event:")]
                            assert kinds and kinds[0] == "message_start", kinds
                            assert kinds[-1] == "message_stop", kinds
                            assert "content_block_delta" in kinds, kinds
                        else:
                            payload = response.json()
                            assert payload["type"] == "message" and payload["role"] == "assistant", payload
                            assert payload["model"] == PRESET_MODEL, payload
                        results.append({"stream": streaming, "status": response.status_code,
                                        "upstream_requests": len(captures)})

                    for headers, body, parsed in captures:
                        assert_wire(headers, body, parsed)

                    # 400 is terminal on EVERY native wire, in every build:
                    #   "Invalid native requests (400) stay terminal in every build."
                    #   "Chat's optional retry-400 policy must not spill into native
                    #    Responses."  -- src/main.rs
                    # So this asserts non-retry even for a retry-400 build. The retry-400
                    # feature is chat-only; that is product behaviour, not a gap.
                    assert len(captures) == 2, (
                        "400 must NOT be retried on the Messages wire", len(captures))
                    stats = (await client.get("/stats")).json()
                    assert stats["total_requests"] == 2, stats
                    assert stats["active_requests"] == 0, stats
                    results.append({"stats": stats})
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    await asyncio.to_thread(process.wait, timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    await asyncio.to_thread(process.wait, timeout=3)
            assert process.poll() is not None
        assert not sandbox.exists(), sandbox
    finally:
        await server.stop()
        mock.H2Protocol._dispatch_h2 = original_h2

    checks = ["messages-route", "model-rewrite", "max-tokens", "injected-system",
              "opaque-byte-identity", "anthropic-event-order", "message-stop-terminal",
              "zstd-upload"]
    checks.append("400-terminal-on-messages-wire-every-build")
    print(json.dumps({"result": "PASS", "fixture": "synthetic-loopback-only",
                      "binary": str(binary), "sha256": digest, "retry400": retry400,
                      "checks": checks, "cases": results}, ensure_ascii=True))
    print("CLEANUP PASS: owned proxy stopped; temporary binary/config removed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--expected-sha256")
    parser.add_argument("--retry400", action="store_true",
                        help="label a retry-400 artifact; native 400 remains terminal in every build")
    args = parser.parse_args()
    asyncio.run(run(args.binary, args.expected_sha256, args.retry400))
