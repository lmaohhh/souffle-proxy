"""Loopback-only synthetic native Responses smoke against an explicit binary."""

import argparse
import asyncio
import hashlib
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import httpx

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
from tests.e2e import mock_upstream as mock
from tests.e2e.proxy_process import get_free_port


def encoded(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


USAGE = {
    "input_tokens": 12,
    "output_tokens": 3,
    "input_tokens_details": {"cached_tokens": 7},
    "output_tokens_details": {"reasoning_tokens": 2},
}
CALL = {"type": "function_call", "id": "fc_fixture", "call_id": "call_fixture",
        "name": "lookup", "arguments": '{"query":"fixture"}'}
COMPLETED = {"id": "resp_fixture", "object": "response", "status": "completed",
             "output": [{"type": "reasoning", "encrypted_content": "OPAQUE\\A",
                         "summary": []}, CALL], "usage": USAGE}
BUFFERED = encoded(COMPLETED)
COMPACT = encoded({"id": "cmp_fixture", "object": "response.compaction",
                   "output": [{"type": "compaction", "encrypted_content": "OPAQUE\\A"}]})
TOKENS = encoded({"object": "response.input_tokens", "input_tokens": 17})
ERROR400 = encoded({"error": {"type": "invalid_request_error", "code": "invalid_encrypted_content",
                             "message": "synthetic H3 fixture"}})
ERROR429 = encoded({"error": {"type": "rate_limit_error", "message": "synthetic H3 fixture"}})
ERROR500 = encoded({"error": {"type": "server_error", "message": "synthetic H3 fixture"}})
EVENTS = [
    {"type": "response.future_extension", "opaque": "🦀 OPAQUE\\A"},
    {"type": "response.output_item.added", "item": CALL},
    {"type": "response.function_call_arguments.delta", "delta": '{"query":'},
    {"type": "response.function_call_arguments.delta", "delta": '"fixture"}'},
    {"type": "response.output_item.done", "item": CALL},
    {"type": "response.completed", "response": COMPLETED},
]
SSE = b"".join(b"event: " + event["type"].encode() + b"\ndata: " + encoded(event) + b"\n\n"
               for event in EVENTS)
INPUT = r'[ {"type":"reasoning","encrypted_content":"OPAQUE\\\u0041","summary":[]}, {"role":"user","content":"synthetic fixture"} ]'


async def run(binary, expected_hash, check_logs=False):
    binary = binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest().upper()
    if expected_hash:
        assert digest == expected_hash.upper(), (digest, expected_hash)
    assert mock.HAS_AIOQUIC, "aioquic is required; no skip/fallback permitted"
    records, fixture_errors = [], []
    retryable_attempts = 0

    class NativeH3(mock.H3ServerProtocol):
        async def _finish_request(self, stream_id):
            nonlocal retryable_attempts
            try:
                headers = {
                    key.decode().lower(): value.decode()
                    for key, value in self.stream_headers.pop(stream_id, [])}
                wire = bytes(self.stream_bodies.pop(stream_id, b""))
                body, payload = mock.decompress_if_needed(wire, headers.get("content-encoding", ""))
                path = headers[":path"]
                records.append((path, headers, body, payload, wire))
                status, content_type = 200, b"application/json"
                if "error=400" in path:
                    status, response = 400, ERROR400
                elif "error=retryable" in path:
                    retryable_attempts += 1
                    if retryable_attempts == 1:
                        status, response = 429, ERROR429
                    elif retryable_attempts == 2:
                        status, response = 500, ERROR500
                    else:
                        status, response = 200, BUFFERED
                elif path.split("?")[0].endswith("/compact"):
                    response = COMPACT
                elif path.split("?")[0].endswith("/input_tokens"):
                    response = TOKENS
                elif payload.get("stream"):
                    content_type, response = b"text/event-stream", SSE
                else:
                    response = BUFFERED
                self._http.send_headers(stream_id, [(b":status", str(status).encode()),
                    (b"content-type", content_type), (b"x-request-id", b"req-h3-fixture"),
                    (b"retry-after", b"17")])
                chunks = [response[:17], response[17:39], response[39:90], response[90:]]
                chunks = [chunk for chunk in chunks if chunk]
                for index, chunk in enumerate(chunks):
                    self._http.send_data(stream_id, chunk, end_stream=index == len(chunks) - 1)
                    self.transmit()
                    await asyncio.sleep(0.002)
            except Exception as error:
                fixture_errors.append(repr(error))
                raise

    original_protocol = mock.H3ServerProtocol
    mock.H3ServerProtocol = NativeH3
    server, process, sandbox_path = mock.DualMockUpstreamServer(), None, None
    try:
        await server.start()
        assert server.h3_server is not None
        with tempfile.TemporaryDirectory(prefix="souffle_native_h3_") as directory:
            sandbox_path = Path(directory)
            executable = sandbox_path / binary.name
            shutil.copy2(binary, executable)
            assert hashlib.sha256(executable.read_bytes()).hexdigest().upper() == digest
            preset = {"model": "fixture-model", "api_mode": "responses",
                      "key_env": "NATIVE_H3_SMOKE_KEY", "http3": True, "zstd": True,
                      "upstream_bases": [f"https://127.0.0.1:{server.port}/custom/v1"],
                      "inject": {"reasoning": {"effort": "high"}, "temperature": 0.2},
                      "souffle_pout": True, "degen_repeat": True,
                      "session_filter": {"mode": "rotate", "rotate_every": 88},
                      "prepend_messages": [{"role": "system", "content": "must not leak"}]}
            (sandbox_path / "config.json").write_text(json.dumps({"default": "fixture",
                "presets": {"fixture": preset}}), encoding="utf-8")
            port = get_free_port()
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith("SOUFFLE_")}
            environment.update(SOUFFLE_PROXY_HOST="127.0.0.1", SOUFFLE_PROXY_PORT=str(port),
                SOUFFLE_HTTP3="1", SOUFFLE_ZSTD="1", SOUFFLE_ZSTD_MIN="1", SOUFFLE_INSECURE_TLS="1",
                SOUFFLE_CONNECT_TIMEOUT="5", SOUFFLE_READ_TIMEOUT="5",
                SOUFFLE_MAX_RETRY="3",
                NATIVE_H3_SMOKE_KEY="local-synthetic-key")
            process = subprocess.Popen([str(executable), "--headless", "--preset", "fixture"],
                cwd=directory, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, encoding="utf-8", errors="replace")
            log_lines, stderr_lines = [], []
            def drain_logs(pipe, destination):
                for line in pipe:
                    destination.append(line.rstrip())
            reader = threading.Thread(target=drain_logs, args=(process.stdout, log_lines), daemon=True)
            stderr_reader = threading.Thread(target=drain_logs, args=(process.stderr, stderr_lines), daemon=True)
            reader.start()
            stderr_reader.start()
            try:
                async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}",
                                             timeout=8, trust_env=False) as client:
                    deadline = time.monotonic() + 8
                    while True:
                        assert process.poll() is None, f"fixture proxy exited: {process.returncode}"
                        try:
                            if (await client.get("/health")).status_code == 200:
                                break
                        except httpx.HTTPError:
                            pass
                        assert time.monotonic() < deadline, "fixture proxy health timeout"
                        await asyncio.sleep(0.05)
                    if check_logs:
                        startup = "\n".join(stderr_lines)
                        assert "souffle_pout: ON" in startup, startup
                        assert "session_filter: rotate (every 88 requests)" in startup, startup
                        assert "chat-only guards bypassed for native Responses" in startup, startup
                        assert "Retry: 3 attempts" in "\n".join(log_lines), log_lines
                    for suffix, streaming, expected, status in [
                        ("?buffered=1", False, BUFFERED, 200),
                        ("?sse=1", True, SSE, 200),
                        ("/compact?fixture=1", False, COMPACT, 200),
                        ("/input_tokens?fixture=1", False, TOKENS, 200),
                        ("?error=400", True, ERROR400, 400),
                        ("?error=retryable", False, BUFFERED, 200),
                    ]:
                        payload = '{"model":"synthetic-caller-model","input":' + INPUT
                        payload += ',"stream":' + str(streaming).lower() + '}'
                        if "error=retryable" in suffix:
                            payload = payload[:-1] + ',"prompt_cache_key":"hermes-synthetic-scope"}'
                        response = await client.post("/v1/responses" + suffix,
                            content=payload.encode(), headers={"content-type": "application/json",
                            "user-agent": "native-h3-synthetic-smoke", "openai-project": "fixture-project"})
                        assert response.status_code == status, (suffix, response.status_code, response.text)
                        assert response.content == expected, (suffix, response.content)
                        assert response.headers["x-request-id"] == "req-h3-fixture"
                        assert response.headers["retry-after"] == "17"
                    stats = (await client.get("/stats")).json()
                    assert stats["total_requests"] == 6, stats
                    assert stats["success_count"] == 5 and stats["error_count"] == 1, stats
                    assert stats["active_requests"] == 0, stats
                    assert stats["ttft_samples"] == 1, stats
                    assert stats["total_tokens"] == {
                        "prompt": 3 * USAGE["input_tokens"],
                        "completion": 3 * USAGE["output_tokens"],
                        "reasoning": 3 * USAGE["output_tokens_details"]["reasoning_tokens"],
                        "cached": 3 * USAGE["input_tokens_details"]["cached_tokens"],
                    }, stats
                assert len(records) == 8, records
                retry_records = [record for record in records if "error=retryable" in record[0]]
                assert len(retry_records) == 3, retry_records
                retry_keys = [record[3]["prompt_cache_key"] for record in retry_records]
                assert retry_keys[0] != "hermes-synthetic-scope", retry_keys
                assert len(set(retry_keys)) == 1, retry_keys
                assert all(record[2] == retry_records[0][2] for record in retry_records), retry_records
                assert not fixture_errors, fixture_errors
                for path, headers, raw_body, payload, wire_body in records:
                    assert path.startswith("/custom/v1/responses"), path
                    assert INPUT.encode() in raw_body, raw_body
                    assert payload["model"] == "fixture-model", payload
                    assert "messages" not in payload, payload
                    assert headers["authorization"] == "Bearer local-synthetic-key"
                    assert headers["accept-encoding"] == "identity"
                    if path.split("?", 1)[0].endswith("/responses"):
                        assert headers.get("content-encoding") == "zstd", (path, headers)
                        assert len(wire_body) < len(raw_body), "Zstd upload did not shrink"
                    elif headers.get("content-encoding") == "zstd":
                        assert len(wire_body) < len(raw_body), "auxiliary Zstd upload did not shrink"
                    else:
                        assert "content-encoding" not in headers, headers
                    assert headers["user-agent"] == "native-h3-synthetic-smoke"
                    assert headers["openai-project"] == "fixture-project"
                    if "/compact?" in path or "/input_tokens?" in path:
                        assert all(key not in payload for key in ["store", "include", "reasoning", "temperature"])
                    else:
                        assert payload["store"] is False
                        assert payload["reasoning"] == {"effort": "high", "summary": "detailed"}
                        assert "reasoning.encrypted_content" in payload["include"]
                completion_logs = []
                if check_logs:
                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline:
                        completion_logs = [line for line in log_lines if "completion=3 (reasoning=2," in line]
                        if len(completion_logs) == 3:
                            break
                        await asyncio.sleep(0.02)
                    assert len(completion_logs) == 3, log_lines
                    assert any("Responses DONE [OK]" in line for line in completion_logs), completion_logs
                    assert any("Responses non-stream complete [OK]" in line for line in completion_logs), completion_logs
                    assert all(float(re.search(r"([0-9.]+) t/s", line)[1]) > 0 for line in completion_logs)
                print(json.dumps({"result": "PASS", "fixture": "synthetic-loopback-only",
                    "binary": str(binary), "sha256": digest, "native_h3_requests": len(records),
                    "checks": ["buffered-byte-identity", "tool-only-sse-byte-identity",
                        "unknown-event-preserved", "compact", "input-tokens", "400-no-retry",
                        "native-429-500-retry", "retry-stable-session-key", "startup-feature-flags",
                        "zstd-upload", "raw-input-preserved", "stateless-policy", "usage", "header-forwarding"],
                    "stats": stats, "completion_logs": completion_logs}, ensure_ascii=True))
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    await asyncio.to_thread(process.wait, timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    await asyncio.to_thread(process.wait, timeout=3)
                reader.join(timeout=3)
                stderr_reader.join(timeout=3)
                assert not reader.is_alive() and not stderr_reader.is_alive()
                process.stdout.close()
                process.stderr.close()
    finally:
        await server.stop()
        mock.H3ServerProtocol = original_protocol
    assert process is not None and process.poll() is not None
    assert sandbox_path is not None and not sandbox_path.exists(), sandbox_path
    print("CLEANUP PASS: owned proxy stopped; temporary binary/config removed; no log files")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--expected-sha256")
    parser.add_argument("--check-logs", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(args.binary, args.expected_sha256, args.check_logs))
