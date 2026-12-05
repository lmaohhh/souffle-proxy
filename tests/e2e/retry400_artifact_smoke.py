"""Verify Zstd changed-model retry-400 using synthetic H2/H3 loopback peers."""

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
from tests.e2e import mock_upstream as mock
from tests.e2e.proxy_process import get_free_port

ERROR400 = b'{"error":{"message":"synthetic transient 400","type":"upstream_error"}}'
ERROR500 = b'{"error":{"message":"synthetic transient 500","type":"upstream_error"}}'


async def run(binary, expected_hash):
    binary = binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest().upper()
    if expected_hash:
        assert digest == expected_hash.upper(), (digest, expected_hash)
    assert mock.HAS_AIOQUIC, "aioquic is required; no skip/fallback permitted"
    captures = {"h2": [], "h3": []}
    fixture_errors = []
    original_h2 = mock.H2Protocol._dispatch_h2
    original_h3 = mock.H3ServerProtocol

    async def h2_dispatch(self, stream_id, headers, wire_body):
        body, payload = mock.decompress_if_needed(wire_body, headers.get("content-encoding", ""))
        captures["h2"].append((headers, body, payload))
        if len(captures["h2"]) <= 2:
            self.send_headers(stream_id, 400 if len(captures["h2"]) == 1 else 500, "application/json")
            await self.send_data(stream_id, ERROR400 if len(captures["h2"]) == 1 else ERROR500, end_stream=True)
            return
        await original_h2(self, stream_id, headers, wire_body)

    class FaultH3(original_h3):
        async def _finish_request(self, stream_id):
            try:
                headers = {key.decode().lower(): value.decode()
                           for key, value in self.stream_headers.get(stream_id, [])}
                wire_body = bytes(self.stream_bodies.get(stream_id, b""))
                body, payload = mock.decompress_if_needed(wire_body, headers.get("content-encoding", ""))
                captures["h3"].append((headers, body, payload))
                if len(captures["h3"]) <= 2:
                    self.stream_headers.pop(stream_id, None)
                    self.stream_bodies.pop(stream_id, None)
                    self._http.send_headers(stream_id, [(b":status", b"400" if len(captures["h3"]) == 1 else b"500"),
                                                        (b"content-type", b"application/json")])
                    self._http.send_data(stream_id, ERROR400 if len(captures["h3"]) == 1 else ERROR500, end_stream=True)
                    self.transmit()
                    return
                await super()._finish_request(stream_id)
            except Exception as error:
                fixture_errors.append(repr(error))
                raise

    mock.H2Protocol._dispatch_h2 = h2_dispatch
    mock.H3ServerProtocol = FaultH3
    server = mock.DualMockUpstreamServer()
    results = []
    try:
        await server.start()
        assert server.h3_server is not None
        for protocol in ["h2", "h3"]:
            with tempfile.TemporaryDirectory(prefix="souffle_retry400_") as directory:
                sandbox = Path(directory)
                executable = sandbox / binary.name
                shutil.copy2(binary, executable)
                assert hashlib.sha256(executable.read_bytes()).hexdigest().upper() == digest
                preset = {"model": ["synthetic-model-a", "synthetic-model-b-long", "synthetic-model-c"],
                          "api_mode": "chat_completions",
                          "key_env": "RETRY400_SMOKE_KEY", "http3": protocol == "h3",
                          "upstream_bases": [f"https://127.0.0.1:{server.port}/custom/v1"],
                          "inject": {}, "zstd": True}
                (sandbox / "config.json").write_text(json.dumps({"default": "fixture",
                    "presets": {"fixture": preset}}), encoding="utf-8")
                environment = {key: value for key, value in os.environ.items()
                               if not key.startswith("SOUFFLE_")}
                port = get_free_port()
                environment.update(SOUFFLE_PROXY_HOST="127.0.0.1", SOUFFLE_PROXY_PORT=str(port),
                    SOUFFLE_HTTP3="1" if protocol == "h3" else "0",
                    SOUFFLE_ZSTD="1", SOUFFLE_ZSTD_MIN="1",
                    SOUFFLE_INSECURE_TLS="1", SOUFFLE_CONNECT_TIMEOUT="5", SOUFFLE_READ_TIMEOUT="5",
                    SOUFFLE_MAX_RETRY="3", RETRY400_SMOKE_KEY="local-synthetic-key")
                process = subprocess.Popen([str(executable), "--headless", "--preset", "fixture"],
                    cwd=directory, env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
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
                        body = r'{"model":"synthetic-caller-model","messages":[ {"role":"user","content":"synthetic retry400 fixture"} ],"stream":false,"opaque":{"encoded":"\\u0041"}}'
                        response = await client.post("/v1/chat/completions", content=body.encode(),
                                                     headers={"content-type": "application/json"})
                        assert response.status_code == 200, (protocol, response.status_code, response.text)
                        assert response.json()["choices"][0]["message"]["content"]
                        assert len(captures[protocol]) == 3, (protocol, len(captures[protocol]))
                        for model, (headers, decoded, payload) in zip(preset["model"], captures[protocol]):
                            assert headers[":path"] == "/custom/v1/chat/completions", headers
                            assert headers["authorization"] == "Bearer local-synthetic-key"
                            assert headers.get("content-encoding") == "zstd"
                            assert payload["model"] == model, payload
                            expected = ('{"messages":[ {"role":"user","content":"synthetic retry400 fixture"} ],'
                                        + '"model":' + json.dumps(model)
                                        + r',"opaque":{"encoded":"\\u0041"},"stream":false}').encode()
                            assert decoded == expected, "changed-model retry body differs"
                            assert payload["opaque"] == {"encoded": "\\u0041"}, payload
                        stats = (await client.get("/stats")).json()
                        assert stats["total_requests"] == 1, stats
                        assert stats["success_count"] == 1 and stats["error_count"] == 0, stats
                        assert stats["active_requests"] == 0, stats
                        results.append({"protocol": protocol, "upstream_statuses": [400, 500, 200],
                                        "attempts": len(captures[protocol]), "client_status": response.status_code,
                                        "stats": stats})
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
        assert not fixture_errors, fixture_errors
    finally:
        await server.stop()
        mock.H2Protocol._dispatch_h2 = original_h2
        mock.H3ServerProtocol = original_h3
    print(json.dumps({"result": "PASS", "fixture": "synthetic-loopback-only", "binary": str(binary),
                      "sha256": digest, "checks": ["actual-chat-400-retry-h2", "actual-chat-400-retry-h3",
                      "zstd-upload", "changed-model-exact-retry-body", "model-rewrite", "bounded-attempts", "clean-lifecycle"],
                      "cases": results}, ensure_ascii=True))
    print("CLEANUP PASS: owned proxies stopped; temporary binary/config removed; no log files")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--expected-sha256")
    args = parser.parse_args()
    asyncio.run(run(args.binary, args.expected_sha256))
