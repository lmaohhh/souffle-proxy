"""Exact-artifact H2/H3 header override and mixed-slot isolation acceptance."""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

import httpx
import run_pgo_cycle as cycle
import client_runner as runner

ROOT = Path(__file__).resolve().parent
IDENTITY = {"user-agent": "codex_cli_rs/0.87.0", "originator": "codex_cli_rs", "x-pgo-extra-headers": "configured"}
SDK_NATIVE = {"user-agent": "souffle-pgo-synthetic-fixture", "originator": "sdk-fixture-must-be-overridden", "x-pgo-extra-headers": "wrong-caller-value"}
CHAT_DEFAULT = {"user-agent": "curl/8.0.0", "originator": None, "x-pgo-extra-headers": None}


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def launch(command, env, logs, cwd=None):
    proc = subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace",
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0)
    def drain():
        for line in proc.stdout:
            logs.append(line.rstrip())
    threading.Thread(target=drain, daemon=True).start()
    return proc


async def health(client, process):
    deadline = time.monotonic() + 15
    while True:
        assert process.poll() is None, "owned test proxy exited before health"
        try:
            if (await client.get("/health")).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        assert time.monotonic() < deadline, "owned test proxy health timeout"
        await asyncio.sleep(0.05)


async def run(args):
    binary = args.binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest().upper()
    if args.expected_sha256:
        assert digest == args.expected_sha256.upper()
    mock_port, mock_logs = free_port(), []
    env = {key: value for key, value in os.environ.items() if not key.startswith("SOUFFLE_")}
    env.update(MOCK_TLS="1", MOCK_H3="1", MOCK_PORT=str(mock_port), PYTHONUNBUFFERED="1")
    mock = launch([sys.executable, str(ROOT / "mock_upstream.py")], env, mock_logs)
    cases = []
    try:
        assert cycle.wait_for_port(mock_port, process=mock), mock_logs[-20:]
        for h3 in (False, True):
            for chat_override in (True, False):
                with tempfile.TemporaryDirectory(prefix="souffle_headers_", dir=os.environ.get("LOCALAPPDATA") + "/hermes/cache/scratch") as folder:
                    folder = Path(folder)
                    executable = folder / binary.name
                    shutil.copy2(binary, executable)
                    assert hashlib.sha256(executable.read_bytes()).hexdigest().upper() == digest
                    base = f"https://127.0.0.1:{mock_port}/v1"
                    chat = {"model": "z-ai/glm-5.3", "key_env": "HEADER_SMOKE_KEY", "upstream_bases": [base], "http3": h3, "inject": {}}
                    native = {"model": "Souffle-6.1", "api_mode": "responses", "key_env": "HEADER_SMOKE_KEY", "upstream_bases": [base], "http3": h3,
                              "inject": {"reasoning": {"effort": "max", "summary": "detailed"}}}
                    (chat if chat_override else native)["extra_headers"] = {"User-Agent": IDENTITY["user-agent"], **{k: v for k, v in IDENTITY.items() if k != "user-agent"}}
                    (folder / "config.json").write_text(json.dumps({"default": "chat", "presets": {"chat": chat, "native": native}}), encoding="utf-8")
                    port, logs = free_port(), []
                    proxy_env = {key: value for key, value in env.items() if not key.startswith("SOUFFLE_")}
                    proxy_env.update(SOUFFLE_PROXY_HOST="127.0.0.1", SOUFFLE_PROXY_PORT=str(port), SOUFFLE_BROTLI="0", SOUFFLE_INSECURE_TLS="1",
                                     SOUFFLE_CONNECT_TIMEOUT="5", SOUFFLE_READ_TIMEOUT="15", SOUFFLE_MAX_RETRY="1", HEADER_SMOKE_KEY="synthetic-header-smoke-key")
                    process = launch([str(executable), "--headless", "--preset", "chat", "--preset", "native"], proxy_env, logs, cwd=folder)
                    try:
                        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=30, trust_env=False) as client:
                            await health(client, process)
                            for streaming in (False, True):
                                payload = {"model": "deepseek-souffle", "messages": [{"role": "user", "content": "synthetic fixture"}], "stream": streaming,
                                    "mock_scenario": "stream_short" if streaming else "non_stream_short",
                                    "mock_expected_headers": IDENTITY if chat_override else CHAT_DEFAULT}
                                response = await client.post("/v1/chat/completions", json=payload,
                                    headers={"User-Agent": "sdk-smoke-must-not-escape", "originator": "sdk-smoke-must-not-escape"})
                                if args.negative_control:
                                    assert response.status_code == 412, (response.status_code, response.text)
                                    return {"result": "PASS", "negative_control": True, "sha256": digest, "observed_status": 412}
                                assert response.status_code == 200, (h3, chat_override, response.status_code, response.text)
                                if streaming:
                                    assert "data: [DONE]" in response.text
                                else:
                                    assert response.json()["choices"]
                            runner.PROXY_PORT = port
                            runner.RUNNER_PHASE = "native_h3" if h3 else "native_h2"
                            expected = SDK_NATIVE if chat_override else IDENTITY
                            runner.expected_header_identity = lambda scenario="": expected
                            for number, (scenario, streaming) in enumerate((("native_buffered", False), ("native_stream", True), ("native_compact", False), ("native_input_tokens", False)), 1):
                                # Unique IDs across successive test processes: the shared mock tracks replay.
                                task_id = len(cases) * 10 + number
                                record = await runner.execute_native_task(client, task_id, scenario, streaming, "short")
                                assert record["status"] == "OK"
                            stats = (await client.get("/stats")).json()
                            assert stats["total_requests"] == 6 and stats["active_requests"] == 0, stats
                        assert not any("synthetic-header-smoke-key" in line for line in logs), "secret leaked in proxy output"
                        cases.append({"transport": "H3" if h3 else "H2", "chat_override": chat_override,
                                      "native_override": not chat_override, "requests": 6,
                                      "exact_single_values_and_slot_isolation": True})
                    finally:
                        cycle.shutdown_proxy(process)
    finally:
        mock.terminate()
        try:
            mock.wait(timeout=5)
        except subprocess.TimeoutExpired:
            mock.kill()
            mock.wait()
    return {"result": "PASS", "sha256": digest, "cases": cases,
            "boundary": "synthetic loopback wire assertions; not production performance"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--expected-sha256")
    parser.add_argument("--negative-control", action="store_true")
    print(json.dumps(asyncio.run(run(parser.parse_args())), sort_keys=True), flush=True)
