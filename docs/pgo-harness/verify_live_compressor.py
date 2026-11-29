"""Run actual Hermes compressor against isolated proxy using live SOL preset."""
import argparse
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
import urllib.request

import run_pgo_cycle as cycle


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--hermes-python", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    assert hashlib.sha256(binary.read_bytes()).hexdigest().upper() == args.expected_sha256.upper()
    config_path = Path(r"C:\Users\souffle\proxy-rs\config.json")
    config = json.loads(config_path.read_text(encoding="utf-8"))
    preset = config["presets"]["gpt-6.1-sol"]
    assert preset["extra_headers"] == {"User-Agent": "codex_cli_rs/0.87.0", "originator": "codex_cli_rs"}
    values = {}
    for line in (config_path.parent / ".env").read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key, value = stripped.removeprefix("export ").split("=", 1)
            values[key.strip()] = value.strip().strip("\"'")
    secret = values[preset["key_env"]]
    assert secret
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="sol_compressor_acceptance_", dir=os.environ.get("LOCALAPPDATA") + "/hermes/cache/scratch") as directory:
        sandbox = Path(directory)
        executable = sandbox / binary.name
        shutil.copy2(binary, executable)
        assert hashlib.sha256(executable.read_bytes()).hexdigest().upper() == args.expected_sha256.upper()
        (sandbox / "config.json").write_text(json.dumps({"default": "gpt-6.1-sol", "presets": {"gpt-6.1-sol": preset}}), encoding="utf-8")
        env = {key: value for key, value in os.environ.items() if not key.startswith("SOUFFLE_")}
        env.update(SOUFFLE_PROXY_HOST="127.0.0.1", SOUFFLE_PROXY_PORT=str(port), SOUFFLE_READ_TIMEOUT="180", HERMES_DISABLE_LAZY_INSTALLS="1")
        env[preset["key_env"]] = secret
        logs = []
        process = subprocess.Popen([str(executable), "--headless", "--preset", "gpt-6.1-sol"], cwd=sandbox, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0)
        def drain():
            for line in process.stdout:
                logs.append(line.rstrip())
        threading.Thread(target=drain, daemon=True).start()
        try:
            assert cycle.wait_for_health(port, process=process), "isolated proxy health failure"
            completed = subprocess.run([str(args.hermes_python), str(args.probe), "--case", "sdk", "--base", f"http://127.0.0.1:{port}/v1", "--output", str(args.output)],
                env={**os.environ, "HERMES_DISABLE_LAZY_INSTALLS": "1"}, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=240)
            if completed.returncode:
                print(completed.stdout[-7000:])
                print(completed.stderr[-3000:])
                completed.check_returncode()
            record = json.loads(args.output.read_text(encoding="utf-8"))[0]
            assert record["summary_returned"] and record["filename_retained"] and record["pending_retained"], record
            assert len(record["requests"]) == 1 and record["requests"][0]["status"] == 200, record
            assert record["requests"][0]["user_agent"].startswith("OpenAI/Python"), record
            assert record["requests"][0]["originator"] is None, record
            assert record["input_unchanged"] and not record["session_persistence_attached"], record
            assert all(secret not in line for line in logs), "proxy leaked key"
            report = {"result": "PASS", "binary_sha256": args.expected_sha256.upper(), "port": port,
                "entrypoint": record["entrypoint"], "downstream_user_agent": record["requests"][0]["user_agent"],
                "downstream_originator": None, "status": 200, "summary_chars": record["summary_chars"],
                "seconds": record["seconds"], "synthetic_conversation": True, "live_SOL_provider": True,
                "client_header_overrides": False, "proxy_preset_overrides": True, "production_port_untouched": 18799}
            (args.output.parent / "live_compressor_acceptance.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
            print(json.dumps(report, sort_keys=True))
        finally:
            cycle.shutdown_proxy(process)


if __name__ == "__main__":
    main()
