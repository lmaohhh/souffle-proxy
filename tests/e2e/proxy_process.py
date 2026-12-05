"""
tests/e2e/proxy_process.py - Subprocess Manager for souffle_proxy
=================================================================
Synthetic fixture configuration only.
Manages isolated execution of the souffle_proxy binary under test:
  - Sandboxed configuration and presets in temporary directories
  - Dynamic port selection to prevent test port collisions
  - Health check polling (/health) with fast startup
  - Graceful shutdown handling (CTRL_BREAK / terminate)
  - Stdout/stderr logging capture for failure diagnostics
  - Progressive testability capability checks (binary present, http3 supported)
"""

import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Dict, List, Optional, Any

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def find_proxy_binary() -> Optional[Path]:
    candidates = [
        REPO_ROOT / "target" / "release" / "souffle_proxy.exe",
        REPO_ROOT / "target" / "debug" / "souffle_proxy.exe",
        REPO_ROOT / "target" / "release" / "souffle_proxy",
        REPO_ROOT / "target" / "debug" / "souffle_proxy",
    ]
    existing = [p for p in candidates if p.is_file()]
    if not existing:
        return None
    return max(existing, key=lambda p: p.stat().st_mtime)


class ProxyProcess:
    def __init__(
        self,
        port: Optional[int] = None,
        presets: Optional[Dict[str, Any]] = None,
        default_preset: str = "test-preset",
        env_overrides: Optional[Dict[str, str]] = None,
        binary_path: Optional[Path] = None,
    ):
        self.port = port or get_free_port()
        self.presets = presets or {
            default_preset: {
                "name": default_preset,
                "model": "synthetic-e2e-model",
                "upstream_bases": ["https://127.0.0.1:19000/v1"],
                "key_env": "SOUFFLE_API_KEY",
                "zstd": True,
                "inject": {},
            }
        }
        self.default_preset = default_preset
        self.env_overrides = env_overrides or {}
        self.binary_path = binary_path or find_proxy_binary()
        self.temp_dir: Optional[tempfile.TemporaryDirectory] = None
        self.proc: Optional[subprocess.Popen] = None
        self.log_file: Optional[Path] = None

    @classmethod
    def is_binary_available(cls) -> bool:
        return find_proxy_binary() is not None

    @classmethod
    def check_http3_support(cls) -> bool:
        """Probe if proxy source or binary contains active http3 client support."""
        upstream_rs = REPO_ROOT / "src" / "upstream.rs"
        if upstream_rs.exists():
            text = upstream_rs.read_text(encoding="utf-8", errors="ignore")
            # Active integration requires quinn Endpoint or connect_h3 or ActiveConn holding H3
            if "quinn::Endpoint" in text or "connect_h3" in text or "ActiveConn::H3" in text:
                return True
        return False

    def start(self, timeout: float = 10.0) -> bool:
        if not self.binary_path or not self.binary_path.exists():
            raise RuntimeError(f"Proxy binary not found. Build target first: {self.binary_path}")

        self.temp_dir = tempfile.TemporaryDirectory(prefix="souffle_e2e_")
        sandbox = Path(self.temp_dir.name)

        # Write sandboxed config.json beside exe or in working directory
        config_data = {
            "default": self.default_preset,
            "presets": self.presets,
        }
        config_file = sandbox / "config.json"
        config_file.write_text(json.dumps(config_data, indent=2), encoding="utf-8")

        # Copy binary to sandbox or run from sandbox so config_json_path() finds it
        sandboxed_exe = sandbox / self.binary_path.name
        shutil.copy2(self.binary_path, sandboxed_exe)

        # Prepare env
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("SOUFFLE_")}
        env["SOUFFLE_PROXY_PORT"] = str(self.port)
        env["SOUFFLE_PROXY_HOST"] = "127.0.0.1"
        env["SOUFFLE_API_KEY"] = "local-synthetic-e2e-key"
        env["E2E_DUMMY_KEY"] = "local-synthetic-dummy-key"
        env["SOUFFLE_INSECURE_TLS"] = "1"
        env.update(self.env_overrides)

        self.log_file = sandbox / "proxy_stdout.log"
        self.log_f = open(self.log_file, "w", encoding="utf-8")

        creationflags = 0
        if sys.platform == "win32":
            creationflags = subprocess.CREATE_NEW_PROCESS_GROUP

        self.proc = subprocess.Popen(
            [str(sandboxed_exe), "--headless", "--preset", self.default_preset],
            cwd=str(sandbox),
            env=env,
            stdout=self.log_f,
            stderr=subprocess.STDOUT,
            creationflags=creationflags,
        )

        # Poll health endpoint
        deadline = time.time() + timeout
        with httpx.Client(timeout=1.0, trust_env=False) as client:
            while time.time() < deadline:
                if self.proc.poll() is not None:
                    self.log_f.flush()
                    err_text = self.log_file.read_text(encoding="utf-8", errors="ignore")
                    raise RuntimeError(
                        f"souffle_proxy exited unexpectedly with code {self.proc.returncode}:\n{err_text}"
                    )
                try:
                    resp = client.get(f"http://127.0.0.1:{self.port}/health")
                    if resp.status_code == 200:
                        return True
                except Exception:
                    pass
                time.sleep(0.1)

        self.stop()
        raise TimeoutError(f"souffle_proxy failed to become healthy within {timeout}s on port {self.port}")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            if sys.platform == "win32":
                try:
                    self.proc.send_signal(signal.CTRL_BREAK_EVENT)
                    self.proc.wait(timeout=3.0)
                except Exception:
                    self.proc.kill()
            else:
                try:
                    self.proc.terminate()
                    self.proc.wait(timeout=3.0)
                except Exception:
                    self.proc.kill()
        self.proc = None
        if hasattr(self, "log_f") and self.log_f:
            try:
                self.log_f.close()
            except Exception:
                pass
            self.log_f = None
        if self.temp_dir:
            try:
                self.temp_dir.cleanup()
            except Exception:
                pass
            self.temp_dir = None

    def read_logs(self) -> str:
        if self.log_file and self.log_file.exists():
            return self.log_file.read_text(encoding="utf-8", errors="ignore")
        return ""

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()
