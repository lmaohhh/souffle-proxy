"""
tests/e2e/mock_upstream.py - Dual-Transport HTTP/2 and HTTP/3 Mock Upstream Server
==================================================================================
Synthetic fixtures only; no captured provider traffic.
Supports:
  - HTTP/2 over TLS (ALPN: h2) or plain TCP on TCP port
  - HTTP/3 over QUIC (ALPN: h3) on UDP port (using aioquic)
  - Full OpenAI-compatible /v1/models and /v1/chat/completions
  - Request inspection: Content-Encoding: zstd (independently decoded Zstandard), body size, headers
  - Injected scenarios: stream_short, non_stream_short, stream_long, error_502,
    error_503, stream_reset_midway, h3_rejected (0x010b), h3_cancelled (0x010c),
    degen_stream, long_pause
  - Statistics: recorded requests, pings, connection count, transport metrics
"""

import asyncio
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any

import zstandard
import h2.config
import h2.connection
import h2.errors
import h2.events

try:
    from aioquic.asyncio import QuicConnectionProtocol, serve
    from aioquic.h3.connection import H3Connection, H3_ALPN
    from aioquic.h3.events import HeadersReceived, DataReceived, H3Event
    from aioquic.quic.configuration import QuicConfiguration
    from aioquic.quic.events import QuicEvent, ConnectionTerminated, StreamDataReceived
    HAS_AIOQUIC = True
except ImportError:
    HAS_AIOQUIC = False

# Ensure certificate paths
TEST_DIR = Path(__file__).resolve().parent
REPO_ROOT = TEST_DIR.parent.parent
CERT_FILE = REPO_ROOT / "docs" / "pgo-harness" / "mock_cert.pem"
KEY_FILE = REPO_ROOT / "docs" / "pgo-harness" / "mock_key.pem"


def find_openssl() -> Optional[str]:
    found = shutil.which("openssl")
    if found:
        return found
    program_files = Path(os.environ.get("ProgramFiles", r"C:\Program Files"))
    for candidate in (
        program_files / "Git" / "usr" / "bin" / "openssl.exe",
        program_files / "Git" / "mingw64" / "bin" / "openssl.exe",
    ):
        if candidate.exists():
            return str(candidate)
    return None


def ensure_mock_certs() -> Tuple[Path, Path]:
    if CERT_FILE.exists() and KEY_FILE.exists():
        return CERT_FILE, KEY_FILE
    CERT_FILE.parent.mkdir(parents=True, exist_ok=True)
    openssl = find_openssl()
    if not openssl:
        raise RuntimeError(f"openssl required to generate certs at {CERT_FILE}")
    cmd = [
        openssl, "req", "-x509", "-newkey", "rsa:2048",
        "-keyout", str(KEY_FILE), "-out", str(CERT_FILE),
        "-days", "3650", "-nodes",
        "-subj", "/CN=127.0.0.1",
        "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"openssl failed: {res.stderr}")
    return CERT_FILE, KEY_FILE


class RecordedRequest:
    def __init__(
        self,
        transport: str,
        method: str,
        path: str,
        headers: Dict[str, str],
        wire_body: bytes,
        decompressed_body: bytes,
        parsed_json: Optional[Dict[str, Any]],
        timestamp: float,
    ):
        self.transport = transport  # "h2" or "h3"
        self.method = method
        self.path = path
        self.headers = headers
        self.wire_body = wire_body
        self.decompressed_body = decompressed_body
        self.parsed_json = parsed_json
        self.timestamp = timestamp


class MockUpstreamStats:
    def __init__(self):
        self.requests: List[RecordedRequest] = []
        self.pings_received = 0
        self.connections_count = 0
        self.h2_connections = 0
        self.h3_connections = 0
        self.active_transports: List[Any] = []

    def clear(self):
        self.requests.clear()
        self.pings_received = 0
        self.connections_count = 0
        self.h2_connections = 0
        self.h3_connections = 0
        self.active_transports.clear()


# Shared stats across protocols
GLOBAL_STATS = MockUpstreamStats()


def decompress_if_needed(body: bytes, encoding: str) -> Tuple[bytes, Optional[Dict[str, Any]]]:
    """Decode one complete independent Zstd frame, never masking codec errors.

    Unencoded non-JSON bodies remain inspectable. An advertised encoding must
    be supported and valid, including for empty bodies; extra bytes/frames fail.
    """
    encoding = encoding.strip().lower()
    if encoding == "zstd":
        decompressed = zstandard.ZstdDecompressor().decompress(
            body, max_output_size=32 * 1024 * 1024, allow_extra_data=False)
    elif encoding in ("", "identity"):
        decompressed = body
    else:
        raise ValueError(f"unsupported synthetic mock content-encoding: {encoding!r}")
    parsed = None
    try:
        parsed = json.loads(decompressed)
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    return decompressed, parsed


class H2Protocol(asyncio.Protocol):
    def __init__(self, stats: MockUpstreamStats = GLOBAL_STATS):
        super().__init__()
        self.stats = stats
        self.config = h2.config.H2Configuration(client_side=False, header_encoding="utf-8")
        self.conn = h2.connection.H2Connection(config=self.config)
        self.transport = None
        self.stream_headers: Dict[int, List[Tuple[str, str]]] = {}
        self.stream_bodies: Dict[int, bytearray] = {}

    def connection_made(self, transport):
        self.transport = transport
        self.stats.connections_count += 1
        self.stats.h2_connections += 1
        self.stats.active_transports.append(transport)
        sock = transport.get_extra_info("socket")
        if sock:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
        self.conn.initiate_connection()
        out = self.conn.data_to_send()
        if out:
            self.transport.write(out)

    def connection_lost(self, exc):
        if self.transport in self.stats.active_transports:
            try:
                self.stats.active_transports.remove(self.transport)
            except Exception:
                pass
        self.transport = None

    def data_received(self, data: bytes):
        try:
            events = self.conn.receive_data(data)
            for event in events:
                if isinstance(event, h2.events.RequestReceived):
                    self.stream_headers[event.stream_id] = event.headers
                    self.stream_bodies[event.stream_id] = bytearray()
                elif isinstance(event, h2.events.DataReceived):
                    if event.stream_id in self.stream_bodies:
                        self.stream_bodies[event.stream_id].extend(event.data)
                    self.conn.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
                elif isinstance(event, h2.events.StreamEnded):
                    stream_id = event.stream_id
                    raw_hdrs = self.stream_headers.pop(stream_id, [])
                    wire_body = bytes(self.stream_bodies.pop(stream_id, b""))
                    headers = {k.lower(): v for k, v in raw_hdrs}
                    asyncio.create_task(self._dispatch_h2(stream_id, headers, wire_body))
                elif isinstance(event, h2.events.PingReceived):
                    self.stats.pings_received += 1
                elif isinstance(event, h2.events.StreamReset):
                    pass

            out = self.conn.data_to_send()
            if out and self.transport and not self.transport.is_closing():
                self.transport.write(out)
        except Exception:
            pass

    def send_headers(self, stream_id: int, status: int, content_type: str = "application/json", extra_headers=None):
        hdrs = [
            (":status", str(status)),
            ("content-type", content_type),
            ("server", "souffle-mock-upstream/2.0"),
        ]
        if extra_headers:
            hdrs.extend(extra_headers)
        self.conn.send_headers(stream_id, hdrs)
        out = self.conn.data_to_send()
        if out and self.transport and not self.transport.is_closing():
            self.transport.write(out)

    async def send_data(self, stream_id: int, data: bytes, end_stream: bool = False):
        offset = 0
        while offset < len(data):
            while True:
                if not self.transport or self.transport.is_closing():
                    return
                win = min(self.conn.local_flow_control_window(stream_id), self.conn.max_outbound_frame_size)
                if win > 0:
                    break
                await asyncio.sleep(0.005)
            chunk_len = min(win, len(data) - offset)
            chunk = data[offset : offset + chunk_len]
            offset += chunk_len
            is_last = (offset >= len(data)) and end_stream
            self.conn.send_data(stream_id, chunk, end_stream=is_last)
            out = self.conn.data_to_send()
            if out and self.transport and not self.transport.is_closing():
                self.transport.write(out)
            if offset < len(data):
                await asyncio.sleep(0.001)
        if len(data) == 0 and end_stream:
            self.conn.end_stream(stream_id)
            out = self.conn.data_to_send()
            if out and self.transport and not self.transport.is_closing():
                self.transport.write(out)

    def reset_stream(self, stream_id: int, code=h2.errors.ErrorCodes.CANCEL):
        try:
            self.conn.reset_stream(stream_id, error_code=code)
            out = self.conn.data_to_send()
            if out and self.transport and not self.transport.is_closing():
                self.transport.write(out)
        except Exception:
            pass

    async def _dispatch_h2(self, stream_id: int, headers: Dict[str, str], wire_body: bytes):
        path = headers.get(":path", "")
        method = headers.get(":method", "POST")
        encoding = headers.get("content-encoding", "").lower()
        decompressed, parsed = decompress_if_needed(wire_body, encoding)

        req = RecordedRequest("h2", method, path, headers, wire_body, decompressed, parsed, time.time())
        self.stats.requests.append(req)

        # 1. Models catalog
        if path.endswith("/models") or path == "/v1/models":
            self.send_headers(stream_id, 200, "application/json")
            data = json.dumps({
                "object": "list",
                "data": [
                    {"id": "z-ai/glm-5.3", "object": "model", "owned_by": "mock"},
                    {"id": "moonshotai/kimi-k3", "object": "model", "owned_by": "mock"},
                    {"id": "deepseek-sol", "object": "model", "owned_by": "mock"},
                ]
            }).encode("utf-8")
            await self.send_data(stream_id, data, end_stream=True)
            return

        # 2. Chat completions dispatch
        scenario = headers.get("x-mock-scenario") or (parsed.get("mock_scenario") if parsed else None) or "stream_short"
        stream = (parsed.get("stream", False)) if parsed else False

        # Faults
        if scenario == "error_502":
            self.send_headers(stream_id, 502, "text/html")
            await self.send_data(stream_id, b"<html><body>502 Bad Gateway</body></html>", end_stream=True)
            return
        if scenario == "error_503":
            self.send_headers(stream_id, 503, "application/json")
            err_json = json.dumps({"error": {"message": "Engine Overloaded", "code": 503}}).encode("utf-8")
            await self.send_data(stream_id, err_json, end_stream=True)
            return
        if scenario.startswith("long_pause"):
            # Format: long_pause_20 or default 20s
            pause_s = 20
            parts = scenario.split("_")
            if len(parts) >= 3 and parts[2].isdigit():
                pause_s = int(parts[2])
            await asyncio.sleep(pause_s)

        # Non-streaming
        if not stream or scenario.startswith("non_stream"):
            content_text = "Mock completion via HTTP/2 upstream."
            if scenario == "empty_choices":
                choices = []
            else:
                choices = [{
                    "index": 0,
                    "message": {"role": "assistant", "content": content_text, "reasoning_content": "CoT verified."},
                    "finish_reason": "stop"
                }]
            resp = {
                "id": f"chatcmpl-mock-h2-{int(time.time()*1000)}",
                "object": "chat.completion",
                "created": int(time.time()),
                "model": (parsed.get("model", "glm-5.3")) if parsed else "glm-5.3",
                "choices": choices,
                "usage": {"prompt_tokens": 128, "completion_tokens": 32, "total_tokens": 160}
            }
            self.send_headers(stream_id, 200, "application/json")
            await self.send_data(stream_id, json.dumps(resp).encode("utf-8"), end_stream=True)
            return

        # Streaming pattern
        self.send_headers(stream_id, 200, "text/event-stream")
        c_id = f"chatcmpl-mock-h2-{int(time.time()*1000)}"
        model_name = (parsed.get("model", "glm-5.3")) if parsed else "glm-5.3"

        # Reasoning chunk
        r_chunk = {
            "id": c_id, "object": "chat.completion.chunk", "model": model_name,
            "choices": [{"index": 0, "delta": {"role": "assistant", "reasoning_content": "Deep thought... "}, "finish_reason": None}]
        }
        await self.send_data(stream_id, f"data: {json.dumps(r_chunk)}\n\n".encode("utf-8"))

        if scenario == "degen_stream":
            for _ in range(3):
                chunk = {
                    "id": c_id, "object": "chat.completion.chunk", "model": model_name,
                    "choices": [{"index": 0, "delta": {"reasoning_content": "!" * 32}, "finish_reason": None}]
                }
                await self.send_data(stream_id, f"data: {json.dumps(chunk)}\n\n".encode("utf-8"))
                await asyncio.sleep(0.005)
            final_c = {
                "id": c_id, "object": "chat.completion.chunk", "model": model_name,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
            await self.send_data(stream_id, f"data: {json.dumps(final_c)}\n\n".encode("utf-8"))
            await self.send_data(stream_id, b"data: [DONE]\n\n", end_stream=True)
            return

        chunks = ["Hello ", "from ", "the ", "HTTP/2 ", "mock ", "upstream!"]
        for i, word in enumerate(chunks):
            if scenario == "stream_reset_midway" and i == 3:
                self.reset_stream(stream_id, h2.errors.ErrorCodes.CANCEL)
                return
            c = {
                "id": c_id, "object": "chat.completion.chunk", "model": model_name,
                "choices": [{"index": 0, "delta": {"content": word}, "finish_reason": None}]
            }
            await self.send_data(stream_id, f"data: {json.dumps(c)}\n\n".encode("utf-8"))
            await asyncio.sleep(0.005)

        final_c = {
            "id": c_id, "object": "chat.completion.chunk", "model": model_name,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 128, "completion_tokens": len(chunks)*2, "total_tokens": 128 + len(chunks)*2}
        }
        await self.send_data(stream_id, f"data: {json.dumps(final_c)}\n\n".encode("utf-8"))
        await self.send_data(stream_id, b"data: [DONE]\n\n", end_stream=True)


if HAS_AIOQUIC:
    class H3ServerProtocol(QuicConnectionProtocol):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._http = H3Connection(self._quic)
            self.stats = GLOBAL_STATS
            self.stream_headers: Dict[int, List[Tuple[bytes, bytes]]] = {}
            self.stream_bodies: Dict[int, bytearray] = {}
            self._finished_streams: set = set()

        def quic_event_received(self, event: QuicEvent):
            if isinstance(event, ConnectionTerminated):
                return

            self.stats.connections_count += 1
            self.stats.h3_connections += 1

            for http_event in self._http.handle_event(event):
                if isinstance(http_event, HeadersReceived):
                    self.stream_headers[http_event.stream_id] = http_event.headers
                    self.stream_bodies[http_event.stream_id] = bytearray()
                    if http_event.stream_ended and http_event.stream_id not in self._finished_streams:
                        self._finished_streams.add(http_event.stream_id)
                        asyncio.create_task(self._finish_request(http_event.stream_id))
                elif isinstance(http_event, DataReceived):
                    if http_event.stream_id in self.stream_bodies:
                        self.stream_bodies[http_event.stream_id].extend(http_event.data)
                    if http_event.stream_ended and http_event.stream_id not in self._finished_streams:
                        self._finished_streams.add(http_event.stream_id)
                        asyncio.create_task(self._finish_request(http_event.stream_id))

            # Fallback: if the QUIC stream itself closed with FIN, ensure request completes
            # even if an extension frame caused aioquic to swallow stream_ended
            from aioquic.quic.events import StreamDataReceived
            if isinstance(event, StreamDataReceived) and event.end_stream:
                if event.stream_id in self.stream_headers and event.stream_id not in self._finished_streams:
                    self._finished_streams.add(event.stream_id)
                    asyncio.create_task(self._finish_request(event.stream_id))

        async def _finish_request(self, stream_id: int):
            raw_hdrs = self.stream_headers.pop(stream_id, [])
            wire_body = bytes(self.stream_bodies.pop(stream_id, b""))
            headers = {k.decode("utf-8").lower(): v.decode("utf-8") for k, v in raw_hdrs}
            path = headers.get(":path", "")
            method = headers.get(":method", "POST")
            encoding = headers.get("content-encoding", "").lower()
            decompressed, parsed = decompress_if_needed(wire_body, encoding)

            req = RecordedRequest("h3", method, path, headers, wire_body, decompressed, parsed, time.time())
            self.stats.requests.append(req)

            # Models catalog
            if path.endswith("/models") or path == "/v1/models":
                resp_hdrs = [
                    (b":status", b"200"),
                    (b"content-type", b"application/json"),
                    (b"server", b"souffle-mock-upstream/3.0"),
                ]
                self._http.send_headers(stream_id, resp_hdrs)
                body = json.dumps({
                    "object": "list",
                    "data": [
                        {"id": "z-ai/glm-5.3", "object": "model", "owned_by": "mock"},
                        {"id": "moonshotai/kimi-k3", "object": "model", "owned_by": "mock"},
                        {"id": "deepseek-sol", "object": "model", "owned_by": "mock"},
                    ]
                }).encode("utf-8")
                self._http.send_data(stream_id, body, end_stream=True)
                self.transmit()
                return

            scenario = headers.get("x-mock-scenario") or (parsed.get("mock_scenario") if parsed else None) or "stream_short"
            stream = (parsed.get("stream", False)) if parsed else False

            # Fault injections for H3
            if scenario == "h3_rejected":
                # 0x010b = H3_REQUEST_REJECTED
                try:
                    self._quic.reset_stream(stream_id, 0x010b)
                    self.transmit()
                except Exception:
                    pass
                return

            if scenario == "h3_rejected_once":
                # Reset once with 0x010b, succeed on subsequent attempt
                count = sum(1 for r in self.stats.requests if r.parsed_json and r.parsed_json.get("mock_scenario") == "h3_rejected_once")
                if count <= 1:
                    try:
                        self._quic.reset_stream(stream_id, 0x010b)
                        self.transmit()
                    except Exception:
                        pass
                    return

            if scenario == "h3_cancelled":
                # 0x010c = H3_REQUEST_CANCELLED
                try:
                    self._quic.reset_stream(stream_id, 0x010c)
                    self.transmit()
                except Exception:
                    pass
                return

            if scenario == "h3_cancelled_once":
                # Reset once with 0x010c, succeed on subsequent attempt
                count = sum(1 for r in self.stats.requests if r.parsed_json and r.parsed_json.get("mock_scenario") == "h3_cancelled_once")
                if count <= 1:
                    try:
                        self._quic.reset_stream(stream_id, 0x010c)
                        self.transmit()
                    except Exception:
                        pass
                    return

            if scenario == "h3_excessive_load":
                # 0x0107 = H3_EXCESSIVE_LOAD
                try:
                    self._quic.reset_stream(stream_id, 0x0107)
                    self.transmit()
                except Exception:
                    pass
                return

            if scenario == "h3_goaway":
                # 0x0100 = H3_NO_ERROR application close
                try:
                    self._quic.close(error_code=0x0100, reason_phrase="graceful goaway")
                    self.transmit()
                except Exception:
                    pass
                return

            if scenario == "error_502":
                self._http.send_headers(stream_id, [(b":status", b"502"), (b"content-type", b"text/html")])
                self._http.send_data(stream_id, b"<html><body>502 Bad Gateway</body></html>", end_stream=True)
                self.transmit()
                return

            if scenario.startswith("long_pause"):
                pause_s = 20
                parts = scenario.split("_")
                if len(parts) >= 3 and parts[2].isdigit():
                    pause_s = int(parts[2])
                await asyncio.sleep(pause_s)

            # Non-streaming pattern
            if not stream or scenario.startswith("non_stream"):
                content_text = "Mock completion via HTTP/3 (QUIC) upstream."
                resp = {
                    "id": f"chatcmpl-mock-h3-{int(time.time()*1000)}",
                    "object": "chat.completion",
                    "created": int(time.time()),
                    "model": (parsed.get("model", "glm-5.3")) if parsed else "glm-5.3",
                    "choices": [{
                        "index": 0,
                        "message": {"role": "assistant", "content": content_text, "reasoning_content": "H3 CoT ok."},
                        "finish_reason": "stop"
                    }],
                    "usage": {"prompt_tokens": 128, "completion_tokens": 32, "total_tokens": 160}
                }
                self._http.send_headers(stream_id, [(b":status", b"200"), (b"content-type", b"application/json")])
                self._http.send_data(stream_id, json.dumps(resp).encode("utf-8"), end_stream=True)
                self.transmit()
                return

            # Streaming pattern
            self._http.send_headers(stream_id, [(b":status", b"200"), (b"content-type", b"text/event-stream")])
            c_id = f"chatcmpl-mock-h3-{int(time.time()*1000)}"
            model_name = (parsed.get("model", "glm-5.3")) if parsed else "glm-5.3"

            # Reasoning chunk
            r_chunk = {
                "id": c_id, "object": "chat.completion.chunk", "model": model_name,
                "choices": [{"index": 0, "delta": {"role": "assistant", "reasoning_content": "QUIC reasoning... "}, "finish_reason": None}]
            }
            self._http.send_data(stream_id, f"data: {json.dumps(r_chunk)}\n\n".encode("utf-8"), end_stream=False)
            self.transmit()

            chunks = ["Fast ", "QUIC ", "streams ", "delivering ", "sub-millisecond ", "SSE ", "chunks."]
            for i, text in enumerate(chunks):
                if scenario == "stream_reset_midway" and i == 3:
                    try:
                        self._quic.reset_stream(stream_id, 0x010c)
                        self.transmit()
                    except Exception:
                        pass
                    return
                c = {
                    "id": c_id, "object": "chat.completion.chunk", "model": model_name,
                    "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}]
                }
                self._http.send_data(stream_id, f"data: {json.dumps(c)}\n\n".encode("utf-8"), end_stream=False)
                self.transmit()
                await asyncio.sleep(0.005)

            final_c = {
                "id": c_id, "object": "chat.completion.chunk", "model": model_name,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 128, "completion_tokens": len(chunks)*2, "total_tokens": 128 + len(chunks)*2}
            }
            self._http.send_data(stream_id, f"data: {json.dumps(final_c)}\n\n".encode("utf-8"), end_stream=False)
            self._http.send_data(stream_id, b"data: [DONE]\n\n", end_stream=True)
            self.transmit()
else:
    class H3ServerProtocol:
        pass


def get_free_dual_port() -> int:
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as u:
                u.bind(("127.0.0.1", port))
                return port
        except Exception:
            continue


class DualMockUpstreamServer:
    """Manages both H2 (TCP) and H3 (UDP) servers concurrently on specified ports."""
    def __init__(self, host: str = "127.0.0.1", port: Optional[int] = None, tls: bool = True):
        self.host = host
        self.port = port if port is not None else get_free_dual_port()
        self.tls = tls
        self.h2_server = None
        self.h3_server = None
        self.stats = GLOBAL_STATS

    async def start(self):
        loop = asyncio.get_running_loop()
        cert_file, key_file = ensure_mock_certs()

        ssl_ctx = None
        if self.tls:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
            ssl_ctx.set_alpn_protocols(["h2"])

        # 1. Start HTTP/2 server on TCP port
        self.h2_server = await loop.create_server(
            lambda: H2Protocol(self.stats),
            host=self.host,
            port=self.port,
            reuse_address=True,
            ssl=ssl_ctx,
        )

        # 2. Start HTTP/3 server on UDP port if aioquic is available
        if HAS_AIOQUIC and self.tls:
            quic_config = QuicConfiguration(is_client=False, alpn_protocols=H3_ALPN)
            quic_config.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))
            self.h3_server = await serve(
                self.host,
                self.port,
                configuration=quic_config,
                create_protocol=H3ServerProtocol,
            )
            # Windows: clear SIO_UDP_CONNRESET on the QUIC socket. Without it,
            # one WSAECONNRESET (ICMP port-unreachable from a killed proxy's
            # dead address) force-closes the ProactorEventLoop datagram
            # transport and every subsequent QUIC handshake times out while
            # the port still shows LISTENING. Same suppression the proxy
            # applies to its own sockets (upstream.rs).
            from tests.e2e.udp_connreset import suppress_udp_connreset
            transport = getattr(self.h3_server, "_transport", None)
            if transport is not None:
                if suppress_udp_connreset(transport):
                    print("[MockUpstream] H3 (QUIC) socket: SIO_UDP_CONNRESET suppressed", flush=True)
                else:
                    print("[MockUpstream] WARNING: could not suppress SIO_UDP_CONNRESET on H3 socket", flush=True)

    async def stop(self):
        for t in list(self.stats.active_transports):
            try:
                t.close()
            except Exception:
                pass
        self.stats.active_transports.clear()
        if self.h2_server:
            self.h2_server.close()
            try:
                await asyncio.wait_for(self.h2_server.wait_closed(), timeout=0.5)
            except Exception:
                pass
            self.h2_server = None
        if self.h3_server:
            try:
                self.h3_server.close()
            except Exception:
                pass
            self.h3_server = None


async def run_standalone(host="127.0.0.1", port=19000):
    server = DualMockUpstreamServer(host=host, port=port, tls=True)
    await server.start()
    print(f"[MockUpstream] Dual-transport mock listening on TCP/UDP {host}:{port} (H2 TLS + H3 QUIC)")
    try:
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        pass
    finally:
        await server.stop()


if __name__ == "__main__":
    try:
        asyncio.run(run_standalone())
    except KeyboardInterrupt:
        print("[MockUpstream] Stopped cleanly.")
