"""Synthetic Zstandard acceptance fixtures; never provider or captured traffic.

Offline checks: python -m unittest tests.e2e.zstd_artifact_smoke -v
Artifact acceptance runs only when an explicit owner-built --binary is supplied; it uses synthetic loopback peers.
"""

import argparse
import asyncio
from contextlib import asynccontextmanager, redirect_stdout
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

import httpx
import zstandard

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
from tests.e2e import mock_upstream as mock
from tests.e2e.proxy_process import get_free_port


class TestStrictDecoder(unittest.TestCase):
    """Catch mislabeled, truncated, corrupt, and extra-frame uploads."""

    synthetic = b'{"fixture":"synthetic","value":"opaque\\u0041"}'

    def test_independent_zstd_frame(self):
        for content_size in (True, False):
            with self.subTest(content_size=content_size):
                frame = zstandard.ZstdCompressor(write_content_size=content_size).compress(self.synthetic)
                body, parsed = mock.decompress_if_needed(frame, "zstd")
                self.assertEqual(body, self.synthetic)
                self.assertEqual(parsed["fixture"], "synthetic")

    def test_raw_and_identity(self):
        for encoding in ("", "identity"):
            with self.subTest(encoding=encoding):
                self.assertEqual(mock.decompress_if_needed(self.synthetic, encoding)[0], self.synthetic)
                self.assertEqual(mock.decompress_if_needed(b"", encoding), (b"", None))

    def test_mislabeled_raw_json_and_empty_advertised_frame_are_not_accepted(self):
        for body in (self.synthetic, b""):
            with self.subTest(body_length=len(body)), self.assertRaises(zstandard.ZstdError):
                mock.decompress_if_needed(body, "zstd")

    def test_truncated_frames_are_not_accepted(self):
        frame = zstandard.ZstdCompressor().compress(self.synthetic)
        for length in (0, 1, 4, len(frame) - 1):
            with self.subTest(length=length), self.assertRaises(zstandard.ZstdError):
                mock.decompress_if_needed(frame[:length], "zstd")

    def test_corrupt_checksum_is_not_accepted(self):
        frame = zstandard.ZstdCompressor(write_checksum=True).compress(self.synthetic)
        with self.assertRaises(zstandard.ZstdError):
            mock.decompress_if_needed(frame[:-1] + bytes([frame[-1] ^ 1]), "zstd")

    def test_trailing_garbage_or_second_frame_is_not_accepted(self):
        frame = zstandard.ZstdCompressor().compress(self.synthetic)
        for tail in (b"synthetic garbage", frame):
            with self.subTest(tail_size=len(tail)), self.assertRaises(zstandard.ZstdError):
                mock.decompress_if_needed(frame + tail, "zstd")

    def test_unsupported_or_stacked_coding_is_not_accepted(self):
        for encoding in ("br", "gzip", "zstd, zstd", "zstd, identity"):
            with self.subTest(encoding=encoding), self.assertRaises(ValueError):
                mock.decompress_if_needed(self.synthetic, encoding)


def assert_upload(record, expected, compressed, protocol, path):
    """Assert bytes and actual transport/headers; never infer from config/logs."""
    headers = record["headers"]
    assert record["protocol"] == protocol, "upstream transport fallback"
    assert headers[":method"] == "POST", "wrong upstream method"
    assert headers[":path"] == path, "wrong upstream native route/query"
    # Only native forwarding explicitly negotiates identity; compat chat inherits
    # its existing absent Accept-Encoding header and still must not advertise a coding.
    expected_response_encoding = None if path.split("?", 1)[0].endswith("/chat/completions") else "identity"
    assert headers.get("accept-encoding") == expected_response_encoding, "response encoding negotiation changed"
    assert headers.get("authorization") == "Bearer local-synthetic-key", "wrong synthetic key"
    assert record["body"] == expected, "independently decoded upstream bytes differ"
    if compressed:
        assert headers.get("content-encoding") == "zstd", "actual Zstd header missing"
        assert len(record["wire"]) < len(expected), "upload expanded instead of falling back"
        decoded, _ = mock.decompress_if_needed(record["wire"], "zstd")
        assert decoded == expected, "wire frame does not match expected bytes"
    else:
        assert "content-encoding" not in headers, "raw upload must omit Content-Encoding"
        assert record["wire"] == expected, "raw upload bytes differ"


class TestArtifactOracle(unittest.TestCase):
    """The artifact test must reject the wrong wire, not just parse JSON."""

    def setUp(self):
        self.raw = b'{"fixture":"' + b'synthetic assertion fixture. ' * 50 + b'"}'
        self.record = {"protocol": "h3", "headers": {
            ":method": "POST", ":path": "/custom/v1/messages?synthetic=oracle",
            "content-encoding": "zstd", "accept-encoding": "identity",
            "authorization": "Bearer local-synthetic-key"},
            "wire": zstandard.ZstdCompressor().compress(self.raw), "body": self.raw}

    def check(self, record=None, expected=None, compressed=True):
        assert_upload(record or self.record, expected or self.raw, compressed,
                      "h3", "/custom/v1/messages?synthetic=oracle")

    def test_accepts_exact_zstd_and_raw(self):
        self.check()
        raw = dict(self.record, headers=dict(self.record["headers"]), wire=self.raw)
        del raw["headers"]["content-encoding"]
        self.check(raw, compressed=False)

    def test_rejects_wrong_native_bytes(self):
        with self.assertRaises(AssertionError):
            self.check(expected=self.raw.replace(b"synthetic", b"changed", 1))

    def test_rejects_transport_fallback(self):
        with self.assertRaises(AssertionError):
            self.check(dict(self.record, protocol="h2"))

    def test_rejects_missing_or_wrong_content_encoding(self):
        for encoding in (None, "br", "identity"):
            record = dict(self.record, headers=dict(self.record["headers"]))
            if encoding is None:
                del record["headers"]["content-encoding"]
            else:
                record["headers"]["content-encoding"] = encoding
            with self.subTest(encoding=encoding), self.assertRaises(AssertionError):
                self.check(record)

    def test_rejects_response_compression_negotiation(self):
        record = dict(self.record, headers=dict(self.record["headers"], **{"accept-encoding": "gzip"}))
        with self.assertRaises(AssertionError):
            self.check(record)

    def test_rejects_wrong_native_route(self):
        record = dict(self.record, headers=dict(self.record["headers"], **{":path": "/v1/chat/completions"}))
        with self.assertRaises(AssertionError):
            self.check(record)

    def test_rejects_encoded_or_changed_raw_wire(self):
        with self.assertRaises(AssertionError):
            self.check(compressed=False)
        record = dict(self.record, headers=dict(self.record["headers"]))
        del record["headers"]["content-encoding"]
        with self.assertRaises(AssertionError):
            self.check(record, compressed=False)


# All request/response/key fixtures below are synthetic and generated locally.
MODEL = "synthetic-model"
RETRY_MODELS = ("synthetic-model-a", "synthetic-model-b-long", "synthetic-model-c")
RAW_MESSAGES = rb'[ {"role":"user","content":"synthetic native fixture \u0041","n":1.0e2} ]'
RAW_INPUT = rb'[ {"type":"reasoning","encrypted_content":"SYNTHETIC\\\u0041","summary":[]}, {"role":"user","content":"synthetic native fixture"} ]'
RAW_OPAQUE = rb'{"escaped":"SYNTHETIC\\\u0041","n":1.0e2,"space":"  keep  "}'
SYNTHETIC_TEXT = b"Synthetic acceptance checks preserve escaped JSON values and request boundaries. "
ERROR = b'{"error":{"message":"synthetic retry fixture","type":"server_error"}}'
CHAT_REPLY = b'{"id":"synthetic-chat","choices":[{"message":{"role":"assistant","content":"synthetic"},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":1,"completion_tokens":1}}'
MESSAGES_REPLY = b'{"id":"synthetic-msg","type":"message","role":"assistant","content":[{"type":"text","text":"synthetic"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}'
RESPONSES_REPLY = b'{"id":"synthetic-response","object":"response","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}'
COMPACT_REPLY = b'{"id":"synthetic-compact","object":"response.compaction","output":[{"type":"compaction","encrypted_content":"SYNTHETIC"}]}'
TOKENS_REPLY = b'{"object":"response.input_tokens","input_tokens":1}'


def synthetic_body(path, size, model=MODEL):
    """Independent literal reference for sorted keys and verbatim raw values.

    `size` is the post-rewrite outbound size, not the caller's byte length.
    No proxy serialization or compression helper computes the expected body.
    Repetition is solely a deterministic boundary fixture, not a speed/ratio claim.
    """
    if path.endswith("/messages"):
        source = (b'{"fixture":"synthetic","max_tokens":8,"messages":' + RAW_MESSAGES)
        expected = source
    elif path.endswith("/chat/completions"):
        # Chat compatibility forwarding does not carry caller query parameters.
        # Put the synthetic retry signal in a non-structural body field instead.
        source = b'{"fixture":"synthetic","messages":' + RAW_MESSAGES + b',"mock_scenario":"retry"'
        expected = source
    elif path.endswith("/responses"):
        source = b'{"fixture":"synthetic","input":' + RAW_INPUT
        expected = (b'{"fixture":"synthetic","include":["reasoning.encrypted_content"],"input":'
                    + RAW_INPUT)
    elif path.endswith(("/compact", "/input_tokens")):
        source = b'{"fixture":"synthetic","input":' + RAW_INPUT
        expected = source
    else:
        raise ValueError("unsupported synthetic fixture route")
    source += b',"model":"synthetic-caller","opaque":' + RAW_OPAQUE + b',"pad":"'
    expected += b',"model":' + json.dumps(model).encode() + b',"opaque":' + RAW_OPAQUE + b',"pad":"'
    source_tail = b'","stream":false}'
    expected_tail = (b'","reasoning":{"summary":"detailed"},"store":false,"stream":false}'
                     if path.endswith("/responses") else source_tail)
    padding_size = size - len(expected) - len(expected_tail)
    if padding_size < 0:
        raise ValueError("synthetic fixture target too small")
    padding = (SYNTHETIC_TEXT * (padding_size // len(SYNTHETIC_TEXT) + 1))[:padding_size]
    return source + padding + source_tail, expected + padding + expected_tail


def reply_for(path):
    route = path.split("?", 1)[0]
    if route.endswith("/messages"):
        return MESSAGES_REPLY
    if route.endswith("/compact"):
        return COMPACT_REPLY
    if route.endswith("/input_tokens"):
        return TOKENS_REPLY
    if route.endswith("/responses"):
        return RESPONSES_REPLY
    return CHAT_REPLY


def sha256_file(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest().upper()


def sha256_arg(value):
    if not re.fullmatch(r"[0-9a-fA-F]{64}", value):
        raise argparse.ArgumentTypeError("expected SHA-256 must have exactly 64 hex digits")
    return value.upper()


@asynccontextmanager
async def fixture_proxy(binary, digest, upstream_port, protocol, api_mode,
                        zstd_enabled, override=None, min_bytes=None, models=None):
    """Own only a disposable binary/config/process with synthetic loopback peers."""
    with tempfile.TemporaryDirectory(prefix="souffle_synthetic_zstd_") as directory:
        sandbox = Path(directory)
        executable = sandbox / binary.name
        shutil.copy2(binary, executable)
        assert sha256_file(executable) == digest, "copied artifact SHA-256 differs"
        preset = {"model": list(models) if models else MODEL, "api_mode": api_mode,
                  "key_env": "ZSTD_ARTIFACT_SYNTHETIC_KEY", "http3": protocol == "h3",
                  "upstream_bases": [f"https://127.0.0.1:{upstream_port}/custom/v1"], "inject": {}}
        if zstd_enabled is not None:
            preset["zstd"] = zstd_enabled
        (sandbox / "config.json").write_text(json.dumps({"default": "synthetic",
            "presets": {"synthetic": preset}}), encoding="utf-8")
        environment = {key: value for key, value in os.environ.items()
                       if not key.startswith("SOUFFLE_")}
        port = get_free_port()
        environment.update(SOUFFLE_PROXY_HOST="127.0.0.1", SOUFFLE_PROXY_PORT=str(port),
            SOUFFLE_HTTP3="1" if protocol == "h3" else "0", SOUFFLE_INSECURE_TLS="1",
            SOUFFLE_CONNECT_TIMEOUT="5", SOUFFLE_READ_TIMEOUT="5", SOUFFLE_MAX_RETRY="3",
            ZSTD_ARTIFACT_SYNTHETIC_KEY="local-synthetic-key")
        if override is not None:
            environment["SOUFFLE_ZSTD"] = override
        if min_bytes is not None:
            environment["SOUFFLE_ZSTD_MIN"] = str(min_bytes)
        process = subprocess.Popen([str(executable), "--headless", "--preset", "synthetic"],
            cwd=sandbox, env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}",
                                         timeout=30, trust_env=False) as client:
                deadline = time.monotonic() + 10
                while True:
                    assert process.poll() is None, f"synthetic proxy exited: {process.returncode}"
                    try:
                        if (await client.get("/health")).status_code == 200:
                            break
                    except httpx.HTTPError:
                        pass
                    assert time.monotonic() < deadline, "synthetic proxy health timeout"
                    await asyncio.sleep(0.05)
                yield client
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                await asyncio.to_thread(process.wait, timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                await asyncio.to_thread(process.wait, timeout=3)
            assert process.poll() is not None, "owned synthetic proxy still running"


async def run(binary, expected_hash=None, protocol="both"):
    binary = Path(binary).resolve(strict=True)
    digest = sha256_file(binary)
    if expected_hash is not None:
        assert digest == sha256_arg(expected_hash), "artifact SHA-256 mismatch"
    protocols = ("h2", "h3") if protocol == "both" else (protocol,)
    assert all(item in ("h2", "h3") for item in protocols), "invalid transport selection"
    assert mock.HAS_AIOQUIC, "aioquic required; no skip/source-text fallback permitted"
    captures, peer_errors, results = [], [], []
    attempts = {}
    original_h2, original_h3 = mock.H2Protocol, mock.H3ServerProtocol
    original_certs = mock.CERT_FILE, mock.KEY_FILE

    def capture(transport, headers, wire):
        decoded, parsed = mock.decompress_if_needed(wire, headers.get("content-encoding", ""))
        assert isinstance(parsed, dict), "synthetic upstream body is not a JSON object"
        path = headers[":path"]
        key = transport, path
        attempts[key] = attempts.get(key, 0) + 1
        status = (429, 500, 200)[min(attempts[key] - 1, 2)] if parsed.get("mock_scenario") == "retry" else 200
        captures.append({"protocol": transport, "headers": headers, "wire": wire,
                         "body": decoded, "status": status})
        return status, ERROR if status != 200 else reply_for(path)

    class SyntheticH2(original_h2):
        async def _dispatch_h2(self, stream_id, headers, wire_body):
            try:
                status, body = capture("h2", headers, wire_body)
            except Exception as error:
                peer_errors.append(type(error).__name__)
                status, body = 500, ERROR  # explicit failure, never a raw-body decode fallback
            self.send_headers(stream_id, status, "application/json")
            await self.send_data(stream_id, body, end_stream=True)

    class SyntheticH3(original_h3):
        async def _finish_request(self, stream_id):
            headers = {key.decode().lower(): value.decode()
                       for key, value in self.stream_headers.pop(stream_id, [])}
            wire = bytes(self.stream_bodies.pop(stream_id, b""))
            try:
                status, body = capture("h3", headers, wire)
            except Exception as error:
                peer_errors.append(type(error).__name__)
                status, body = 500, ERROR
            self._http.send_headers(stream_id, [(b":status", str(status).encode()),
                                                (b"content-type", b"application/json")])
            self._http.send_data(stream_id, body, end_stream=True)
            self.transmit()

    async def check(client, transport, scenario, route, source, expected, compressed,
                    retry_models=None):
        # Native routes preserve query spelling; compatibility chat uses its fixed route.
        path = "/custom" + route + ("" if retry_models else "?synthetic=" + scenario)
        before = len(captures)
        response = await client.post(route + "?synthetic=" + scenario, content=source,
                                     headers={"content-type": "application/json"})
        assert not peer_errors, ("synthetic peer failure", peer_errors)
        assert response.status_code == 200, (transport, scenario, response.status_code)
        assert response.content == reply_for(path), "synthetic response bytes differ"
        assert response.headers.get("content-encoding", "identity") == "identity", \
            "response body must remain identity-negotiated"
        records = captures[before:]
        expected_statuses = [429, 500, 200] if retry_models else [200]
        assert [record["status"] for record in records] == expected_statuses, ("unexpected retry budget", [(record["status"], record["headers"].get(":path")) for record in records])
        for index, record in enumerate(records):
            want = expected
            if retry_models:
                # Patch only the hand-derived literal; do not reserialize opaque raw JSON.
                want = expected.replace(json.dumps(retry_models[0]).encode(),
                                        json.dumps(retry_models[index]).encode(), 1)
            assert_upload(record, want, compressed, transport, path)
        results.append({"fixture": "synthetic", "protocol": transport, "case": scenario,
                        "route": route, "attempts": len(records),
                        "decoded_bytes": [len(record["body"]) for record in records],
                        "wire_bytes": [len(record["wire"]) for record in records],
                        "content_encoding": "zstd" if compressed else None})

    mock.H2Protocol, mock.H3ServerProtocol = SyntheticH2, SyntheticH3
    server = mock.DualMockUpstreamServer()
    try:
        # Own certificates too: never generate files under a shared docs/PGO directory.
        with tempfile.TemporaryDirectory(prefix="souffle_synthetic_zstd_certs_") as directory:
            mock.CERT_FILE, mock.KEY_FILE = Path(directory) / "cert.pem", Path(directory) / "key.pem"
            with redirect_stdout(sys.stderr):
                await server.start()
            assert server.h2_server is not None and server.h3_server is not None
            try:
                for transport in protocols:
                    for mode, routes in (("messages", ("/v1/messages",)),
                            ("responses", ("/v1/responses", "/v1/responses/compact", "/v1/responses/input_tokens"))):
                        for setting, enabled, override, minimum in (
                                ("default-boundary", True, None, None),
                                ("preset-disabled", False, None, None),
                                ("preset-absent", None, None, None),
                                ("env-disabled", True, "0", None),
                                ("env-enabled", False, "1", 1)):
                            async with fixture_proxy(binary, digest, server.port, transport, mode,
                                                     enabled, override, minimum) as client:
                                if setting == "default-boundary":
                                    for route in routes:
                                        for size in (1023, 1024):
                                            source, expected = synthetic_body(route, size)
                                            await check(client, transport, setting + str(size), route,
                                                        source, expected, size == 1024)
                                else:
                                    source, expected = synthetic_body(routes[0], 1024)
                                    await check(client, transport, setting, routes[0], source, expected,
                                                setting == "env-enabled")
                                if mode == "responses" and setting == "env-enabled":
                                    # Minimal valid synthetic JSON: frame overhead forces raw fallback.
                                    # No assumption that >=1024-byte valid JSON is incompressible.
                                    await check(client, transport, "tiny-min1-expansion", "/v1/responses/input_tokens",
                                                b'{}', b'{"model":"synthetic-model"}', False)
                    async with fixture_proxy(binary, digest, server.port, transport, "chat_completions",
                                             True, models=RETRY_MODELS) as client:
                        source, expected = synthetic_body("/v1/chat/completions", 2048, RETRY_MODELS[0])
                        await check(client, transport, "retry", "/v1/chat/completions", source, expected,
                                    True, retry_models=RETRY_MODELS)
            finally:
                await server.stop()
    finally:
        await server.stop()  # also covers partial server startup
        mock.H2Protocol, mock.H3ServerProtocol = original_h2, original_h3
        mock.CERT_FILE, mock.KEY_FILE = original_certs
    assert not peer_errors, ("synthetic peer failure", peer_errors)
    # Only metadata is emitted, after owned processes/server/temp files are closed.
    result = {"result": "PASS", "sha256": digest, "fixture_kind": "synthetic", "cases": results}
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return result


def argument_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--expected-sha256", type=sha256_arg)
    parser.add_argument("--protocol", choices=("h2", "h3", "both"), default="both")
    return parser


class TestSyntheticFixtures(unittest.TestCase):
    def test_chat_retry_control_is_in_the_forwarded_body(self):
        source, expected = synthetic_body("/v1/chat/completions", 2048, RETRY_MODELS[0])
        self.assertEqual(json.loads(source)["mock_scenario"], "retry")
        self.assertEqual(json.loads(expected)["mock_scenario"], "retry")
        self.assertEqual(len(expected), 2048)

    def test_boundaries_are_outbound_sizes_and_preserve_raw_values(self):
        for route in ("/v1/messages", "/v1/responses", "/v1/responses/compact",
                      "/v1/responses/input_tokens", "/v1/chat/completions"):
            for size in (1023, 1024):
                with self.subTest(route=route, size=size):
                    source, expected = synthetic_body(route, size)
                    self.assertEqual(len(expected), size)
                    self.assertEqual(json.loads(source)["model"], "synthetic-caller")
                    self.assertEqual(json.loads(expected)["model"], "synthetic-model")
                    self.assertIn(RAW_OPAQUE, expected)
                    self.assertIn(RAW_INPUT if "responses" in route else RAW_MESSAGES, expected)
                    self.assertLess(len(zstandard.ZstdCompressor(level=10).compress(expected)), size)

    def test_tiny_min1_fixture_really_expands(self):
        expected = b'{"model":"synthetic-model"}'
        self.assertGreater(len(expected), 1)
        self.assertGreater(len(zstandard.ZstdCompressor(level=10).compress(expected)), len(expected))

    def test_cli_transport_selection_and_default(self):
        parser = argument_parser()
        for choice in ("h2", "h3", "both"):
            self.assertEqual(parser.parse_args(["--binary", __file__, "--protocol", choice]).protocol, choice)
        self.assertEqual(parser.parse_args(["--binary", __file__]).protocol, "both")

    def test_malformed_digest_is_not_normalized_or_accepted(self):
        for value in ("A" * 63, "G" * 64, " " + "A" * 64, "A" * 64 + " "):
            with self.subTest(length=len(value)), self.assertRaises(argparse.ArgumentTypeError):
                sha256_arg(value)
        self.assertEqual(sha256_arg("ab" * 32), "AB" * 32)

    def test_digest_mismatch_fails_before_any_artifact_or_server_starts(self):
        # This file is only hashed, never executed as an artifact.
        with self.assertRaisesRegex(AssertionError, "artifact SHA-256 mismatch"):
            asyncio.run(run(Path(__file__), "0" * 64))


if __name__ == "__main__":
    args = argument_parser().parse_args()
    asyncio.run(run(args.binary, args.expected_sha256, args.protocol))
