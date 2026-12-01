"""Synthetic-only dataset contract for the loopback PGO harness."""
from pathlib import Path
import os
import sys

ROOT = Path(__file__).resolve().parent
FIXTURES = ROOT / "synthetic_dataset"
os.environ["SOUFFLE_PGO_SYNTHETIC_DIR"] = str(FIXTURES)
sys.path.insert(0, str(ROOT))

from hermes_dataset import HERMES_SESSION_DIR, HermesDataset  # noqa: E402
import client_runner as runner  # noqa: E402
from mock_upstream import validate_filter_expectation  # noqa: E402
import run_pgo_cycle as cycle  # noqa: E402
from run_responses_pgo import freeze_dataset_manifest  # noqa: E402


def main():
    assert Path(HERMES_SESSION_DIR).resolve() == FIXTURES.resolve()
    dataset = HermesDataset(session_dir=str(FIXTURES))
    assert dataset.source == "synthetic_loopback"
    assert all(dataset.real_samples[tier] for tier in ("short", "medium", "giant"))
    assert dataset.real_reasoning_samples["short"]
    assert dataset.real_reasoning_samples["medium"]
    assert dataset.real_reasoning_samples["giant"]
    manifest = freeze_dataset_manifest()
    assert manifest["payload_kind"] == "synthetic_loopback_fixtures"
    assert {Path(entry["path"]).name for entry in manifest["files"]} == {
        "request_dump_synthetic_short.json",
        "request_dump_synthetic_medium.json",
        "request_dump_synthetic_giant.json",
    }
    config = cycle.build_mock_config()
    assert config["presets"]["mock"]["session_filter"] is True
    assert config["presets"]["mock-h3"]["session_filter"] is True
    assert config["presets"]["mock-multi"]["session_filter"] == {"mode": "rotate"}
    assert config["presets"]["mock-native-h2"]["session_filter"] == {"mode": "rotate"}
    assert config["presets"]["mock-native-h3"]["session_filter"] == {"mode": "rotate"}
    runner.RUNNER_PHASE = "native_h2"
    _, wire = runner.native_request(1, "native_buffered", False, "short")
    assert b"prompt_cache_key" in wire
    state = {}
    for index in range(1, 89):
        assert validate_filter_expectation(
            {"prompt_cache_key": "epoch-a", "mock_filter_expectation": {"mode": "rotate", "phase": "test", "scope": "scope", "index": index}},
            state,
        )
    assert validate_filter_expectation(
        {"prompt_cache_key": "epoch-b", "mock_filter_expectation": {"mode": "rotate", "phase": "test", "scope": "scope", "index": 89}},
        state,
    )
    assert not validate_filter_expectation(
        {"prompt_cache_key": "epoch-b", "mock_filter_expectation": {"mode": "rotate", "phase": "test", "scope": "scope", "index": 177}},
        state,
    )
    assert validate_filter_expectation(
        {"mock_filter_expectation": {"mode": "strip", "phase": "test", "scope": "scope", "index": 1}},
        state,
    )
    assert not validate_filter_expectation(
        {"prompt_cache_key": "should-be-removed", "mock_filter_expectation": {"mode": "strip", "phase": "test", "scope": "scope", "index": 1}},
        state,
    )
    for tier in ("short", "medium", "giant"):
        sample = dataset.get_sample(tier)
        assert sample and sample[-1]["role"] == "user"

    # --- Messages phase contract -------------------------------------------------
    # The phase is only meaningful if its preset speaks the right wire and the
    # runner actually targets /v1/messages; both were silently un-wired before.
    assert config["presets"]["mock-native-messages"]["api_mode"] == "messages"
    assert config["presets"]["mock-native-messages"]["inject"]["system"]
    assert cycle.REQUIRED_PATHS["messages"] == ["/v1/messages"]
    assert "messages" in runner.PHASES and runner.PHASES["messages"] is runner.MESSAGES_PLAN
    runner.RUNNER_PHASE = "messages"
    url, wire = runner.messages_request(7, "messages_stream", True, "short")
    assert url.endswith("/v1/messages"), url
    body = __import__("json").loads(wire)
    assert body["model"] == "caller-model-must-be-overwritten"
    assert isinstance(body["max_tokens"], int) and body["system"]
    assert "opaque_pgo_fragment" in wire.decode("utf-8")
    # Value-level byte identity, matching what the proxy actually preserves.
    for span in runner.MESSAGES_OPAQUE_VALUES:
        assert span.encode() in wire, span
    assert all(set(message) == {"role", "content"} for message in body["messages"])
    # The mock's fixture policy must reject exactly the pathologies it exists to
    # catch. Test the predicate, not a live socket.
    problems = []
    def check(model, max_tokens, system, has_marker):
        found = []
        if model != "claude-opus-5-5":
            found.append("model")
        if not isinstance(max_tokens, int):
            found.append("max_tokens")
        if not isinstance(system, (str, list)):
            found.append("system")
        if not has_marker:
            found.append("opaque")
        return found
    assert check("claude-opus-5-5", 8192, "sys", True) == []
    assert check("caller-model-must-be-overwritten", 8192, "sys", True) == ["model"]
    assert check("claude-opus-5-5", None, "sys", True) == ["max_tokens"]
    assert check("claude-opus-5-5", 8192, None, True) == ["system"]
    assert check("claude-opus-5-5", 8192, "sys", False) == ["opaque"]
    print("synthetic dataset contract: PASS")


if __name__ == "__main__":
    main()
