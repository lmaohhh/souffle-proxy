"""Fresh exact-revision Responses PGO cycle; loopback only, no installation."""
import argparse
import hashlib
import json
import os
import socket
import subprocess
from contextlib import ExitStack
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SYNTHETIC_DATASET_DIR = ROOT / "synthetic_dataset"
EXPECTED = "c84173e8f98dafce00b8a4a145f7135449077d51"
RUN = ROOT / "runs" / "2026-11-27-c84173e-responses-logging-retry400"
# Do not inherit live proxy overrides or credentials into synthetic training.
for name in list(os.environ):
    if name.startswith("SOUFFLE_"):
        del os.environ[name]
os.environ.update(SOUFFLE_PGO_DATA_DIR=str(RUN), SOUFFLE_PGO_ARTIFACT_DIR=str(RUN),
    SOUFFLE_PGO_CARGO_ARGS="--features retry-400", MOCK_TLS="1", MOCK_H3="1", MOCK_PORT="19000",
    SOUFFLE_INSECURE_TLS="1", PYTHONUNBUFFERED="1", SOUFFLE_PROXY_HOST="127.0.0.1",
    PGO_PROXY_PORT="18798", SOUFFLE_PGO_SYNTHETIC_DIR=str(SYNTHETIC_DATASET_DIR))

import run_pgo_cycle as cycle


def fingerprint():
    current = cycle.capture_revision()
    if current["head"] != EXPECTED or current["dirty"]:
        raise RuntimeError(f"Source must remain clean at the requested revision: {current}")
    current["lock_sha256"] = hashlib.sha256((Path(cycle.REPO_DIR) / "Cargo.lock").read_bytes()).hexdigest()
    current["rustc_verbose"] = subprocess.check_output(["rustc", "-vV"], text=True).strip()
    current["harness_sha256"] = {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
        for name in cycle.HARNESS_FILES}
    return current


def freeze_dataset_manifest():
    """Hash only the local synthetic fixtures used by this loopback run."""
    import hermes_dataset

    fixture_dir = Path(hermes_dataset.HERMES_SESSION_DIR).resolve()
    if fixture_dir != SYNTHETIC_DATASET_DIR.resolve():
        raise RuntimeError(f"PGO dataset escaped the synthetic fixture directory: {fixture_dir}")
    required = {
        "request_dump_synthetic_short.json",
        "request_dump_synthetic_medium.json",
        "request_dump_synthetic_giant.json",
    }
    paths = sorted(fixture_dir.glob("request_dump_*.json"))
    if {path.name for path in paths} != required:
        raise RuntimeError(
            f"Expected exactly the synthetic short/medium/giant fixtures, found: "
            f"{sorted(path.name for path in paths)}"
        )
    files = []
    for path in paths:
        raw = path.read_bytes()
        files.append({"path": str(path), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()})
    return {
        "seed": 20261128,
        "files": files,
        "payload_kind": "synthetic_loopback_fixtures",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("instrument", "finish"))
    parser.add_argument("--revision", default=EXPECTED)
    parser.add_argument("--run-name", default=RUN.name)
    args = parser.parse_args()
    if Path(args.run_name).name != args.run_name or args.run_name in {".", ".."}:
        parser.error("--run-name must be a single directory name")
    globals()["EXPECTED"] = args.revision
    globals()["RUN"] = ROOT / "runs" / args.run_name
    cycle.PGO_DATA_DIR = cycle.ARTIFACT_DIR = str(RUN)
    os.environ.update(SOUFFLE_PGO_DATA_DIR=str(RUN), SOUFFLE_PGO_ARTIFACT_DIR=str(RUN))
    cycle.check_prerequisites()
    current = fingerprint()
    state = RUN / "run_state.json"
    if args.stage == "instrument":
        RUN.mkdir(parents=True, exist_ok=False)
        state.write_text(json.dumps({"revision": current, "cargo_args": cycle.pgo_extra_cargo_args()}, indent=2), encoding="utf-8")
        import shutil
        snapshot = RUN / "harness"
        snapshot.mkdir()
        for name in cycle.HARNESS_FILES:
            shutil.copy2(ROOT / name, snapshot / name)
        (snapshot / "synthetic_config.json").write_text(json.dumps(cycle.build_mock_config(), indent=2), encoding="utf-8")
        dataset = freeze_dataset_manifest()
        (RUN / "dataset_manifest.json").write_text(json.dumps(dataset, indent=2), encoding="utf-8")
        state_data = json.loads(state.read_text(encoding="utf-8"))
        state_data["dataset_manifest_sha256"] = hashlib.sha256((RUN / "dataset_manifest.json").read_bytes()).hexdigest()
        state.write_text(json.dumps(state_data, indent=2), encoding="utf-8")
        cycle.step1_build_instrumented()
        print(f"INSTRUMENTATION READY: {RUN}", flush=True)
        return
    original = json.loads(state.read_text(encoding="utf-8"))
    for key in ("head", "rustc", "rustc_verbose", "dirty", "lock_sha256", "harness_sha256"):
        if current[key] != original["revision"][key]:
            raise RuntimeError(f"Instrumentation source/toolchain drift: {key}")
    if original["cargo_args"] != cycle.pgo_extra_cargo_args():
        raise RuntimeError("Instrumentation feature mismatch")
    dataset_path = RUN / "dataset_manifest.json"
    if hashlib.sha256(dataset_path.read_bytes()).hexdigest() != original["dataset_manifest_sha256"]:
        raise RuntimeError("Frozen dataset manifest changed")
    os.environ.update(SOUFFLE_PGO_DATASET_MANIFEST=str(dataset_path), SOUFFLE_PGO_DATASET_SEED="20261128")
    finish_marker = RUN / "finish_started.json"
    if finish_marker.exists():
        raise RuntimeError("Finish has already started for this run; use a fresh run directory after a failed/partial attempt")
    finish_marker.write_text(json.dumps({"head": current["head"]}), encoding="utf-8")
    if list(RUN.glob("phase_*.profraw")):
        raise RuntimeError("Unexpected prior phase profiles; refusing a mixed or resumed training cycle")
    with ExitStack() as stack:
        for kind, port in ((socket.SOCK_STREAM, cycle.PROXY_PORT), (socket.SOCK_STREAM, cycle.UPSTREAM_PORT),
                           (socket.SOCK_DGRAM, cycle.UPSTREAM_PORT), (socket.SOCK_STREAM, cycle.UPSTREAM_PORT + 1)):
            probe = stack.enter_context(socket.socket(socket.AF_INET, kind))
            probe.bind(("127.0.0.1", port))
    config = Path(cycle.TARGET_RELEASE_DIR) / "config.json"
    previous_config = config.read_bytes() if config.exists() else None
    try:
        cycle.step2_and_3_run_training_workload()
    finally:
        if previous_config is None:
            config.unlink(missing_ok=True)
        else:
            config.write_bytes(previous_config)
            assert config.read_bytes() == previous_config
        print("BUILD-DIRECTORY CONFIG RESTORED", flush=True)
    after = fingerprint()
    for key in ("head", "rustc", "rustc_verbose", "dirty", "lock_sha256", "harness_sha256"):
        if after[key] != original["revision"][key]:
            raise RuntimeError(f"Source/toolchain changed during training: {key}")
    merged = cycle.step6_merge_profiles()
    stats = cycle.step7_build_pgo_optimized(merged)
    cycle.write_manifest(original["revision"], [str(p) for p in RUN.glob("phase_*.profraw")], merged, stats)
    print(f"FINAL MANIFEST: {RUN / 'pgo_manifest.json'}", flush=True)


if __name__ == "__main__":
    main()
