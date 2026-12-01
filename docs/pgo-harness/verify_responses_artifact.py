"""Exercise the exact final PGO artifact; preserve structured acceptance only."""
import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent.parent
# Default to the newest run that actually has a manifest, so a fresh cycle is
# verifiable without hand-editing this file first.
RUN = ROOT / "runs" / "2026-11-27-c84173e-responses-logging-retry400"
_candidates = sorted(p for p in (ROOT / "runs").glob("*/pgo_manifest.json"))
if _candidates:
    RUN = _candidates[-1].parent
parser = argparse.ArgumentParser()
parser.add_argument("--run-dir", type=Path, default=RUN)
RUN = parser.parse_args().run_dir.resolve(strict=True)
manifest = json.loads((RUN / "pgo_manifest.json").read_text(encoding="utf-8"))
# Provenance must be in the record, not inferred later from a filename. A manifest
# without the flags the binary was built with cannot distinguish a PGO artifact
# from a plain build that happened to be copied over one.
assert manifest.get("profile_use_rustflags"), (
    "manifest has no profile_use_rustflags: this artifact's PGO provenance is unprovable")
assert "-Cprofile-use" in manifest["profile_use_rustflags"], manifest["profile_use_rustflags"]
artifact = manifest["final_binary"]
binary = Path(artifact["path"])
digest = hashlib.sha256(binary.read_bytes()).hexdigest().upper()
assert digest == artifact["sha256"] and binary.stat().st_size == artifact["bytes"]
assert hashlib.sha256(binary.with_name("souffle_proxy_pgo.exe").read_bytes()).hexdigest().upper() == digest
results = {}
# Every check that must pass before an artifact can be called shippable. The
# Messages entry is not optional: a PGO cycle that trained the Anthropic wire but
# ships a binary whose /v1/messages is broken is not an accepted artifact.
CHECKS = (
    ("retry400_artifact_smoke.py", [], lambda n: REPO / "tests" / "e2e" / n),
    ("native_responses_h3_smoke.py", ["--check-logs"], lambda n: REPO / "tests" / "e2e" / n),
    ("native_messages_smoke.py",
     ["--retry400"] if "retry-400" in (manifest.get("cargo_args") or []) else [],
     lambda n: REPO / "tests" / "e2e" / n),
    ("verify_preset_headers.py", [], lambda n: ROOT / n),
)
for name, extra, locate in CHECKS:
    script = locate(name)
    if not script.exists():
        raise SystemExit(f"acceptance check missing: {script}")
    command = [sys.executable, str(script), "--binary", str(binary), "--expected-sha256", digest] + extra
    completed = subprocess.run(command, capture_output=True, text=True,
                              encoding="utf-8", errors="replace", timeout=180)
    print(completed.stdout, end="", flush=True)
    if completed.stderr:
        print(completed.stderr, file=sys.stderr, end="", flush=True)
    completed.check_returncode()
    records = [record for line in completed.stdout.splitlines() if line.startswith("{")
               for record in [json.loads(line)] if isinstance(record, dict) and record.get("result") == "PASS"]
    assert len(records) == 1 and records[0]["result"] == "PASS"
    assert records[0]["sha256"].upper() == digest
    results[name] = records[0]
report = {"result": "PASS", "source": manifest["revision"]["head"], "binary": str(binary),
          "bytes": binary.stat().st_size, "sha256": digest, "checks": results,
          "boundary": "synthetic loopback acceptance; no live provider or runtime cutover"}
(RUN / "acceptance.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
print("ARTIFACT ACCEPTANCE PASS: " + str(RUN / "acceptance.json"))
