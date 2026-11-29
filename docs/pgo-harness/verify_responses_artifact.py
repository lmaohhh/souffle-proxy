"""Exercise the exact final PGO artifact; preserve structured acceptance only."""
import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent.parent
RUN = ROOT / "runs" / "2026-11-27-c84173e-responses-logging-retry400"
parser = argparse.ArgumentParser()
parser.add_argument("--run-dir", type=Path, default=RUN)
RUN = parser.parse_args().run_dir.resolve(strict=True)
manifest = json.loads((RUN / "pgo_manifest.json").read_text(encoding="utf-8"))
artifact = manifest["final_binary"]
binary = Path(artifact["path"])
digest = hashlib.sha256(binary.read_bytes()).hexdigest().upper()
assert digest == artifact["sha256"] and binary.stat().st_size == artifact["bytes"]
assert hashlib.sha256(binary.with_name("souffle_proxy_pgo.exe").read_bytes()).hexdigest().upper() == digest
results = {}
for name in ("retry400_artifact_smoke.py", "native_responses_h3_smoke.py", "verify_preset_headers.py"):
    script = ROOT / name if name == "verify_preset_headers.py" else REPO / "tests" / "e2e" / name
    command = [sys.executable, str(script),
               "--binary", str(binary), "--expected-sha256", digest]
    if name == "native_responses_h3_smoke.py":
        command.append("--check-logs")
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
