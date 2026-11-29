"""Verify exact block-counter sums and transport-specific native coverage."""
import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RUN = ROOT / "runs" / "2026-11-27-c84173e-responses-logging-retry400"
LLVM = Path(r"C:\Users\souffle\.rustup\toolchains\stable-x86_64-pc-windows-msvc\lib\rustlib\x86_64-pc-windows-msvc\bin\llvm-profdata.exe")
PATTERN = re.compile(r"^  (.+):\n    Hash: (0x[0-9a-f]+)\n    Counters: (\d+)\n    Block counts: \[([^\]]*)\]", re.M)


def read_profile(path):
    output = subprocess.check_output([str(LLVM), "show", "--all-functions", "--counts", str(path)], text=True)
    records = {}
    for symbol, cfg_hash, size, raw in PATTERN.findall(output):
        counts = tuple(int(value) for value in raw.split(", ")) if raw else ()
        assert len(counts) == int(size), symbol
        key = (symbol, cfg_hash)
        assert key not in records, key
        records[key] = counts
    assert len(records) == len(re.findall(r"^    Hash:", output, re.M))
    shown = re.search(r"Functions shown: (\d+)", output)
    assert shown and len(records) == int(shown[1])
    return records


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest().upper()


def main():
    global RUN
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-dir", type=Path, default=RUN)
    RUN = parser.parse_args().run_dir.resolve(strict=True)
    manifest = json.loads((RUN / "pgo_manifest.json").read_text(encoding="utf-8"))
    names = ["phase_" + p[0].replace("+", "_") + ".profraw" for p in manifest["preset_phases"]]
    assert len(names) == 9 and len(set(names)) == len(names)
    assert set(names) == {p.name for p in RUN.glob("phase_*.profraw")}
    sums = {}
    phases = []
    signatures = set()
    hashes = set()
    for name in names:
        path = RUN / name
        assert path.stat().st_size > 0
        data = read_profile(path)
        digest = sha(path)
        assert digest not in hashes
        hashes.add(digest)
        signature = hashlib.sha256(repr(sorted(data.items())).encode()).hexdigest()
        assert signature not in signatures
        signatures.add(signature)
        for key, vector in data.items():
            total = sums.setdefault(key, [0] * len(vector))
            assert len(total) == len(vector)
            for index, count in enumerate(vector):
                total[index] += count
        evidence = {}
        if "native" in name:
            transport = "H3Client" if "native-h3" in name else "H2Client"
            groups = {"native_routing": ("responses", "raw_path"),
                      "native_observation": ("responses", "Observation", "value"),
                      "native_forwarding": ("responses", "forward"),
                      "transport_stream": (transport, "send_stream")}
            for label, fragments in groups.items():
                matches = [(key[0], max(counts, default=0)) for key, counts in data.items()
                           if all(fragment in key[0] for fragment in fragments)]
                exercised = [(symbol, maximum) for symbol, maximum in matches if maximum > 0]
                assert exercised, (name, label)
                evidence[label] = {"nonzero_symbols": len(exercised), "max_block_count": max(v for _, v in exercised)}
        phases.append({"name": name, "bytes": path.stat().st_size, "sha256": digest,
                       "records": len(data), "coverage": evidence})
    merged = read_profile(RUN / "merged.profdata")
    assert set(sums) == set(merged)
    assert all(tuple(vector) == merged[key] for key, vector in sums.items())
    training = {}
    for phase in ("native_h2", "native_h3"):
        record = json.loads((RUN / f"training_{phase}.json").read_text(encoding="utf-8"))
        stats = record["stats"]
        assert len(record["requests"]) == 221
        assert stats["total_requests"] == 221 and stats["success_count"] == 213 and stats["error_count"] == 8
        for request in record["requests"]:
            expected_attempts = 3 if request["scenario"] in {"native_error_429", "native_retry_429_500"} else 1
            assert request["attempts"] == expected_attempts, request
        assert stats["active_requests"] == 0 and stats["ttft_samples"] == 12
        training[phase] = stats
    report = {"result": "PASS", "merged_records": len(merged), "exact_counter_sums": True,
              "phases": phases, "training": training,
              "counter_semantics": "LLVM IR block counters, not invocation totals; inline timing helpers proven by native TTFT stats and enclosing observer/forwarding counters"}
    (RUN / "profile_audit.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
