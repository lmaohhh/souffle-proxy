"""Deterministic synthetic conversation fixtures for loopback PGO training.

This harness never reads the live Hermes session store. The fixture directory is
local to the harness by default and may be overridden only with
``SOUFFLE_PGO_SYNTHETIC_DIR``. Missing or empty fixtures fail closed.
"""

import copy
import glob
import hashlib
import json
import os
import random
from pathlib import Path

HERMES_SESSION_DIR = os.environ.get(
    "SOUFFLE_PGO_SYNTHETIC_DIR",
    str(Path(__file__).resolve().parent / "synthetic_dataset"),
)

TIER_TARGETS = {
    "short": (1 * 1024, 16 * 1024),            # authentic prompt / single turn
    "medium": (16 * 1024, 256 * 1024),         # authentic ~4k - 60k tokens
    "giant": (256 * 1024, 4 * 1024 * 1024),    # authentic ~60k - 750k tokens
}

def classify_tier(body_bytes: int) -> str:
    if body_bytes >= TIER_TARGETS["giant"][0]:
        return "giant"
    if body_bytes >= TIER_TARGETS["medium"][0]:
        return "medium"
    return "short"


class HermesDataset:
    def __init__(self, session_dir=HERMES_SESSION_DIR):
        self.session_dir = session_dir
        self.real_samples = {"short": [], "medium": [], "giant": []}
        self.real_reasoning_samples = {"short": [], "medium": [], "giant": []}
        self.shapes = []
        self.source = None
        self.sample_selections = []
        self._selection_rng = random.Random(int(os.environ.get("SOUFFLE_PGO_DATASET_SEED", "20261128")))
        manifest_path = os.environ.get("SOUFFLE_PGO_DATASET_MANIFEST")
        self._frozen_manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8")) if manifest_path else None
        self._load()

    def _extract_live(self):
        pattern = os.path.join(self.session_dir, "request_dump_*.json")
        files = ([entry["path"] for entry in self._frozen_manifest["files"]]
                 if self._frozen_manifest else sorted(glob.glob(pattern)))
        expected = {entry["path"]: entry for entry in self._frozen_manifest["files"]} if self._frozen_manifest else {}
        print(f"[Dataset] Loading synthetic loopback fixtures from {self.session_dir} ({len(files)} dumps)...")

        loaded = 0
        for fpath in files:
            try:
                raw = Path(fpath).read_bytes()
                if expected:
                    entry = expected[fpath]
                    if len(raw) != entry["bytes"] or hashlib.sha256(raw).hexdigest() != entry["sha256"]:
                        raise RuntimeError("Frozen training dataset changed: " + str(fpath))
                data = json.loads(raw.decode("utf-8", errors="replace"))

                req = data.get("request", {})
                body = req.get("body", {}) if isinstance(req, dict) else {}
                messages = body.get("messages") or data.get("messages") or []

                if not messages or not isinstance(messages, list):
                    continue

                raw_bytes = len(json.dumps(messages, ensure_ascii=False).encode("utf-8"))
                tier = classify_tier(raw_bytes)

                # Store real authentic message list
                self.real_samples[tier].append(messages)

                # Also extract authentic short turns from the head of real conversations
                if len(messages) >= 2:
                    head_turn = messages[:2]
                    head_bytes = len(json.dumps(head_turn, ensure_ascii=False).encode("utf-8"))
                    if TIER_TARGETS["short"][0] <= head_bytes <= TIER_TARGETS["short"][1]:
                        self.real_samples["short"].append(head_turn)

                # Also index authentic reasoning sessions for In-Content CoT (souffle_pout) training
                has_rc = any(
                    m.get("role") == "assistant"
                    and bool((m.get("reasoning_content") or m.get("reasoning") or "").strip())
                    for m in messages
                )
                if has_rc:
                    self.real_reasoning_samples[tier].append(messages)
                    for i, m in enumerate(messages):
                        if m.get("role") == "assistant" and (m.get("reasoning_content") or m.get("reasoning")):
                            prev_user = None
                            for j in range(i - 1, -1, -1):
                                if messages[j].get("role") == "user":
                                    prev_user = messages[j]
                                    break
                            if prev_user:
                                pair = [prev_user, m]
                                p_bytes = len(json.dumps(pair, ensure_ascii=False).encode("utf-8"))
                                if TIER_TARGETS["short"][0] <= p_bytes <= TIER_TARGETS["short"][1]:
                                    self.real_reasoning_samples["short"].append(pair)

                self.shapes.append({
                    "filename": os.path.basename(fpath),
                    "body_bytes": raw_bytes,
                    "msg_count": len(messages),
                    "tier": tier,
                })
                loaded += 1
            except Exception:
                if expected:
                    raise
                continue

        print(f"[Dataset] Successfully indexed {loaded} synthetic fixtures:")
        for t in ("short", "medium", "giant"):
            samples = self.real_samples[t]
            sizes = [len(json.dumps(s, ensure_ascii=False).encode("utf-8")) for s in samples]
            min_kb = min(sizes) / 1024 if sizes else 0
            max_kb = max(sizes) / 1024 if sizes else 0
            rc_count = len(self.real_reasoning_samples[t])
            print(f"  - {t:<7}: {len(samples):>3} synthetic fixtures ({min_kb:>5.1f} KB - {max_kb:>6.1f} KB) | {rc_count:>4} with reasoning")

    def _load(self):
        if not self._frozen_manifest and not (
            os.path.isdir(self.session_dir)
            and glob.glob(os.path.join(self.session_dir, "request_dump_*.json"))
        ):
            raise RuntimeError(
                "Synthetic PGO fixture directory is missing or empty: "
                + str(self.session_dir)
            )
        self._extract_live()
        self.source = "synthetic_loopback"

    def _record_selection(self, tier, messages, reasoning):
        raw = json.dumps(messages, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.sample_selections.append({"tier": tier, "reasoning": reasoning,
            "message_bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()})

    def get_sample(self, tier=None):
        """Return a 100% AUTHENTIC production message array for the requested tier."""
        tier = tier or "short"
        samples = self.real_samples.get(tier)
        if not samples:
            samples = self.real_samples.get("medium") or self.real_samples.get("short")

        chosen = self._selection_rng.choice(samples)
        self._record_selection(tier, chosen, reasoning=False)
        # Deepcopy to avoid in-memory mutation
        msgs = copy.deepcopy(chosen)

        # In AI chat APIs, requests must end with a user turn so model can respond,
        # and so the proxy's append_messages splice condition (msgs[-1].role == 'user') is exercised.
        if not msgs or msgs[-1].get("role") != "user":
            msgs.append({
                "role": "user",
                "content": "Please analyze and proceed with the proposed implementation."
            })

        return msgs

    def get_reasoning_sample(self, tier=None):
        """Return a 100% AUTHENTIC production message array containing preserved reasoning history."""
        tier = tier or "medium"
        samples = self.real_reasoning_samples.get(tier)
        if not samples:
            for alt in ("medium", "giant", "short"):
                if self.real_reasoning_samples.get(alt):
                    samples = self.real_reasoning_samples[alt]
                    break
        if not samples:
            samples = self.real_samples.get(tier) or self.real_samples.get("medium") or self.real_samples.get("short")

        chosen = self._selection_rng.choice(samples)
        self._record_selection(tier, chosen, reasoning=True)
        msgs = copy.deepcopy(chosen)
        if not msgs or msgs[-1].get("role") != "user":
            msgs.append({
                "role": "user",
                "content": "Please analyze and proceed with the proposed implementation."
            })
        return msgs


if __name__ == "__main__":
    ds = HermesDataset()
    print("\n[Dataset Test] Sampling synthetic loopback turns:")
    for tier in ("short", "medium", "giant"):
        sample = ds.get_sample(tier)
        raw_json = json.dumps(sample, ensure_ascii=False).encode("utf-8")
        print(f"  Sample {tier:<7}: {len(sample):>3} turns | {len(raw_json):>10,} bytes ({len(raw_json) / 1024:>6.1f} KB) | Last role: {sample[-1]['role']}")
