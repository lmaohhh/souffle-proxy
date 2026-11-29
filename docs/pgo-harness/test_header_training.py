"""Negative controls for the synthetic PGO header assertion channel."""
import unittest
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
from unittest.mock import patch
import hermes_dataset
import mock_upstream as mock

class HeaderTrainingTests(unittest.TestCase):
    def check(self, raw, expected):
        validator = getattr(mock, "validate_expected_headers", None)
        self.assertTrue(callable(validator), "Missing header training validator")
        return validator(raw, expected)

    def test_accepts_exact_single_values_case_insensitively(self):
        self.assertTrue(self.check([("User-Agent", "codex"), ("originator", "codex_cli_rs")],
                                  {"user-agent": "codex", "originator": "codex_cli_rs"}))

    def test_rejects_sdk_identity(self):
        self.assertFalse(self.check([("user-agent", "SDK")], {"user-agent": "codex"}))

    def test_rejects_duplicate_identity(self):
        self.assertFalse(self.check([("User-Agent", "codex"), ("user-agent", "codex")],
                                   {"user-agent": "codex"}))

    def test_absent_metadata_cannot_leak_between_slots(self):
        self.assertTrue(self.check([], {"originator": None}))
        self.assertFalse(self.check([("originator", "codex_cli_rs")], {"originator": None}))

    def test_accepts_h3_byte_headers(self):
        self.assertTrue(self.check([(b"user-agent", b"codex")], {"user-agent": "codex"}))

    def test_missing_header_is_not_success(self):
        self.assertFalse(self.check([], {"user-agent": "codex"}))

class FrozenDatasetTests(unittest.TestCase):
    def dataset(self, directory, raw):
        path = Path(directory) / "request_dump_fixture.json"
        path.write_bytes(raw)
        manifest = Path(directory) / "manifest.json"
        manifest.write_text(json.dumps({"files": [{"path": str(path), "bytes": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest()}]}), encoding="utf-8")
        return path, manifest

    def test_frozen_dataset_selections_repeat_without_live_input_changes(self):
        raw = json.dumps({"messages": [{"role": "user", "content": "synthetic fixture"}]}).encode()
        with tempfile.TemporaryDirectory() as directory:
            _, manifest = self.dataset(directory, raw)
            with patch.dict(os.environ, {"SOUFFLE_PGO_DATASET_MANIFEST": str(manifest), "SOUFFLE_PGO_DATASET_SEED": "9"}), contextlib.redirect_stdout(io.StringIO()):
                first, second = hermes_dataset.HermesDataset(), hermes_dataset.HermesDataset()
                self.assertEqual(first.get_sample("short"), second.get_sample("short"))
                self.assertEqual(first.sample_selections, second.sample_selections)
                self.assertEqual(len(first.sample_selections), 1)

    def test_frozen_dataset_rejects_changed_content(self):
        raw = json.dumps({"messages": [{"role": "user", "content": "synthetic fixture"}]}).encode()
        with tempfile.TemporaryDirectory() as directory:
            path, manifest = self.dataset(directory, raw)
            path.write_bytes(raw + b" ")
            with patch.dict(os.environ, {"SOUFFLE_PGO_DATASET_MANIFEST": str(manifest)}), contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, "Frozen training dataset changed"):
                    hermes_dataset.HermesDataset()


if __name__ == "__main__":
    unittest.main()
