"""Synthetic, offline contract tests for the owner-run schema migrator."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


SCRIPT = Path(__file__).with_name("migrate_zstd_config.py")


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue(SCRIPT.is_file(), "migration utility not implemented")
        spec = importlib.util.spec_from_file_location("zstd_migration", SCRIPT)
        self.tool = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.tool)
        self.tmp = tempfile.TemporaryDirectory(prefix="zstd-config-test-")
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        self.path = self.directory / "synthetic.json"

    def put(self, value):
        self.path.write_text(json.dumps(value), encoding="utf-8")
        return self.path.read_bytes()

    def cli(self, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *map(str, args)],
            cwd=self.directory, capture_output=True, text=True, check=False,
        )

    def assert_rejected(self, raw):
        self.path.write_bytes(raw)
        result = self.cli("--config", self.path, "--write")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.path.read_bytes(), raw)
        self.assertNotIn("SECRET_SENTINEL", result.stdout + result.stderr)
        self.assertEqual(list(self.directory.iterdir()), [self.path])

    def test_default_is_dry_run_with_counts_and_no_config_values(self):
        original = self.put({"presets": {"SECRET_SENTINEL": {"brotli": True},
                                         "off": {"brotli": False}, "raw": {}}})
        result = self.cli("--config", self.path)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(result.stdout.strip(),
                         "dry-run: presets=3 migrated=2 enabled=1 disabled=1 unchanged=1")
        self.assertNotIn("SECRET_SENTINEL", result.stdout + result.stderr)
        self.assertEqual(list(self.directory.iterdir()), [self.path])

    def test_write_only_renames_preset_keys_and_preserves_every_other_byte(self):
        original = ('{\r\n "default":"on", "exact":1.234567890123456789,\r\n'
                    ' "presets":{"on":{"brotli" : true,"inject":{"brotli":false},'
                    '"note":"brotli", "text":"雪"}, "off":{"brotli":false},'
                    '"raw":{},"modern":{"zstd":true}}}\r\n').encode("utf-8")
        self.path.write_bytes(original)
        result = self.cli("--config", self.path, "--write")
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = original.replace(b'"brotli" : true', b'"zstd" : true').replace(
            b'"off":{"brotli":false}', b'"off":{"zstd":false}')
        self.assertEqual(self.path.read_bytes(), expected)
        presets = json.loads(expected)["presets"]
        self.assertIs(presets["on"]["zstd"], True)
        self.assertIs(presets["off"]["zstd"], False)
        self.assertEqual(result.stdout.strip(),
                         "written: presets=4 migrated=2 enabled=1 disabled=1 unchanged=2")

    def test_escaped_legacy_key_is_renamed_without_changing_values(self):
        self.path.write_bytes(b'{"presets":{"x":{"br\\u006ftli":false,"x":"br\\u006ftli"}}}')
        self.tool.migrate(self.path, write=True)
        self.assertEqual(self.path.read_bytes(),
                         b'{"presets":{"x":{"zstd":false,"x":"br\\u006ftli"}}}')

    def test_second_write_and_modern_or_absent_keys_are_noops(self):
        self.put({"presets": {"on": {"brotli": True}, "off": {"zstd": False}, "raw": {}}})
        self.tool.migrate(self.path, write=True)
        original = self.path.read_bytes()
        stamp = self.path.stat().st_mtime_ns
        result = self.cli("--config", self.path, "--write")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(self.path.stat().st_mtime_ns, stamp)
        self.assertIn("migrated=0", result.stdout)

    def test_both_keys_reject_entire_file_even_with_equal_booleans(self):
        for value in (False, True):
            with self.subTest(value=value):
                raw = json.dumps({"presets": {"first": {"brotli": True},
                    "SECRET_SENTINEL": {"brotli": value, "zstd": value}}}).encode()
                self.assert_rejected(raw)

    def test_non_boolean_legacy_values_reject_before_any_write(self):
        for value in (None, 0, 1, "false", "true", [], {}):
            with self.subTest(value=value):
                raw = json.dumps({"presets": {"first": {"brotli": True},
                    "SECRET_SENTINEL": {"brotli": value}}}).encode()
                self.assert_rejected(raw)

    def test_non_boolean_modern_values_reject_before_any_write(self):
        for value in (None, 0, "true", []):
            with self.subTest(value=value):
                self.assert_rejected(json.dumps({"presets": {
                    "SECRET_SENTINEL": {"zstd": value}}}).encode())

    def test_invalid_schema_rejects(self):
        for value in ([], None, {}, {"presets": []}, {"presets": {}},
                      {"presets": {"SECRET_SENTINEL": False}}):
            with self.subTest(value=value):
                self.assert_rejected(json.dumps(value).encode())

    def test_malformed_json_and_encoding_never_echo_input(self):
        for raw in (b'{"SECRET_SENTINEL":', b'\xffSECRET_SENTINEL',
                    b'{"presets":{"x":{"brotli":true}},"x":NaN}'):
            with self.subTest(raw=raw):
                self.assert_rejected(raw)

    def test_duplicate_keys_reject_instead_of_losing_values(self):
        for raw in (b'{"presets":{"x":{"brotli":true,"brotli":false}}}',
                    b'{"presets":{"x":{"brotli":true},"x":{}}}',
                    b'{"presets":{"x":{"brotli":true,"br\\u006ftli":false}}}',
                    b'{"presets":{"x":{"brotli":true}},"other":{"v":1,"v":2}}'):
            with self.subTest(raw=raw):
                self.assert_rejected(raw)

    def test_explicit_path_required_and_no_cwd_config_lookup(self):
        live_named = self.directory / "config.json"
        live_named.write_text("SECRET_SENTINEL", encoding="utf-8")
        result = self.cli("--write")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(live_named.read_text(), "SECRET_SENTINEL")
        self.assertNotIn("SECRET_SENTINEL", result.stdout + result.stderr)

    def test_positional_config_path_is_not_accepted(self):
        original = self.put({"presets": {"x": {"brotli": True}}})
        result = self.cli(self.path, "--write")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.path.read_bytes(), original)

    def test_abbreviated_write_flag_is_not_explicit_consent(self):
        for flag in ("--w", "--wr"):
            with self.subTest(flag=flag):
                original = self.put({"presets": {"x": {"brotli": True}}})
                result = self.cli("--config", self.path, flag)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(self.path.read_bytes(), original)

    def test_read_only_source_rejection_leaves_no_staging_file(self):
        original = self.put({"presets": {"x": {"brotli": True}}})
        mode = self.path.stat().st_mode
        try:
            self.path.chmod(0o400)
            result = self.cli("--config", self.path, "--write")
            self.assertEqual(result.returncode, 2)
            self.assertEqual(self.path.read_bytes(), original)
            self.assertEqual(list(self.directory.iterdir()), [self.path])
        finally:
            self.path.chmod(mode)
            for item in self.directory.iterdir():
                item.chmod(0o600)

    def test_missing_path_never_creates_file_or_echoes_path(self):
        missing = self.directory / "SECRET_SENTINEL.json"
        result = self.cli("--config", missing, "--write")
        self.assertEqual(result.returncode, 2)
        self.assertFalse(missing.exists())
        self.assertNotIn("SECRET_SENTINEL", result.stdout + result.stderr)

    def test_directory_is_not_a_config_file(self):
        result = self.cli("--config", self.directory, "--write")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(list(self.directory.iterdir()), [])

    def test_symlink_is_rejected_without_touching_its_target(self):
        original = self.put({"presets": {"x": {"brotli": True}}})
        link = self.directory / "linked.json"
        try:
            link.symlink_to(self.path)
        except OSError:
            self.skipTest("symlink creation not permitted on this host")
        result = self.cli("--config", link, "--write")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertTrue(link.is_symlink())

    def test_stale_content_cannot_be_overwritten_even_with_restored_mtime(self):
        self.put({"presets": {"x": {"brotli": True}}})
        before = self.path.stat()
        changed = self.path.read_bytes().replace(b'true', b'null')
        real_fsync = os.fsync

        def edit_while_staging(fd):
            real_fsync(fd)
            self.path.write_bytes(changed)
            os.utime(self.path, ns=(before.st_atime_ns, before.st_mtime_ns))

        with mock.patch.object(self.tool.os, "fsync", side_effect=edit_while_staging):
            with self.assertRaises(self.tool.MigrationError):
                self.tool.migrate(self.path, write=True)
        self.assertEqual(self.path.read_bytes(), changed)
        self.assertEqual(list(self.directory.iterdir()), [self.path])

    def test_replaced_source_is_not_overwritten(self):
        self.put({"presets": {"x": {"brotli": True}}})
        changed = b'{"concurrent":"SECRET_SENTINEL"}'
        real_fsync = os.fsync

        def replace_while_staging(fd):
            real_fsync(fd)
            other = self.directory / "other.json"
            other.write_bytes(changed)
            os.replace(other, self.path)

        with mock.patch.object(self.tool.os, "fsync", side_effect=replace_while_staging):
            with self.assertRaises(self.tool.MigrationError):
                self.tool.migrate(self.path, write=True)
        self.assertEqual(self.path.read_bytes(), changed)
        self.assertEqual(list(self.directory.iterdir()), [self.path])

    def test_staging_failure_preserves_original_and_removes_temp(self):
        original = self.put({"presets": {"x": {"brotli": True}}})
        with mock.patch.object(self.tool.os, "fsync", side_effect=OSError("synthetic failure")):
            with self.assertRaises(self.tool.MigrationError):
                self.tool.migrate(self.path, write=True)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(list(self.directory.iterdir()), [self.path])

    def test_replace_failure_preserves_original_and_removes_temp(self):
        original = self.put({"presets": {"x": {"brotli": True}}})
        with mock.patch.object(self.tool.os, "replace", side_effect=OSError("synthetic failure")):
            with self.assertRaises(self.tool.MigrationError):
                self.tool.migrate(self.path, write=True)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(list(self.directory.iterdir()), [self.path])


if __name__ == "__main__":
    unittest.main()
