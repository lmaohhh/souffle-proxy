"""Synthetic Zstandard acceptance fixtures; never provider or captured traffic.

Offline checks: python -m unittest tests.e2e.zstd_artifact_smoke -v
Artifact checks are added below; they require an explicit owner-built binary.
"""

import unittest

import zstandard

from tests.e2e import mock_upstream as mock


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

    def test_mislabeled_raw_json_is_not_accepted(self):
        with self.assertRaises(zstandard.ZstdError):
            mock.decompress_if_needed(self.synthetic, "zstd")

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
