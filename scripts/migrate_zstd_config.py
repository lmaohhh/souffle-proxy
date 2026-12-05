#!/usr/bin/env python3
"""Rename preset brotli booleans to zstd, dry-run unless --write is given.

Offline and deliberately path-explicit: no config discovery or credential access.
Stop other config writers before --write; the final snapshot check is optimistic,
not a filesystem compare-and-swap or a lock against arbitrary external editors.
"""

import argparse
import json
import os
from pathlib import Path
import stat
import sys
import tempfile


class MigrationError(Exception):
    """A safe, value-free diagnostic suitable for operator output."""


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise MigrationError("duplicate JSON keys; resolve them before migration")
        result[key] = value
    return result


def _invalid_constant(_value):
    raise MigrationError("non-standard JSON constant; correct the file first")


def _skip_space(text, position):
    while position < len(text) and text[position] in " \t\r\n":
        position += 1
    return position


def _members(text, start):
    """Yield key spans/value starts in an already validated JSON object."""
    decoder = json.JSONDecoder()
    position = _skip_space(text, start + 1)
    while text[position] != "}":
        key_start = position
        key, key_end = decoder.raw_decode(text, position)
        colon = _skip_space(text, key_end)
        value_start = _skip_space(text, colon + 1)
        _, value_end = decoder.raw_decode(text, value_start)
        yield key, key_start, key_end, value_start
        position = _skip_space(text, value_end)
        if text[position] == "}":
            break
        position = _skip_space(text, position + 1)


def _plan(raw):
    try:
        text = raw.decode("utf-8")
        document = json.loads(text, object_pairs_hook=_unique_object,
                              parse_constant=_invalid_constant)
    except (UnicodeError, ValueError, RecursionError) as error:
        raise MigrationError("invalid UTF-8 JSON; correct the file first") from error
    if not isinstance(document, dict):
        raise MigrationError("config must be a JSON object with nonempty presets")
    presets = document.get("presets")
    if not isinstance(presets, dict) or not presets:
        raise MigrationError("presets must be a nonempty JSON object")
    migrated = enabled = disabled = 0
    for preset in presets.values():
        if not isinstance(preset, dict):
            raise MigrationError("every preset must be a JSON object")
        if "brotli" in preset and "zstd" in preset:
            raise MigrationError("both brotli and zstd exist; resolve the conflict manually")
        for key in ("brotli", "zstd"):
            if key in preset and type(preset[key]) is not bool:
                raise MigrationError("compression fields must be JSON booleans")
        if "brotli" in preset:
            migrated += 1
            if preset["brotli"]:
                enabled += 1
            else:
                disabled += 1
    # Replace only key tokens, not JSON values. This also preserves numeric
    # precision, whitespace, CRLF, Unicode, order and nested/unrelated brotli.
    replacements = []
    root_start = _skip_space(text, 0)
    for key, _, _, start in _members(text, root_start):
        if key == "presets":
            for _, _, _, preset_start in _members(text, start):
                for field, left, right, _ in _members(text, preset_start):
                    if field == "brotli":
                        replacements.append((left, right))
    for left, right in reversed(replacements):
        text = text[:left] + '"zstd"' + text[right:]
    return text.encode("utf-8"), {
        "presets": len(presets), "migrated": migrated, "enabled": enabled,
        "disabled": disabled, "unchanged": len(presets) - migrated,
    }


def _identity(info):
    # Windows lstat and fstat can report different ctime values immediately
    # after replacement. Device/inode/size/mtime and the final byte comparison
    # detect stale sources without falsely rejecting an unchanged file.
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size,
            info.st_mtime_ns, info.st_nlink)


def _snapshot(path):
    before = path.lstat()
    if (not stat.S_ISREG(before.st_mode) or
            getattr(before, "st_file_attributes", 0) &
            getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)):
        raise MigrationError("config must be a regular file, not a link or reparse point")
    with path.open("rb") as source:
        opened = os.fstat(source.fileno())
        raw = source.read()
        after = os.fstat(source.fileno())
    if not (_identity(before) == _identity(opened) == _identity(after) ==
            _identity(path.lstat())):
        raise MigrationError("config changed while reading; retry with other writers stopped")
    return raw, before


def _atomic_write(path, original, before, updated):
    if not before.st_mode & stat.S_IWUSR:
        raise MigrationError("config is read-only; migration was not applied")
    temporary = None
    try:
        # mkstemp creates a private file in the same directory/filesystem.
        fd, name = tempfile.mkstemp(prefix=".migrate-zstd-", suffix=".tmp", dir=path.parent)
        temporary = Path(name)
        with os.fdopen(fd, "wb") as staged:
            staged.write(updated)
            staged.flush()
            os.fsync(staged.fileno())
        os.chmod(temporary, stat.S_IMODE(before.st_mode))
        current, current_info = _snapshot(path)
        if current != original or _identity(current_info) != _identity(before):
            raise MigrationError("config changed before write; retry with other writers stopped")
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def migrate(path, *, write=False):
    """Validate the whole file, optionally atomically publish the key-only edit."""
    try:
        path = Path(path).absolute()
        raw, before = _snapshot(path)
        updated, counts = _plan(raw)
        if write and counts["migrated"]:
            _atomic_write(path, raw, before, updated)
        return counts
    except OSError as error:
        # OS/decoder messages can contain paths, names or config fragments.
        raise MigrationError("file operation failed; no successful migration reported") from error


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--config", required=True, type=Path,
                        help="explicit path to the JSON config to inspect")
    parser.add_argument("--write", action="store_true", help="apply the validated migration in place")
    args = parser.parse_args(argv)
    try:
        counts = migrate(args.config, write=args.write)
    except MigrationError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    mode = "written" if args.write and counts["migrated"] else "unchanged" if args.write else "dry-run"
    print(mode + ": " + " ".join(f"{key}={value}" for key, value in counts.items()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
