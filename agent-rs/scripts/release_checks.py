#!/usr/bin/env python3
"""Release checks for the Rust agent (agent-rs/PLAN.md section 8.2).

Used by `agent-rs/scripts/local_release.py`; stdlib only and Python 3.10
compatible (the release job runs on ubuntu-22.04's system Python). The pure
parts are tested in `tests/test_agent_rs_release_checks.py`.

Subcommands:

- ``version``: print the version of the ``graphyard-agent`` package from
  ``cargo metadata`` JSON; with ``--tag`` also require the tag to be
  ``agent-rs-v<that version>``.
- ``glibc-floor``: require every glibc symbol version the binary needs to be
  at most ``--max`` and every shared library it links to be part of glibc or
  libgcc (``objdump -T`` and ``objdump -p``).
- ``smoke``: run ``<binary> --version`` and require exactly
  ``graphyard-agent <version> (<commit>)``.
- ``pack``: write ``graphyard-agent-<version>-<target>.tar.gz`` (binary and
  LICENSE at the archive root, deterministic) and its ``.sha256`` file.
"""

from __future__ import annotations

import argparse
import fcntl
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

PACKAGE = "graphyard-agent"
TAG_PREFIX = "agent-rs-v"
PACK_CHUNK_SIZE = 64 * 1024

# Semantic Versioning 2.0.0 (the regex of semver.org without build metadata:
# a `+` in the tag would end up in the release download URL).
SEMVER = re.compile(
    r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)"
    r"(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?"
)
COMMIT = re.compile(r"[0-9a-f]{40}")
SMOKE_TIMEOUT_SECONDS = 30
# A Rust target triple (`x86_64-unknown-linux-gnu`); it becomes part of a file
# name, so no path separators.
TARGET = re.compile(r"[a-z0-9_.]+(?:-[a-z0-9_.]+)+")

# Shared libraries a glibc build may link to (PLAN.md 8.1: only glibc and
# libgcc; SQLite is bundled and TLS is rustls).
ALLOWED_LIBRARIES = frozenset(
    {
        "ld-linux-x86-64.so.2",
        "libc.so.6",
        "libdl.so.2",
        "libgcc_s.so.1",
        "libm.so.6",
        "libpthread.so.0",
        "librt.so.1",
        "libutil.so.1",
    }
)

GLIBC_VERSION = re.compile(r"\bGLIBC_([0-9A-Za-z_.]+)")
NEEDED = re.compile(r"^\s*NEEDED\s+(\S+)\s*$", re.MULTILINE)


class CheckError(Exception):
    """A release check failed; the message is the reason."""


def parse_version(text: str) -> tuple[int, ...]:
    """`2.35` → (2, 35); anything but dot-separated decimals is an error."""
    if not re.fullmatch(r"\d+(?:\.\d+)*", text):
        raise CheckError(f"not a glibc version: {text!r}")
    return tuple(int(part) for part in text.split("."))


def package_version(metadata: dict) -> str:
    """The `graphyard-agent` version from `cargo metadata --no-deps` output."""
    versions = [
        package["version"]
        for package in metadata.get("packages", [])
        if package.get("name") == PACKAGE
    ]
    if len(versions) != 1:
        raise CheckError(
            f"expected one {PACKAGE} package in cargo metadata, found {len(versions)}"
        )
    version = versions[0]
    if not SEMVER.fullmatch(version):
        raise CheckError(
            f"{PACKAGE} version {version!r} is not semver (without build metadata)"
        )
    return version


def check_tag(tag: str, version: str) -> None:
    expected = f"{TAG_PREFIX}{version}"
    if tag != expected:
        raise CheckError(
            f"tag {tag!r} does not match the {PACKAGE} version: expected {expected!r}"
        )


def glibc_versions(objdump_text: str) -> set[str]:
    """Every `GLIBC_<x>` symbol or version reference in objdump output."""
    return set(GLIBC_VERSION.findall(objdump_text))


def needed_libraries(objdump_text: str) -> list[str]:
    """The `NEEDED` entries of the dynamic section (`objdump -p`)."""
    return NEEDED.findall(objdump_text)


def check_glibc(objdump_text: str, maximum: str) -> str:
    """Validate objdump output; return the highest glibc version required."""
    limit = parse_version(maximum)
    versions = glibc_versions(objdump_text)
    if not versions:
        raise CheckError(
            "no GLIBC symbol versions found: not a dynamically linked glibc binary?"
        )
    parsed = {}
    for version in versions:
        try:
            parsed[version] = parse_version(version)
        except CheckError:
            raise CheckError(
                f"unexpected glibc symbol version GLIBC_{version}"
            ) from None
    newest = max(parsed, key=lambda version: parsed[version])
    too_new = sorted(
        (version for version, value in parsed.items() if value > limit),
        key=lambda version: parsed[version],
    )
    if too_new:
        listed = ", ".join(f"GLIBC_{version}" for version in too_new)
        raise CheckError(f"binary requires glibc newer than {maximum}: {listed}")
    libraries = needed_libraries(objdump_text)
    if not libraries:
        raise CheckError("no NEEDED entries found in the dynamic section")
    unexpected = sorted(set(libraries) - ALLOWED_LIBRARIES)
    if unexpected:
        raise CheckError(
            f"binary links to libraries outside glibc/libgcc: {', '.join(unexpected)}"
        )
    return newest


def check_version_exit(returncode: int, stderr: str) -> None:
    if returncode != 0:
        raise CheckError(
            f"--version exited with {returncode}, stderr {stderr.strip()!r}"
        )


def check_version_output(stdout: str, version: str, commit: str) -> None:
    expected = f"{PACKAGE} {version} ({commit})\n"
    if stdout != expected:
        raise CheckError(f"--version printed {stdout!r}, expected {expected!r}")


def archive_name(version: str, target: str) -> str:
    return f"{PACKAGE}-{version}-{target}.tar.gz"


def _pack_members(binary: Path, license_path: Path) -> dict[str, tuple[Path, int]]:
    return {"LICENSE": (license_path, 0o644), PACKAGE: (binary, 0o755)}


def build_archive(
    archive_path: Path, binary: Path, license_path: Path, mtime: int
) -> None:
    """Stream a deterministic tar.gz with LICENSE and graphyard-agent."""
    with (
        archive_path.open("wb") as output,
        gzip.GzipFile(
            filename="", mode="wb", fileobj=output, compresslevel=9, mtime=mtime
        ) as compressed,
        tarfile.open(
            fileobj=compressed, mode="w|", format=tarfile.GNU_FORMAT
        ) as archive,
    ):
        for name, (path, mode) in _pack_members(binary, license_path).items():
            with path.open("rb") as source:
                info = tarfile.TarInfo(name)
                info.size = os.fstat(source.fileno()).st_size
                info.mode = mode
                info.mtime = mtime
                info.uid = info.gid = 0
                info.uname = info.gname = "root"
                archive.addfile(info, source)


def verify_archive(archive_path: Path, binary: Path, license_path: Path) -> None:
    """Compare each member to its source as the tar stream passes."""
    expected = _pack_members(binary, license_path)
    with (
        gzip.open(archive_path, "rb") as compressed,
        tarfile.open(fileobj=compressed, mode="r|") as archive,
    ):
        for member in archive:
            if member.name not in expected:
                raise CheckError(f"unexpected or repeated archive member {member.name}")
            path, mode = expected.pop(member.name)
            if not member.isreg() or member.mode != mode:
                raise CheckError(
                    f"archive member {member.name} has mode {oct(member.mode)}"
                )
            extracted = archive.extractfile(member)
            if extracted is None:
                raise CheckError(f"could not read archive member {member.name}")
            with extracted, path.open("rb") as source:
                while True:
                    chunk = extracted.read(PACK_CHUNK_SIZE)
                    if chunk != source.read(PACK_CHUNK_SIZE):
                        raise CheckError(
                            f"archive member {member.name} differs from its source"
                        )
                    if not chunk:
                        break
            if not expected:
                break
        if expected:
            raise CheckError(f"archive missing members {sorted(expected)}")

        # Read through tarfile's stream so this includes any prefetched bytes.
        # Start at the next header before the iterator can consume an end marker.
        archive.fileobj.seek(archive.offset)
        end_blocks = 2 * tarfile.BLOCKSIZE
        padding_size = end_blocks + (
            -(archive.offset + end_blocks) % tarfile.RECORDSIZE
        )
        # The extra byte forces a read through gzip EOF and its trailer on success.
        if archive.fileobj.read(padding_size + 1) != bytes(padding_size):
            raise CheckError("unexpected data after archive members")


def checksum_line(archive_path: Path) -> str:
    """`sha256sum` output format: `<hex>  <name>\\n`."""
    digest = hashlib.sha256()
    with archive_path.open("rb") as archive:
        for chunk in iter(lambda: archive.read(PACK_CHUNK_SIZE), b""):
            digest.update(chunk)
    return f"{digest.hexdigest()}  {archive_path.name}\n"


def _sync_path(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _matches_staged(published: Path, staged: Path) -> bool:
    try:
        current = published.lstat()
    except FileNotFoundError:
        return False
    return os.path.samestat(current, staged.lstat())


def _recover_pack(pending: Path, archive: Path, checksum: Path, dir_fd: int) -> None:
    """Settle one previous publication while holding the output directory lock."""
    staged_archive = pending / archive.name
    staged_checksum = pending / checksum.name
    backup = pending / "previous-archive"
    replacement = pending / "next-archive"
    owned = (staged_archive, staged_checksum, backup, replacement)
    if pending.is_symlink():
        raise CheckError(f"unexpected pack recovery path: {pending}")
    entries = set()
    try:
        with os.scandir(pending) as children:
            for child in children:
                path = pending / child.name
                if path not in owned or path in entries:
                    raise CheckError(
                        f"unexpected files in pack recovery directory: {pending}"
                    )
                entries.add(path)
    except FileNotFoundError:
        return

    # Older packs consumed the staged checksum to commit the pair. New packs
    # keep both staged inodes and identify completed publication by inode.
    if (
        staged_archive in entries
        and staged_checksum in entries
        and _matches_staged(archive, staged_archive)
        and not _matches_staged(checksum, staged_checksum)
    ):
        if backup in entries:
            # Keep the backup until the restored archive name is durable.
            replacement.unlink(missing_ok=True)
            os.link(backup, replacement, follow_symlinks=False)
            replacement.replace(archive)
        else:
            archive.unlink()

    # A failed sync leaves the recovery evidence available for the next pack.
    os.fsync(dir_fd)
    for path in owned:
        path.unlink(missing_ok=True)
    pending.rmdir()
    os.fsync(dir_fd)


def publish_pack(staged_archive: Path, staged_checksum: Path, out_dir: Path) -> None:
    archive = out_dir / staged_archive.name
    checksum = out_dir / staged_checksum.name
    pending = out_dir / f".{archive.name}.pack"

    # Serialize pack writers without adding a file to the output directory.
    dir_fd = os.open(out_dir, os.O_RDONLY)
    try:
        fcntl.flock(dir_fd, fcntl.LOCK_EX)
        _recover_pack(pending, archive, checksum, dir_fd)
        staging = staged_archive.parent
        # Keep a link to the new inode so recovery can recognize it after rename.
        os.link(staged_archive, staging / "next-archive")
        try:
            os.link(archive, staging / "previous-archive", follow_symlinks=False)
        except FileNotFoundError:
            pass

        _sync_path(staged_archive)
        _sync_path(staged_checksum)
        staging.rename(pending)
        _sync_path(pending)
        os.fsync(dir_fd)

        replacement = pending / "next-archive"
        try:
            replacement.replace(archive)
        except OSError:
            _recover_pack(pending, archive, checksum, dir_fd)
            raise
        # The checksum can only commit an archive whose name is already durable.
        os.fsync(dir_fd)
        try:
            os.link(pending / checksum.name, replacement)
            replacement.replace(checksum)
        finally:
            _recover_pack(pending, archive, checksum, dir_fd)
    finally:
        os.close(dir_fd)


def pack_release(
    out_dir: Path, name: str, binary: Path, license_path: Path, mtime: int
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".pack-", dir=out_dir) as staging:
        archive = Path(staging) / name
        checksum = archive.with_name(f"{name}.sha256")
        build_archive(archive, binary, license_path, mtime)
        verify_archive(archive, binary, license_path)
        line = checksum_line(archive).encode("utf-8")
        checksum.write_bytes(line)
        with checksum.open("rb") as staged_checksum:
            if staged_checksum.read(len(line) + 1) != line:
                raise CheckError(f"staged checksum does not match {name}")
        publish_pack(archive, checksum, out_dir)


def _objdump(binary: Path) -> str:
    texts = []
    for flag in ("-T", "-p"):
        result = subprocess.run(
            ["objdump", flag, str(binary)], check=True, capture_output=True, text=True
        )
        texts.append(result.stdout)
    return "\n".join(texts)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)

    version = commands.add_parser("version")
    version.add_argument(
        "--metadata", type=Path, required=True, help="cargo metadata JSON file"
    )
    version.add_argument("--tag", help="release tag that must match the version")

    floor = commands.add_parser("glibc-floor")
    floor.add_argument(
        "--max", required=True, help="highest allowed glibc version, e.g. 2.35"
    )
    floor.add_argument("binary", type=Path)

    smoke = commands.add_parser("smoke")
    smoke.add_argument("--binary", type=Path, required=True)
    smoke.add_argument("--version", required=True)
    smoke.add_argument("--commit", required=True, help="full 40-digit commit")

    pack = commands.add_parser("pack")
    pack.add_argument("--binary", type=Path, required=True)
    pack.add_argument("--license", type=Path, required=True)
    pack.add_argument("--version", required=True)
    pack.add_argument("--target", required=True)
    pack.add_argument(
        "--mtime", type=int, required=True, help="Unix time for all entries"
    )
    pack.add_argument("--out-dir", type=Path, required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "version":
            metadata = json.loads(args.metadata.read_text(encoding="utf-8"))
            found = package_version(metadata)
            if args.tag is not None:
                check_tag(args.tag, found)
            print(found)
        elif args.command == "glibc-floor":
            newest = check_glibc(_objdump(args.binary), args.max)
            print(
                f"{args.binary}: newest glibc symbol version GLIBC_{newest} (floor {args.max}); libraries OK"
            )
        elif args.command == "smoke":
            if not COMMIT.fullmatch(args.commit):
                raise CheckError(
                    f"--commit must be 40 lowercase hex digits, got {args.commit!r}"
                )
            try:
                result = subprocess.run(
                    [str(args.binary), "--version"],
                    check=False,
                    capture_output=True,
                    text=True,
                    timeout=SMOKE_TIMEOUT_SECONDS,
                )
            except subprocess.TimeoutExpired:
                raise CheckError(
                    f"--version did not finish within {SMOKE_TIMEOUT_SECONDS} s"
                ) from None
            check_version_exit(result.returncode, result.stderr)
            check_version_output(result.stdout, args.version, args.commit)
            print(result.stdout, end="")
        else:
            if not SEMVER.fullmatch(args.version):
                raise CheckError(f"--version {args.version!r} is not semver")
            if not TARGET.fullmatch(args.target):
                raise CheckError(f"--target {args.target!r} is not a target triple")
            name = archive_name(args.version, args.target)
            pack_release(args.out_dir, name, args.binary, args.license, args.mtime)
            print(name)
    except (CheckError, OSError, EOFError, tarfile.TarError) as error:
        print(f"release check failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
