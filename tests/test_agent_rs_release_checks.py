"""Release checks of the Rust agent (agent-rs/PLAN.md section 8.2).

``agent-rs/scripts/release_checks.py`` gates the local release (``local_release.py``): the tag must
match the crate version, the binary must not need glibc newer than the floor
or libraries outside glibc/libgcc, ``--version`` must name the version and
commit, and the archive must be deterministic with exactly two files.
"""

from __future__ import annotations

import fcntl
import gzip
import hashlib
import importlib.util
import json
import os
import signal
import subprocess
import sys
import tarfile
from contextlib import contextmanager
from pathlib import Path
from random import Random
from types import ModuleType, SimpleNamespace

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "agent-rs" / "scripts" / "release_checks.py"
COMMIT = "27cf52e7bd2525d6f8ba4b2f9be42a880c2f6e1a"

# Shapes of binutils 2.38 (ubuntu-22.04) output: `objdump -T` then `objdump -p`.
OBJDUMP_OK = """
graphyard-agent:     file format elf64-x86-64

DYNAMIC SYMBOL TABLE:
0000000000000000      DF *UND*\t0000000000000000 (GLIBC_2.2.5) free
0000000000000000      DF *UND*\t0000000000000000 (GLIBC_2.34) __libc_start_main
0000000000000000      DF *UND*\t0000000000000000  GLIBC_2.18  __cxa_thread_atexit_impl
0000000000000000      DF *UND*\t0000000000000000 (GCC_4.2.0) _Unwind_Backtrace
0000000000000000  w   D  *UND*\t0000000000000000  Base        __gmon_start__

graphyard-agent:     file format elf64-x86-64

Dynamic Section:
  NEEDED               libgcc_s.so.1
  NEEDED               libm.so.6
  NEEDED               libc.so.6
  NEEDED               ld-linux-x86-64.so.2
  FLAGS                0x0000000000000008

Version References:
  required from libgcc_s.so.1:
    0x0b792650 0x00 13 GCC_3.0
    0x0d696914 0x00 12 GCC_4.2.0
  required from libc.so.6:
    0x06969194 0x00 05 GLIBC_2.14
    0x069691b5 0x00 04 GLIBC_2.35
    0x09691a75 0x00 02 GLIBC_2.2.5
"""


@pytest.fixture(scope="module")
def checks() -> ModuleType:
    spec = importlib.util.spec_from_file_location("agent_rs_release_checks", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def metadata(*packages: tuple[str, str]) -> dict:
    return {
        "packages": [{"name": name, "version": version} for name, version in packages]
    }


def test_version_comes_from_the_agent_package(checks: ModuleType) -> None:
    data = metadata(("graphyard-core", "9.9.9"), ("graphyard-agent", "0.1.0"))
    assert checks.package_version(data) == "0.1.0"
    assert (
        checks.package_version(metadata(("graphyard-agent", "1.2.3-rc.1")))
        == "1.2.3-rc.1"
    )


@pytest.mark.parametrize(
    "version", ["0.1", "01.0.0", "1.0.0+build.5", "1.0.0-", "v1.0.0"]
)
def test_version_must_be_semver_without_build_metadata(
    checks: ModuleType, version: str
) -> None:
    with pytest.raises(checks.CheckError, match="not semver"):
        checks.package_version(metadata(("graphyard-agent", version)))


def test_version_requires_exactly_one_agent_package(checks: ModuleType) -> None:
    with pytest.raises(checks.CheckError, match="found 0"):
        checks.package_version(metadata(("graphyard-core", "0.1.0")))


def test_tag_must_equal_the_crate_version(checks: ModuleType) -> None:
    checks.check_tag("agent-rs-v0.1.0", "0.1.0")
    for tag in ("agent-rs-v0.1.1", "agent-rs-0.1.0", "v0.1.0", "agent-rs-v0.1.0-rc.1"):
        with pytest.raises(checks.CheckError, match="expected 'agent-rs-v0.1.0'"):
            checks.check_tag(tag, "0.1.0")


def test_glibc_floor_accepts_the_ubuntu_22_04_build(checks: ModuleType) -> None:
    assert checks.glibc_versions(OBJDUMP_OK) == {
        "2.2.5",
        "2.14",
        "2.18",
        "2.34",
        "2.35",
    }
    assert checks.needed_libraries(OBJDUMP_OK) == [
        "libgcc_s.so.1",
        "libm.so.6",
        "libc.so.6",
        "ld-linux-x86-64.so.2",
    ]
    assert checks.check_glibc(OBJDUMP_OK, "2.35") == "2.35"


def test_glibc_floor_compares_numerically(checks: ModuleType) -> None:
    # 2.4 < 2.14 < 2.35 numerically, not as strings.
    text = OBJDUMP_OK.replace("GLIBC_2.35", "GLIBC_2.4")
    with pytest.raises(
        checks.CheckError, match="newer than 2.14: GLIBC_2.18, GLIBC_2.34"
    ):
        checks.check_glibc(text, "2.14")
    assert checks.check_glibc(text, "2.34") == "2.34"


@pytest.mark.parametrize(
    ("symbol", "message"),
    [
        ("GLIBC_2.36", "newer than 2.35: GLIBC_2.36"),
        ("GLIBC_2.39", "newer than 2.35: GLIBC_2.39"),
        ("GLIBC_PRIVATE", "unexpected glibc symbol version GLIBC_PRIVATE"),
    ],
)
def test_glibc_floor_rejects_newer_or_private_versions(
    checks: ModuleType, symbol: str, message: str
) -> None:
    text = (
        OBJDUMP_OK
        + f"0000000000000000      DF *UND*\t0000000000000000 ({symbol}) foo\n"
    )
    with pytest.raises(checks.CheckError, match=message):
        checks.check_glibc(text, "2.35")


def test_glibc_floor_rejects_foreign_libraries_and_static_binaries(
    checks: ModuleType,
) -> None:
    with pytest.raises(checks.CheckError, match="outside glibc/libgcc: libssl.so.3"):
        checks.check_glibc(OBJDUMP_OK + "  NEEDED               libssl.so.3\n", "2.35")
    without_needed = "\n".join(
        line for line in OBJDUMP_OK.splitlines() if "NEEDED" not in line
    )
    with pytest.raises(checks.CheckError, match="no NEEDED entries"):
        checks.check_glibc(without_needed, "2.35")
    with pytest.raises(checks.CheckError, match="no GLIBC symbol versions"):
        checks.check_glibc("statically linked\n", "2.35")
    with pytest.raises(checks.CheckError, match="not a glibc version"):
        checks.check_glibc(OBJDUMP_OK, "2.35a")


def test_version_output_must_name_version_and_commit(checks: ModuleType) -> None:
    checks.check_version_output(f"graphyard-agent 0.1.0 ({COMMIT})\n", "0.1.0", COMMIT)
    for stdout in (
        "graphyard-agent 0.1.0\n",
        f"graphyard-agent 0.1.0 ({COMMIT})",
        "graphyard-agent 0.1.0 (unknown)\n",
        f"graphyard-agent 0.1.1 ({COMMIT})\n",
    ):
        with pytest.raises(checks.CheckError, match="--version printed"):
            checks.check_version_output(stdout, "0.1.0", COMMIT)


def test_archive_is_deterministic_and_holds_binary_and_license(
    checks: ModuleType, tmp_path: Path
) -> None:
    binary = tmp_path / "graphyard-agent"
    binary.write_bytes(b"\x7fELF binary")
    license_path = tmp_path / "LICENSE"
    license_path.write_bytes(b"MIT License\n")
    packed = tmp_path / "archive.tar.gz"
    checks.build_archive(packed, binary, license_path, 1_700_000_000)
    # Exact output of the former in-memory packer using these inputs.
    legacy = bytes.fromhex(
        "1f8b080000f1536502ffedd3310e82401040d1ad3dc55ec064c159f700061312b4d"
        "10bac4a9006cc82059557172d29b08284f85f33c9ccb43f4b77c9f194a82999de"
        "56e43b7bc3694c242a121b8b73463efbc858eb94366a06cfa6f5416b15eaba1df"
        "bfb755fa8437ad65979cdab265f29fc9d22f8c7bdf3e1b6f6455eb593f5efac1de"
        "97f33e83fb656e87f0eaf24dbeb4b59f9d011030000000000000000000000c002"
        "bd019d1fe29e00280000"
    )
    assert packed.read_bytes() == legacy
    checks.verify_archive(packed, binary, license_path)
    with tarfile.open(packed, mode="r:gz") as archive:
        members = {member.name: member for member in archive.getmembers()}
    assert set(members) == {"LICENSE", "graphyard-agent"}
    assert members["graphyard-agent"].mode == 0o755
    assert members["LICENSE"].mode == 0o644
    assert {(m.uid, m.gid, m.uname, m.gname, m.mtime) for m in members.values()} == {
        (0, 0, "root", "root", 1_700_000_000)
    }

    checks.build_archive(packed, binary, license_path, 1_700_000_001)
    assert packed.read_bytes() != legacy
    binary.write_bytes(b"other")
    with pytest.raises(checks.CheckError, match="differs from its source"):
        checks.verify_archive(packed, binary, license_path)
    assert checks.archive_name("0.1.0", "x86_64-unknown-linux-gnu") == (
        "graphyard-agent-0.1.0-x86_64-unknown-linux-gnu.tar.gz"
    )


@pytest.mark.parametrize("extra_member", [False, True])
def test_verify_archive_rejects_unexpected_data_after_members(
    checks: ModuleType, tmp_path: Path, extra_member: bool
) -> None:
    binary, _, _ = pack_args(tmp_path)
    license_path = tmp_path / "LICENSE"
    packed = tmp_path / "archive.tar.gz"
    checks.build_archive(packed, binary, license_path, 1_700_000_000)
    checks.verify_archive(packed, binary, license_path)
    if extra_member:
        second = tmp_path / "second.tar.gz"
        checks.build_archive(second, binary, license_path, 1_700_000_001)
        with packed.open("ab") as output:
            output.write(second.read_bytes())
    else:
        with tarfile.open(packed, "r:gz") as archive:
            last = archive.getmembers()[-1]
        end_of_members = last.offset_data + tarfile.BLOCKSIZE
        data = bytearray(gzip.decompress(packed.read_bytes()))
        data[end_of_members] = 1
        packed.write_bytes(gzip.compress(data))

    with pytest.raises(
        checks.CheckError, match="unexpected data after archive members"
    ):
        checks.verify_archive(packed, binary, license_path)


def run_script(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", str(SCRIPT), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_cli_version_and_tag(tmp_path: Path) -> None:
    path = tmp_path / "metadata.json"
    path.write_text(
        json.dumps(metadata(("graphyard-agent", "0.1.0"))), encoding="utf-8"
    )
    result = run_script("version", "--metadata", str(path), "--tag", "agent-rs-v0.1.0")
    assert (result.returncode, result.stdout) == (0, "0.1.0\n")
    result = run_script("version", "--metadata", str(path), "--tag", "agent-rs-v0.2.0")
    assert result.returncode == 1
    assert "release check failed: tag 'agent-rs-v0.2.0'" in result.stderr


def pack_args(tmp_path: Path) -> tuple[Path, Path, list[str]]:
    binary = tmp_path / "graphyard-agent"
    binary.write_bytes(b"binary")
    license_path = tmp_path / "LICENSE"
    license_path.write_bytes(b"MIT\n")
    out = tmp_path / "dist"
    args = [
        "--binary",
        str(binary),
        "--license",
        str(license_path),
        "--version",
        "0.1.0",
    ]
    args += [
        "--target",
        "x86_64-unknown-linux-gnu",
        "--mtime",
        "1700000000",
        "--out-dir",
        str(out),
    ]
    return binary, out, args


def test_cli_pack_writes_archive_and_sha256sum_line(tmp_path: Path) -> None:
    _, out, args = pack_args(tmp_path)
    result = run_script("pack", *args)
    name = "graphyard-agent-0.1.0-x86_64-unknown-linux-gnu.tar.gz"
    assert (result.returncode, result.stdout) == (0, f"{name}\n")
    data = (out / name).read_bytes()
    assert (out / f"{name}.sha256").read_text(encoding="utf-8") == (
        f"{hashlib.sha256(data).hexdigest()}  {name}\n"
    )


@pytest.mark.parametrize("fail_at", [None, 1, 2, 3, 4, 5, 6, 7])
def test_pack_syncs_publication_and_recovery_in_order(
    checks: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    fail_at: int | None,
) -> None:
    binary, out, args = pack_args(tmp_path)
    name = checks.archive_name("0.1.0", "x86_64-unknown-linux-gnu")
    archive = out / name
    checksum = out / f"{name}.sha256"
    pending = out / f".{name}.pack"
    assert checks.main(["pack", *args]) == 0
    previous = archive.read_bytes(), checksum.read_bytes()
    binary.write_bytes(b"new binary")

    fsync = os.fsync
    replace = Path.replace
    rmdir = Path.rmdir
    events = []
    sync_count = 0

    def record_sync(fd):
        nonlocal sync_count
        paths = [out, pending]
        for staging in out.glob(".pack-*"):
            paths.extend((staging / name, staging / checksum.name))
        path = next(
            path
            for path in paths
            if path.exists() and os.path.samestat(path.stat(), os.fstat(fd))
        )
        events.append(("sync", path.name))
        sync_count += 1
        if sync_count == fail_at:
            raise OSError("injected sync failure")
        fsync(fd)

    def record_replace(source, target):
        events.append(("replace", target.name))
        return replace(source, target)

    def record_rmdir(path):
        if path == pending:
            events.append(("rmdir", path.name))
        return rmdir(path)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", record_sync)
        patch.setattr(Path, "replace", record_replace)
        patch.setattr(Path, "rmdir", record_rmdir)
        assert checks.main(["pack", *args]) == (0 if fail_at is None else 1)

    expected = [
        ("sync", name),
        ("sync", checksum.name),
        ("sync", pending.name),
        ("sync", out.name),
        ("replace", name),
        ("sync", out.name),
        ("replace", checksum.name),
        ("sync", out.name),
        ("rmdir", pending.name),
        ("sync", out.name),
    ]
    stop = len(expected) if fail_at is None else [1, 2, 3, 4, 6, 8, 10][fail_at - 1]
    assert events == expected[:stop]
    assert pending.exists() == (fail_at in (3, 4, 5, 6))
    if fail_at in (3, 4, 5, 6):
        assert (pending / name).is_file()
        assert (pending / checksum.name).is_file()
    if fail_at in (1, 2, 3, 4):
        assert (archive.read_bytes(), checksum.read_bytes()) == previous
    if fail_at == 5:
        assert archive.read_bytes() != previous[0]
        assert checksum.read_bytes() == previous[1]

    # Stop the next publication after recovery to inspect what recovery kept.
    expected_pair = (
        previous
        if fail_at in (1, 2, 3, 4, 5)
        else (archive.read_bytes(), checksum.read_bytes())
    )

    def fail_new_archive(source, target):
        if target == archive and source.samefile(pending / name):
            raise OSError("injected retry publication failure")
        return replace(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_new_archive)
        assert checks.main(["pack", *args]) == 1
    assert (archive.read_bytes(), checksum.read_bytes()) == expected_pair
    assert checksum.read_text() == checks.checksum_line(archive)
    assert not pending.exists()
    assert checks.main(["pack", *args]) == 0
    assert checksum.read_text() == checks.checksum_line(archive)
    checks.verify_archive(archive, binary, tmp_path / "LICENSE")


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("rollback_sync_fails", [False, True])
def test_pack_recovers_when_checksum_publication_fails(
    checks: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    existing: bool,
    rollback_sync_fails: bool,
) -> None:
    binary, out, args = pack_args(tmp_path)
    name = checks.archive_name("0.1.0", "x86_64-unknown-linux-gnu")
    archive = out / name
    checksum = out / f"{name}.sha256"
    pending = out / f".{name}.pack"
    previous = {}
    if existing:
        assert checks.main(["pack", *args]) == 0
        previous = {path: path.read_bytes() for path in out.iterdir()}
    binary.write_bytes(b"new binary")

    replace = Path.replace
    fsync = os.fsync
    checksum_failed = False

    def fail_replace(path, target):
        nonlocal checksum_failed
        if target == checksum:
            checksum_failed = True
            raise OSError("injected checksum publication failure")
        return replace(path, target)

    def sync(fd):
        if checksum_failed and rollback_sync_fails:
            raise OSError("injected rollback sync failure")
        fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_replace)
        patch.setattr(os, "fsync", sync)
        assert checks.main(["pack", *args]) == 1

    assert {
        path: path.read_bytes() for path in out.iterdir() if path.is_file()
    } == previous
    assert pending.exists() == rollback_sync_fails
    if rollback_sync_fails:
        assert (pending / name).is_file()
        assert (pending / checksum.name).is_file()
        assert (pending / "previous-archive").is_file() == existing
    assert checks.main(["pack", *args]) == 0
    assert not pending.exists()
    assert checksum.read_text(encoding="utf-8") == (
        f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  {name}\n"
    )
    with tarfile.open(archive, mode="r:gz") as packed:
        member = packed.extractfile("graphyard-agent")
        assert member is not None and member.read() == b"new binary"


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("publication", ["partial", "complete", "legacy-complete"])
def test_pack_recovers_after_publication_process_dies(
    checks: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    existing: bool,
    publication: str,
) -> None:
    binary, out, args = pack_args(tmp_path)
    name = "graphyard-agent-0.1.0-x86_64-unknown-linux-gnu.tar.gz"
    archive = out / name
    checksum = out / f"{name}.sha256"
    checksum_published = publication != "partial"
    if existing:
        assert run_script("pack", *args).returncode == 0
    previous = (
        {path: path.read_bytes() for path in (archive, checksum)} if existing else {}
    )
    out.mkdir(exist_ok=True)
    unrelated = out / ".pack-unrelated"
    unrelated.mkdir()
    (unrelated / "keep").write_bytes(b"other work")
    binary.write_bytes(b"interrupted binary")

    script = """
import os
import runpy
import signal
import sys
from pathlib import Path

script, checksum, publish_checksum, *args = sys.argv[1:]
replace = Path.replace

def interrupt(source, target):
    if target == Path(checksum):
        if publish_checksum == "True":
            replace(source, target)
        os.kill(os.getpid(), signal.SIGKILL)
    return replace(source, target)

Path.replace = interrupt
sys.argv = [script, "pack", *args]
runpy.run_path(script, run_name="__main__")
"""
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            script,
            str(SCRIPT),
            str(checksum),
            str(checksum_published),
            *args,
        ],
        check=False,
        timeout=10,
    )
    assert result.returncode == -signal.SIGKILL
    assert archive.is_file()
    assert checksum.exists() == (existing or checksum_published)
    if checksum_published:
        previous = {path: path.read_bytes() for path in (archive, checksum)}
    if publication == "legacy-complete":
        # Older packs moved the staged checksum instead of keeping a hard link.
        (out / f".{name}.pack" / checksum.name).unlink()

    binary.write_bytes(b"retry binary")
    replace = Path.replace

    def fail_new_archive(source, target):
        if target == archive and source.samefile(source.parent / name):
            raise OSError("injected retry publication failure")
        return replace(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_new_archive)
        assert checks.main(["pack", *args]) == 1
    assert {
        path: path.read_bytes() for path in out.iterdir() if path.is_file()
    } == previous

    result = run_script("pack", *args)
    assert result.returncode == 0, result.stderr
    assert set(out.iterdir()) == {archive, checksum, unrelated}
    assert (unrelated / "keep").read_bytes() == b"other work"
    assert checksum.read_text(encoding="utf-8") == (
        f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  {name}\n"
    )
    with tarfile.open(archive, mode="r:gz") as packed:
        member = packed.extractfile("graphyard-agent")
        assert member is not None and member.read() == b"retry binary"


def test_pack_stops_at_first_foreign_recovery_entry(
    checks: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, out, args = pack_args(tmp_path)
    assert checks.main(["pack", *args]) == 0
    name = checks.archive_name("0.1.0", "x86_64-unknown-linux-gnu")
    archive = out / name
    checksum = out / f"{name}.sha256"
    pending = out / f".{name}.pack"
    pending.mkdir()
    owned = [
        pending / member
        for member in (name, checksum.name, "previous-archive", "next-archive")
    ]
    os.link(archive, owned[0])
    foreign = [pending / f"extra-{index}" for index in range(32)]
    for path in [*owned[1:], *foreign]:
        path.write_bytes(path.name.encode())
    before = {path: path.read_bytes() for path in [archive, checksum, *owned, *foreign]}
    iterdir = Path.iterdir
    scandir = os.scandir
    seen = []

    def recovery_entries():
        for path in [*owned, *foreign]:
            seen.append(path)
            yield path

    def ordered_iterdir(path):
        return recovery_entries() if path == pending else iterdir(path)

    @contextmanager
    def ordered_scandir(path):
        if path == pending:
            yield (SimpleNamespace(name=entry.name) for entry in recovery_entries())
        else:
            with scandir(path) as entries:
                yield entries

    with monkeypatch.context() as patch:
        patch.setattr(Path, "iterdir", ordered_iterdir)
        patch.setattr(os, "scandir", ordered_scandir)
        assert checks.main(["pack", *args]) == 1

    assert "unexpected files in pack recovery directory" in capsys.readouterr().err
    assert seen == [*owned, foreign[0]]
    assert set(out.iterdir()) == {archive, checksum, pending}
    assert set(pending.iterdir()) == set(owned + foreign)
    assert {path: path.read_bytes() for path in before} == before
    fd = os.open(out, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


def test_pack_streams_large_binary_and_verification(
    checks: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    binary, out, args = pack_args(tmp_path)
    random = Random(237)
    with binary.open("wb") as source:
        for _ in range(32):
            source.write(random.randbytes(256 * 1024))

    path_open = Path.open
    extract_read = tarfile.ExFileObject.read

    def open_with_bounded_reads(path, *args, **kwargs):
        file = path_open(path, *args, **kwargs)
        if file.mode == "rb" and (path == binary or path.name.endswith(".tar.gz")):
            read = file.read

            def bounded_read(size=-1):
                assert 0 <= size <= 1024 * 1024, f"{path.name} read must be bounded"
                return read(size)

            file.read = bounded_read
        return file

    def bounded_extract_read(file, size=-1):
        assert 0 <= size <= 1024 * 1024, "archive member read must be bounded"
        return extract_read(file, size)

    monkeypatch.setattr(tarfile.ExFileObject, "read", bounded_extract_read)
    archive = out / checks.archive_name("0.1.0", "x86_64-unknown-linux-gnu")
    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", open_with_bounded_reads)
        assert checks.main(["pack", *args]) == 0
    first = archive.read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", open_with_bounded_reads)
        assert checks.main(["pack", *args]) == 0
    assert archive.read_bytes() == first
    assert archive.with_name(f"{archive.name}.sha256").read_text(encoding="utf-8") == (
        f"{hashlib.sha256(first).hexdigest()}  {archive.name}\n"
    )


@pytest.mark.skipif(os.name != "posix", reason="POSIX shell script fake")
def test_cli_smoke_runs_the_binary(tmp_path: Path) -> None:
    fake = tmp_path / "graphyard-agent"
    fake.write_text(
        f"#!/bin/sh\necho 'graphyard-agent 0.1.0 ({COMMIT})'\n", encoding="utf-8"
    )
    fake.chmod(0o755)
    base = ["smoke", "--binary", str(fake), "--version"]
    assert run_script(*base, "0.1.0", "--commit", COMMIT).returncode == 0
    assert run_script(*base, "0.1.1", "--commit", COMMIT).returncode == 1
    result = run_script(*base, "0.1.0", "--commit", COMMIT[:12])
    assert result.returncode == 1
    assert "40 lowercase hex digits" in result.stderr


@pytest.mark.skipif(os.name != "posix", reason="POSIX shell script fake")
def test_cli_smoke_rejects_a_failing_binary(tmp_path: Path) -> None:
    # The S1 placeholder binary exits 1 with a message on stderr; the smoke
    # check must report that, not a traceback.
    fake = tmp_path / "graphyard-agent"
    fake.write_text(
        f"#!/bin/sh\necho 'graphyard-agent 0.1.0 ({COMMIT})'\necho broken >&2\nexit 1\n",
        encoding="utf-8",
    )
    fake.chmod(0o755)
    result = run_script(
        "smoke", "--binary", str(fake), "--version", "0.1.0", "--commit", COMMIT
    )
    assert result.returncode == 1
    assert "release check failed: --version exited with 1, stderr 'broken'" in (
        result.stderr
    )
    assert "Traceback" not in result.stderr


def test_smoke_reports_a_hanging_binary(
    checks: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def hang(*args: object, **kwargs: object) -> None:
        raise subprocess.TimeoutExpired(cmd="graphyard-agent", timeout=1)

    monkeypatch.setattr(checks.subprocess, "run", hang)
    binary = str(tmp_path / "graphyard-agent")
    assert (
        checks.main(
            ["smoke", "--binary", binary, "--version", "0.1.0", "--commit", COMMIT]
        )
        == 1
    )


@pytest.mark.parametrize(
    ("flag", "value", "message"),
    [
        ("--version", "../0.1.0", "is not semver"),
        ("--version", "0.1.0+build", "is not semver"),
        ("--target", "x86_64/../linux", "is not a target triple"),
        ("--target", "linux", "is not a target triple"),
    ],
)
def test_cli_pack_rejects_odd_names(
    tmp_path: Path, flag: str, value: str, message: str
) -> None:
    binary = tmp_path / "graphyard-agent"
    binary.write_bytes(b"binary")
    license_path = tmp_path / "LICENSE"
    license_path.write_bytes(b"MIT\n")
    options = {"--version": "0.1.0", "--target": "x86_64-unknown-linux-gnu"}
    options[flag] = value
    args = ["--binary", str(binary), "--license", str(license_path)]
    for name, option in options.items():
        args += [name, option]
    args += ["--mtime", "1700000000", "--out-dir", str(tmp_path / "dist")]
    result = run_script("pack", *args)
    assert result.returncode == 1
    assert message in result.stderr
    assert not (tmp_path / "dist").exists()


def test_local_release_runs_every_check() -> None:
    """agent-rs/local-release.json drives agent-rs/scripts/local_release.py (no
    CI release workflow): the old workflow's checks, floor, tag and commit."""
    config = json.loads(
        (REPO / "agent-rs" / "local-release.json").read_text(encoding="utf-8")
    )
    assert config["github_repository"] == "ephes/graphyard"
    assert config["binary"] == "graphyard-agent"
    assert config["tag_prefix"] == "agent-rs-v"
    assert config["target"] == "x86_64-unknown-linux-gnu"
    assert config["mode"] == "linux-container"
    assert config["glibc_floor"] == "2.35"
    assert config["commit_env"] == "GRAPHYARD_AGENT_GIT_COMMIT"
    assert config["checks"] == [
        "cargo fmt --all --check",
        "cargo clippy --workspace --all-targets --locked -- -D warnings",
        "cargo test --workspace --locked",
    ]
    # The old workflow's fixtures job, now on the host before the build.
    assert config["host_checks"] == [
        [
            "uv",
            "run",
            "--frozen",
            "pytest",
            "-q",
            "tests/test_agent_rs_fixtures.py",
            "tests/test_agent_rs_release_checks.py",
            "tests/test_local_release.py",
        ]
    ]
    assert not (REPO / ".github" / "workflows" / "agent-rs-release.yml").exists()
