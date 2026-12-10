"""Failure evidence must remain useful without echoing credentials or peer output."""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

scripts = Path(__file__).resolve().parents[1] / "scripts"
spec = importlib.util.spec_from_file_location(
    "inventory_sender_probe", scripts / "inventory_sender_probe.py"
)
assert spec is not None and spec.loader is not None
probe = importlib.util.module_from_spec(spec)
sys.path.insert(0, str(scripts))
try:
    spec.loader.exec_module(probe)
finally:
    sys.path.pop(0)


def test_failed_exit_retains_safe_authored_diagnostic():
    completed = subprocess.CompletedProcess([], 2, "private stdout", "private stderr")
    with pytest.raises(probe.ProbeFailure) as error:
        probe.checked_sender_result(completed, 0, "synthetic-secret")
    assert probe.failure_description(error.value) == "Unexpected sender exit code 2"


def test_credential_leak_is_checked_before_exit_code():
    completed = subprocess.CompletedProcess([], 2, "synthetic-secret", "")
    with pytest.raises(probe.ProbeFailure) as error:
        probe.checked_sender_result(completed, 0, "synthetic-secret")
    assert probe.failure_description(error.value) == "Credential leaked"


def test_untrusted_exception_text_is_not_reflected():
    assert (
        probe.failure_description(ValueError("private exception content"))
        == "ValueError"
    )


@pytest.mark.parametrize(
    "stdout,stderr", [("synthetic-secret", ""), ("", "synthetic-secret")]
)
def test_secret_in_either_stream_fails(stdout, stderr):
    completed = subprocess.CompletedProcess([], 0, stdout, stderr)
    with pytest.raises(probe.ProbeFailure, match="Credential leaked"):
        probe.checked_sender_result(completed, 0, "synthetic-secret")


def test_successful_result_is_parsed():
    completed = subprocess.CompletedProcess([], 0, '{"reports":[]}', "")
    assert probe.checked_sender_result(completed, 0, "synthetic-secret") == {
        "reports": []
    }


def ops_deploy_checkout(tmp_path):
    checkout = tmp_path / "ops-deploy"
    files = checkout / probe.OPS_DEPLOY_SENDER
    files.mkdir(parents=True)
    for name in probe.SENDER_MODULES:
        (files / f"{name}.py.txt").write_text(f"NAME = {name!r}\n")
    return checkout


def test_ops_deploy_sources_are_staged_as_private_modules(tmp_path):
    checkout = ops_deploy_checkout(tmp_path)
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    args = SimpleNamespace(library=None, ops_deploy=checkout)
    staged = probe.sender_files(args, root)
    assert staged == root / "sender"
    assert staged.stat().st_mode & 0o777 == 0o700
    assert sorted(path.name for path in staged.iterdir()) == sorted(
        f"{name}.py" for name in probe.SENDER_MODULES
    )
    source = checkout / probe.OPS_DEPLOY_SENDER
    for name in probe.SENDER_MODULES:
        assert (staged / f"{name}.py").read_bytes() == (
            source / f"{name}.py.txt"
        ).read_bytes()


def test_incomplete_ops_deploy_source_stages_nothing(tmp_path):
    checkout = ops_deploy_checkout(tmp_path)
    (checkout / probe.OPS_DEPLOY_SENDER / "outbox.py.txt").unlink()
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    args = SimpleNamespace(library=None, ops_deploy=checkout)
    with pytest.raises(probe.ProbeFailure, match="Direct sender source required"):
        probe.sender_files(args, root)
    assert not (root / "sender").exists()


def test_library_option_still_runs_the_role_files_in_place(tmp_path):
    files = tmp_path / "library/roles/software_estate/files"
    files.mkdir(parents=True)
    for name in probe.SENDER_MODULES:
        (files / f"{name}.py").touch()
    args = SimpleNamespace(library=tmp_path / "library", ops_deploy=None)
    assert probe.sender_files(args, tmp_path / "artifacts") == files.resolve()
    (files / "outbox.py").unlink()
    with pytest.raises(probe.ProbeFailure, match="Direct sender source required"):
        probe.sender_files(args, tmp_path / "artifacts")


def test_ops_deploy_and_library_are_exclusive(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        ["probe", "--ops-deploy", str(tmp_path), "--library", str(tmp_path)],
    )
    with pytest.raises(SystemExit) as exit_:
        probe.main()
    assert exit_.value.code == 2
    assert "not allowed with argument" in capsys.readouterr().err


def test_main_failure_uses_tested_diagnostic_helper(tmp_path, monkeypatch):
    checkout = ops_deploy_checkout(tmp_path)
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    monkeypatch.setattr(sys, "argv", ["probe", "--ops-deploy", str(checkout)])
    monkeypatch.setitem(sys.modules, "emit", SimpleNamespace())
    monkeypatch.setattr(probe.tempfile, "mkdtemp", lambda *args, **kwargs: str(root))
    monkeypatch.setattr(
        probe, "configure", Mock(side_effect=probe.ProbeFailure("Database isolation"))
    )
    diagnostic = Mock(wraps=probe.failure_description)
    monkeypatch.setattr(probe, "failure_description", diagnostic)
    assert probe.main() == 1
    diagnostic.assert_called_once()
    result = json.loads((root / "result.json").read_text())
    assert result["error"] == "Database isolation"


def test_missing_sender_source_is_recorded_as_failure(tmp_path, monkeypatch):
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    monkeypatch.setattr(
        sys, "argv", ["probe", "--ops-deploy", str(tmp_path / "missing")]
    )
    monkeypatch.setattr(probe.tempfile, "mkdtemp", lambda *args, **kwargs: str(root))
    configure = Mock()
    monkeypatch.setattr(probe, "configure", configure)
    assert probe.main() == 1
    configure.assert_not_called()
    result = json.loads((root / "result.json").read_text())
    assert result["error"] == "Direct sender source required"
