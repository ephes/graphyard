"""Drift guard for the Rust agent's fixtures (agent-rs/PLAN.md 9.2).

The fixtures in ``agent-rs/fixtures`` are generated from the Python
implementation and pin the behaviour the Rust port must reproduce. A Python
change that alters any of them must regenerate the files (``just
rs-fixtures``), which then shows the Rust side what to change.

The generator runs as its own process, exactly as ``just rs-fixtures`` does:
it fixes ``PYTHONHASHSEED``, scrubs the environment and sets up Django with
the test settings, independent of this pytest process.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

GENERATOR = (
    Path(__file__).resolve().parents[1] / "agent-rs" / "fixtures" / "generate.py"
)


def _generate(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(GENERATOR), *args],
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )


def _fixture_names() -> list[str]:
    result = _generate("--list")
    assert result.returncode == 0, result.stderr
    names = result.stdout.split()
    assert "model.json" in names
    return names


@pytest.fixture(scope="module")
def checks(tmp_path_factory: pytest.TempPathFactory):
    """The plain ``--check`` and one ``--check`` over prepared copies.

    A render mostly waits (scripted timeouts and slow responses), so both run
    side by side.
    """
    root = tmp_path_factory.mktemp("fixtures")
    clean, edited, missing = (root / name for name in ("clean", "edited", "missing"))
    names = _fixture_names()
    for directory in (clean, edited, missing):
        for name in names:
            (directory / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(GENERATOR.parent / name, directory / name)
    model = edited / "model.json"
    text = model.read_text(encoding="utf-8")
    assert '"critical"' in text
    model.write_text(text.replace('"critical"', '"kritisch"', 1), encoding="utf-8")
    (missing / "model.json").unlink()
    (missing / "leftover.json").write_text("{}\n", encoding="utf-8")

    copies = [arg for path in (clean, edited, missing) for arg in ("--dir", str(path))]
    with ThreadPoolExecutor(2) as pool:
        committed = pool.submit(_generate, "--check")
        prepared = pool.submit(_generate, "--check", *copies)
    return root, committed.result(), prepared.result()


def test_committed_fixtures_match_the_python_implementation(checks) -> None:
    _, result, _ = checks
    assert result.returncode == 0, (
        "stale Rust agent fixtures: run `just rs-fixtures` and update the Rust "
        f"side to match\n{result.stderr}"
    )


def test_drift_check_detects_a_hand_edited_fixture(checks) -> None:
    root, _, result = checks
    assert result.returncode == 1
    problems = [
        line.removesuffix(" (run `just rs-fixtures`)")
        for line in result.stderr.splitlines()
        if ": stale: " in line or ": orphan: " in line
    ]
    # Nothing about the unchanged copy, and only the changed files of the others.
    assert problems == [
        f"{root / 'edited'}: stale: model.json",
        f"{root / 'missing'}: stale: model.json",
        f"{root / 'missing'}: orphan: leftover.json",
    ]
