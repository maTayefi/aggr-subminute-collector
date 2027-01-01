from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import pytest

from collector.work_lock import lock_work_dir


def test_cli_refuses_busy_work_dir_before_constructing_hf_store(tmp_path):
    root = Path(__file__).resolve().parents[1]
    work_dir = tmp_path / "shared"
    env = os.environ.copy()
    env["AGGR_COLLECTOR_WORK_DIR"] = str(work_dir)
    env["AGGR_COLLECTOR_HF_TOKEN"] = ""

    script = """
import collector.cli as cli

def forbidden_store(*args, **kwargs):
    raise AssertionError("busy CLI reached store construction")

cli.HuggingFaceArchiveStore = forbidden_store
raise SystemExit(cli.main(["dry-run"]))
"""

    with lock_work_dir(work_dir):
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    assert completed.returncode == 1
    assert "collector busy:" in completed.stderr
    assert "busy CLI reached store construction" not in completed.stderr


def test_work_dir_lock_releases_on_error_without_unlinking(tmp_path):
    with pytest.raises(RuntimeError, match="synthetic failure"):
        with lock_work_dir(tmp_path):
            raise RuntimeError("synthetic failure")

    assert (tmp_path / ".collector-run.lock").is_file()
    with lock_work_dir(tmp_path):
        with lock_work_dir(tmp_path / "other-run"):
            pass