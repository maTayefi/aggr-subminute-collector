from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import SecretStr

from collector.cli import _window_from_args, inclusive_collection_window
from collector.config import CollectorSettings


def test_inclusive_manual_range_uses_grid_interval() -> None:
    w_5s = inclusive_collection_window(
        "2026-08-12 13:00:00",
        "2026-08-12 13:00:10",
        tz_name="Asia/Tehran",
        interval_ms=5_000,
    )
    assert w_5s.from_ms == int(
        datetime(2026, 8, 12, 9, 30, 0, tzinfo=timezone.utc).timestamp() * 1_000
    )
    assert w_5s.duration_ms == 15_000

    w_1m = inclusive_collection_window(
        "2026-08-12 13:00:00",
        "2026-08-12 13:01:00",
        tz_name="Asia/Tehran",
        interval_ms=60_000,
    )
    assert w_1m.duration_ms == 120_000


def test_manual_alignment_and_retention_guards(tmp_path) -> None:
    settings = CollectorSettings(
        _env_file=None,
        hf_token=SecretStr("t"),
        work_dir=tmp_path / "w",
    )
    bad_align = argparse.Namespace(
        start="2026-08-12 13:00:05", end="2026-08-12 13:01:00", timezone="UTC"
    )
    with pytest.raises(ValueError, match="align to 60s"):
        _window_from_args(bad_align, settings, (5_000, 60_000))

    expired = argparse.Namespace(
        start="2020-01-01 00:00:00", end="2020-01-01 00:01:00", timezone="UTC"
    )
    with pytest.raises(ValueError, match="expired"):
        _window_from_args(expired, settings, (60_000,))

    recent_start = (datetime.now(timezone.utc) - timedelta(hours=2)).replace(
        second=0, microsecond=0
    )
    recent_end = recent_start + timedelta(minutes=1)
    ok_args = argparse.Namespace(
        start=recent_start.strftime("%Y-%m-%d %H:%M:%S"),
        end=recent_end.strftime("%Y-%m-%d %H:%M:%S"),
        timezone="UTC",
    )
    window = _window_from_args(ok_args, settings, (5_000, 15_000, 60_000))
    assert window is not None and window.duration_ms == 120_000