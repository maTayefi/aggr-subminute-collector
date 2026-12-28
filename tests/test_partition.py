from __future__ import annotations

from pathlib import Path

import pytest

from collector.market_policy import BTC_POLICY, DAY_MS
from collector.models import OhlcBar
from collector.partition import (
    merge_partition_bars,
    partition_data_path,
    read_daily_partition,
    write_daily_partition,
)

DAY_START_MS = 1_786_492_800_000  # 2026-08-12T00:00:00Z
DAY_START_S = DAY_START_MS // 1_000


def _bar(offset_s: int = 0, close: float = 101.0) -> OhlcBar:
    return OhlcBar(
        ts_utc_seconds=DAY_START_S + offset_s,
        open=100.0,
        high=max(102.0, close),
        low=min(99.0, close),
        close=close,
    )


def test_daily_paths_per_timeframe() -> None:
    assert (
        partition_data_path("btc", 5_000, DAY_START_MS)
        == "ohlc/BTC/5000/2026/08/12.parquet"
    )
    assert (
        partition_data_path("eth", 60_000, DAY_START_MS)
        == "ohlc/ETH/60000/2026/08/12.parquet"
    )


def test_write_and_read_round_trip_and_determinism(tmp_path: Path) -> None:
    bars = (_bar(0), _bar(60, close=105.0))
    a = write_daily_partition(
        tmp_path / "a",
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        bars=bars,
    )
    b = write_daily_partition(
        tmp_path / "b",
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        bars=bars,
    )
    assert a.data_sha256 == b.data_sha256
    assert a.row_count == 2
    assert (
        read_daily_partition(
            a.local_path,
            policy=BTC_POLICY,
            interval_ms=60_000,
            partition_start_ms=DAY_START_MS,
            expected_row_count=2,
        )
        == bars
    )


def test_merge_authoritative_refetch_and_boundary_rejection() -> None:
    old = _bar(0, close=101.0)
    new = _bar(0, close=103.0)
    merged, dups = merge_partition_bars(
        (old,),
        (new,),
        interval_ms=15_000,
        partition_start_ms=DAY_START_MS,
        replace_existing_conflicts=True,
    )
    assert merged == (new,) and dups == 0

    with pytest.raises(ValueError, match="Conflicting incoming"):
        merge_partition_bars(
            (),
            (old, new),
            interval_ms=15_000,
            partition_start_ms=DAY_START_MS,
            replace_existing_conflicts=True,
        )
    with pytest.raises(ValueError, match="outside UTC day"):
        merge_partition_bars(
            (),
            (_bar(DAY_MS // 1_000),),
            interval_ms=15_000,
            partition_start_ms=DAY_START_MS,
        )