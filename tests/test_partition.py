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


def test_day_start_ms_for_timestamp_s_boundaries() -> None:
    from collector.partition import day_start_ms_for_timestamp_s

    assert day_start_ms_for_timestamp_s(DAY_START_S) == DAY_START_MS
    assert day_start_ms_for_timestamp_s(DAY_START_S + 86_399) == DAY_START_MS
    assert day_start_ms_for_timestamp_s(DAY_START_S + 86_400) == DAY_START_MS + DAY_MS
    for bad in (0, -1, True, 1.5, "1"):
        with pytest.raises(ValueError):
            day_start_ms_for_timestamp_s(bad)


def test_read_daily_partition_rejects_row_count_and_schema_drift(
    tmp_path: Path,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from collector.partition import parquet_schema_for

    bars = (_bar(0), _bar(60))
    part = write_daily_partition(
        tmp_path / "a",
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        bars=bars,
    )

    def read(expected=None):
        return read_daily_partition(
            part.local_path,
            policy=BTC_POLICY,
            interval_ms=60_000,
            partition_start_ms=DAY_START_MS,
            expected_row_count=expected,
        )

    assert read() == bars
    assert read(2) == bars
    with pytest.raises(ValueError, match="row_count mismatch"):
        read(3)
    for bad in (True, -1, 1.5):
        with pytest.raises(ValueError, match="expected_row_count"):
            read(bad)

    # Metadata binding (base/market/source_interval_ms) is part of the schema.
    table = pq.read_table(part.local_path)
    pq.write_table(
        pa.Table.from_arrays(
            table.columns, schema=parquet_schema_for(BTC_POLICY, 15_000)
        ),
        part.local_path,
    )
    with pytest.raises(ValueError, match="Parquet schema mismatch"):
        read()


def test_read_daily_partition_rejects_misaligned_and_foreign_day_bars(
    tmp_path: Path,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from collector.partition import parquet_schema_for

    schema = parquet_schema_for(BTC_POLICY, 60_000)
    for offset, message in ((5, "does not align"), (DAY_MS // 1_000, "outside UTC day")):
        path = tmp_path / f"bad_{offset}.parquet"
        pq.write_table(
            pa.table(
                {
                    "ts_utc": pa.array([DAY_START_S + offset], type=pa.int64()),
                    "open": pa.array([100.0]),
                    "high": pa.array([101.0]),
                    "low": pa.array([99.0]),
                    "close": pa.array([100.0]),
                },
                schema=schema,
            ),
            path,
        )
        with pytest.raises(ValueError, match=message):
            read_daily_partition(
                path,
                policy=BTC_POLICY,
                interval_ms=60_000,
                partition_start_ms=DAY_START_MS,
            )