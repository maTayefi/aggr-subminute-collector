"""Deterministic UTC-day Parquet storage for Binance price-only OHLC bars."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from collector.market_policy import (
    DAY_MS,
    DAY_SECONDS,
    PARQUET_SCHEMA_VERSION,
    MarketPolicy,
    interval_seconds,
    max_rows_per_day,
    normalize_base,
    validate_interval_ms,
)
from collector.models import OhlcBar


def parquet_schema_for(policy: MarketPolicy, interval_ms: int) -> pa.Schema:
    interval = validate_interval_ms(interval_ms)
    return pa.schema(
        [
            pa.field("ts_utc", pa.int64(), nullable=False),
            pa.field("open", pa.float64(), nullable=False),
            pa.field("high", pa.float64(), nullable=False),
            pa.field("low", pa.float64(), nullable=False),
            pa.field("close", pa.float64(), nullable=False),
        ],
        metadata={
            b"schema": PARQUET_SCHEMA_VERSION.encode("ascii"),
            b"base": policy.base.encode("ascii"),
            b"market": policy.price_market.encode("ascii"),
            b"source_interval_ms": str(interval).encode("ascii"),
        },
    )


@dataclass(frozen=True, slots=True)
class DailyPartition:
    """One validated deterministic UTC-day Parquet object."""

    base: str
    interval_ms: int
    partition_start_ms: int
    partition_end_ms: int
    data_file: str
    local_path: Path
    data_sha256: str
    row_count: int
    bars: tuple[OhlcBar, ...]
    exact_duplicates_dropped: int


def require_day_start_ms(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"partition_start_ms must be an integer; got {value!r}")
    if value <= 0 or value % DAY_MS != 0:
        raise ValueError(
            f"partition_start_ms must be a positive UTC-day boundary; got {value}"
        )
    return value


def day_start_ms_for_timestamp_s(timestamp_s: int) -> int:
    if isinstance(timestamp_s, bool) or not isinstance(timestamp_s, int):
        raise ValueError(f"ts_utc_seconds must be an integer; got {timestamp_s!r}")
    if timestamp_s <= 0:
        raise ValueError(f"ts_utc_seconds must be positive; got {timestamp_s}")
    return (timestamp_s - (timestamp_s % DAY_SECONDS)) * 1_000


def partition_data_path(
    base: str,
    interval_ms: int,
    partition_start_ms: int,
) -> str:
    canonical = normalize_base(base)
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)
    timestamp = datetime.fromtimestamp(day_ms / 1_000, tz=timezone.utc)
    return f"ohlc/{canonical}/{interval}/{timestamp:%Y/%m/%d}.parquet"


def _assert_bar_owned(
    bar: OhlcBar,
    *,
    interval_ms: int,
    day_start_ms: int,
) -> None:
    if not isinstance(bar, OhlcBar):
        raise TypeError("Expected OhlcBar instance")
    step_s = interval_seconds(interval_ms)
    day_start_s = day_start_ms // 1_000
    day_end_s = day_start_s + DAY_SECONDS
    if bar.ts_utc_seconds % step_s != 0:
        raise ValueError(
            f"Bar timestamp {bar.ts_utc_seconds} does not align to {step_s}s"
        )
    if not day_start_s <= bar.ts_utc_seconds < day_end_s:
        raise ValueError(
            f"Bar timestamp {bar.ts_utc_seconds} is outside UTC day "
            f"[{day_start_s}, {day_end_s})"
        )


def merge_partition_bars(
    existing_bars: Iterable[OhlcBar],
    incoming_bars: Iterable[OhlcBar],
    *,
    interval_ms: int,
    partition_start_ms: int,
    replace_existing_conflicts: bool = False,
) -> tuple[tuple[OhlcBar, ...], int]:
    """Merge one UTC-day partition keyed by ``ts_utc_seconds``."""
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)

    unique: dict[int, OhlcBar] = {}
    incoming_seen: set[int] = set()
    duplicates = 0

    for bar in tuple(existing_bars):
        _assert_bar_owned(bar, interval_ms=interval, day_start_ms=day_ms)
        previous = unique.get(bar.ts_utc_seconds)
        if previous is None:
            unique[bar.ts_utc_seconds] = bar
        elif previous == bar:
            duplicates += 1
        else:
            raise ValueError(
                f"Conflicting existing bars at ts_utc={bar.ts_utc_seconds}"
            )

    for bar in tuple(incoming_bars):
        _assert_bar_owned(bar, interval_ms=interval, day_start_ms=day_ms)
        previous = unique.get(bar.ts_utc_seconds)
        if previous is None:
            unique[bar.ts_utc_seconds] = bar
            incoming_seen.add(bar.ts_utc_seconds)
        elif previous == bar:
            duplicates += 1
            incoming_seen.add(bar.ts_utc_seconds)
        elif bar.ts_utc_seconds in incoming_seen:
            raise ValueError(
                f"Conflicting incoming bars at ts_utc={bar.ts_utc_seconds}"
            )
        elif replace_existing_conflicts:
            unique[bar.ts_utc_seconds] = bar
            incoming_seen.add(bar.ts_utc_seconds)
        else:
            raise ValueError(
                f"Conflicting bars at ts_utc={bar.ts_utc_seconds}"
            )

    ordered = tuple(unique[ts] for ts in sorted(unique))
    if len(ordered) > max_rows_per_day(interval):
        raise ValueError("Daily partition exceeds unique slot capacity")
    return ordered, duplicates


def bars_to_arrow_table(
    bars: Iterable[OhlcBar],
    *,
    policy: MarketPolicy,
    interval_ms: int,
) -> pa.Table:
    items = tuple(bars)
    schema = parquet_schema_for(policy, interval_ms)
    return pa.table(
        {
            "ts_utc": pa.array([b.ts_utc_seconds for b in items], type=pa.int64()),
            "open": pa.array([b.open for b in items], type=pa.float64()),
            "high": pa.array([b.high for b in items], type=pa.float64()),
            "low": pa.array([b.low for b in items], type=pa.float64()),
            "close": pa.array([b.close for b in items], type=pa.float64()),
        },
        schema=schema,
    )


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _atomic_parquet_write(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=path.parent,
    )
    temp_path = Path(temp_name)
    try:
        os.close(descriptor)
        pq.write_table(
            table,
            temp_path,
            version="2.6",
            compression="zstd",
            compression_level=9,
            write_statistics=True,
            data_page_version="2.0",
            row_group_size=65_536,
        )
        with temp_path.open("r+b") as handle:
            os.fsync(handle.fileno())
        os.replace(temp_path, path)
    except BaseException as exc:
        try:
            temp_path.unlink(missing_ok=True)
        except OSError as cleanup_error:
            exc.add_note(
                f"Could not remove unpublished Parquet temporary file "
                f"{temp_path}: {cleanup_error}"
            )
        raise


def write_daily_partition(
    root: Path,
    *,
    policy: MarketPolicy,
    interval_ms: int,
    partition_start_ms: int,
    bars: Iterable[OhlcBar],
) -> DailyPartition:
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)
    merged, exact_duplicates = merge_partition_bars(
        (),
        bars,
        interval_ms=interval,
        partition_start_ms=day_ms,
    )
    data_file = partition_data_path(policy.base, interval, day_ms)
    local_path = Path(root) / data_file
    table = bars_to_arrow_table(merged, policy=policy, interval_ms=interval)
    _atomic_parquet_write(local_path, table)
    return DailyPartition(
        base=policy.base,
        interval_ms=interval,
        partition_start_ms=day_ms,
        partition_end_ms=day_ms + DAY_MS,
        data_file=data_file,
        local_path=local_path,
        data_sha256=sha256_file(local_path),
        row_count=len(merged),
        bars=merged,
        exact_duplicates_dropped=exact_duplicates,
    )


def read_daily_partition(
    path: Path,
    *,
    policy: MarketPolicy,
    interval_ms: int,
    partition_start_ms: int,
    expected_row_count: int | None = None,
) -> tuple[OhlcBar, ...]:
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)
    if expected_row_count is not None and (
        isinstance(expected_row_count, bool)
        or not isinstance(expected_row_count, int)
        or expected_row_count < 0
    ):
        raise ValueError("expected_row_count must be a nonnegative integer")

    try:
        with pq.ParquetFile(path) as parquet:
            expected_schema = parquet_schema_for(policy, interval)
            if not parquet.schema_arrow.equals(expected_schema, check_metadata=True):
                raise ValueError(
                    f"Parquet schema mismatch for {path}; expected "
                    f"{PARQUET_SCHEMA_VERSION}"
                )
            if (
                expected_row_count is not None
                and parquet.metadata.num_rows != expected_row_count
            ):
                raise ValueError(
                    f"Parquet row_count mismatch for {path}: "
                    f"manifest={expected_row_count}, "
                    f"parquet={parquet.metadata.num_rows}"
                )
            table = parquet.read()
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(f"Could not read Parquet partition {path}: {exc}") from exc

    if table.num_rows > max_rows_per_day(interval):
        raise ValueError(f"Parquet partition exceeds daily slot capacity: {path}")

    ts_col = table.column(0).to_pylist()
    open_col = table.column(1).to_pylist()
    high_col = table.column(2).to_pylist()
    low_col = table.column(3).to_pylist()
    close_col = table.column(4).to_pylist()

    raw_bars = tuple(
        OhlcBar(
            ts_utc_seconds=ts,
            open=o,
            high=h,
            low=l_,
            close=c,
        )
        for ts, o, h, l_, c in zip(
            ts_col, open_col, high_col, low_col, close_col, strict=True
        )
    )
    merged, _duplicates = merge_partition_bars(
        (),
        raw_bars,
        interval_ms=interval,
        partition_start_ms=day_ms,
    )
    return merged