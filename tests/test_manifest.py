from __future__ import annotations

import json
from pathlib import Path

import pytest

from collector.manifest import (
    TimeRange,
    build_partition_manifest,
    observed_slot_ranges_from_bars,
    partition_manifest_path,
    read_partition_manifest,
    write_partition_manifest,
)
from collector.market_policy import BTC_POLICY, PARTITION_MANIFEST_SCHEMA
from collector.partition import write_daily_partition
from tests.test_partition import DAY_START_MS, _bar
from collector.manifest import normalize_time_ranges


def test_manifest_tracks_query_and_observed_slots_separately(tmp_path: Path) -> None:
    # Bar at 00:00 and 00:02 (hole at 00:01) inside a full [00:00, 00:05) query.
    bars = (_bar(0), _bar(120))
    part = write_daily_partition(
        tmp_path,
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        bars=bars,
    )
    manifest = build_partition_manifest(
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        data_sha256=part.data_sha256,
        bars=bars,
        successful_query_ranges=(TimeRange(DAY_START_MS, DAY_START_MS + 300_000),),
    )
    assert manifest.schema == PARTITION_MANIFEST_SCHEMA
    assert manifest.observed_slot_count == 2
    assert manifest.observed_slot_ranges == (
        TimeRange(DAY_START_MS, DAY_START_MS + 60_000),
        TimeRange(DAY_START_MS + 120_000, DAY_START_MS + 180_000),
    )
    path = write_partition_manifest(tmp_path, manifest)
    assert (
        partition_manifest_path("BTC", 60_000, DAY_START_MS)
        == "coverage/BTC/60000/2026/08/12.json"
    )
    loaded = read_partition_manifest(
        path,
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
    )
    assert loaded == manifest

    # Mutate observed_slot_count -> must fail closed.
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["observed_slot_count"] = 3
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="mismatch"):
        read_partition_manifest(
            path,
            policy=BTC_POLICY,
            interval_ms=60_000,
            partition_start_ms=DAY_START_MS,
        )

    assert observed_slot_ranges_from_bars((_bar(0), _bar(60)), interval_ms=60_000) == (
        TimeRange(DAY_START_MS, DAY_START_MS + 120_000),
    )


def test_read_partition_manifest_rejects_identity_and_canonicality_mutations(
    tmp_path: Path,
) -> None:
    """Only one field mutation was locked before. Every identity, digest,
    count, timestamp and canonical-range rule must fail closed."""
    bars = (_bar(0), _bar(120))
    part = write_daily_partition(
        tmp_path / "data",
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        bars=bars,
    )
    manifest = build_partition_manifest(
        policy=BTC_POLICY,
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        data_sha256=part.data_sha256,
        bars=bars,
        successful_query_ranges=(TimeRange(DAY_START_MS, DAY_START_MS + 300_000),),
    )
    path = write_partition_manifest(tmp_path / "coverage", manifest)
    original = json.loads(path.read_text(encoding="utf-8"))

    def read():
        return read_partition_manifest(
            path,
            policy=BTC_POLICY,
            interval_ms=60_000,
            partition_start_ms=DAY_START_MS,
        )

    assert read() == manifest

    mutations = (
        {"schema": "binance_ohlc_partition.v2"},
        {"base": "ETH"},
        {"market": "BINANCE_FUTURES:ethusdt"},
        {"source_interval_ms": 15_000},
        {"data_file": "ohlc/BTC/60000/2026-08-13.parquet"},
        {"data_sha256": "A" * 64},
        {"data_sha256": "a" * 63},
        {"row_count": 3},
        {"observed_slot_count": 3},
        {"row_count": True},
        {"row_count": 1_441, "observed_slot_count": 1_441},  # daily cap is 1440
        {"market_completeness": "complete"},
        {"extra_field": 1},
        {"partition_start_utc": "2026-08-13T00:00:00+00:00"},
        {"partition_end_utc": "2026-08-14T00:00:00+00:00"},
        {"partition_start_utc": "2026-08-12T00:00:30+00:00"},
        {"partition_start_utc": "2026-08-12T00:00:00.500000+00:00"},
        {"observed_slot_ranges": [original["observed_slot_ranges"][0]]},
        {"observed_slot_ranges": list(reversed(original["observed_slot_ranges"]))},
        {
            # Adjacent runs must have been compressed into one.
            "observed_slot_ranges": [
                ["2026-08-12T00:00:00+00:00", "2026-08-12T00:01:00+00:00"],
                ["2026-08-12T00:01:00+00:00", "2026-08-12T00:02:00+00:00"],
            ]
        },
        {
            "successful_query_ranges": [
                ["2026-08-11T23:59:00+00:00", "2026-08-12T00:01:00+00:00"]
            ]
        },
    )
    for change in mutations:
        path.write_text(json.dumps({**original, **change}), encoding="utf-8")
        with pytest.raises(ValueError):
            read()

    # Duplicate keys and non-finite constants are refused before any field check.
    path.write_text('{"schema":"a","schema":"b"}', encoding="utf-8")
    with pytest.raises(ValueError):
        read()
    path.write_text('{"row_count": NaN}', encoding="utf-8")
    with pytest.raises(ValueError):
        read()

    path.write_text(json.dumps(original), encoding="utf-8")
    assert read() == manifest


def test_time_range_and_normalization_degenerate_contracts() -> None:
    day_end = DAY_START_MS + 86_400_000
    common = dict(
        interval_ms=60_000,
        partition_start_ms=DAY_START_MS,
        partition_end_ms=day_end,
    )

    assert observed_slot_ranges_from_bars((), interval_ms=60_000) == ()
    assert observed_slot_ranges_from_bars((_bar(0),), interval_ms=60_000) == (
        TimeRange(DAY_START_MS, DAY_START_MS + 60_000),
    )
    assert normalize_time_ranges((), **common) == ()

    for bad in (
        (0, 60_000),
        (-60_000, 60_000),
        (60_000, 60_000),
        (120_000, 60_000),
        (True, 60_000),
        (60_000, True),
        (1.5, 60_000),
        (60_000, 120_000.0),
    ):
        with pytest.raises(ValueError):
            TimeRange(*bad)

    # A run entirely before the day is clipped away, never extended into it.
    assert (
        normalize_time_ranges(
            (TimeRange(DAY_START_MS - 120_000, DAY_START_MS),), **common
        )
        == ()
    )
    with pytest.raises(ValueError, match="align"):
        normalize_time_ranges(
            (TimeRange(DAY_START_MS + 1_000, DAY_START_MS + 61_000),), **common
        )
    with pytest.raises(TypeError):
        normalize_time_ranges((object(),), **common)


def test_normalize_time_ranges_clips_sorts_and_merges() -> None:
    day = DAY_START_MS
    day_end = day + 86_400_000
    merged = normalize_time_ranges(
        [
            TimeRange(day + 120_000, day + 180_000),
            TimeRange(day, day + 60_000),
            TimeRange(day + 60_000, day + 120_000),
        ],
        interval_ms=60_000,
        partition_start_ms=day,
        partition_end_ms=day_end,
    )
    assert merged == (TimeRange(day, day + 180_000),)
    clipped = normalize_time_ranges(
        [TimeRange(day + 86_340_000, day_end + 60_000)],
        interval_ms=60_000,
        partition_start_ms=day,
        partition_end_ms=day_end,
    )
    assert clipped == (TimeRange(day + 86_340_000, day_end),)


def test_observed_slot_ranges_rejects_unsorted_bars() -> None:
    with pytest.raises(ValueError, match="sorted and unique"):
        observed_slot_ranges_from_bars((_bar(120), _bar(0)), interval_ms=60_000)