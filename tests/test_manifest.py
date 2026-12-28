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