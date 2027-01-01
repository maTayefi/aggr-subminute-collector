from __future__ import annotations
from datetime import datetime, timezone
import pytest
from collector.retention import archive_object_identity, plan_retention_deletions


def _day_ms(year: int, month: int, day: int) -> int:
    return int(datetime(year, month, day, tzinfo=timezone.utc).timestamp() * 1_000)


def test_identity_and_per_tf_retention_respecting_eligible_lanes() -> None:
    assert archive_object_identity("ohlc/BTC/5000/2026/08/12.parquet") == (
        _day_ms(2026, 8, 12),
        "BTC",
        5_000,
    )
    assert archive_object_identity("health/status.json") is None
    assert archive_object_identity("coverage/BTC/5000/2026/08/12.parquet") is None

    files = (
        "ohlc/BTC/5000/2026/08/01.parquet",
        "coverage/BTC/5000/2026/08/01.json",
        "ohlc/BTC/60000/2026/08/01.parquet",
        "coverage/BTC/60000/2026/08/01.json",
        "ohlc/ETH/5000/2026/08/01.parquet",
        "coverage/ETH/5000/2026/08/01.json",
        "health/status.json",
    )
    # 5s expires 2026-08-02; 1m stays alive until 2026-08-01 ends? No, cutoff earlier.
    # Also exclude ETH/5000 (simulating a degraded lane).
    planned = plan_retention_deletions(
        files,
        cutoff_ms_by_interval={
            5_000: _day_ms(2026, 8, 2),
            60_000: _day_ms(2026, 8, 1),
        },
        eligible_lanes=(("BTC", 5_000), ("BTC", 60_000)),
        max_deletions=10,
    )
    assert planned == (
        "coverage/BTC/5000/2026/08/01.json",
        "ohlc/BTC/5000/2026/08/01.parquet",
    )


def test_retention_never_splits_a_day_pair_across_budget() -> None:
    files = (
        "ohlc/BTC/5000/2026/08/01.parquet",
        "coverage/BTC/5000/2026/08/01.json",
        "ohlc/BTC/5000/2026/08/02.parquet",
        "coverage/BTC/5000/2026/08/02.json",
    )
    planned = plan_retention_deletions(
        files,
        cutoff_ms_by_interval={5_000: _day_ms(2026, 8, 3)},
        max_deletions=3,
    )
    # The odd third slot stays unused rather than splitting day 08/02's pair.
    assert planned == (
        "coverage/BTC/5000/2026/08/01.json",
        "ohlc/BTC/5000/2026/08/01.parquet",
    )


def test_retention_zero_budget_and_single_orphan() -> None:
    files = (
        "ohlc/BTC/5000/2026/08/01.parquet",
        "coverage/BTC/5000/2026/08/01.json",
    )
    assert (
        plan_retention_deletions(
            files,
            cutoff_ms_by_interval={5_000: _day_ms(2026, 8, 3)},
            max_deletions=0,
        )
        == ()
    )
    orphan = "coverage/BTC/5000/2026/08/01.json"
    assert plan_retention_deletions(
        [orphan],
        cutoff_ms_by_interval={5_000: _day_ms(2026, 8, 3)},
        max_deletions=1,
    ) == (orphan,)


def test_retention_rejects_invalid_cutoff_and_budget() -> None:
    with pytest.raises(ValueError, match="positive integer"):
        plan_retention_deletions(
            [], cutoff_ms_by_interval={5_000: 0}, max_deletions=10
        )
    with pytest.raises(ValueError, match="positive integer"):
        plan_retention_deletions(
            [], cutoff_ms_by_interval={5_000: True}, max_deletions=10
        )
    with pytest.raises(ValueError, match=r"\[0, 500\]"):
        plan_retention_deletions(
            [], cutoff_ms_by_interval={5_000: _day_ms(2026, 8, 3)}, max_deletions=501
        )


def test_archive_object_identity_rejects_invalid_paths() -> None:
    assert archive_object_identity("ohlc/BTC/5000/2026-13-40.parquet") is None
    assert archive_object_identity("ohlc/BTC/10000/2026-08-12.parquet") is None
    assert archive_object_identity("coverage/ETH/60000/2026-08-12.parquet") is None
    assert archive_object_identity("README.md") is None


def test_retention_never_plans_protected_paths_or_health_status() -> None:
    """A path being re-added in the same commit must never also be deleted."""
    from collector.manifest import partition_manifest_path
    from collector.partition import partition_data_path

    day_ms = _day_ms(2026, 8, 1)
    parquet = partition_data_path("BTC", 5_000, day_ms)
    manifest = partition_manifest_path("BTC", 5_000, day_ms)
    # Non-vacuity: retention must recognize the paths the writers produce.
    assert archive_object_identity(parquet) == (day_ms, "BTC", 5_000)
    assert archive_object_identity(manifest) == (day_ms, "BTC", 5_000)

    files = (
        parquet,
        manifest,
        partition_data_path("BTC", 60_000, day_ms),
        partition_manifest_path("BTC", 60_000, day_ms),
        partition_data_path("ETH", 5_000, day_ms),
        partition_manifest_path("ETH", 5_000, day_ms),
        "health/status.json",
        "README.md",
    )
    # The complete 08-01 day ends exactly at the 5s cutoff; 1m is still live.
    cutoffs = {5_000: _day_ms(2026, 8, 2), 60_000: _day_ms(2026, 8, 1)}
    lanes = (("BTC", 5_000), ("BTC", 60_000))

    baseline = plan_retention_deletions(
        files,
        cutoff_ms_by_interval=cutoffs,
        eligible_lanes=lanes,
        max_deletions=10,
    )
    assert baseline == (manifest, parquet)
    assert "health/status.json" not in baseline
    assert "README.md" not in baseline

    partial = plan_retention_deletions(
        files,
        cutoff_ms_by_interval=cutoffs,
        eligible_lanes=lanes,
        protected_paths=(parquet, "health/status.json"),
        max_deletions=10,
    )
    assert parquet not in partial
    assert "health/status.json" not in partial
    # Protection may be path-level or whole-partition; either is acceptable,
    # but the protected data object must never be scheduled for deletion.
    assert set(partial) <= {manifest}

    assert (
        plan_retention_deletions(
            files,
            cutoff_ms_by_interval=cutoffs,
            eligible_lanes=lanes,
            protected_paths=files,
            max_deletions=10,
        )
        == ()
    )


def test_retention_with_no_eligible_lanes_plans_nothing() -> None:
    """An empty eligible set (every lane degraded) is not the same as None."""
    from collector.manifest import partition_manifest_path
    from collector.partition import partition_data_path

    day_ms = _day_ms(2026, 8, 1)
    parquet = partition_data_path("BTC", 5_000, day_ms)
    manifest = partition_manifest_path("BTC", 5_000, day_ms)
    assert archive_object_identity(parquet) is not None
    files = (parquet, manifest)
    cutoffs = {5_000: _day_ms(2026, 8, 2)}

    assert (
        plan_retention_deletions(
            files,
            cutoff_ms_by_interval=cutoffs,
            eligible_lanes=(),
            max_deletions=10,
        )
        == ()
    )
    assert plan_retention_deletions(
        files,
        cutoff_ms_by_interval=cutoffs,
        eligible_lanes=(("BTC", 5_000),),
        max_deletions=10,
    ) == (manifest, parquet)
    # Omitting the filter entirely means "all lanes", not "no lanes".
    assert plan_retention_deletions(
        files,
        cutoff_ms_by_interval=cutoffs,
        max_deletions=10,
    ) == (manifest, parquet)