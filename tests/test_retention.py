from __future__ import annotations

from datetime import datetime, timezone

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