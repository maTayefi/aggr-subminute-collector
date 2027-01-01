"""UTC-day reconciliation: provenance trust, skip flags, and fail-closed integrity."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from collector.hf_store import RemoteObject, sha256_file
from collector.manifest import (
    TimeRange,
    build_partition_manifest,
    partition_manifest_path,
    write_partition_manifest,
)
from collector.market_policy import BTC_POLICY
from collector.partition import (
    partition_data_path,
    read_daily_partition,
    write_daily_partition,
)
from collector.reconcile import reconcile_daily_partition
from tests.test_partition import DAY_START_MS, _bar

INTERVAL_MS = 60_000
REVISION = "fixture-revision"


class _ReadOnlyStore:
    """Reconciliation only reads remote objects; nothing here mutates them."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def download_optional(
        self, path_in_repo: str, *, force_download: bool = True, revision=None
    ):
        _ = force_download, revision
        path = self.root / path_in_repo
        if not path.is_file():
            return None
        return RemoteObject(
            path_in_repo=path_in_repo,
            local_path=path,
            size_bytes=path.stat().st_size,
            sha256=sha256_file(path),
        )

    def require_download(
        self, path_in_repo: str, *, force_download: bool = True, revision=None
    ):
        obj = self.download_optional(
            path_in_repo, force_download=force_download, revision=revision
        )
        if obj is None:
            raise FileNotFoundError(path_in_repo)
        return obj


def _seed_remote(root: Path, bars, query_ranges):
    part = write_daily_partition(
        root,
        policy=BTC_POLICY,
        interval_ms=INTERVAL_MS,
        partition_start_ms=DAY_START_MS,
        bars=bars,
    )
    manifest = build_partition_manifest(
        policy=BTC_POLICY,
        interval_ms=INTERVAL_MS,
        partition_start_ms=DAY_START_MS,
        data_sha256=part.data_sha256,
        bars=bars,
        successful_query_ranges=query_ranges,
    )
    write_partition_manifest(root, manifest)
    return part, manifest


def _reconcile(store, staging: Path, incoming, query_ranges):
    return reconcile_daily_partition(
        store,
        staging,
        policy=BTC_POLICY,
        interval_ms=INTERVAL_MS,
        partition_start_ms=DAY_START_MS,
        incoming_bars=incoming,
        fetched_query_ranges=query_ranges,
        remote_revision=REVISION,
    )


def _staged_bars(result):
    return read_daily_partition(
        result.data_local_path,
        policy=BTC_POLICY,
        interval_ms=INTERVAL_MS,
        partition_start_ms=DAY_START_MS,
    )


def test_first_reconciliation_stages_both_objects_and_records_provenance(
    tmp_path: Path,
) -> None:
    staging = tmp_path / "staging"
    query = (TimeRange(DAY_START_MS, DAY_START_MS + 300_000),)
    result = _reconcile(
        _ReadOnlyStore(tmp_path / "remote"), staging, (_bar(0), _bar(120)), query
    )
    assert result.existing_manifest_found is False
    assert result.existing_row_count == 0
    assert result.incoming_row_count == 2
    assert result.exact_duplicates_dropped == 0
    assert result.parquet_changed is True
    assert result.manifest_changed is True
    assert result.data_local_path is not None
    assert result.manifest_local_path is not None
    assert result.data_local_path.relative_to(staging).as_posix() == result.data_file
    assert (
        result.manifest_local_path.relative_to(staging).as_posix()
        == result.manifest_file
    )
    assert result.data_file == partition_data_path("BTC", INTERVAL_MS, DAY_START_MS)
    assert result.manifest_file == partition_manifest_path(
        "BTC", INTERVAL_MS, DAY_START_MS
    )
    assert result.manifest.row_count == 2
    assert result.manifest.observed_slot_count == 2
    assert result.manifest.successful_query_ranges == query
    assert result.newest_observed_ts_s == DAY_START_MS // 1_000 + 120


def test_unchanged_rerun_skips_both_writes(tmp_path: Path) -> None:
    remote = tmp_path / "remote"
    bars = (_bar(0), _bar(120))
    query = (TimeRange(DAY_START_MS, DAY_START_MS + 300_000),)
    part, _manifest = _seed_remote(remote, bars, query)
    result = _reconcile(
        _ReadOnlyStore(remote), tmp_path / "staging", bars, query
    )
    assert result.existing_manifest_found is True
    assert result.existing_row_count == 2
    assert result.parquet_changed is False
    assert result.manifest_changed is False
    assert result.data_local_path is None
    assert result.manifest_local_path is None
    # Both incoming rows are exact duplicates of trusted archive state.
    assert result.exact_duplicates_dropped == 2
    assert result.manifest.data_sha256 == part.data_sha256


def test_refetch_replaces_conflicts_and_preserves_absent_older_bars(
    tmp_path: Path,
) -> None:
    remote = tmp_path / "remote"
    old = (_bar(0, close=101.0), _bar(60, close=101.0))
    _seed_remote(
        remote, old, (TimeRange(DAY_START_MS, DAY_START_MS + 120_000),)
    )
    result = _reconcile(
        _ReadOnlyStore(remote),
        tmp_path / "staging",
        (_bar(0, close=105.0),),
        (TimeRange(DAY_START_MS, DAY_START_MS + 60_000),),
    )
    assert result.existing_row_count == 2
    assert result.exact_duplicates_dropped == 0
    assert result.parquet_changed is True
    assert result.manifest.row_count == 2
    # Query provenance is the union of existing and freshly fetched spans.
    assert result.manifest.successful_query_ranges == (
        TimeRange(DAY_START_MS, DAY_START_MS + 120_000),
    )
    assert [bar.close for bar in _staged_bars(result)] == [105.0, 101.0]


def test_rows_outside_successful_query_provenance_are_not_trusted(
    tmp_path: Path,
) -> None:
    """A row present in Parquet but outside successful_query_ranges must not
    be carried forward as trusted state, so a refetch may replace it."""
    remote = tmp_path / "remote"
    bars = (_bar(0, close=101.0), _bar(120, close=101.0))
    _seed_remote(
        remote, bars, (TimeRange(DAY_START_MS, DAY_START_MS + 60_000),)
    )
    result = _reconcile(
        _ReadOnlyStore(remote),
        tmp_path / "staging",
        (_bar(120, close=107.0),),
        (TimeRange(DAY_START_MS + 120_000, DAY_START_MS + 180_000),),
    )
    assert result.existing_row_count == 1  # only the trusted 00:00 row
    assert result.parquet_changed is True
    assert result.manifest.row_count == 2
    assert [bar.close for bar in _staged_bars(result)] == [101.0, 107.0]
    assert result.manifest.successful_query_ranges == (
        TimeRange(DAY_START_MS, DAY_START_MS + 60_000),
        TimeRange(DAY_START_MS + 120_000, DAY_START_MS + 180_000),
    )


@pytest.mark.parametrize("corruption", ["parquet_bytes", "observed_ranges"])
def test_existing_remote_integrity_failures_are_not_silently_rebuilt(
    tmp_path: Path, corruption: str
) -> None:
    remote = tmp_path / "remote"
    bars = (_bar(0), _bar(120))
    part, _manifest = _seed_remote(
        remote, bars, (TimeRange(DAY_START_MS, DAY_START_MS + 300_000),)
    )
    if corruption == "parquet_bytes":
        part.local_path.write_bytes(b"tampered parquet bytes")
        expected_type, message = RuntimeError, "Existing remote SHA-256 mismatch"
    else:
        from datetime import datetime, timedelta

        path = remote / partition_manifest_path("BTC", INTERVAL_MS, DAY_START_MS)
        payload = json.loads(path.read_text(encoding="utf-8"))
        runs = payload["observed_slot_ranges"]

        def shift(iso: str) -> str:
            moved = datetime.fromisoformat(iso) + timedelta(
                milliseconds=INTERVAL_MS
            )
            return moved.isoformat(timespec="seconds")

        # Move every run one slot later. The manifest stays internally
        # consistent (same slot count, still sorted/non-adjacent/in-day),
        # so the failure must come from the Parquet cross-check.
        payload["observed_slot_ranges"] = [
            [shift(start), shift(end)] for start, end in runs
        ]
        path.write_text(json.dumps(payload), encoding="utf-8")
        expected_type, message = (
            ValueError,
            "observed_slot_ranges disagrees with Parquet",
        )
    with pytest.raises(expected_type, match=message):
        _reconcile(
            _ReadOnlyStore(remote),
            tmp_path / "staging",
            (_bar(180),),
            (TimeRange(DAY_START_MS + 180_000, DAY_START_MS + 240_000),),
        )