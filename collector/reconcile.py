"""UTC-day partition reconciliation skipping unchanged Parquet and manifests."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from collector.hf_store import HuggingFaceArchiveStore
from collector.manifest import (
    PartitionManifest,
    TimeRange,
    build_partition_manifest,
    observed_slot_ranges_from_bars,
    partition_manifest_path,
    read_partition_manifest,
    write_partition_manifest,
)
from collector.market_policy import MarketPolicy, validate_interval_ms
from collector.models import OhlcBar
from collector.partition import (
    merge_partition_bars,
    partition_data_path,
    read_daily_partition,
    require_day_start_ms,
    write_daily_partition,
)


@dataclass(frozen=True, slots=True)
class ReconciledDailyPartition:
    """One reconciled UTC-day object pair (with skip flags for unchanged bytes)."""

    base: str
    interval_ms: int
    partition_start_ms: int
    data_file: str
    manifest_file: str
    data_local_path: Path | None
    manifest_local_path: Path | None
    manifest: PartitionManifest
    parquet_changed: bool
    manifest_changed: bool
    existing_manifest_found: bool
    existing_row_count: int
    incoming_row_count: int
    exact_duplicates_dropped: int
    newest_observed_ts_s: int | None


def _load_existing_remote_partition(
    store: HuggingFaceArchiveStore,
    *,
    policy: MarketPolicy,
    interval_ms: int,
    partition_start_ms: int,
    remote_revision: str,
) -> tuple[
    tuple[OhlcBar, ...],
    tuple[OhlcBar, ...],
    tuple[TimeRange, ...],
    PartitionManifest | None,
]:
    manifest_file = partition_manifest_path(
        policy.base, interval_ms, partition_start_ms
    )
    manifest_object = store.download_optional(
        manifest_file,
        force_download=True,
        revision=remote_revision,
    )
    if manifest_object is None:
        return (), (), (), None

    manifest = read_partition_manifest(
        manifest_object.local_path,
        policy=policy,
        interval_ms=interval_ms,
        partition_start_ms=partition_start_ms,
    )
    data_object = store.require_download(
        manifest.data_file,
        force_download=True,
        revision=remote_revision,
    )
    if data_object.sha256 != manifest.data_sha256:
        raise RuntimeError(
            f"Existing remote SHA-256 mismatch for {manifest.data_file!r}: "
            f"manifest={manifest.data_sha256}, remote={data_object.sha256}"
        )

    raw_bars = read_daily_partition(
        data_object.local_path,
        policy=policy,
        interval_ms=interval_ms,
        partition_start_ms=partition_start_ms,
        expected_row_count=manifest.row_count,
    )
    actual_observed = observed_slot_ranges_from_bars(raw_bars, interval_ms=interval_ms)
    if actual_observed != manifest.observed_slot_ranges:
        raise ValueError(
            f"Existing manifest observed_slot_ranges disagrees with Parquet "
            f"for {manifest.data_file!r}"
        )

    trusted_bars = tuple(
        bar
        for bar in raw_bars
        if any(
            covered.start_ms <= bar.ts_utc_seconds * 1_000 < covered.end_ms
            for covered in manifest.successful_query_ranges
        )
    )
    return raw_bars, trusted_bars, manifest.successful_query_ranges, manifest


def reconcile_daily_partition(
    store: HuggingFaceArchiveStore,
    staging_root: Path,
    *,
    policy: MarketPolicy,
    interval_ms: int,
    partition_start_ms: int,
    incoming_bars: Iterable[OhlcBar],
    fetched_query_ranges: Iterable[TimeRange],
    remote_revision: str,
) -> ReconciledDailyPartition:
    """Merge incoming bars with trusted archive state, skipping unchanged writes."""
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)
    incoming = tuple(incoming_bars)

    raw_existing, trusted_existing, existing_queries, existing_manifest = (
        _load_existing_remote_partition(
            store,
            policy=policy,
            interval_ms=interval,
            partition_start_ms=day_ms,
            remote_revision=remote_revision,
        )
    )

    merged, duplicates = merge_partition_bars(
        trusted_existing,
        incoming,
        interval_ms=interval,
        partition_start_ms=day_ms,
        replace_existing_conflicts=True,
    )

    data_file = partition_data_path(policy.base, interval, day_ms)
    manifest_file = partition_manifest_path(policy.base, interval, day_ms)

    if existing_manifest is not None and merged == raw_existing:
        parquet_changed = False
        data_local_path: Path | None = None
        data_sha256 = existing_manifest.data_sha256
    else:
        parquet_changed = True
        written = write_daily_partition(
            staging_root,
            policy=policy,
            interval_ms=interval,
            partition_start_ms=day_ms,
            bars=merged,
        )
        data_local_path = written.local_path
        data_sha256 = written.data_sha256

    manifest = build_partition_manifest(
        policy=policy,
        interval_ms=interval,
        partition_start_ms=day_ms,
        data_sha256=data_sha256,
        bars=merged,
        successful_query_ranges=(*existing_queries, *tuple(fetched_query_ranges)),
    )

    if (
        not parquet_changed
        and existing_manifest is not None
        and manifest.to_bytes() == existing_manifest.to_bytes()
    ):
        manifest_changed = False
        manifest_local_path: Path | None = None
    else:
        manifest_changed = True
        manifest_local_path = write_partition_manifest(staging_root, manifest)
        if manifest_local_path.relative_to(staging_root).as_posix() != manifest_file:
            raise RuntimeError("Prepared manifest path is inconsistent")

    return ReconciledDailyPartition(
        base=policy.base,
        interval_ms=interval,
        partition_start_ms=day_ms,
        data_file=data_file,
        manifest_file=manifest_file,
        data_local_path=data_local_path,
        manifest_local_path=manifest_local_path,
        manifest=manifest,
        parquet_changed=parquet_changed,
        manifest_changed=manifest_changed,
        existing_manifest_found=existing_manifest is not None,
        existing_row_count=len(trusted_existing),
        incoming_row_count=len(incoming),
        exact_duplicates_dropped=duplicates,
        newest_observed_ts_s=merged[-1].ts_utc_seconds if merged else None,
    )