"""Multi-timeframe, fault-isolated BTC/ETH Binance OHLC collection and publication."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import shutil
import tempfile
from typing import Any

from collector.aggr_client import AggrHistoricalClient, AggrHistoricalResponse
from collector.config import CollectorSettings
from collector.hf_store import HuggingFaceArchiveStore
from collector.manifest import TimeRange
from collector.market_policy import (
    DAY_MS,
    HEALTH_STATUS_PATH,
    HEALTH_STATUS_SCHEMA,
    SUPPORTED_BASES,
    SUPPORTED_INTERVALS_MS,
    get_market_policy,
    normalize_base,
    timeframe_label,
    validate_interval_ms,
)
from collector.models import OhlcBar
from collector.partition import day_start_ms_for_timestamp_s
from collector.reconcile import ReconciledDailyPartition, reconcile_daily_partition
from collector.retention import plan_retention_deletions

log = logging.getLogger(__name__)
_HOUR_MS = 3_600_000
LaneKey = tuple[str, int]


@dataclass(frozen=True, slots=True)
class CollectionWindow:
    from_ms: int
    to_ms: int

    @property
    def duration_ms(self) -> int:
        return self.to_ms - self.from_ms


@dataclass(frozen=True, slots=True)
class LaneOutcome:
    base: str
    interval_ms: int
    window: CollectionWindow
    status: str  # "ok" | "noop_unchanged" | "degraded"
    request_count: int
    source_row_count: int
    unique_bar_count: int
    exact_duplicates_dropped: int
    liquidation_only_rows_dropped: int
    partitions: tuple[ReconciledDailyPartition, ...]
    newest_observed_ts_s: int | None
    last_successful_query_end_ms: int | None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class PreparedCollectionRun:
    base_revision: str
    staging_root: Path
    checked_at_utc: str
    lanes: tuple[LaneOutcome, ...]
    prior_health: Mapping[str, Any]
    retention_cutoffs_ms: Mapping[int, int]

    @property
    def healthy_lanes(self) -> tuple[LaneOutcome, ...]:
        return tuple(lane for lane in self.lanes if lane.status != "degraded")

    @property
    def degraded_lanes(self) -> tuple[LaneOutcome, ...]:
        return tuple(lane for lane in self.lanes if lane.status == "degraded")


@dataclass(frozen=True, slots=True)
class PlannedCollectionPublication:
    prepared: PreparedCollectionRun
    additions: Mapping[str, Path]
    data_files: tuple[str, ...]
    manifest_files: tuple[str, ...]
    deleted_files: tuple[str, ...]
    health_updated: bool
    health_payload: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class PublishedCollectionRun:
    prepared: PreparedCollectionRun
    committed_revision: str | None
    outcome: str  # "ok" | "noop_unchanged" | "partial_degraded"
    uploaded_data_files: tuple[str, ...]
    uploaded_manifest_files: tuple[str, ...]
    deleted_files: tuple[str, ...]
    health_updated: bool


class PartialCollectionError(RuntimeError):
    """Healthy lanes were published, but one or more lanes degraded."""

    def __init__(self, message: str, published: PublishedCollectionRun) -> None:
        super().__init__(message)
        self.published = published


def _iso_ms(timestamp_ms: int | None) -> str | None:
    if timestamp_ms is None:
        return None
    return datetime.fromtimestamp(timestamp_ms / 1_000, tz=timezone.utc).isoformat(
        timespec="seconds"
    )


def rolling_collection_window(
    settings: CollectorSettings,
    *,
    interval_ms: int,
    now_utc: datetime | None = None,
) -> CollectionWindow:
    interval = validate_interval_ms(interval_ms)
    now = now_utc or datetime.now(tz=timezone.utc)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now_utc must be timezone-aware")
    now = now.astimezone(timezone.utc)
    safe_now_ms = int(now.timestamp() * 1_000) - (
        settings.source_finalization_lag_seconds * 1_000
    )
    to_ms = safe_now_ms - (safe_now_ms % interval)
    from_ms = to_ms - settings.rolling_refetch_hours_for(interval) * _HOUR_MS
    if from_ms <= 0 or to_ms <= from_ms or from_ms % interval or to_ms % interval:
        raise RuntimeError(f"Invalid rolling window for interval_ms={interval}")
    return CollectionWindow(from_ms=from_ms, to_ms=to_ms)


def _intersecting_day_starts(window: CollectionWindow, interval_ms: int) -> tuple[int, ...]:
    first = window.from_ms - (window.from_ms % DAY_MS)
    last = window.to_ms - interval_ms
    last -= last % DAY_MS
    return tuple(range(first, last + DAY_MS, DAY_MS))


def _split_window_chunks(
    window: CollectionWindow,
    *,
    max_chunk_hours: int,
    interval_ms: int,
) -> tuple[CollectionWindow, ...]:
    chunk_ms = max_chunk_hours * _HOUR_MS
    if chunk_ms < interval_ms or chunk_ms % interval_ms != 0:
        raise ValueError("max_chunk_hours must be aligned to interval_ms")
    chunks: list[CollectionWindow] = []
    cursor = window.from_ms
    while cursor < window.to_ms:
        end = min(window.to_ms, cursor + chunk_ms)
        chunks.append(CollectionWindow(from_ms=cursor, to_ms=end))
        cursor = end
    return tuple(chunks)


def _validate_addition_upper_bound(
    lane_windows: Mapping[LaneKey, CollectionWindow],
    *,
    commit_limit: int,
) -> None:
    total = 0
    for (_base, interval_ms), window in lane_windows.items():
        total += len(_intersecting_day_starts(window, interval_ms)) * 2
    # Reserve 1 op for health/status.json.
    if total + 1 > commit_limit:
        raise ValueError(
            f"Requested lanes can require up to {total + 1} operations "
            f"(including {HEALTH_STATUS_PATH}), exceeding limit {commit_limit}. "
            "Split the manual collection window before any network I/O."
        )


def _load_prior_health(
    store: HuggingFaceArchiveStore,
    *,
    revision: str,
) -> dict[str, Any]:
    obj = store.download_optional(
        HEALTH_STATUS_PATH,
        force_download=True,
        revision=revision,
    )
    if obj is None:
        return {"schema": HEALTH_STATUS_SCHEMA, "lanes": {}}
    raw = json.loads(obj.local_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or raw.get("schema") != HEALTH_STATUS_SCHEMA:
        raise ValueError(f"Unsupported or corrupt health document: {HEALTH_STATUS_PATH}")
    lanes = raw.get("lanes")
    if not isinstance(lanes, dict):
        raise ValueError(f"Invalid lanes map in {HEALTH_STATUS_PATH}")
    return {"schema": HEALTH_STATUS_SCHEMA, "lanes": dict(lanes)}


def _bars_by_day(bars: Iterable[OhlcBar]) -> dict[int, tuple[OhlcBar, ...]]:
    grouped: dict[int, list[OhlcBar]] = {}
    for bar in bars:
        day_ms = day_start_ms_for_timestamp_s(bar.ts_utc_seconds)
        grouped.setdefault(day_ms, []).append(bar)
    return {
        day_ms: tuple(sorted(items, key=lambda item: item.ts_utc_seconds))
        for day_ms, items in grouped.items()
    }


def _query_range_for_day(window: CollectionWindow, day_ms: int) -> tuple[TimeRange, ...]:
    start = max(window.from_ms, day_ms)
    end = min(window.to_ms, day_ms + DAY_MS)
    return (TimeRange(start, end),) if end > start else ()


def _write_health_file(staging_root: Path, payload: Mapping[str, Any]) -> Path:
    target = staging_root / HEALTH_STATUS_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    encoded = (
        json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    fd, temp_name = tempfile.mkstemp(
        prefix=".status.", suffix=".tmp", dir=target.parent
    )
    owned = True
    try:
        handle = os.fdopen(fd, "wb")
        owned = False
        with handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, target)
    except BaseException as exc:
        if owned:
            try:
                os.close(fd)
            except OSError as cleanup_err:
                exc.add_note(f"Could not close health temp fd: {cleanup_err}")
        try:
            Path(temp_name).unlink(missing_ok=True)
        except OSError as cleanup_err:
            exc.add_note(f"Could not unlink health temp file: {cleanup_err}")
        raise
    return target


def _build_health_payload(prepared: PreparedCollectionRun) -> dict[str, Any]:
    lanes_out = dict(prepared.prior_health.get("lanes", {}))
    for lane in prepared.lanes:
        key = f"{lane.base}/{lane.interval_ms}"
        prev = lanes_out.get(key) if isinstance(lanes_out.get(key), dict) else {}
        newest_ts_ms = (
            lane.newest_observed_ts_s * 1_000
            if lane.newest_observed_ts_s is not None
            else None
        )
        if lane.status == "degraded":
            lanes_out[key] = {
                "base": lane.base,
                "timeframe": timeframe_label(lane.interval_ms),
                "interval_ms": lane.interval_ms,
                "status": "degraded",
                "newest_observed_open_utc": prev.get("newest_observed_open_utc"),
                "last_successful_query_end_utc": prev.get(
                    "last_successful_query_end_utc"
                ),
                "last_error": lane.error,
                "last_updated_utc": prepared.checked_at_utc,
            }
        else:
            prev_newest = prev.get("newest_observed_open_utc")
            new_iso = _iso_ms(newest_ts_ms)
            effective_newest = (
                max(prev_newest, new_iso)
                if (prev_newest and new_iso)
                else (new_iso or prev_newest)
            )
            prev_end = prev.get("last_successful_query_end_utc")
            new_end = _iso_ms(lane.last_successful_query_end_ms)
            effective_end = (
                max(prev_end, new_end)
                if (prev_end and new_end)
                else (new_end or prev_end)
            )
            lanes_out[key] = {
                "base": lane.base,
                "timeframe": timeframe_label(lane.interval_ms),
                "interval_ms": lane.interval_ms,
                "status": lane.status,
                "newest_observed_open_utc": effective_newest,
                "last_successful_query_end_utc": effective_end,
                "last_error": None,
                "last_updated_utc": prepared.checked_at_utc,
            }
    return {
        "schema": HEALTH_STATUS_SCHEMA,
        "updated_at_utc": prepared.checked_at_utc,
        "lanes": lanes_out,
    }


def _fetch_lane(
    client: AggrHistoricalClient,
    settings: CollectorSettings,
    *,
    base: str,
    interval_ms: int,
    window: CollectionWindow,
) -> tuple[tuple[OhlcBar, ...], int, int, int, int]:
    policy = get_market_policy(base)
    chunks = _split_window_chunks(
        window,
        max_chunk_hours=settings.max_chunk_hours_for(interval_ms),
        interval_ms=interval_ms,
    )
    by_ts: dict[int, OhlcBar] = {}
    source_rows = 0
    exact_dups = 0
    liq_dropped = 0

    with client.poll_session():
        for chunk in chunks:
            response = client.fetch(
                policy=policy,
                from_ms=chunk.from_ms,
                to_ms=chunk.to_ms,
                timeframe_ms=interval_ms,
            )
            if not isinstance(response, AggrHistoricalResponse):
                raise TypeError("AGGR client returned invalid response object")
            if (
                response.request_from_ms != chunk.from_ms
                or response.request_to_ms != chunk.to_ms
                or response.timeframe_ms != interval_ms
            ):
                raise RuntimeError(
                    f"AGGR response ownership mismatch for {base}/{interval_ms}"
                )
            source_rows += response.source_row_count
            exact_dups += response.exact_duplicates_dropped
            liq_dropped += response.liquidation_only_rows_dropped
            for bar in response.bars:
                prev = by_ts.get(bar.ts_utc_seconds)
                if prev is not None and prev != bar:
                    raise ValueError(
                        f"Conflicting bars across chunks at ts_utc={bar.ts_utc_seconds}"
                    )
                by_ts[bar.ts_utc_seconds] = bar

    bars = tuple(by_ts[ts] for ts in sorted(by_ts))
    return bars, len(chunks), source_rows, exact_dups, liq_dropped


def prepare_collection_run(
    settings: CollectorSettings,
    *,
    client: AggrHistoricalClient,
    store: HuggingFaceArchiveStore,
    bases: tuple[str, ...] = SUPPORTED_BASES,
    intervals_ms: tuple[int, ...] = SUPPORTED_INTERVALS_MS,
    now_utc: datetime | None = None,
    window_override: CollectionWindow | None = None,
) -> PreparedCollectionRun:
    """Fetch and reconcile all requested ``(base, interval_ms)`` lanes with isolation."""
    now = now_utc or datetime.now(tz=timezone.utc)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now_utc must be timezone-aware")
    now = now.astimezone(timezone.utc)
    checked_at_iso = now.replace(microsecond=0).isoformat(timespec="seconds")

    norm_bases = tuple(normalize_base(base) for base in bases)
    norm_intervals = tuple(validate_interval_ms(iv) for iv in intervals_ms)
    if not norm_bases or not norm_intervals:
        raise ValueError("At least one base and one timeframe must be selected")

    lane_windows: dict[LaneKey, CollectionWindow] = {}
    retention_cutoffs: dict[int, int] = {}
    for interval_ms in norm_intervals:
        frontier_window = rolling_collection_window(
            settings, interval_ms=interval_ms, now_utc=now
        )
        retention_cutoffs[interval_ms] = (
            frontier_window.to_ms - settings.retention_days_for(interval_ms) * DAY_MS
        )
        if window_override is not None:
            if (
                window_override.from_ms <= 0
                or window_override.to_ms <= window_override.from_ms
                or window_override.from_ms % interval_ms != 0
                or window_override.to_ms % interval_ms != 0
            ):
                raise ValueError(
                    f"Manual window must be positive, non-empty, and aligned to "
                    f"{interval_ms}ms"
                )
            lane_window = window_override
        else:
            lane_window = frontier_window
        for base in norm_bases:
            lane_windows[(base, interval_ms)] = lane_window

    _validate_addition_upper_bound(
        lane_windows, commit_limit=settings.hf_commit_operation_limit
    )

    base_revision = store.current_revision()
    prior_health = _load_prior_health(store, revision=base_revision)

    staging_root = settings.resolved_work_dir / "staging" / "current"
    shutil.rmtree(staging_root, ignore_errors=True)
    staging_root.mkdir(parents=True, exist_ok=True)

    outcomes: list[LaneOutcome] = []
    for base in norm_bases:
        policy = get_market_policy(base)
        for interval_ms in norm_intervals:
            window = lane_windows[(base, interval_ms)]
            lane_staging = staging_root / f"{base}_{interval_ms}"
            try:
                bars, req_count, src_rows, exact_dups, liq_dropped = _fetch_lane(
                    client,
                    settings,
                    base=base,
                    interval_ms=interval_ms,
                    window=window,
                )
                grouped = _bars_by_day(bars)
                partitions: list[ReconciledDailyPartition] = []
                for day_ms in _intersecting_day_starts(window, interval_ms):
                    partitions.append(
                        reconcile_daily_partition(
                            store,
                            lane_staging,
                            policy=policy,
                            interval_ms=interval_ms,
                            partition_start_ms=day_ms,
                            incoming_bars=grouped.get(day_ms, ()),
                            fetched_query_ranges=_query_range_for_day(window, day_ms),
                            remote_revision=base_revision,
                        )
                    )
                newest_candidates = [
                    p.newest_observed_ts_s
                    for p in partitions
                    if p.newest_observed_ts_s is not None
                ]
                any_changed = any(
                    p.parquet_changed or p.manifest_changed for p in partitions
                )
                outcomes.append(
                    LaneOutcome(
                        base=base,
                        interval_ms=interval_ms,
                        window=window,
                        status="ok" if any_changed else "noop_unchanged",
                        request_count=req_count,
                        source_row_count=src_rows,
                        unique_bar_count=len(bars),
                        exact_duplicates_dropped=exact_dups,
                        liquidation_only_rows_dropped=liq_dropped,
                        partitions=tuple(partitions),
                        newest_observed_ts_s=(
                            max(newest_candidates) if newest_candidates else None
                        ),
                        last_successful_query_end_ms=window.to_ms,
                    )
                )
            except Exception as exc:  # noqa: BLE001
                shutil.rmtree(lane_staging, ignore_errors=True)
                error_text = f"{type(exc).__name__}: {exc}"
                log.exception(
                    "Lane %s/%s degraded; continuing remaining lanes",
                    base,
                    timeframe_label(interval_ms),
                )
                outcomes.append(
                    LaneOutcome(
                        base=base,
                        interval_ms=interval_ms,
                        window=window,
                        status="degraded",
                        request_count=0,
                        source_row_count=0,
                        unique_bar_count=0,
                        exact_duplicates_dropped=0,
                        liquidation_only_rows_dropped=0,
                        partitions=(),
                        newest_observed_ts_s=None,
                        last_successful_query_end_ms=None,
                        error=error_text,
                    )
                )

    return PreparedCollectionRun(
        base_revision=base_revision,
        staging_root=staging_root,
        checked_at_utc=checked_at_iso,
        lanes=tuple(outcomes),
        prior_health=prior_health,
        retention_cutoffs_ms=retention_cutoffs,
    )


def plan_collection_publication(
    store: HuggingFaceArchiveStore,
    prepared: PreparedCollectionRun,
) -> PlannedCollectionPublication:
    """Build one read-only atomic commit plan for all healthy changed objects."""
    additions: dict[str, Path] = {}
    data_paths: list[str] = []
    manifest_paths: list[str] = []

    for lane in prepared.healthy_lanes:
        for part in lane.partitions:
            if part.parquet_changed:
                if part.data_local_path is None:
                    raise RuntimeError(f"Missing staged Parquet for {part.data_file}")
                additions[part.data_file] = part.data_local_path
                data_paths.append(part.data_file)
            if part.manifest_changed:
                if part.manifest_local_path is None:
                    raise RuntimeError(
                        f"Missing staged manifest for {part.manifest_file}"
                    )
                additions[part.manifest_file] = part.manifest_local_path
                manifest_paths.append(part.manifest_file)

    repository_files = store.list_files(revision=prepared.base_revision)
    eligible_lanes = tuple(
        (lane.base, lane.interval_ms) for lane in prepared.healthy_lanes
    )
    commit_limit = int(getattr(store.settings, "hf_commit_operation_limit", 500))
    # Always reserve 1 operation for health/status.json so retention-only or
    # degraded-recovery commits can never exceed commit_limit.
    del_budget = max(0, commit_limit - len(additions) - 1)
    deletions = plan_retention_deletions(
        repository_files,
        cutoff_ms_by_interval=prepared.retention_cutoffs_ms,
        eligible_lanes=eligible_lanes,
        protected_paths=(*additions, HEALTH_STATUS_PATH),
        max_deletions=del_budget,
    )

    prior_lanes = prepared.prior_health.get("lanes", {})
    lane_status_changed = any(
        isinstance(prior_lanes.get(f"{lane.base}/{lane.interval_ms}"), dict)
        and prior_lanes[f"{lane.base}/{lane.interval_ms}"].get("status") == "degraded"
        and lane.status != "degraded"
        for lane in prepared.lanes
    )
    health_payload = _build_health_payload(prepared)
    health_updated = bool(
        additions or deletions or prepared.degraded_lanes or lane_status_changed
    )
    if health_updated:
        health_path = _write_health_file(prepared.staging_root, health_payload)
        additions[HEALTH_STATUS_PATH] = health_path

    if len(additions) + len(deletions) > commit_limit:
        raise RuntimeError(
            f"Publication exceeds commit operation limit {commit_limit}"
        )

    return PlannedCollectionPublication(
        prepared=prepared,
        additions=additions,
        data_files=tuple(sorted(data_paths)),
        manifest_files=tuple(sorted(manifest_paths)),
        deleted_files=tuple(sorted(deletions)),
        health_updated=health_updated,
        health_payload=health_payload,
    )


def publish_collection_run(
    store: HuggingFaceArchiveStore,
    prepared: PreparedCollectionRun,
    *,
    plan: PlannedCollectionPublication | None = None,
) -> PublishedCollectionRun:
    """Publish changed healthy lanes + retention + health in one HF commit."""
    if not prepared.healthy_lanes:
        details = "; ".join(
            f"{lane.base}/{timeframe_label(lane.interval_ms)}: {lane.error}"
            for lane in prepared.degraded_lanes
        )
        raise RuntimeError(f"All collection lanes failed; no commit made: {details}")

    actual_plan = plan or plan_collection_publication(store, prepared)
    if not actual_plan.additions and not actual_plan.deleted_files:
        return PublishedCollectionRun(
            prepared=prepared,
            committed_revision=None,
            outcome="noop_unchanged",
            uploaded_data_files=(),
            uploaded_manifest_files=(),
            deleted_files=(),
            health_updated=False,
        )

    lane_tags = ",".join(
        f"{lane.base}:{timeframe_label(lane.interval_ms)}={lane.status}"
        for lane in prepared.lanes
    )
    committed = store.commit_atomic(
        dict(actual_plan.additions),
        actual_plan.deleted_files,
        parent_revision=prepared.base_revision,
        commit_message=f"collector: publish Binance OHLC ({lane_tags})",
    )
    outcome = "partial_degraded" if prepared.degraded_lanes else "ok"
    published = PublishedCollectionRun(
        prepared=prepared,
        committed_revision=committed.committed_revision,
        outcome=outcome,
        uploaded_data_files=actual_plan.data_files,
        uploaded_manifest_files=actual_plan.manifest_files,
        deleted_files=committed.deleted_paths,
        health_updated=actual_plan.health_updated,
    )
    if prepared.degraded_lanes:
        failed = "; ".join(
            f"{lane.base}/{timeframe_label(lane.interval_ms)}: {lane.error}"
            for lane in prepared.degraded_lanes
        )
        raise PartialCollectionError(
            f"Published healthy lanes to {committed.committed_revision}, "
            f"but degraded lane(s) remain: {failed}",
            published,
        )
    return published