"""Command-line entry point for multi-TF Binance OHLC collection runs."""

from __future__ import annotations

import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import json
import logging
import sys
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from collector.aggr_client import AggrHistoricalClient
from collector.config import CollectorSettings
from collector.hf_store import HuggingFaceArchiveStore
from collector.market_policy import (
    DAY_MS,
    SUPPORTED_BASES,
    SUPPORTED_INTERVALS_MS,
    TIMEFRAME_INTERVALS_MS,
    normalize_base,
    timeframe_label,
)
from collector.run import (
    CollectionWindow,
    PartialCollectionError,
    PlannedCollectionPublication,
    PreparedCollectionRun,
    plan_collection_publication,
    prepare_collection_run,
    publish_collection_run,
    rolling_collection_window,
)
from collector.work_lock import CollectorWorkDirBusyError, lock_work_dir

log = logging.getLogger(__name__)
_MANUAL_DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def _strict_localize(naive: datetime, tz_name: str, *, original_text: str) -> datetime:
    try:
        local_zone = ZoneInfo(tz_name)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"Invalid IANA timezone: {tz_name!r}") from exc
    candidates: dict[datetime, datetime] = {}
    for fold in (0, 1):
        aware = naive.replace(tzinfo=local_zone, fold=fold)
        utc_value = aware.astimezone(timezone.utc)
        roundtrip = utc_value.astimezone(local_zone).replace(tzinfo=None, fold=0)
        if roundtrip == naive.replace(fold=0):
            candidates[utc_value] = aware
    if not candidates:
        raise ValueError(
            f"Local time {original_text!r} does not exist in {tz_name!r}"
        )
    if len(candidates) > 1:
        raise ValueError(
            f"Local time {original_text!r} is ambiguous in {tz_name!r}"
        )
    return next(iter(candidates.values()))


def _parse_manual_boundary(
    name: str,
    value: str,
    *,
    tz_name: str,
    align_ms: int,
) -> datetime:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{name} must be non-empty")
    try:
        naive = datetime.strptime(text, _MANUAL_DATETIME_FORMAT)
    except ValueError as exc:
        raise ValueError(f"{name} must use YYYY-MM-DD HH:MM:SS; got {value!r}") from exc
    localized = _strict_localize(naive, tz_name, original_text=text).astimezone(
        timezone.utc
    )
    ms = int(localized.timestamp()) * 1_000
    if ms <= 0 or ms % align_ms != 0:
        raise ValueError(
            f"{name} must align to {align_ms // 1_000}s boundary"
        )
    return localized


def inclusive_collection_window(
    start_text: str,
    end_text: str,
    *,
    tz_name: str = "Asia/Tehran",
    interval_ms: int = 5_000,
) -> CollectionWindow:
    """Translate inclusive ``[A, B]`` to internal ``[A, B + interval_ms)``."""
    start = _parse_manual_boundary(
        "start", start_text, tz_name=tz_name, align_ms=interval_ms
    )
    end_inclusive = _parse_manual_boundary(
        "end", end_text, tz_name=tz_name, align_ms=interval_ms
    )
    if end_inclusive < start:
        raise ValueError("Inclusive end must be >= inclusive start")
    from_ms = int(start.timestamp()) * 1_000
    to_ms = int(end_inclusive.timestamp()) * 1_000 + interval_ms
    return CollectionWindow(from_ms=from_ms, to_ms=to_ms)


def _resolve_bases(raw: str) -> tuple[str, ...]:
    if raw == "all":
        return SUPPORTED_BASES
    return (normalize_base(raw),)


def _resolve_intervals(raw: str) -> tuple[int, ...]:
    if raw == "all":
        return SUPPORTED_INTERVALS_MS
    return (TIMEFRAME_INTERVALS_MS[raw],)


def _window_from_args(
    args: argparse.Namespace,
    settings: CollectorSettings,
    intervals_ms: tuple[int, ...],
) -> CollectionWindow | None:
    start = str(getattr(args, "start", "") or "").strip()
    end = str(getattr(args, "end", "") or "").strip()
    if bool(start) != bool(end):
        raise ValueError("--start and --end must be supplied together")
    if not start:
        return None

    align_ms = max(intervals_ms)
    window = inclusive_collection_window(
        start, end, tz_name=str(args.timezone), interval_ms=align_ms
    )
    for iv in intervals_ms:
        frontier = rolling_collection_window(settings, interval_ms=iv).to_ms
        cutoff = frontier - settings.retention_days_for(iv) * DAY_MS
        first_day_end = window.from_ms - (window.from_ms % DAY_MS) + DAY_MS
        if first_day_end <= cutoff:
            raise ValueError(
                f"Manual range starts in a UTC day expired for "
                f"{timeframe_label(iv)} retention"
            )
        if window.to_ms > frontier:
            raise ValueError(
                f"Manual range reaches into source-finalization lag for "
                f"{timeframe_label(iv)}"
            )
    return window


def _build_client(settings: CollectorSettings) -> AggrHistoricalClient:
    return AggrHistoricalClient(
        timeout_seconds=settings.request_timeout_seconds,
        max_attempts=settings.request_max_attempts,
        initial_backoff_seconds=settings.request_initial_backoff_seconds,
        max_response_bytes=settings.request_max_response_bytes,
    )


def _summary(
    prepared: PreparedCollectionRun,
    *,
    mode: str,
    plan: PlannedCollectionPublication,
    outcome: str,
    committed_revision: str | None = None,
) -> dict[str, Any]:
    return {
        "mode": mode,
        "outcome": outcome,
        "checked_at_utc": prepared.checked_at_utc,
        "base_revision": prepared.base_revision,
        "committed_revision": committed_revision,
        "lanes": [
            {
                "base": lane.base,
                "timeframe": timeframe_label(lane.interval_ms),
                "interval_ms": lane.interval_ms,
                "status": lane.status,
                "window_ms": [lane.window.from_ms, lane.window.to_ms],
                "request_count": lane.request_count,
                "source_row_count": lane.source_row_count,
                "unique_bar_count": lane.unique_bar_count,
                "exact_duplicates_dropped": lane.exact_duplicates_dropped,
                "liquidation_only_rows_dropped": lane.liquidation_only_rows_dropped,
                "parquet_changed_days": sum(p.parquet_changed for p in lane.partitions),
                "manifest_changed_days": sum(
                    p.manifest_changed for p in lane.partitions
                ),
                "newest_observed_ts_s": lane.newest_observed_ts_s,
                "error": lane.error,
            }
            for lane in prepared.lanes
        ],
        "publication": {
            "addition_count": len(plan.additions),
            "data_files": list(plan.data_files),
            "manifest_files": list(plan.manifest_files),
            "deletion_count": len(plan.deleted_files),
            "deleted_files": list(plan.deleted_files),
            "health_updated": plan.health_updated,
        },
    }


def _add_common_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--timeframe",
        choices=("all", "5s", "15s", "1m"),
        default="all",
    )
    parser.add_argument(
        "--base",
        choices=("all", "BTC", "ETH"),
        default="all",
    )
    parser.add_argument("--start", default="")
    parser.add_argument("--end", default="")
    parser.add_argument("--timezone", default="Asia/Tehran")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="aggr-subminute-collector",
        description="Collect multi-TF Binance BTC/ETH OHLC into private HF Dataset.",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default="INFO",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    _add_common_arguments(sub.add_parser("collect"))
    _add_common_arguments(sub.add_parser("dry-run"))
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    )
    run_scope = ExitStack()
    try:
        settings = CollectorSettings()
        bases = _resolve_bases(args.base)
        intervals_ms = _resolve_intervals(args.timeframe)
        window = _window_from_args(args, settings, intervals_ms)

        run_scope.enter_context(lock_work_dir(settings.resolved_work_dir))
        store = HuggingFaceArchiveStore(settings)
        client = _build_client(settings)

        prepared = prepare_collection_run(
            settings,
            client=client,
            store=store,
            bases=bases,
            intervals_ms=intervals_ms,
            window_override=window,
        )
        plan = plan_collection_publication(store, prepared)

        if args.command == "dry-run":
            outcome = (
                "partial_degraded"
                if prepared.degraded_lanes and prepared.healthy_lanes
                else (
                    "failed_all"
                    if not prepared.healthy_lanes
                    else (
                        "ok"
                        if (plan.additions or plan.deleted_files)
                        else "noop_unchanged"
                    )
                )
            )
            print(
                json.dumps(
                    _summary(prepared, mode="dry-run", plan=plan, outcome=outcome),
                    indent=2,
                    sort_keys=True,
                )
            )
            return 1 if prepared.degraded_lanes else 0

        try:
            published = publish_collection_run(store, prepared, plan=plan)
        except PartialCollectionError as exc:
            print(
                json.dumps(
                    _summary(
                        prepared,
                        mode="collect",
                        plan=plan,
                        outcome=exc.published.outcome,
                        committed_revision=exc.published.committed_revision,
                    ),
                    indent=2,
                    sort_keys=True,
                )
            )
            print(f"collector degraded: {exc}", file=sys.stderr)
            return 1

        print(
            json.dumps(
                _summary(
                    prepared,
                    mode="collect",
                    plan=plan,
                    outcome=published.outcome,
                    committed_revision=published.committed_revision,
                ),
                indent=2,
                sort_keys=True,
            )
        )
        return 0
    except KeyboardInterrupt:
        log.warning("Collector interrupted")
        return 130
    except CollectorWorkDirBusyError as exc:
        print(f"collector busy: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001
        log.exception("Collector failed")
        print(f"collector failed: {exc}", file=sys.stderr)
        return 1
    finally:
        run_scope.close()


if __name__ == "__main__":
    raise SystemExit(main())