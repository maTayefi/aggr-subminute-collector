"""Deterministic UTC-day manifests with separate query and observed-slot evidence."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

from collector.market_policy import (
    DAY_MS,
    MARKET_COMPLETENESS_UNPROVEN,
    PARTITION_MANIFEST_SCHEMA,
    MarketPolicy,
    interval_seconds,
    max_rows_per_day,
    normalize_base,
    validate_interval_ms,
)
from collector.models import OhlcBar
from collector.partition import partition_data_path, require_day_start_ms

_WHOLE_SECOND_ISO = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})")
_EXPECTED_MANIFEST_KEYS = frozenset(
    {
        "schema",
        "base",
        "market",
        "source_interval_ms",
        "partition_start_utc",
        "partition_end_utc",
        "data_file",
        "data_sha256",
        "row_count",
        "observed_slot_count",
        "successful_query_ranges",
        "observed_slot_ranges",
        "market_completeness",
    }
)


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"Duplicate JSON key: {key!r}")
        out[key] = value
    return out


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"Non-finite JSON constant forbidden: {value}")


def _iso_utc(timestamp_ms: int) -> str:
    return datetime.fromtimestamp(timestamp_ms / 1_000, tz=timezone.utc).isoformat(
        timespec="seconds"
    )


def _strict_sha256(name: str, value: Any) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(ch not in "0123456789abcdef" for ch in value)
    ):
        raise ValueError(f"{name} must be a lowercase 64-char SHA-256 hex digest")
    return value


def _strict_int(name: str, value: Any, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer, not bool")
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
    return value


def _manifest_timestamp_ms(name: str, value: Any, *, interval_ms: int) -> int:
    if not isinstance(value, str) or _WHOLE_SECOND_ISO.fullmatch(value) is None:
        raise ValueError(f"{name} must be a whole-second timezone-aware ISO string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(
        timezone.utc
    )
    out = int(parsed.timestamp()) * 1_000
    if out <= 0 or out % interval_ms != 0:
        raise ValueError(f"{name} must align to a positive {interval_ms}ms boundary")
    return out


@dataclass(frozen=True, order=True, slots=True)
class TimeRange:
    """Half-open millisecond interval ``[start_ms, end_ms)``."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if isinstance(self.start_ms, bool) or not isinstance(self.start_ms, int):
            raise ValueError("TimeRange.start_ms must be an integer")
        if isinstance(self.end_ms, bool) or not isinstance(self.end_ms, int):
            raise ValueError("TimeRange.end_ms must be an integer")
        if self.start_ms <= 0 or self.end_ms <= self.start_ms:
            raise ValueError("TimeRange must be a positive non-empty [start, end)")


def normalize_time_ranges(
    ranges: Iterable[TimeRange],
    *,
    interval_ms: int,
    partition_start_ms: int,
    partition_end_ms: int,
) -> tuple[TimeRange, ...]:
    """Clip, sort, and merge overlapping or adjacent ranges."""
    interval = validate_interval_ms(interval_ms)
    clipped: list[TimeRange] = []
    for item in ranges:
        if not isinstance(item, TimeRange):
            raise TypeError("Expected TimeRange values")
        if item.start_ms % interval != 0 or item.end_ms % interval != 0:
            raise ValueError(f"TimeRange boundaries must align to {interval}ms")
        start = max(item.start_ms, partition_start_ms)
        end = min(item.end_ms, partition_end_ms)
        if end > start:
            clipped.append(TimeRange(start, end))
    clipped.sort()
    merged: list[TimeRange] = []
    for item in clipped:
        if not merged or item.start_ms > merged[-1].end_ms:
            merged.append(item)
        else:
            prev = merged[-1]
            merged[-1] = TimeRange(prev.start_ms, max(prev.end_ms, item.end_ms))
    return tuple(merged)


def observed_slot_ranges_from_bars(
    bars: Iterable[OhlcBar],
    *,
    interval_ms: int,
) -> tuple[TimeRange, ...]:
    """Compress sorted unique valid OHLC bars into contiguous millisecond runs."""
    interval = validate_interval_ms(interval_ms)
    step_s = interval_seconds(interval)
    runs: list[TimeRange] = []
    cur_start_s: int | None = None
    cur_end_s: int | None = None
    for bar in bars:
        ts = bar.ts_utc_seconds
        if cur_start_s is None:
            cur_start_s = ts
            cur_end_s = ts + step_s
        elif ts == cur_end_s:
            cur_end_s = ts + step_s
        else:
            if ts < cur_end_s:
                raise ValueError("Bars must be sorted and unique to build slot ranges")
            runs.append(TimeRange(cur_start_s * 1_000, cur_end_s * 1_000))
            cur_start_s = ts
            cur_end_s = ts + step_s
    if cur_start_s is not None and cur_end_s is not None:
        runs.append(TimeRange(cur_start_s * 1_000, cur_end_s * 1_000))
    return tuple(runs)


def _count_slots(ranges: tuple[TimeRange, ...], interval_ms: int) -> int:
    return sum((item.end_ms - item.start_ms) // interval_ms for item in ranges)


@dataclass(frozen=True, slots=True)
class PartitionManifest:
    schema: str
    base: str
    market: str
    source_interval_ms: int
    partition_start_ms: int
    partition_end_ms: int
    data_file: str
    data_sha256: str
    row_count: int
    observed_slot_count: int
    successful_query_ranges: tuple[TimeRange, ...]
    observed_slot_ranges: tuple[TimeRange, ...]
    market_completeness: str = MARKET_COMPLETENESS_UNPROVEN

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "base": self.base,
            "market": self.market,
            "source_interval_ms": self.source_interval_ms,
            "partition_start_utc": _iso_utc(self.partition_start_ms),
            "partition_end_utc": _iso_utc(self.partition_end_ms),
            "data_file": self.data_file,
            "data_sha256": self.data_sha256,
            "row_count": self.row_count,
            "observed_slot_count": self.observed_slot_count,
            "successful_query_ranges": [
                [_iso_utc(item.start_ms), _iso_utc(item.end_ms)]
                for item in self.successful_query_ranges
            ],
            "observed_slot_ranges": [
                [_iso_utc(item.start_ms), _iso_utc(item.end_ms)]
                for item in self.observed_slot_ranges
            ],
            "market_completeness": self.market_completeness,
        }

    def to_bytes(self) -> bytes:
        return (
            json.dumps(
                self.to_dict(),
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            + "\n"
        ).encode("utf-8")


def partition_manifest_path(
    base: str,
    interval_ms: int,
    partition_start_ms: int,
) -> str:
    canonical = normalize_base(base)
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)
    timestamp = datetime.fromtimestamp(day_ms / 1_000, tz=timezone.utc)
    return f"coverage/{canonical}/{interval}/{timestamp:%Y/%m/%d}.json"


def build_partition_manifest(
    *,
    policy: MarketPolicy,
    interval_ms: int,
    partition_start_ms: int,
    data_sha256: str,
    bars: tuple[OhlcBar, ...],
    successful_query_ranges: Iterable[TimeRange],
) -> PartitionManifest:
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)
    day_end_ms = day_ms + DAY_MS
    digest = _strict_sha256("data_sha256", data_sha256)
    data_file = partition_data_path(policy.base, interval, day_ms)
    query_runs = normalize_time_ranges(
        successful_query_ranges,
        interval_ms=interval,
        partition_start_ms=day_ms,
        partition_end_ms=day_end_ms,
    )
    observed_runs = observed_slot_ranges_from_bars(bars, interval_ms=interval)
    observed_count = _count_slots(observed_runs, interval)
    if observed_count != len(bars):
        raise ValueError("observed_slot_count disagrees with bar count")
    return PartitionManifest(
        schema=PARTITION_MANIFEST_SCHEMA,
        base=policy.base,
        market=policy.price_market,
        source_interval_ms=interval,
        partition_start_ms=day_ms,
        partition_end_ms=day_end_ms,
        data_file=data_file,
        data_sha256=digest,
        row_count=len(bars),
        observed_slot_count=observed_count,
        successful_query_ranges=query_runs,
        observed_slot_ranges=observed_runs,
        market_completeness=MARKET_COMPLETENESS_UNPROVEN,
    )


def _parse_canonical_range_list(
    payload: dict[str, Any],
    field_name: str,
    *,
    interval_ms: int,
    day_ms: int,
    day_end_ms: int,
) -> tuple[TimeRange, ...]:
    raw_ranges = payload.get(field_name)
    if not isinstance(raw_ranges, list):
        raise ValueError(f"{field_name} must be a JSON list")
    parsed: list[TimeRange] = []
    for index, raw_item in enumerate(raw_ranges):
        if not isinstance(raw_item, list) or len(raw_item) != 2:
            raise ValueError(f"{field_name}[{index}] must be [start, end]")
        start = _manifest_timestamp_ms(
            f"{field_name}[{index}][0]", raw_item[0], interval_ms=interval_ms
        )
        end = _manifest_timestamp_ms(
            f"{field_name}[{index}][1]", raw_item[1], interval_ms=interval_ms
        )
        if not (day_ms <= start < end <= day_end_ms):
            raise ValueError(f"{field_name}[{index}] falls outside its UTC day")
        parsed.append(TimeRange(start, end))
    result = tuple(parsed)
    canonical = normalize_time_ranges(
        result,
        interval_ms=interval_ms,
        partition_start_ms=day_ms,
        partition_end_ms=day_end_ms,
    )
    if result != canonical:
        raise ValueError(
            f"{field_name} must be sorted, non-overlapping, and non-adjacent"
        )
    return result


def read_partition_manifest(
    path: Path,
    *,
    policy: MarketPolicy,
    interval_ms: int,
    partition_start_ms: int,
) -> PartitionManifest:
    interval = validate_interval_ms(interval_ms)
    day_ms = require_day_start_ms(partition_start_ms)
    day_end_ms = day_ms + DAY_MS
    source = Path(path)

    try:
        raw_text = source.read_text(encoding="utf-8")
        payload = json.loads(
            raw_text,
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant,
        )
    except OSError as exc:
        raise ValueError(f"Could not read manifest {source}: {exc}") from exc
    except (UnicodeError, ValueError) as exc:
        raise ValueError(f"Invalid manifest JSON {source}: {exc}") from exc

    if not isinstance(payload, dict) or set(payload) != _EXPECTED_MANIFEST_KEYS:
        raise ValueError(
            f"Manifest keys must equal {sorted(_EXPECTED_MANIFEST_KEYS)}"
        )
    if payload["schema"] != PARTITION_MANIFEST_SCHEMA:
        raise ValueError(f"Unsupported manifest schema: {payload['schema']!r}")
    if payload["base"] != policy.base:
        raise ValueError("Manifest base mismatch")
    if payload["market"] != policy.price_market:
        raise ValueError("Manifest market mismatch")
    if _strict_int("source_interval_ms", payload["source_interval_ms"], minimum=1) != interval:
        raise ValueError("Manifest source_interval_ms mismatch")

    obs_start = _manifest_timestamp_ms(
        "partition_start_utc", payload["partition_start_utc"], interval_ms=interval
    )
    obs_end = _manifest_timestamp_ms(
        "partition_end_utc", payload["partition_end_utc"], interval_ms=interval
    )
    if obs_start != day_ms or obs_end != day_end_ms:
        raise ValueError("Manifest UTC-day identity mismatch")

    expected_data_file = partition_data_path(policy.base, interval, day_ms)
    if payload["data_file"] != expected_data_file:
        raise ValueError("Manifest data_file mismatch")

    data_sha256 = _strict_sha256("data_sha256", payload["data_sha256"])
    row_count = _strict_int("row_count", payload["row_count"], minimum=0)
    obs_count = _strict_int(
        "observed_slot_count", payload["observed_slot_count"], minimum=0
    )
    cap = max_rows_per_day(interval)
    if row_count > cap or obs_count != row_count:
        raise ValueError("Manifest row_count/observed_slot_count mismatch or overflow")

    if payload["market_completeness"] != MARKET_COMPLETENESS_UNPROVEN:
        raise ValueError("Unsupported market_completeness value")

    query_ranges = _parse_canonical_range_list(
        payload,
        "successful_query_ranges",
        interval_ms=interval,
        day_ms=day_ms,
        day_end_ms=day_end_ms,
    )
    observed_ranges = _parse_canonical_range_list(
        payload,
        "observed_slot_ranges",
        interval_ms=interval,
        day_ms=day_ms,
        day_end_ms=day_end_ms,
    )
    if _count_slots(observed_ranges, interval) != obs_count:
        raise ValueError("Manifest observed_slot_ranges disagrees with count")

    return PartitionManifest(
        schema=PARTITION_MANIFEST_SCHEMA,
        base=policy.base,
        market=policy.price_market,
        source_interval_ms=interval,
        partition_start_ms=day_ms,
        partition_end_ms=day_end_ms,
        data_file=expected_data_file,
        data_sha256=data_sha256,
        row_count=row_count,
        observed_slot_count=obs_count,
        successful_query_ranges=query_ranges,
        observed_slot_ranges=observed_ranges,
        market_completeness=MARKET_COMPLETENESS_UNPROVEN,
    )


def write_partition_manifest(root: Path, manifest: PartitionManifest) -> Path:
    relative = partition_manifest_path(
        manifest.base, manifest.source_interval_ms, manifest.partition_start_ms
    )
    target = Path(root) / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=target.parent,
    )
    descriptor_owned = True
    try:
        handle = os.fdopen(descriptor, "wb")
        descriptor_owned = False
        with handle:
            handle.write(manifest.to_bytes())
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, target)
    except BaseException as exc:
        if descriptor_owned:
            try:
                os.close(descriptor)
            except OSError as cleanup_error:
                exc.add_note(
                    f"Could not close manifest temporary fd: {cleanup_error}"
                )
        try:
            Path(temp_name).unlink(missing_ok=True)
        except OSError as cleanup_error:
            exc.add_note(
                f"Could not remove manifest temporary file {temp_name}: {cleanup_error}"
            )
        raise
    return target