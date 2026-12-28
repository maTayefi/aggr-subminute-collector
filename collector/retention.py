"""Per-timeframe bounded UTC-day retention planning for collector-owned paths."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
import re

from collector.hf_store import normalize_repo_path
from collector.market_policy import DAY_MS, SUPPORTED_INTERVALS_MS

_ARCHIVE_OBJECT_RE = re.compile(
    r"^(?P<family>ohlc|coverage)/"
    r"(?P<base>BTC|ETH)/"
    r"(?P<interval_ms>5000|15000|60000)/"
    r"(?P<year>\d{4})/"
    r"(?P<month>\d{2})/"
    r"(?P<day>\d{2})"
    r"(?P<suffix>\.parquet|\.json)$"
)


def archive_object_identity(path_in_repo: str) -> tuple[int, str, int] | None:
    """Return ``(day_start_ms, base, interval_ms)`` or None for unrelated paths."""
    path = normalize_repo_path(path_in_repo)
    match = _ARCHIVE_OBJECT_RE.fullmatch(path)
    if match is None:
        return None
    family = match.group("family")
    suffix = match.group("suffix")
    if family == "ohlc" and suffix != ".parquet":
        return None
    if family == "coverage" and suffix != ".json":
        return None
    try:
        timestamp = datetime(
            int(match.group("year")),
            int(match.group("month")),
            int(match.group("day")),
            tzinfo=timezone.utc,
        )
    except ValueError:
        return None
    return (
        int(timestamp.timestamp()) * 1_000,
        str(match.group("base")),
        int(match.group("interval_ms")),
    )


def plan_retention_deletions(
    repository_files: Iterable[str],
    *,
    cutoff_ms_by_interval: Mapping[int, int],
    eligible_lanes: Iterable[tuple[str, int]] | None = None,
    protected_paths: Iterable[str] = (),
    max_deletions: int = 500,
) -> tuple[str, ...]:
    """Plan oldest-first atomic day-pair deletions within ``max_deletions``."""
    for interval_ms in SUPPORTED_INTERVALS_MS:
        if interval_ms in cutoff_ms_by_interval:
            cutoff = cutoff_ms_by_interval[interval_ms]
            if isinstance(cutoff, bool) or not isinstance(cutoff, int) or cutoff <= 0:
                raise ValueError(
                    f"cutoff_ms for {interval_ms} must be a positive integer"
                )
    if (
        isinstance(max_deletions, bool)
        or not isinstance(max_deletions, int)
        or not 0 <= max_deletions <= 500
    ):
        raise ValueError("max_deletions must be inside [0, 500]")

    allowed_lanes = None if eligible_lanes is None else frozenset(eligible_lanes)
    protected = {
        normalize_repo_path(path) for path in protected_paths if str(path or "").strip()
    }

    expired_by_partition: dict[tuple[int, str, int], list[str]] = {}
    for raw_path in repository_files:
        if not str(raw_path or "").strip():
            continue
        path = normalize_repo_path(raw_path)
        if path in protected:
            continue
        identity = archive_object_identity(path)
        if identity is None:
            continue
        day_start_ms, base, interval_ms = identity
        if allowed_lanes is not None and (base, interval_ms) not in allowed_lanes:
            continue
        cutoff_ms = cutoff_ms_by_interval.get(interval_ms)
        if cutoff_ms is None or day_start_ms + DAY_MS > cutoff_ms:
            continue
        expired_by_partition.setdefault(identity, []).append(path)

    planned: list[str] = []
    for key in sorted(expired_by_partition):
        paths = sorted(set(expired_by_partition[key]))
        has_manifest = any(path.startswith("coverage/") for path in paths)
        has_parquet = any(path.startswith("ohlc/") for path in paths)
        if has_manifest and has_parquet:
            if len(planned) + len(paths) > max_deletions:
                break
            planned.extend(paths)
            continue
        remaining = max_deletions - len(planned)
        if remaining <= 0:
            break
        planned.extend(paths[:remaining])

    return tuple(planned)