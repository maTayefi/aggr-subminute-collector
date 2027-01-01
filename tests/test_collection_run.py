from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import shutil

import pytest
from pydantic import SecretStr

from collector.aggr_client import AggrHistoricalResponse
from collector.config import CollectorSettings
from collector.hf_store import AtomicCommitResult, RemoteObject, sha256_file
from collector.market_policy import HEALTH_STATUS_PATH
from collector.models import OhlcBar
from collector.run import (
    CollectionWindow,
    _intersecting_day_starts,
    _split_window_chunks,
    _validate_addition_upper_bound,
    rolling_collection_window,
)
from collector.run import (
    PartialCollectionError,
    plan_collection_publication,
    prepare_collection_run,
    publish_collection_run,
)


class _MemoryStore:
    BASE = "base-sha"
    COMMITTED = "commit-sha"

    def __init__(self, root: Path, settings: CollectorSettings) -> None:
        self.remote_root = root / "remote"
        self.remote_root.mkdir(parents=True)
        self.settings = settings
        self.commits: list[dict] = []

    def current_revision(self) -> str:
        return self.BASE

    def download_optional(self, path_in_repo: str, *, force_download: bool = True, revision=None):
        _ = force_download, revision
        path = self.remote_root / path_in_repo
        if not path.is_file():
            return None
        return RemoteObject(
            path_in_repo=path_in_repo,
            local_path=path,
            size_bytes=path.stat().st_size,
            sha256=sha256_file(path),
        )

    def require_download(self, path_in_repo: str, *, force_download: bool = True, revision=None):
        obj = self.download_optional(path_in_repo, force_download=force_download, revision=revision)
        if obj is None:
            raise FileNotFoundError(path_in_repo)
        return obj

    def list_files(self, *, prefix: str = "", revision=None) -> tuple[str, ...]:
        _ = prefix, revision
        return tuple(
            sorted(
                p.relative_to(self.remote_root).as_posix()
                for p in self.remote_root.rglob("*")
                if p.is_file()
            )
        )

    def commit_atomic(self, additions, deletions, *, parent_revision: str, commit_message: str):
        assert parent_revision == self.BASE
        self.commits.append(
            {
                "additions": tuple(sorted(additions)),
                "deletions": tuple(sorted(deletions)),
                "message": commit_message,
            }
        )
        for rel, src in additions.items():
            dest = self.remote_root / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dest)
        for rel in deletions:
            (self.remote_root / rel).unlink(missing_ok=True)
        return AtomicCommitResult(
            parent_revision=parent_revision,
            committed_revision=self.COMMITTED,
            added_paths=tuple(sorted(additions)),
            deleted_paths=tuple(sorted(deletions)),
        )


class _StubClient:
    def __init__(self, *, fail_lanes: set[tuple[str, int]] = frozenset()) -> None:
        self.fail_lanes = fail_lanes

    def poll_session(self):
        from contextlib import nullcontext

        return nullcontext()

    def fetch(self, *, policy, from_ms: int, to_ms: int, timeframe_ms: int):
        if (policy.base, timeframe_ms) in self.fail_lanes:
            raise RuntimeError(f"synthetic failure for {policy.base}/{timeframe_ms}")
        bar = OhlcBar(
            ts_utc_seconds=from_ms // 1_000,
            open=100.0,
            high=102.0,
            low=99.0,
            close=101.0,
        )
        return AggrHistoricalResponse(
            bars=(bar,),
            exact_duplicates_dropped=0,
            liquidation_only_rows_dropped=0,
            source_row_count=1,
            request_from_ms=from_ms,
            request_to_ms=to_ms,
            timeframe_ms=timeframe_ms,
        )


def test_unchanged_rerun_skips_parquet_and_manifest_uploads(tmp_path: Path) -> None:
    settings = CollectorSettings(
        _env_file=None,
        hf_token=SecretStr("t"),
        work_dir=tmp_path / "work",
    )
    store = _MemoryStore(tmp_path, settings)
    now = datetime(2026, 8, 12, 12, 0, 0, tzinfo=timezone.utc)
    client = _StubClient()

    first = prepare_collection_run(settings, client=client, store=store, now_utc=now)
    pub1 = publish_collection_run(store, first)
    assert pub1.outcome == "ok"
    assert pub1.uploaded_data_files
    assert HEALTH_STATUS_PATH in store.list_files()

    second = prepare_collection_run(settings, client=client, store=store, now_utc=now)
    plan2 = plan_collection_publication(store, second)
    assert plan2.data_files == ()
    assert plan2.manifest_files == ()
    assert plan2.additions == {}
    pub2 = publish_collection_run(store, second, plan=plan2)
    assert pub2.outcome == "noop_unchanged"
    assert len(store.commits) == 1


def test_partial_lane_failure_publishes_healthy_lanes_and_raises_degraded(
    tmp_path: Path,
) -> None:
    settings = CollectorSettings(
        _env_file=None,
        hf_token=SecretStr("t"),
        work_dir=tmp_path / "work",
    )
    store = _MemoryStore(tmp_path, settings)
    now = datetime(2026, 8, 12, 12, 0, 0, tzinfo=timezone.utc)
    client = _StubClient(fail_lanes={("BTC", 5_000)})

    prepared = prepare_collection_run(settings, client=client, store=store, now_utc=now)
    assert len(prepared.degraded_lanes) == 1
    assert len(prepared.healthy_lanes) == 5

    with pytest.raises(PartialCollectionError) as exc_info:
        publish_collection_run(store, prepared)
    assert exc_info.value.published.outcome == "partial_degraded"
    assert len(store.commits) == 1
    health = json.loads((store.remote_root / HEALTH_STATUS_PATH).read_text())
    assert health["lanes"]["BTC/5000"]["status"] == "degraded"
    assert health["lanes"]["ETH/60000"]["status"] == "ok"
    assert not any("/5000/" in p and "/BTC/" in p for p in store.commits[0]["additions"])


@pytest.mark.parametrize(
    ("interval_ms", "refetch_hours"),
    [(5_000, 7), (15_000, 24), (60_000, 72)],
)
def test_rolling_window_per_tf_frontier_and_lag(
    tmp_path: Path, interval_ms: int, refetch_hours: int
) -> None:
    settings = CollectorSettings(
        _env_file=None, hf_token=SecretStr("t"), work_dir=tmp_path / "w"
    )
    now = datetime(2026, 8, 13, 12, 34, 47, tzinfo=timezone.utc)
    window = rolling_collection_window(settings, interval_ms=interval_ms, now_utc=now)
    now_ms = int(now.timestamp() * 1_000)
    safe_ms = now_ms - settings.source_finalization_lag_seconds * 1_000
    expected_to = safe_ms - (safe_ms % interval_ms)
    assert window.to_ms == expected_to
    assert window.to_ms % interval_ms == 0
    assert window.from_ms == window.to_ms - refetch_hours * 3_600_000
    assert window.from_ms % interval_ms == 0
    assert window.to_ms <= now_ms - 60_000


def test_split_window_chunks_covers_range_contiguously() -> None:
    day = 1_786_492_800_000
    window = CollectionWindow(from_ms=day, to_ms=day + 50 * 3_600_000)
    chunks = _split_window_chunks(window, max_chunk_hours=24, interval_ms=5_000)
    assert chunks[0].from_ms == day
    assert chunks[-1].to_ms == window.to_ms
    for left, right in zip(chunks, chunks[1:]):
        assert left.to_ms == right.from_ms
    for chunk in chunks:
        assert 0 < chunk.duration_ms <= 24 * 3_600_000


def test_intersecting_day_starts_spans_partial_days() -> None:
    day = 1_786_492_800_000
    window = CollectionWindow(
        from_ms=day + 3_600_000, to_ms=day + 86_400_000 + 3_600_000
    )
    assert _intersecting_day_starts(window, 60_000) == (day, day + 86_400_000)


def test_validate_addition_upper_bound_reserves_health_slot() -> None:
    day = 1_786_492_800_000
    too_big = CollectionWindow(from_ms=day, to_ms=day + 250 * 86_400_000)
    with pytest.raises(ValueError, match="exceeding limit"):
        _validate_addition_upper_bound({("BTC", 60_000): too_big}, commit_limit=500)
    fits = CollectionWindow(from_ms=day, to_ms=day + 249 * 86_400_000)
    _validate_addition_upper_bound({("BTC", 60_000): fits}, commit_limit=500)


def test_oversized_manual_window_rejected_before_any_io(tmp_path: Path) -> None:
    settings = CollectorSettings(
        _env_file=None, hf_token=SecretStr("t"), work_dir=tmp_path / "w"
    )

    class _NoIOStore:
        def current_revision(self):
            raise AssertionError("revision discovery must not run")

        def download_optional(self, *a, **k):
            raise AssertionError("download must not run")

        def list_files(self, *a, **k):
            raise AssertionError("listing must not run")

    class _NoIOClient:
        def poll_session(self):
            raise AssertionError("fetch must not run")

        def fetch(self, **k):
            raise AssertionError("fetch must not run")

    day = 1_786_492_800_000
    window = CollectionWindow(from_ms=day, to_ms=day + 300 * 86_400_000)
    with pytest.raises(ValueError, match="exceeding limit"):
        prepare_collection_run(
            settings,
            client=_NoIOClient(),
            store=_NoIOStore(),
            bases=("BTC",),
            intervals_ms=(60_000,),
            window_override=window,
        )


def test_degraded_lane_recovery_marks_health_ok(tmp_path: Path) -> None:
    settings = CollectorSettings(
        _env_file=None, hf_token=SecretStr("t"), work_dir=tmp_path / "work"
    )
    store = _MemoryStore(tmp_path, settings)
    now = datetime(2026, 8, 12, 12, 0, 0, tzinfo=timezone.utc)
    failing = _StubClient(fail_lanes={("BTC", 5_000)})
    prepared1 = prepare_collection_run(settings, client=failing, store=store, now_utc=now)
    with pytest.raises(PartialCollectionError):
        publish_collection_run(store, prepared1)
    health1 = json.loads((store.remote_root / HEALTH_STATUS_PATH).read_text())
    assert health1["lanes"]["BTC/5000"]["status"] == "degraded"

    healthy = _StubClient()
    prepared2 = prepare_collection_run(settings, client=healthy, store=store, now_utc=now)
    plan2 = plan_collection_publication(store, prepared2)
    assert plan2.health_updated is True
    pub2 = publish_collection_run(store, prepared2, plan=plan2)
    assert pub2.outcome == "ok"
    health2 = json.loads((store.remote_root / HEALTH_STATUS_PATH).read_text())
    assert health2["lanes"]["BTC/5000"]["status"] in {"ok", "noop_unchanged"}
    assert health2["lanes"]["BTC/5000"]["last_error"] is None
    assert health2["lanes"]["BTC/5000"]["last_successful_query_end_utc"] is not None


def test_naive_clock_and_empty_lane_selection_are_refused_before_io(
    tmp_path: Path,
) -> None:
    """Both guards must fire before any client/store attribute is touched."""
    settings = CollectorSettings(
        _env_file=None,
        hf_token=SecretStr("t"),
        work_dir=tmp_path / "w",
    )
    with pytest.raises(ValueError, match="timezone-aware"):
        rolling_collection_window(
            settings,
            interval_ms=60_000,
            now_utc=datetime(2026, 8, 13, 12, 0, 0),
        )
    for kwargs in ({"bases": ()}, {"intervals_ms": ()}):
        with pytest.raises(ValueError, match="At least one base and one timeframe"):
            prepare_collection_run(
                settings, client=object(), store=object(), **kwargs
            )


def test_chunk_budget_guard_and_utc_day_grouping_and_clipping() -> None:
    """`_bars_by_day` and `_query_range_for_day` decide which partition each
    observation lands in and what provenance that day receives."""
    from collector.manifest import TimeRange
    from collector.market_policy import DAY_MS
    from collector.run import _bars_by_day, _query_range_for_day

    day = 1_786_492_800_000
    day_s = day // 1_000
    window = CollectionWindow(from_ms=day, to_ms=day + 3_600_000)
    for bad_hours in (0, -1):
        with pytest.raises(ValueError, match="aligned to interval_ms"):
            _split_window_chunks(
                window, max_chunk_hours=bad_hours, interval_ms=60_000
            )

    bars = (
        OhlcBar(day_s, 100.0, 101.0, 99.0, 100.0),
        OhlcBar(day_s + 60, 100.0, 101.0, 99.0, 100.0),
        OhlcBar(day_s + DAY_MS // 1_000, 100.0, 101.0, 99.0, 100.0),
    )
    grouped = _bars_by_day(bars)
    assert tuple(grouped) == (day, day + DAY_MS)
    assert [b.ts_utc_seconds for b in grouped[day]] == [day_s, day_s + 60]
    assert len(grouped[day + DAY_MS]) == 1
    assert _bars_by_day(()) == {}

    assert _query_range_for_day(window, day) == (
        TimeRange(day, day + 3_600_000),
    )
    assert _query_range_for_day(window, day + DAY_MS) == ()
    straddling = CollectionWindow(
        from_ms=day + DAY_MS - 3_600_000,
        to_ms=day + DAY_MS + 3_600_000,
    )
    assert _query_range_for_day(straddling, day) == (
        TimeRange(day + DAY_MS - 3_600_000, day + DAY_MS),
    )
    assert _query_range_for_day(straddling, day + DAY_MS) == (
        TimeRange(day + DAY_MS, day + DAY_MS + 3_600_000),
    )