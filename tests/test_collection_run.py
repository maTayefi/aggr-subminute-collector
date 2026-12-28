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