from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import SecretStr

from collector.config import DEFAULT_HF_REPO_ID, CollectorSettings


def test_default_settings_and_multi_tf_values(tmp_path: Path) -> None:
    settings = CollectorSettings(
        _env_file=None,
        hf_token=SecretStr("secret-token"),
        work_dir=tmp_path / "work",
    )
    assert DEFAULT_HF_REPO_ID == "maTayefi/smp-aggr-binance-ohlc"
    assert settings.hf_repo_id == DEFAULT_HF_REPO_ID
    assert "secret-token" not in repr(settings)
    assert settings.resolved_work_dir == (tmp_path / "work").resolve()
    assert settings.rolling_refetch_hours_for(5_000) == 7
    assert settings.rolling_refetch_hours_for(15_000) == 24
    assert settings.rolling_refetch_hours_for(60_000) == 72
    assert settings.retention_days_for(5_000) == 90
    assert settings.retention_days_for(15_000) == 180
    assert settings.retention_days_for(60_000) == 365
    assert settings.max_chunk_hours_for(5_000) == 24
    assert settings.max_chunk_hours_for(15_000) == 72
    assert settings.max_chunk_hours_for(60_000) == 168


def test_validation_rejects_bad_bounds() -> None:
    with pytest.raises(ValueError, match="at least 60"):
        CollectorSettings(_env_file=None, source_finalization_lag_seconds=55)
    with pytest.raises(ValueError, match="align to five seconds"):
        CollectorSettings(_env_file=None, source_finalization_lag_seconds=61)
    with pytest.raises(ValueError, match="<= 500"):
        CollectorSettings(_env_file=None, hf_commit_operation_limit=501)
    with pytest.raises(ValueError, match="at least 1024"):
        CollectorSettings(_env_file=None, request_max_response_bytes=512)
    with pytest.raises(ValueError, match="positive integer"):
        CollectorSettings(_env_file=None, retention_days_5s=True)
    with pytest.raises(ValueError, match="must be finite and > 0"):
        CollectorSettings(_env_file=None, request_timeout_seconds=float("nan"))