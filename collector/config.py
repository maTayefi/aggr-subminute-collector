"""Environment-backed configuration for the multi-TF Binance OHLC collector."""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from collector.market_policy import BASE_STEP_MS, validate_interval_ms

DEFAULT_HF_REPO_ID = "maTayefi/smp-aggr-binance-ohlc"


class CollectorSettings(BaseSettings):
    """Runtime configuration for GitHub Actions and local dry runs."""

    model_config = SettingsConfigDict(
        env_prefix="AGGR_COLLECTOR_",
        case_sensitive=False,
        env_file=".env",
        extra="ignore",
    )

    hf_repo_id: str = DEFAULT_HF_REPO_ID
    hf_repo_type: str = "dataset"
    hf_revision: str = "main"

    hf_token: SecretStr = Field(
        default_factory=lambda: SecretStr(""),
        repr=False,
    )

    work_dir: Path = Path(".collector_work")

    # Per-timeframe rolling refetch windows (hours).
    rolling_refetch_hours_5s: int = 7
    rolling_refetch_hours_15s: int = 24
    rolling_refetch_hours_1m: int = 72

    # Per-timeframe retention (days).
    retention_days_5s: int = 90
    retention_days_15s: int = 180
    retention_days_1m: int = 365

    # Per-timeframe max span per HTTP GET request (hours).
    max_chunk_hours_5s: int = 24
    max_chunk_hours_15s: int = 72
    max_chunk_hours_1m: int = 168

    # Stay behind the current clock so pending aggr-server bars are not archived.
    source_finalization_lag_seconds: int = 60

    request_timeout_seconds: float = 30.0
    request_max_attempts: int = 4
    request_initial_backoff_seconds: float = 1.0
    request_max_response_bytes: int = 16 * 1024 * 1024

    hf_read_max_attempts: int = 4
    hf_read_initial_backoff_seconds: float = 1.0
    hf_commit_operation_limit: int = 500

    @field_validator("hf_repo_id", "hf_repo_type", "hf_revision")
    @classmethod
    def _nonblank_text(cls, value: str) -> str:
        output = str(value or "").strip()
        if not output:
            raise ValueError("must be non-empty")
        return output

    @field_validator(
        "rolling_refetch_hours_5s",
        "rolling_refetch_hours_15s",
        "rolling_refetch_hours_1m",
        "retention_days_5s",
        "retention_days_15s",
        "retention_days_1m",
        "max_chunk_hours_5s",
        "max_chunk_hours_15s",
        "max_chunk_hours_1m",
        "source_finalization_lag_seconds",
        "request_max_attempts",
        "request_max_response_bytes",
        "hf_read_max_attempts",
        "hf_commit_operation_limit",
        mode="before",
    )
    @classmethod
    def _positive_integer(cls, value: Any) -> int:
        if isinstance(value, bool):
            raise ValueError("must be a positive integer, not bool")
        if isinstance(value, int):
            output = value
        elif isinstance(value, str):
            text = value.strip()
            if not text or not text.isdigit():
                raise ValueError(f"must be a positive integer; got {value!r}")
            output = int(text)
        else:
            raise ValueError(f"must be a positive integer; got {value!r}")
        if output <= 0:
            raise ValueError("must be > 0")
        return output

    @field_validator(
        "request_timeout_seconds",
        "request_initial_backoff_seconds",
        "hf_read_initial_backoff_seconds",
        mode="before",
    )
    @classmethod
    def _positive_float(cls, value: Any) -> float:
        if isinstance(value, bool):
            raise ValueError("must be a positive finite number, not bool")
        try:
            output = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"must be a positive finite number; got {value!r}"
            ) from exc
        if not math.isfinite(output) or output <= 0.0:
            raise ValueError("must be finite and > 0")
        return output

    @model_validator(mode="after")
    def _validate_collector_contract(self) -> CollectorSettings:
        if self.hf_repo_type != "dataset":
            raise ValueError("hf_repo_type must be 'dataset' for the private archive")
        if self.source_finalization_lag_seconds < 60:
            raise ValueError(
                "source_finalization_lag_seconds must be at least 60 seconds"
            )
        if (self.source_finalization_lag_seconds * 1_000) % BASE_STEP_MS != 0:
            raise ValueError(
                "source_finalization_lag_seconds must align to five seconds"
            )
        if self.request_max_response_bytes < 1_024:
            raise ValueError("request_max_response_bytes must be at least 1024")
        if self.hf_commit_operation_limit > 500:
            raise ValueError("hf_commit_operation_limit must be <= 500")
        return self

    def rolling_refetch_hours_for(self, interval_ms: int) -> int:
        interval = validate_interval_ms(interval_ms)
        if interval == 5_000:
            return self.rolling_refetch_hours_5s
        if interval == 15_000:
            return self.rolling_refetch_hours_15s
        return self.rolling_refetch_hours_1m

    def retention_days_for(self, interval_ms: int) -> int:
        interval = validate_interval_ms(interval_ms)
        if interval == 5_000:
            return self.retention_days_5s
        if interval == 15_000:
            return self.retention_days_15s
        return self.retention_days_1m

    def max_chunk_hours_for(self, interval_ms: int) -> int:
        interval = validate_interval_ms(interval_ms)
        if interval == 5_000:
            return self.max_chunk_hours_5s
        if interval == 15_000:
            return self.max_chunk_hours_15s
        return self.max_chunk_hours_1m

    @property
    def resolved_work_dir(self) -> Path:
        return self.work_dir.expanduser().resolve()

    def require_hf_token(self) -> str:
        token = self.hf_token.get_secret_value().strip()
        if not token:
            raise RuntimeError(
                "A private Hugging Face write token is required. Set "
                "AGGR_COLLECTOR_HF_TOKEN locally or the HF_TOKEN GitHub "
                "Actions secret mapped to that environment variable."
            )
        return token