"""Strict streaming Binance OHLC client for multi-timeframe aggr.trade GETs."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
import json
import math
import time
from typing import Any
from urllib.parse import quote

import httpx

from collector.market_policy import MarketPolicy, validate_interval_ms
from collector.models import (
    OhlcBar,
    nonnegative_count,
    nonnegative_float,
    validate_positive_ohlc,
)

AGGR_HISTORICAL_BASE_URL = "https://api.aggr.trade/historical"

_RETRYABLE_HTTP_STATUSES = frozenset({408, 425, 429})
_MAX_AGGR_REDIRECTS = 20
_MAX_AGGR_INTEGER = (1 << 63) - 1
_DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024

_REQUIRED_OHLC_COLUMNS = frozenset({"time", "market", "open", "high", "low", "close"})
_LIQ_CHECK_COLUMNS = frozenset({"cbuy", "csell", "vbuy", "vsell", "lbuy", "lsell"})

_AGGR_HEADERS = {
    "Accept": "application/json, */*",
    "Accept-Encoding": "identity",
    "Origin": "https://charts.aggr.trade",
    "Referer": "https://charts.aggr.trade/",
    "User-Agent": "Mozilla/5.0 (compatible; binance-ohlc-collector/1.0)",
}


def _strict_integer(
    name: str,
    value: Any,
    *,
    minimum: int = 0,
) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer, not bool")
    if isinstance(value, (int, Decimal)):
        numeric = value
    elif isinstance(value, str):
        try:
            numeric = Decimal(value.strip())
        except InvalidOperation as exc:
            raise ValueError(f"{name} must be an exact integer; got {value!r}") from exc
    else:
        raise ValueError(f"{name} must be an exact integer; got {value!r}")

    if isinstance(numeric, Decimal) and not numeric.is_finite():
        raise ValueError(f"{name} must be an exact integer; got {value!r}")
    if numeric < minimum:
        raise ValueError(f"{name} must be >= {minimum}; got {numeric}")
    if numeric > _MAX_AGGR_INTEGER:
        raise ValueError(f"{name} exceeds signed 64-bit integer limit")
    if isinstance(numeric, Decimal) and numeric != numeric.to_integral_value():
        raise ValueError(f"{name} must be an exact integer; got {value!r}")
    return int(numeric)


def _strict_ms_boundary(name: str, value: Any, *, interval_ms: int) -> int:
    output = _strict_integer(name, value, minimum=1)
    if output % interval_ms != 0:
        raise ValueError(
            f"{name} must align to {interval_ms} milliseconds; got {output}"
        )
    return output


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"AGGR JSON contains non-finite constant: {value}")


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"AGGR JSON contains duplicate key: {key!r}")
        result[key] = value
    return result


def _retry_after_seconds(value: Any) -> float:
    text = str(value or "").strip()
    if not text:
        return 0.0
    try:
        numeric = float(text)
    except ValueError:
        numeric = None
    if numeric is not None:
        return max(0.0, numeric) if math.isfinite(numeric) else 0.0
    try:
        retry_at = parsedate_to_datetime(text)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    if retry_at.tzinfo is None or retry_at.utcoffset() is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    try:
        retry_at_utc = retry_at.astimezone(timezone.utc)
    except OverflowError:
        return 0.0
    return max(0.0, (retry_at_utc - datetime.now(tz=timezone.utc)).total_seconds())


@dataclass(frozen=True, slots=True)
class AggrHistoricalResponse:
    bars: tuple[OhlcBar, ...]
    exact_duplicates_dropped: int
    liquidation_only_rows_dropped: int
    source_row_count: int
    request_from_ms: int
    request_to_ms: int
    timeframe_ms: int

    @property
    def unique_bar_count(self) -> int:
        return len(self.bars)


def build_historical_url(
    *,
    from_ms: int,
    to_ms: int,
    timeframe_ms: int,
    market: str,
    base_url: str = AGGR_HISTORICAL_BASE_URL,
) -> str:
    interval = validate_interval_ms(timeframe_ms)
    start = _strict_ms_boundary("from_ms", from_ms, interval_ms=interval)
    end = _strict_ms_boundary("to_ms", to_ms, interval_ms=interval)
    if end <= start:
        raise ValueError(
            "to_ms must be greater than from_ms under [from, to) semantics"
        )
    cleaned = str(market or "").strip()
    if not cleaned:
        raise ValueError("market must be non-empty")
    return (
        f"{str(base_url).rstrip('/')}/{start}/{end}/{interval}/"
        f"{quote(cleaned, safe='')}"
    )


def _column_map(payload: dict[str, Any]) -> dict[str, int]:
    columns = payload.get("columns")
    if not isinstance(columns, dict):
        raise ValueError("AGGR response columns must be an object")
    missing = sorted(_REQUIRED_OHLC_COLUMNS - set(columns))
    if missing:
        raise ValueError(f"AGGR response is missing required columns: {missing}")

    output: dict[str, int] = {}
    for name in sorted(columns):
        if name in _REQUIRED_OHLC_COLUMNS or name in _LIQ_CHECK_COLUMNS:
            output[name] = _strict_integer(
                f"AGGR column index for {name!r}", columns[name], minimum=0
            )
    if len(set(output.values())) != len(output):
        raise ValueError(
            "AGGR response maps multiple recognized fields to the same index"
        )
    return output


def _row_value(row: list[Any], columns: dict[str, int], name: str) -> Any:
    index = columns[name]
    if index >= len(row):
        raise ValueError(f"AGGR row has no value for column {name!r} at index {index}")
    return row[index]


def _timestamp_seconds(
    raw: Any,
    *,
    row_number: int,
    from_ms: int,
    to_ms: int,
    interval_ms: int,
) -> int:
    timestamp = _strict_integer(f"AGGR row {row_number} time", raw, minimum=1)
    interval_s = interval_ms // 1_000
    if timestamp % interval_s != 0:
        raise ValueError(
            f"AGGR row {row_number}: time {timestamp} is not aligned to {interval_s}s"
        )
    timestamp_ms = timestamp * 1_000
    if timestamp_ms < from_ms or timestamp_ms >= to_ms:
        raise ValueError(
            f"AGGR row {row_number}: time {timestamp} is outside requested "
            f"[{from_ms}, {to_ms}) millisecond range"
        )
    return timestamp


def _validate_liquidation_only_row(
    row: list[Any],
    columns: dict[str, int],
    *,
    context: str,
) -> tuple[float | None, float | None]:
    missing = sorted(_LIQ_CHECK_COLUMNS - set(columns))
    if missing:
        raise ValueError(
            f"{context}: fully null OHLC cannot be validated without columns {missing}"
        )
    raw_trade = tuple(_row_value(row, columns, name) for name in ("cbuy", "csell", "vbuy", "vsell"))
    trade_nulls = sum(value is None for value in raw_trade)
    lbuy = nonnegative_float(_row_value(row, columns, "lbuy"), name=f"{context}.lbuy", allow_none=True)
    lsell = nonnegative_float(_row_value(row, columns, "lsell"), name=f"{context}.lsell", allow_none=True)
    if trade_nulls == 4:
        if lbuy is None and lsell is None:
            raise ValueError(f"{context}: all trade and liquidation fields are null")
    elif trade_nulls:
        raise ValueError(
            f"{context}: trade fields must be fully present or fully null"
        )
    else:
        cbuy = nonnegative_count(raw_trade[0], name=f"{context}.cbuy")
        csell = nonnegative_count(raw_trade[1], name=f"{context}.csell")
        vbuy = nonnegative_float(raw_trade[2], name=f"{context}.vbuy")
        vsell = nonnegative_float(raw_trade[3], name=f"{context}.vsell")
        if cbuy or csell or vbuy or vsell:
            raise ValueError(
                f"{context}: fully null OHLC has ordinary trade activity"
            )
    if not ((lbuy is not None and lbuy > 0.0) or (lsell is not None and lsell > 0.0)):
        raise ValueError(
            f"{context}: fully null OHLC requires positive liquidation activity"
        )
    return lbuy, lsell


def parse_aggr_historical_payload(
    payload: Any,
    *,
    policy: MarketPolicy,
    from_ms: int,
    to_ms: int,
    timeframe_ms: int,
) -> AggrHistoricalResponse:
    """Parse one AGGR response into unique Binance OHLC bars only."""
    interval = validate_interval_ms(timeframe_ms)
    start = _strict_ms_boundary("from_ms", from_ms, interval_ms=interval)
    end = _strict_ms_boundary("to_ms", to_ms, interval_ms=interval)
    if end <= start:
        raise ValueError("to_ms must be greater than from_ms")
    if not isinstance(payload, dict):
        raise ValueError("AGGR response must be one JSON object")
    if payload.get("format") != "point":
        raise ValueError(f"Unsupported AGGR response format: {payload.get('format')!r}")

    results = payload.get("results")
    raw_columns = payload.get("columns")
    if not isinstance(results, list):
        raise ValueError("AGGR response results must be a list")
    if not isinstance(raw_columns, dict):
        raise ValueError("AGGR response columns must be an object")

    if not results:
        if raw_columns:
            _column_map(payload)
        return AggrHistoricalResponse(
            bars=(),
            exact_duplicates_dropped=0,
            liquidation_only_rows_dropped=0,
            source_row_count=0,
            request_from_ms=start,
            request_to_ms=end,
            timeframe_ms=interval,
        )

    columns = _column_map(payload)
    expected_market = policy.price_market
    unique_bars: dict[int, OhlcBar] = {}
    unique_null_rows: dict[int, tuple[float | None, float | None]] = {}
    exact_duplicates = 0
    liq_dropped = 0

    for row_number, raw_row in enumerate(results, start=1):
        if not isinstance(raw_row, list):
            raise ValueError(f"AGGR result row {row_number} must be a list")
        context = f"AGGR row {row_number}"
        timestamp = _timestamp_seconds(
            _row_value(raw_row, columns, "time"),
            row_number=row_number,
            from_ms=start,
            to_ms=end,
            interval_ms=interval,
        )
        market = str(_row_value(raw_row, columns, "market") or "").strip()
        if market != expected_market:
            raise ValueError(
                f"{context}: expected market {expected_market!r}, got {market!r}"
            )

        raw_ohlc = tuple(
            _row_value(raw_row, columns, name)
            for name in ("open", "high", "low", "close")
        )
        null_count = sum(value is None for value in raw_ohlc)

        if null_count == 4:
            if timestamp in unique_bars:
                raise ValueError(
                    f"Conflicting AGGR rows at timestamp {timestamp}: OHLC vs null"
                )
            liq_pair = _validate_liquidation_only_row(
                raw_row, columns, context=context
            )
            previous_liq = unique_null_rows.get(timestamp)
            if previous_liq is not None:
                if previous_liq != liq_pair:
                    raise ValueError(
                        f"Conflicting liquidation-only rows at timestamp {timestamp}"
                    )
                exact_duplicates += 1
                continue
            unique_null_rows[timestamp] = liq_pair
            liq_dropped += 1
            continue

        if null_count:
            raise ValueError(f"{context}: OHLC must be fully present or fully null")

        if timestamp in unique_null_rows:
            raise ValueError(
                f"Conflicting AGGR rows at timestamp {timestamp}: null vs OHLC"
            )

        o, h, l_, c = validate_positive_ohlc(
            open_=raw_ohlc[0],
            high=raw_ohlc[1],
            low=raw_ohlc[2],
            close=raw_ohlc[3],
            context=context,
        )
        bar = OhlcBar(ts_utc_seconds=timestamp, open=o, high=h, low=l_, close=c)
        existing = unique_bars.get(timestamp)
        if existing is not None:
            if existing != bar:
                raise ValueError(
                    f"Conflicting AGGR rows share timestamp {timestamp}"
                )
            exact_duplicates += 1
            continue
        unique_bars[timestamp] = bar

    bars = tuple(unique_bars[ts] for ts in sorted(unique_bars))
    return AggrHistoricalResponse(
        bars=bars,
        exact_duplicates_dropped=exact_duplicates,
        liquidation_only_rows_dropped=liq_dropped,
        source_row_count=len(results),
        request_from_ms=start,
        request_to_ms=end,
        timeframe_ms=interval,
    )


class _RetryableAggrError(RuntimeError):
    def __init__(self, message: str, *, retry_after_seconds: float = 0.0) -> None:
        super().__init__(message)
        self.retry_after_seconds = float(retry_after_seconds)


@contextmanager
def _open_aggr_response(client: httpx.Client, url: str) -> Iterator[httpx.Response]:
    request = client.build_request("GET", url)
    for redirects in range(_MAX_AGGR_REDIRECTS + 1):
        response = client.send(request, stream=True, follow_redirects=False)
        with closing(response):
            next_request = response.next_request
            if next_request is None:
                yield response
                return
            if redirects == _MAX_AGGR_REDIRECTS:
                raise RuntimeError("AGGR exceeded the HTTP redirect limit")
        request = next_request


def _read_aggr_body(response: httpx.Response, max_bytes: int) -> bytearray:
    encoding = response.headers.get("Content-Encoding", "").strip().lower()
    if encoding not in ("", "identity"):
        raise ValueError(
            "AGGR returned an unsupported content encoding; identity is required"
        )
    body = bytearray()
    for chunk in response.iter_bytes():
        if len(chunk) > max_bytes - len(body):
            raise ValueError(
                f"AGGR response exceeds {max_bytes:,} bytes; rejected without parsing"
            )
        body.extend(chunk)
    return body


class AggrHistoricalClient:
    """Retrying streaming client suitable for GitHub Actions collection."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 30.0,
        max_attempts: int = 4,
        initial_backoff_seconds: float = 1.0,
        max_response_bytes: int = _DEFAULT_MAX_RESPONSE_BYTES,
        base_url: str = AGGR_HISTORICAL_BASE_URL,
    ) -> None:
        if timeout_seconds <= 0 or not math.isfinite(timeout_seconds):
            raise ValueError("timeout_seconds must be finite and > 0")
        if isinstance(max_attempts, bool) or max_attempts <= 0:
            raise ValueError("max_attempts must be > 0")
        if initial_backoff_seconds <= 0 or not math.isfinite(initial_backoff_seconds):
            raise ValueError("initial_backoff_seconds must be finite and > 0")
        if isinstance(max_response_bytes, bool) or max_response_bytes < 1_024:
            raise ValueError("max_response_bytes must be >= 1024")

        self.timeout_seconds = float(timeout_seconds)
        self.max_attempts = int(max_attempts)
        self.initial_backoff_seconds = float(initial_backoff_seconds)
        self.max_response_bytes = int(max_response_bytes)
        self.base_url = str(base_url).rstrip("/")
        self._session_client: httpx.Client | None = None

    def _new_client(self) -> httpx.Client:
        return httpx.Client(
            timeout=self.timeout_seconds,
            follow_redirects=False,
            headers=_AGGR_HEADERS,
        )

    @contextmanager
    def poll_session(self) -> Iterator[None]:
        if self._session_client is not None:
            raise RuntimeError("An AGGR poll session is already active")
        with self._new_client() as client:
            self._session_client = client
            try:
                yield
            finally:
                self._session_client = None

    def fetch(
        self,
        *,
        policy: MarketPolicy,
        from_ms: int,
        to_ms: int,
        timeframe_ms: int,
    ) -> AggrHistoricalResponse:
        interval = validate_interval_ms(timeframe_ms)
        url = build_historical_url(
            from_ms=from_ms,
            to_ms=to_ms,
            timeframe_ms=interval,
            market=policy.price_market,
            base_url=self.base_url,
        )

        last_error: BaseException | None = None
        active = self._session_client
        scope = self._new_client() if active is None else nullcontext(active)

        with scope as client:
            for attempt in range(1, self.max_attempts + 1):
                last_error = None
                try:
                    with _open_aggr_response(client, url) as response:
                        status = response.status_code
                        if status in _RETRYABLE_HTTP_STATUSES or 500 <= status <= 599:
                            raise _RetryableAggrError(
                                f"AGGR returned HTTP {status} for "
                                f"{policy.base}/{interval}",
                                retry_after_seconds=_retry_after_seconds(
                                    response.headers.get("Retry-After")
                                ),
                            )
                        response.raise_for_status()
                        body = _read_aggr_body(response, self.max_response_bytes)
                        try:
                            payload = json.loads(
                                body.decode("utf-8-sig"),
                                parse_float=Decimal,
                                parse_int=int,
                                parse_constant=_reject_json_constant,
                                object_pairs_hook=_unique_json_object,
                            )
                        except json.JSONDecodeError as exc:
                            last_error = _RetryableAggrError(
                                f"AGGR JSON decode failed for {policy.base}/{interval}: "
                                f"{exc.msg} (line {exc.lineno}, col {exc.colno})"
                            )
                        except UnicodeDecodeError as exc:
                            last_error = _RetryableAggrError(
                                f"AGGR UTF-8 decode failed for {policy.base}/{interval} "
                                f"at byte {exc.start}: {exc.reason}"
                            )
                        finally:
                            del body

                        if last_error is not None:
                            # This attempt did not decode. No response-owned
                            # state is needed during the retry wait.
                            del response
                        else:
                            return parse_aggr_historical_payload(
                                payload,
                                policy=policy,
                                from_ms=from_ms,
                                to_ms=to_ms,
                                timeframe_ms=interval,
                            )
                except (httpx.TransportError, _RetryableAggrError) as exc:
                    last_error = exc

                if attempt >= self.max_attempts:
                    break
                exponent = min(attempt - 1, 30)
                delay = self.initial_backoff_seconds * (2**exponent)
                if isinstance(last_error, _RetryableAggrError):
                    delay = max(delay, last_error.retry_after_seconds)
                time.sleep(delay)

        raise RuntimeError(
            f"AGGR historical GET failed after {self.max_attempts} attempt(s) "
            f"for base={policy.base}, interval_ms={interval}, "
            f"range=[{from_ms}, {to_ms})"
        ) from last_error