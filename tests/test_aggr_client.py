from __future__ import annotations

from urllib.parse import unquote

import httpx
import pytest

import collector.aggr_client as aggr_client
from collector.aggr_client import build_historical_url, parse_aggr_historical_payload
from collector.market_policy import BTC_POLICY, ETH_POLICY, get_market_policy

FROM_MS = 1_786_560_600_000
TO_MS = 1_786_560_720_000


def _ohlc_only_payload(rows: list[list], *, extra_cols: dict[str, int] | None = None) -> dict:
    cols = {"time": 0, "market": 1, "open": 2, "high": 3, "low": 4, "close": 5}
    if extra_cols:
        cols.update(extra_cols)
    return {"format": "point", "columns": cols, "results": rows}


def _full_payload(rows: list[list]) -> dict:
    return {
        "format": "point",
        "columns": {
            "time": 0,
            "cbuy": 1,
            "close": 2,
            "csell": 3,
            "high": 4,
            "lbuy": 5,
            "low": 6,
            "lsell": 7,
            "market": 8,
            "open": 9,
            "vbuy": 10,
            "vsell": 11,
        },
        "results": rows,
    }


@pytest.mark.parametrize("interval_ms", [5_000, 15_000, 60_000])
def test_builds_single_market_url_for_all_grids(interval_ms: int) -> None:
    url = build_historical_url(
        from_ms=FROM_MS,
        to_ms=TO_MS,
        timeframe_ms=interval_ms,
        market=BTC_POLICY.price_market,
    )
    assert url.startswith(
        f"https://api.aggr.trade/historical/{FROM_MS}/{TO_MS}/{interval_ms}/"
    )
    assert unquote(url.rsplit("/", 1)[-1]) == "BINANCE_FUTURES:btcusdt"


def test_rejects_unaligned_and_unsupported_timeframes() -> None:
    with pytest.raises(ValueError, match="align"):
        build_historical_url(
            from_ms=FROM_MS + 5_000,
            to_ms=TO_MS,
            timeframe_ms=15_000,
            market=BTC_POLICY.price_market,
        )
    with pytest.raises(ValueError, match="Unsupported interval_ms"):
        build_historical_url(
            from_ms=FROM_MS,
            to_ms=TO_MS,
            timeframe_ms=10_000,
            market=BTC_POLICY.price_market,
        )


def test_parses_ohlc_only_projection_without_volume_columns() -> None:
    parsed = parse_aggr_historical_payload(
        _ohlc_only_payload(
            [
                [1_786_560_600, "BINANCE_FUTURES:btcusdt", 100.0, 102.0, 99.0, 101.0],
                [1_786_560_660, "BINANCE_FUTURES:btcusdt", 101.0, 103.0, 100.0, 102.0],
            ]
        ),
        policy=BTC_POLICY,
        from_ms=FROM_MS,
        to_ms=TO_MS,
        timeframe_ms=60_000,
    )
    assert len(parsed.bars) == 2
    assert parsed.bars[0].ts_utc_seconds == 1_786_560_600
    assert parsed.bars[1].ts_utc_seconds == 1_786_560_660
    assert parsed.liquidation_only_rows_dropped == 0


def test_liquidation_only_rows_dropped_and_conflicts_rejected() -> None:
    liq = [
        1_786_560_600,
        None,
        None,
        None,
        None,
        250.0,
        None,
        0.0,
        "BINANCE_FUTURES:btcusdt",
        None,
        None,
        None,
    ]
    ohlc = [
        1_786_560_615,
        2,
        101.0,
        1,
        102.0,
        None,
        99.0,
        None,
        "BINANCE_FUTURES:btcusdt",
        100.0,
        500.0,
        200.0,
    ]
    parsed = parse_aggr_historical_payload(
        _full_payload([liq, list(liq), ohlc, list(ohlc)]),
        policy=BTC_POLICY,
        from_ms=FROM_MS,
        to_ms=TO_MS,
        timeframe_ms=15_000,
    )
    assert len(parsed.bars) == 1
    assert parsed.liquidation_only_rows_dropped == 1
    assert parsed.exact_duplicates_dropped == 2

    # Mixing null-OHLC and non-null OHLC at the same key must fail closed.
    bad = list(ohlc)
    bad[0] = 1_786_560_600
    with pytest.raises(ValueError, match="OHLC vs null|null vs OHLC"):
        parse_aggr_historical_payload(
            _full_payload([liq, bad]),
            policy=BTC_POLICY,
            from_ms=FROM_MS,
            to_ms=TO_MS,
            timeframe_ms=15_000,
        )


def test_eth_policy_and_foreign_market_rejected() -> None:
    assert get_market_policy("eth") is ETH_POLICY
    with pytest.raises(ValueError, match="expected market"):
        parse_aggr_historical_payload(
            _ohlc_only_payload(
                [[1_786_560_600, "BINANCE_FUTURES:btcusdt", 100.0, 102.0, 99.0, 101.0]]
            ),
            policy=ETH_POLICY,
            from_ms=FROM_MS,
            to_ms=TO_MS,
            timeframe_ms=60_000,
        )


def test_rejects_oversized_and_compressed_responses(monkeypatch) -> None:
    class _Client:
        def __init__(self, response: httpx.Response) -> None:
            self._response = response

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def build_request(self, method: str, url: str) -> httpx.Request:
            return httpx.Request(method, url)

        def send(self, _req, *, stream: bool, follow_redirects: bool):
            assert stream is True and follow_redirects is False
            return self._response

    req = httpx.Request("GET", "https://api.aggr.trade/historical")
    oversized = httpx.Response(200, content=b"x" * 2_048, request=req)
    monkeypatch.setattr(aggr_client.httpx, "Client", lambda **_k: _Client(oversized))
    client = aggr_client.AggrHistoricalClient(max_attempts=1, max_response_bytes=1_024)
    with pytest.raises(ValueError, match="exceeds 1,024 bytes"):
        client.fetch(
            policy=BTC_POLICY, from_ms=FROM_MS, to_ms=TO_MS, timeframe_ms=60_000
        )

    gzipped = httpx.Response(
        200,
        headers={"Content-Encoding": "gzip"},
        stream=httpx.ByteStream(b"{}"),
        request=req,
    )
    monkeypatch.setattr(aggr_client.httpx, "Client", lambda **_k: _Client(gzipped))
    with pytest.raises(ValueError, match="unsupported content encoding"):
        client.fetch(
            policy=BTC_POLICY, from_ms=FROM_MS, to_ms=TO_MS, timeframe_ms=60_000
        )


def test_retry_after_overflow_date_falls_back_cleanly() -> None:
    assert aggr_client._retry_after_seconds("Fri, 31 Dec 9999 23:59:59 -0100") == 0.0


def test_failed_json_document_is_released_before_retry(monkeypatch) -> None:
    import weakref

    class TrackedDocument(str):
        __slots__ = ("__weakref__",)

    invalid = b'{"format":"point","results":['
    valid = b'{"format":"point","columns":{},"results":[]}'
    bodies = iter((invalid, valid))
    documents = []
    delays = []
    real_loads = aggr_client.json.loads

    def tracked_loads(text, **kwargs):
        if text == invalid.decode("ascii"):
            tracked = TrackedDocument(text)
            documents.append(weakref.ref(tracked))
            return real_loads(tracked, **kwargs)
        return real_loads(text, **kwargs)

    def wait(delay):
        assert len(documents) == 1
        assert documents[0]() is None
        delays.append(delay)

    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, content=next(bodies))
    )
    client = aggr_client.AggrHistoricalClient(max_attempts=2)
    monkeypatch.setattr(client, "_new_client", lambda: httpx.Client(transport=transport))
    monkeypatch.setattr(aggr_client.json, "loads", tracked_loads)
    monkeypatch.setattr(aggr_client.time, "sleep", wait)

    response = client.fetch(
        policy=BTC_POLICY, from_ms=FROM_MS, to_ms=TO_MS, timeframe_ms=60_000
    )

    assert response.bars == ()
    assert delays == [client.initial_backoff_seconds]


@pytest.mark.parametrize(
    ("body", "diagnostic"),
    [
        (b'{"format":', "JSON decode failed"),
        (b"\xff", "UTF-8 decode failed"),
    ],
)
def test_exhausted_decode_retries_chain_only_the_diagnostic(
    monkeypatch, body, diagnostic
) -> None:
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(200, content=body)

    transport = httpx.MockTransport(respond)
    client = aggr_client.AggrHistoricalClient(max_attempts=2)
    delays = []
    monkeypatch.setattr(client, "_new_client", lambda: httpx.Client(transport=transport))
    monkeypatch.setattr(aggr_client.time, "sleep", delays.append)

    with pytest.raises(RuntimeError, match=r"failed after 2 attempt\(s\)") as caught:
        client.fetch(
            policy=BTC_POLICY, from_ms=FROM_MS, to_ms=TO_MS, timeframe_ms=60_000
        )

    assert len(requests) == 2
    assert delays == [client.initial_backoff_seconds]
    cause = caught.value.__cause__
    assert isinstance(cause, aggr_client._RetryableAggrError)
    assert diagnostic in str(cause)
    assert cause.__traceback__ is None
    assert cause.__context__ is None
    assert cause.__cause__ is None


@pytest.mark.parametrize("status_code", [408, 425, 429, 500, 503])
def test_retryable_http_status_honors_retry_after(monkeypatch, status_code: int) -> None:
    calls = []
    sleeps: list[float] = []

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(status_code, headers={"Retry-After": "7"})
        return httpx.Response(
            200, json={"format": "point", "columns": {}, "results": []}
        )

    transport = httpx.MockTransport(respond)
    client = aggr_client.AggrHistoricalClient(
        max_attempts=2, initial_backoff_seconds=0.25
    )
    monkeypatch.setattr(client, "_new_client", lambda: httpx.Client(transport=transport))
    monkeypatch.setattr(aggr_client.time, "sleep", sleeps.append)
    response = client.fetch(
        policy=BTC_POLICY, from_ms=FROM_MS, to_ms=TO_MS, timeframe_ms=60_000
    )
    assert response.bars == ()
    assert len(calls) == 2
    assert sleeps == [7.0]


def test_retry_after_seconds_numeric_date_and_invalid() -> None:
    assert aggr_client._retry_after_seconds("7") == 7.0
    assert aggr_client._retry_after_seconds("") == 0.0
    assert aggr_client._retry_after_seconds("not-a-delay") == 0.0
    assert aggr_client._retry_after_seconds("nan") == 0.0
    assert aggr_client._retry_after_seconds("-5") == 0.0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"timeout_seconds": 0.0},
        {"timeout_seconds": -1.0},
        {"timeout_seconds": float("nan")},
        {"timeout_seconds": float("inf")},
        {"max_attempts": True},
        {"max_attempts": 0},
        {"max_attempts": -1},
        {"initial_backoff_seconds": 0.0},
        {"initial_backoff_seconds": float("nan")},
        {"max_response_bytes": True},
        {"max_response_bytes": 512},
    ],
)
def test_client_constructor_rejects_unsafe_transport_settings(kwargs: dict) -> None:
    with pytest.raises(ValueError):
        aggr_client.AggrHistoricalClient(**kwargs)


def test_poll_session_is_exclusive_and_reusable() -> None:
    """One worker-owned HTTP client per poll; nesting must fail before any
    second client is opened, and a completed session must be reusable."""
    client = aggr_client.AggrHistoricalClient()
    with client.poll_session():
        assert client._session_client is not None
        with pytest.raises(RuntimeError, match="already active"):
            with client.poll_session():
                pass
    assert client._session_client is None
    with client.poll_session():
        assert client._session_client is not None
    assert client._session_client is None


def test_empty_results_still_validate_declared_columns() -> None:
    """An empty response is not a free pass: a declared column map must
    still be complete and injective, or the next non-empty page breaks."""
    with pytest.raises(ValueError, match="missing required columns"):
        parse_aggr_historical_payload(
            {"format": "point", "columns": {"time": 0}, "results": []},
            policy=BTC_POLICY,
            from_ms=FROM_MS,
            to_ms=TO_MS,
            timeframe_ms=60_000,
        )
    cols = {"time": 0, "market": 1, "open": 2, "high": 3, "low": 4, "close": 5}
    with pytest.raises(ValueError, match="same index"):
        parse_aggr_historical_payload(
            {
                "format": "point",
                "columns": {**cols, "open": cols["close"]},
                "results": [],
            },
            policy=BTC_POLICY,
            from_ms=FROM_MS,
            to_ms=TO_MS,
            timeframe_ms=60_000,
        )
    empty = parse_aggr_historical_payload(
        {"format": "point", "columns": {}, "results": []},
        policy=BTC_POLICY,
        from_ms=FROM_MS,
        to_ms=TO_MS,
        timeframe_ms=60_000,
    )
    assert empty.bars == ()
    assert empty.source_row_count == 0
    assert (empty.request_from_ms, empty.request_to_ms) == (FROM_MS, TO_MS)


def _liq_row(**overrides) -> list:
    row = [
        1_786_560_600,
        None,
        None,
        None,
        None,
        250.0,
        None,
        0.0,
        "BINANCE_FUTURES:btcusdt",
        None,
        None,
        None,
    ]
    for index, value in overrides.items():
        row[int(index[1:])] = value
    return row


@pytest.mark.parametrize(
    ("row", "message"),
    [
        (_liq_row(i5=None, i7=None), "all trade and liquidation fields are null"),
        (_liq_row(i1=2), "fully present or fully null"),
        (_liq_row(i5=0.0, i7=0.0), "requires positive liquidation activity"),
        (_liq_row(i1=0, i3=0, i10=1.0, i11=0.0), "ordinary trade activity"),
    ],
)
def test_liquidation_only_row_consistency_is_enforced(row, message) -> None:
    with pytest.raises(ValueError, match=message):
        parse_aggr_historical_payload(
            _full_payload([row]),
            policy=BTC_POLICY,
            from_ms=FROM_MS,
            to_ms=TO_MS,
            timeframe_ms=15_000,
        )


def test_null_ohlc_without_liquidation_columns_cannot_be_validated() -> None:
    with pytest.raises(ValueError, match="cannot be validated without columns"):
        parse_aggr_historical_payload(
            _ohlc_only_payload(
                [[1_786_560_600, "BINANCE_FUTURES:btcusdt", None, None, None, None]]
            ),
            policy=BTC_POLICY,
            from_ms=FROM_MS,
            to_ms=TO_MS,
            timeframe_ms=60_000,
        )