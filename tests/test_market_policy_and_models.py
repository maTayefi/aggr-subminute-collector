"""Market-policy identity gates and the shared price-only numeric contract."""
from __future__ import annotations

from decimal import Decimal

import pytest

from collector.market_policy import (
    BASE_STEP_MS,
    BTC_POLICY,
    DAY_MS,
    ETH_POLICY,
    INTERVAL_TIMEFRAMES,
    PRICE_MARKETS,
    SUPPORTED_BASES,
    SUPPORTED_INTERVALS_MS,
    TIMEFRAME_INTERVALS_MS,
    MarketPolicy,
    get_market_policy,
    interval_seconds,
    max_rows_per_day,
    normalize_base,
    timeframe_label,
    validate_interval_ms,
    validate_timeframe,
)
from collector.models import (
    OhlcBar,
    finite_float,
    nonnegative_count,
    nonnegative_float,
    validate_positive_ohlc,
)


def test_timeframe_registry_and_policy_identity_are_consistent() -> None:
    assert SUPPORTED_BASES == ("BTC", "ETH")
    assert BASE_STEP_MS == 5_000
    assert tuple(TIMEFRAME_INTERVALS_MS) == ("5s", "15s", "1m")
    assert SUPPORTED_INTERVALS_MS == (5_000, 15_000, 60_000)
    for label, interval in TIMEFRAME_INTERVALS_MS.items():
        assert validate_timeframe(label) == label
        assert validate_interval_ms(interval) == interval
        assert INTERVAL_TIMEFRAMES[interval] == label
        assert timeframe_label(interval) == label
        assert interval_seconds(interval) == interval // 1_000
        assert max_rows_per_day(interval) == DAY_MS // interval
    assert get_market_policy("btc") is BTC_POLICY
    assert get_market_policy(" ETH ") is ETH_POLICY
    assert normalize_base(" btc ") == "BTC"
    assert PRICE_MARKETS["BTC"] == "BINANCE_FUTURES:btcusdt"
    assert PRICE_MARKETS["ETH"] == "BINANCE_FUTURES:ethusdt"


@pytest.mark.parametrize("bad", [None, 1, True, "", "   ", "DOGE", "BTCUSDT"])
def test_normalize_base_rejects_unsupported_identities(bad: object) -> None:
    with pytest.raises(ValueError):
        normalize_base(bad)


@pytest.mark.parametrize("bad", [True, 5_000.0, "5000", 10_000, 0, None])
def test_validate_interval_ms_rejects_coercion_and_unsupported_grids(
    bad: object,
) -> None:
    with pytest.raises(ValueError):
        validate_interval_ms(bad)


@pytest.mark.parametrize("bad", ["1s", "5S", " 5s", 5, None])
def test_validate_timeframe_rejects_unknown_labels(bad: object) -> None:
    with pytest.raises(ValueError):
        validate_timeframe(bad)


def test_market_policy_refuses_a_foreign_price_market() -> None:
    with pytest.raises(ValueError, match="Expected Binance price market"):
        MarketPolicy(base="BTC", price_market=PRICE_MARKETS["ETH"])


def test_ohlc_tolerance_matches_the_desktop_consumer_rule() -> None:
    """Shared rule: max(1e-9, max(|o|,|h|,|l|,|c|,1)*1e-10). A stricter
    collector would publish bars the desktop rejects, and vice versa."""
    o, h, l_, c = validate_positive_ohlc(
        open_=100.0, high=100.0, low=100.000000005, close=100.0, context="bar"
    )
    assert h < l_  # accepted, never repaired
    assert (o, h, l_, c) == (100.0, 100.0, 100.000000005, 100.0)
    with pytest.raises(ValueError, match="high is below another OHLC value"):
        validate_positive_ohlc(
            open_=100.0, high=100.0, low=100.00000002, close=100.0, context="bar"
        )
    # A body endpoint slightly outside the reported wick is tolerated too.
    validate_positive_ohlc(
        open_=100.0, high=100.0, low=99.0, close=100.0 + 4e-9, context="bar"
    )
    with pytest.raises(ValueError):
        validate_positive_ohlc(
            open_=100.0, high=100.0, low=99.0, close=100.00000002, context="bar"
        )


@pytest.mark.parametrize(
    "ohlc",
    [
        (0.0, 1.0, 1.0, 1.0),
        (1.0, -1.0, 1.0, 1.0),
        (1.0, 1.0, float("nan"), 1.0),
        (1.0, 1.0, 1.0, float("inf")),
        (True, 1.0, 1.0, 1.0),
        ("x", 1.0, 1.0, 1.0),
    ],
)
def test_positive_ohlc_rejects_nonpositive_nonfinite_and_nonnumeric(
    ohlc: tuple,
) -> None:
    with pytest.raises(ValueError):
        validate_positive_ohlc(
            open_=ohlc[0], high=ohlc[1], low=ohlc[2], close=ohlc[3], context="bar"
        )


@pytest.mark.parametrize("amount", [Decimal("1e-400"), "1e-400"])
def test_nonnegative_float_rejects_positive_notional_rounding_to_zero(
    amount: object,
) -> None:
    with pytest.raises(ValueError, match="positive but rounds to zero"):
        nonnegative_float(amount, name="vbuy")


@pytest.mark.parametrize("zero", [0, 0.0, "0", "-0.0", Decimal("0e-400")])
def test_nonnegative_float_accepts_exact_zero_representations(zero: object) -> None:
    assert nonnegative_float(zero, name="vbuy") == 0.0


def test_nonnegative_float_null_negative_and_bool_rules() -> None:
    assert nonnegative_float(None, name="lbuy", allow_none=True) is None
    with pytest.raises(ValueError, match="must not be null"):
        nonnegative_float(None, name="lbuy")
    with pytest.raises(ValueError, match="must be non-negative"):
        nonnegative_float(-1.0, name="lbuy")
    with pytest.raises(ValueError, match="not bool"):
        nonnegative_float(True, name="lbuy")
    assert finite_float("2.5", name="px") == 2.5


@pytest.mark.parametrize(
    ("value", "expected"),
    [(0, 0), (7, 7), (Decimal("12"), 12), (" 34 ", 34)],
)
def test_nonnegative_count_accepts_exact_integer_forms(
    value: object, expected: int
) -> None:
    assert nonnegative_count(value, name="cbuy") == expected


@pytest.mark.parametrize(
    "value",
    [True, -1, 1.5, 2.0, Decimal("2.5"), "3.5", "abc", None, object()],
)
def test_nonnegative_count_rejects_inexact_and_noninteger_forms(value: object) -> None:
    with pytest.raises(ValueError):
        nonnegative_count(value, name="cbuy")


def test_nonnegative_count_allows_explicit_null() -> None:
    assert nonnegative_count(None, name="cbuy", allow_none=True) is None


def test_ohlc_bar_coerces_prices_and_rejects_bad_timestamps() -> None:
    bar = OhlcBar(
        ts_utc_seconds=1_786_492_800, open=100, high=101, low=99, close=100
    )
    assert bar.key == 1_786_492_800
    assert all(
        isinstance(value, float)
        for value in (bar.open, bar.high, bar.low, bar.close)
    )
    for bad in (0, -5, True, 1.5, "1"):
        with pytest.raises(ValueError):
            OhlcBar(
                ts_utc_seconds=bad, open=100.0, high=101.0, low=99.0, close=100.0
            )
    with pytest.raises(ValueError):
        OhlcBar(
            ts_utc_seconds=1_786_492_800,
            open=100.0,
            high=99.0,
            low=101.0,
            close=100.0,
        )