"""Single-market Binance OHLC policy and multi-timeframe registry."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

COLLECTOR_SCHEMA_VERSION: Final = "binance_ohlc_collector.v1"
PARQUET_SCHEMA_VERSION: Final = "binance_ohlc_parquet.v1"
PARTITION_MANIFEST_SCHEMA: Final = "binance_ohlc_partition.v1"
HEALTH_STATUS_SCHEMA: Final = "binance_ohlc_health.v1"
HEALTH_STATUS_PATH: Final = "health/status.json"
MARKET_COMPLETENESS_UNPROVEN: Final = "unproven"

DAY_SECONDS: Final = 86_400
DAY_MS: Final = 86_400_000
BASE_STEP_MS: Final = 5_000

SUPPORTED_BASES: Final[tuple[str, ...]] = ("BTC", "ETH")

PRICE_MARKETS: Final = MappingProxyType(
    {
        "BTC": "BINANCE_FUTURES:btcusdt",
        "ETH": "BINANCE_FUTURES:ethusdt",
    }
)

SUPPORTED_TIMEFRAMES: Final[tuple[tuple[str, int], ...]] = (
    ("5s", 5_000),
    ("15s", 15_000),
    ("1m", 60_000),
)

TIMEFRAME_INTERVALS_MS: Final = MappingProxyType(dict(SUPPORTED_TIMEFRAMES))
INTERVAL_TIMEFRAMES: Final = MappingProxyType(
    {interval_ms: name for name, interval_ms in SUPPORTED_TIMEFRAMES}
)
SUPPORTED_INTERVALS_MS: Final[tuple[int, ...]] = tuple(
    interval_ms for _name, interval_ms in SUPPORTED_TIMEFRAMES
)


def normalize_base(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("Base symbol must be a string")
    base = value.strip().upper()
    if base not in PRICE_MARKETS:
        raise ValueError("Collector supports BTC and ETH only")
    return base


@dataclass(frozen=True, slots=True)
class MarketPolicy:
    """Single execution-price market policy for one base asset."""

    base: str
    price_market: str

    def __post_init__(self) -> None:
        base = normalize_base(self.base)
        expected = PRICE_MARKETS[base]
        market = str(self.price_market or "").strip()
        if market != expected:
            raise ValueError(
                f"Expected Binance price market {expected!r} for {base}, "
                f"got {market!r}"
            )
        object.__setattr__(self, "base", base)
        object.__setattr__(self, "price_market", market)


BTC_POLICY: Final = MarketPolicy(
    base="BTC",
    price_market=PRICE_MARKETS["BTC"],
)
ETH_POLICY: Final = MarketPolicy(
    base="ETH",
    price_market=PRICE_MARKETS["ETH"],
)

_POLICIES: Final = MappingProxyType(
    {
        "BTC": BTC_POLICY,
        "ETH": ETH_POLICY,
    }
)


def get_market_policy(base: object) -> MarketPolicy:
    return _POLICIES[normalize_base(base)]


def validate_timeframe(value: object) -> str:
    if not isinstance(value, str) or value not in TIMEFRAME_INTERVALS_MS:
        raise ValueError(
            f"Unsupported timeframe {value!r}; expected one of "
            f"{list(TIMEFRAME_INTERVALS_MS)}"
        )
    return value


def validate_interval_ms(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"interval_ms must be an integer; got {value!r}")
    if value not in INTERVAL_TIMEFRAMES:
        raise ValueError(
            f"Unsupported interval_ms {value}; expected one of "
            f"{list(SUPPORTED_INTERVALS_MS)}"
        )
    return value


def interval_seconds(interval_ms: int) -> int:
    return validate_interval_ms(interval_ms) // 1_000


def timeframe_label(interval_ms: int) -> str:
    return INTERVAL_TIMEFRAMES[validate_interval_ms(interval_ms)]


def max_rows_per_day(interval_ms: int) -> int:
    return DAY_MS // validate_interval_ms(interval_ms)