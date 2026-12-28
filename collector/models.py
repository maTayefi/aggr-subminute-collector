"""Canonical price-only OHLC bar record and strict numeric helpers."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import math
from typing import Any


def finite_float(
    value: Any,
    *,
    name: str,
    allow_none: bool = False,
) -> float | None:
    if value is None:
        if allow_none:
            return None
        raise ValueError(f"{name} must not be null")
    if isinstance(value, bool):
        raise ValueError(f"{name} must be numeric, not bool")
    try:
        output = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be numeric; got {value!r}") from exc
    if not math.isfinite(output):
        raise ValueError(f"{name} must be finite; got {output!r}")
    return output


def nonnegative_float(
    value: Any,
    *,
    name: str,
    allow_none: bool = False,
) -> float | None:
    output = finite_float(value, name=name, allow_none=allow_none)
    if output is not None and output < 0.0:
        raise ValueError(f"{name} must be non-negative; got {output}")
    if output == 0.0:
        if isinstance(value, Decimal):
            decimal_value = value
        else:
            try:
                decimal_value = Decimal(str(value).strip())
            except InvalidOperation:
                decimal_value = None
        if decimal_value is not None and decimal_value > 0:
            raise ValueError(f"{name} is positive but rounds to zero")
        return 0.0
    return output


def nonnegative_count(
    value: Any,
    *,
    name: str,
    allow_none: bool = False,
) -> int | None:
    if value is None:
        if allow_none:
            return None
        raise ValueError(f"{name} must not be null")
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer, not bool")
    if isinstance(value, int):
        output = value
    elif isinstance(value, Decimal):
        if not value.is_finite() or value != value.to_integral_value():
            raise ValueError(f"{name} must be an integer; got {value!r}")
        output = int(value)
    elif isinstance(value, str):
        try:
            numeric = Decimal(value.strip())
        except InvalidOperation as exc:
            raise ValueError(f"{name} must be an integer; got {value!r}") from exc
        if not numeric.is_finite() or numeric != numeric.to_integral_value():
            raise ValueError(f"{name} must be an integer; got {value!r}")
        output = int(numeric)
    else:
        raise ValueError(
            f"{name} must be supplied as an exact integer or decimal string; "
            f"got {value!r}"
        )
    if output < 0:
        raise ValueError(f"{name} must be non-negative; got {output}")
    return output


def validate_positive_ohlc(
    *,
    open_: Any,
    high: Any,
    low: Any,
    close: Any,
    context: str,
) -> tuple[float, float, float, float]:
    """Validate strictly positive finite OHLC with shared geometric tolerance."""
    o = finite_float(open_, name=f"{context}.open")
    h = finite_float(high, name=f"{context}.high")
    l_ = finite_float(low, name=f"{context}.low")
    c = finite_float(close, name=f"{context}.close")

    assert o is not None and h is not None and l_ is not None and c is not None

    if min(o, h, l_, c) <= 0.0:
        raise ValueError(
            f"{context}: OHLC values must be positive; "
            f"open={o}, high={h}, low={l_}, close={c}"
        )

    scale = max(abs(o), abs(h), abs(l_), abs(c), 1.0)
    tolerance = max(1e-9, scale * 1e-10)

    if h + tolerance < max(o, c, l_):
        raise ValueError(
            f"{context}: high is below another OHLC value; "
            f"open={o}, high={h}, low={l_}, close={c}"
        )
    if l_ - tolerance > min(o, c, h):
        raise ValueError(
            f"{context}: low is above another OHLC value; "
            f"open={o}, high={h}, low={l_}, close={c}"
        )
    if h + tolerance < l_:
        raise ValueError(f"{context}: high is below low; high={h}, low={l_}")

    return o, h, l_, c


@dataclass(frozen=True, slots=True)
class OhlcBar:
    """One validated Binance price-only candle on one source grid."""

    ts_utc_seconds: int
    open: float
    high: float
    low: float
    close: float

    def __post_init__(self) -> None:
        if (
            isinstance(self.ts_utc_seconds, bool)
            or not isinstance(self.ts_utc_seconds, int)
            or self.ts_utc_seconds <= 0
        ):
            raise ValueError(
                "OhlcBar.ts_utc_seconds must be a positive integer; "
                f"got {self.ts_utc_seconds!r}"
            )
        o, h, l_, c = validate_positive_ohlc(
            open_=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            context=f"OhlcBar({self.ts_utc_seconds})",
        )
        object.__setattr__(self, "open", o)
        object.__setattr__(self, "high", h)
        object.__setattr__(self, "low", l_)
        object.__setattr__(self, "close", c)

    @property
    def key(self) -> int:
        return self.ts_utc_seconds