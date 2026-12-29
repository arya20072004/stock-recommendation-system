"""
src.sizing.calc
How many shares keep the planned loss within a chosen share of the user's capital. Pure arithmetic.

    shares = the smaller of   capital x risk % / (price - stop-loss)
                              capital x MAX_STOCK_PCT / price

Charges, taxes and gaps through the stop-loss are not included, nor is anything the user already holds.
"""

from __future__ import annotations

from math import floor

MAX_STOCK_PCT = 20.0                # no more than this share of capital in one stock, however close its stop is
DEFAULT_RISK_PCT = 1.0
CAPITAL_RANGE = (1_000, 10_000_000_000)
RISK_RANGE = (0.1, 5.0)


class SizingError(ValueError):
    """Bad settings; the message is safe to show."""


def _number(value, low: float, high: float, message: str) -> float:
    try:
        number = float(value) if not isinstance(value, bool) else None
    except (TypeError, ValueError):
        number = None
    if number is None or not low <= number <= high:     # also refuses NaN
        raise SizingError(message)
    return number


def check_settings(capital, risk_pct) -> tuple[float, float]:
    return (_number(capital, *CAPITAL_RANGE, "Capital must be at least ₹1,000."),
            _number(risk_pct, *RISK_RANGE, "Risk per trade must be between 0.1% and 5%."))


def _whole(value: float) -> int:
    return floor(value + 1e-9)      # 0.1 + 0.2 style rounding must not lose a share


def size(capital: float, risk_pct: float, price: float, stop: float) -> dict:
    if not 0 <= stop < price:
        raise SizingError("The stop-loss must be below the price.")
    budget, per_share = capital * risk_pct / 100, price - stop
    by_risk, by_cap = _whole(budget / per_share), _whole(capital * MAX_STOCK_PCT / 100 / price)
    shares = min(by_risk, by_cap)
    return {"shares": shares, "amount": round(shares * price, 2), "amount_pct": round(shares * price / capital * 100, 1),
            "loss_at_stop": round(shares * per_share, 2), "loss_pct": round(shares * per_share / capital * 100, 2),
            "loss_per_share": round(per_share, 2), "limited_by": "risk" if by_risk <= by_cap else "max_stock"}
