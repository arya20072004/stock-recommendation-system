"""
src.scorecard.trades
Trade-outcome ("triple barrier") engine: what would a trader have earned by
acting on a call?

For every (session t, stock) the trade is replayed on adjusted daily OHLC:

  entry   open of session t (the call is computed after the close of t-1,
          matching the panel's timing convention: row t uses data through t-1)
  stop    entry -/+ stop_atr_mult * ATR14% (ATR measured through t-1)
  target  entry +/- reward_ratio * stop distance
  exit    first of: stop touched (gap through the stop exits at the open),
          target touched (gap through the target exits at the open), or the
          close of the last session of the holding window. If one bar touches
          both the stop and the target, the STOP is assumed first (conservative).

Outcomes are expressed as net return after round-trip costs and as an
R-multiple (net return / stop distance), the unit traders use.
Classes: STOP_FIRST=0, TIMEOUT=1, TARGET_FIRST=2.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

STOP_FIRST, TIMEOUT, TARGET_FIRST = 0, 1, 2
OUTCOME_NAMES = ("STOP", "TIMEOUT", "TARGET")


@dataclass(frozen=True)
class TradeStyle:
    name: str
    holding_sessions: int
    stop_atr_mult: float
    reward_ratio: float
    atr_window: int = 14


STYLES = {
    "swing": TradeStyle("swing", holding_sessions=15, stop_atr_mult=1.5, reward_ratio=2.0),
    "positional": TradeStyle("positional", holding_sessions=60, stop_atr_mult=3.0, reward_ratio=2.0),
}

# Cost per side (fraction of notional). Long = cash delivery (STT 0.1% each side
# + charges + spread/impact), tiered by the stock's liquidity rank that day.
# Short = stock futures (much lower STT, tighter spreads); only F&O stocks.
LONG_COST_TIERS = ((100, 0.0015), (250, 0.0025), (10**9, 0.0040))
SHORT_COST_PER_SIDE = 0.0008
FUTURES_COST_PER_SIDE = SHORT_COST_PER_SIDE
# Stock futures trade at a premium to spot (cost of carry) that decays to zero
# by expiry: long futures pay it, short futures earn it. ~7%/yr over 252 sessions.
FUTURES_CARRY_PER_SESSION = 0.07 / 252

# Trade "sides" simulated on spot OHLC.
#   long      cash delivery (tiered costs, no carry)
#   short     short stock futures (futures costs, earns carry), F&O stocks only
#   longfut   long stock futures (futures costs, pays carry), F&O stocks only
SIDES = ("long", "short", "longfut")


def long_cost_per_side(liquidity_rank: pd.DataFrame) -> pd.DataFrame:
    cost = pd.DataFrame(np.nan, index=liquidity_rank.index, columns=liquidity_rank.columns)
    lower = 0
    for upper, c in LONG_COST_TIERS:
        cost = cost.mask((liquidity_rank > lower) & (liquidity_rank <= upper), c)
        lower = upper
    return cost.fillna(LONG_COST_TIERS[-1][1])


def atr_pct(high: pd.DataFrame, low: pd.DataFrame, close: pd.DataFrame, window: int = 14) -> pd.DataFrame:
    """Wilder-style ATR as a fraction of the close, lagged one session (known at t-1)."""
    prev_close = close.shift(1)
    true_range = pd.concat(
        [(high - low), (high - prev_close).abs(), (low - prev_close).abs()], keys=range(3)
    ).groupby(level=1).max()
    true_range = true_range.reindex(close.index)
    atr = true_range.ewm(alpha=1 / window, min_periods=window, adjust=False).mean()
    return (atr / close).shift(1)


def simulate(open_: pd.DataFrame, high: pd.DataFrame, low: pd.DataFrame, close: pd.DataFrame,
             stop_pct: pd.DataFrame, style: TradeStyle, side: str, cost_per_side,
             carry_per_session: float = 0.0) -> dict:
    """
    Vectorised barrier replay. Returns {"outcome", "net_return", "r_multiple",
    "exit_offset"} as (session x stock) frames; NaN where no trade is possible.
    carry_per_session > 0 is a financing cost for longs (long futures) and a
    gain for shorts (short futures), charged per session held.
    """
    if side not in ("long", "short"):
        raise ValueError(side)
    O, H, L, C = (np.asarray(m, dtype=float) for m in (open_, high, low, close))
    n_t, n_s = O.shape
    hold = style.holding_sessions
    entry = O.copy()
    stop_dist = np.asarray(stop_pct, dtype=float)
    valid = np.isfinite(entry) & (entry > 0) & np.isfinite(stop_dist) & (stop_dist > 0)
    if side == "long":
        stop_px, target_px = entry * (1 - stop_dist), entry * (1 + style.reward_ratio * stop_dist)
    else:
        stop_px, target_px = entry * (1 + stop_dist), entry * (1 - style.reward_ratio * stop_dist)

    outcome = np.full((n_t, n_s), np.nan)
    exit_px = np.full((n_t, n_s), np.nan)
    exit_off = np.full((n_t, n_s), np.nan)
    open_trade = valid.copy()
    last_close = np.full((n_t, n_s), np.nan)

    for j in range(hold):
        if j >= n_t:
            break
        o, h, l, c = (np.full((n_t, n_s), np.nan) for _ in range(4))
        o[: n_t - j], h[: n_t - j], l[: n_t - j], c[: n_t - j] = O[j:], H[j:], L[j:], C[j:]
        bar = open_trade & np.isfinite(h) & np.isfinite(l)
        if side == "long":
            hit_stop = bar & (l <= stop_px)
            hit_target = bar & (h >= target_px) & ~hit_stop
            stop_fill = np.where(np.isfinite(o) & (o < stop_px) & (j > 0), o, stop_px)
            target_fill = np.where(np.isfinite(o) & (o > target_px) & (j > 0), o, target_px)
        else:
            hit_stop = bar & (h >= stop_px)
            hit_target = bar & (l <= target_px) & ~hit_stop
            stop_fill = np.where(np.isfinite(o) & (o > stop_px) & (j > 0), o, stop_px)
            target_fill = np.where(np.isfinite(o) & (o < target_px) & (j > 0), o, target_px)
        outcome[hit_stop], exit_px[hit_stop], exit_off[hit_stop] = STOP_FIRST, stop_fill[hit_stop], j
        outcome[hit_target], exit_px[hit_target], exit_off[hit_target] = TARGET_FIRST, target_fill[hit_target], j
        open_trade &= ~(hit_stop | hit_target)
        last_close = np.where(open_trade & np.isfinite(c), c, last_close)

    # Window must be fully observable to time out; otherwise the trade is unsettled.
    complete = np.zeros((n_t, n_s), dtype=bool)
    complete[: max(0, n_t - hold + 1)] = True
    timeout = open_trade & complete & np.isfinite(last_close)
    outcome[timeout], exit_px[timeout], exit_off[timeout] = TIMEOUT, last_close[timeout], hold - 1

    # Short P&L per unit of notional sold: (entry - exit) / entry.
    gross = exit_px / entry - 1.0 if side == "long" else 1.0 - exit_px / entry
    cost = np.asarray(cost_per_side, dtype=float) if not np.isscalar(cost_per_side) else cost_per_side
    sessions_held = exit_off + 1
    carry = carry_per_session * sessions_held * (1.0 if side == "short" else -1.0)
    net = gross - 2 * cost + np.nan_to_num(carry)
    settled = np.isfinite(outcome)
    net = np.where(settled, net, np.nan)
    r_mult = np.where(settled, net / stop_dist, np.nan)
    frame = lambda a: pd.DataFrame(a, index=open_.index, columns=open_.columns)
    return {"outcome": frame(outcome), "net_return": frame(net), "r_multiple": frame(r_mult),
            "exit_offset": frame(exit_off)}


EXIT_RULES = {
    # name: (use_stop, use_target, trailing, breakeven_after_1r)
    "fixed": (True, True, False, False),
    "trailing": (True, False, True, False),
    "trailing_target": (True, True, True, False),
    "breakeven": (True, True, False, True),
    "time_only": (False, False, False, False),
}


def simulate_exit_rule(open_: pd.DataFrame, high: pd.DataFrame, low: pd.DataFrame, close: pd.DataFrame,
                       stop_pct: pd.DataFrame, style: TradeStyle, rule: str, cost_per_side) -> dict:
    """
    Long-only exit-rule replay for the position advisor. Entry at the open of t.
      trailing    stop = max(initial stop, highest high SO FAR (through the
                  previous bar) - stop distance): a chandelier stop that only
                  ratchets up; never uses the current bar's high (no look-ahead).
      breakeven   once a bar's high reaches entry + 1R, the stop moves to entry
                  from the NEXT bar onwards.
      time_only   exit at the close of the last session in the window.
    Same conservative conventions as simulate(): stop before target within a bar,
    gaps through a level fill at the open.
    """
    use_stop, use_target, trailing, breakeven = EXIT_RULES[rule]
    O, H, L, C = (np.asarray(m, dtype=float) for m in (open_, high, low, close))
    n_t, n_s = O.shape
    hold = style.holding_sessions
    entry = O.copy()
    dist = np.asarray(stop_pct, dtype=float)
    valid = np.isfinite(entry) & (entry > 0) & np.isfinite(dist) & (dist > 0)
    stop_px = entry * (1 - dist)
    target_px = entry * (1 + style.reward_ratio * dist)
    risk = entry * dist
    best_high = entry.copy()
    exit_px = np.full((n_t, n_s), np.nan)
    exit_off = np.full((n_t, n_s), np.nan)
    open_trade = valid.copy()
    last_close = np.full((n_t, n_s), np.nan)
    for j in range(min(hold, n_t)):
        o, h, l, c = (np.full((n_t, n_s), np.nan) for _ in range(4))
        o[: n_t - j], h[: n_t - j], l[: n_t - j], c[: n_t - j] = O[j:], H[j:], L[j:], C[j:]
        bar = open_trade & np.isfinite(h) & np.isfinite(l)
        current_stop = stop_px
        if trailing:
            current_stop = np.maximum(stop_px, best_high - risk)
        hit_stop = bar & (l <= current_stop) if use_stop else np.zeros_like(bar)
        stop_fill = np.where(np.isfinite(o) & (o < current_stop) & (j > 0), o, current_stop)
        hit_target = (bar & (h >= target_px) & ~hit_stop) if use_target else np.zeros_like(bar)
        target_fill = np.where(np.isfinite(o) & (o > target_px) & (j > 0), o, target_px)
        exit_px[hit_stop], exit_off[hit_stop] = stop_fill[hit_stop], j
        exit_px[hit_target], exit_off[hit_target] = target_fill[hit_target], j
        open_trade &= ~(hit_stop | hit_target)
        last_close = np.where(open_trade & np.isfinite(c), c, last_close)
        best_high = np.where(open_trade & np.isfinite(h), np.maximum(best_high, h), best_high)
        if breakeven:
            reached = open_trade & np.isfinite(h) & (h >= entry + risk)
            stop_px = np.where(reached, np.maximum(stop_px, entry), stop_px)
    complete = np.zeros((n_t, n_s), dtype=bool)
    complete[: max(0, n_t - hold + 1)] = True
    timeout = open_trade & complete & np.isfinite(last_close)
    exit_px[timeout], exit_off[timeout] = last_close[timeout], hold - 1
    cost = np.asarray(cost_per_side, dtype=float) if not np.isscalar(cost_per_side) else cost_per_side
    net = np.where(np.isfinite(exit_px), exit_px / entry - 1.0 - 2 * cost, np.nan)
    frame = lambda a: pd.DataFrame(a, index=open_.index, columns=open_.columns)
    return {"net_return": frame(net), "r_multiple": frame(net / dist), "exit_offset": frame(exit_off)}


def trade_columns(style: str, side: str) -> tuple[str, str, str]:
    prefix = f"tb_{style}_{side}"
    return f"{prefix}_outcome", f"{prefix}_net", f"{prefix}_r"
