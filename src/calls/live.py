"""
src.calls.live
How the open BUY calls are doing, as of the latest close: the early view of the
forward track record (a call is only graded after its 60-session window).

One open call = one ENTRY: a stock's first day on the BUY list (call_since ==
call_date). With the hysteresis buffer a BUY stays on the list for days or weeks;
someone following the calls buys once, on the entry day, and then follows that
plan. Each entry is replayed with the tested plan (src.scorecard.trades.simulate):

  entry   the open of the call date (calls are made the evening before)
  stop    entry x (1 - stop_pct), target entry x (1 + reward_ratio x stop_pct),
          stop_pct being the call's ATR-based distance
  bars    the stop is checked before the target within a bar; from the second
          session on, a gap through a level fills at the open
  window  60 sessions; then the trade has run its course and leaves this view
          (it is graded in the track record)

The levels are anchored on the entry open, as in testing, so they differ a little
from the call sheet's levels (anchored on the previous close). Returns are before
costs. Prices are split/bonus-adjusted to today's share basis.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from src.calls.spec import CallSpec
from src.scorecard.trades import STYLES

BENCHMARK = "Nifty 500"
WAITING, OPEN, TARGET, STOP, DONE, NO_DATA = "WAITING", "OPEN", "TARGET", "STOP", "DONE", "NO_DATA"


def replay_plan(bars: pd.DataFrame, entry_day, stop_pct: float, holding_sessions: int,
                reward_ratio: float) -> dict:
    """
    One long trade, replayed bar by bar with simulate()'s conventions.
    bars: open/high/low/close indexed by session (adjusted). Returns the trade's state
    as of the last bar: status WAITING / OPEN / TARGET / STOP / DONE (window over,
    exit at the last close) / NO_DATA (no bar on the entry day although later bars exist).
    """
    entry_day = pd.Timestamp(entry_day).normalize()
    bars = bars.dropna(subset=["open", "high", "low", "close"])
    if bars.empty or entry_day > bars.index.max():
        return {"status": WAITING}
    window = bars.loc[bars.index >= entry_day].iloc[:holding_sessions]
    if window.index[0] != entry_day or not (window["open"].iat[0] > 0) or not (stop_pct > 0):
        return {"status": NO_DATA}
    entry = float(window["open"].iat[0])
    stop_px, target_px = entry * (1 - stop_pct), entry * (1 + reward_ratio * stop_pct)
    out = {"entry_date": str(entry_day.date()), "entry_price": entry, "stop_price": stop_px,
           "target_price": target_px}
    status, exit_px, exit_day = OPEN, None, None
    for j, (day, bar) in enumerate(window.iterrows()):
        if bar["low"] <= stop_px:
            status, exit_day = STOP, day
            exit_px = bar["open"] if j > 0 and bar["open"] < stop_px else stop_px
            break
        if bar["high"] >= target_px:
            status, exit_day = TARGET, day
            exit_px = bar["open"] if j > 0 and bar["open"] > target_px else target_px
            break
    held = window.loc[:exit_day] if exit_day is not None else window
    if status == OPEN and len(window) == holding_sessions:
        status, exit_day, exit_px = DONE, window.index[-1], float(window["close"].iat[-1])
    last_day, last_close = window.index[-1], float(window["close"].iat[-1])
    mark = float(exit_px) if exit_px is not None else last_close
    out.update({
        "status": status,
        "sessions_used": int(len(held)),
        "last_date": str(last_day.date()),
        "last_close": last_close,
        "exit_date": None if exit_day is None else str(pd.Timestamp(exit_day).date()),
        "exit_price": None if exit_px is None else float(exit_px),
        "return": mark / entry - 1.0,
        "r": (mark / entry - 1.0) / stop_pct,
        "high_since": float(held["high"].max()),
        "low_since": float(held["low"].min()),
        "to_target": None if status != OPEN else target_px / last_close - 1.0,
        "to_stop": None if status != OPEN else stop_px / last_close - 1.0,
    })
    return out


def _benchmark_return(index: pd.DataFrame, start: str, end: str | None) -> float | None:
    """Index open on the entry day -> close on `end` (the exit day or the latest day)."""
    if index.empty or not end:
        return None
    s, e = pd.Timestamp(start), pd.Timestamp(end)
    if s not in index.index or e not in index.index:
        return None
    o, c = index.at[s, "open"], index.at[e, "close"]
    return float(c / o - 1.0) if o and o > 0 and np.isfinite(c) else None


def entries(spec: CallSpec, store, latest_call_date: str | None = None) -> pd.DataFrame:
    """Every stored BUY entry whose 60-session window may still be running."""
    from src.calls.engine import session_offset

    calls = store.calls(spec)
    if calls.empty:
        return calls
    since = calls["call_since"].fillna(calls["call_date"])
    buys = calls[(calls["call"] == "BUY") & (since == calls["call_date"])].copy()
    latest = latest_call_date or calls["call_date"].max()
    hold = STYLES[spec.style].holding_sessions
    # A window that started more than `hold` sessions before the latest sheet is over.
    still = [session_offset(pd.Timestamp(d), hold - 1) >= pd.Timestamp(latest) for d in buys["call_date"]]
    return buys[np.asarray(still, dtype=bool)].reset_index(drop=True)


def open_calls_view(spec: CallSpec, store, price_loader=None, index_loader=None) -> dict:
    """
    Live state of every BUY entry still inside its window, with the benchmark over
    the same dates and each stock's call on the latest sheet. Loaders are injectable
    for tests: price_loader(symbol, start) -> PriceHistory, index_loader(start) -> frame.
    """
    style = STYLES[spec.style]
    latest_date = store.latest_call_date(spec)
    rows = entries(spec, store, latest_date)
    if rows.empty:
        return {"entries": [], "summary": _summary([]), "latest_call_date": latest_date, "as_of": None}
    if price_loader is None:
        from src.calls.advisor import load_price_history as price_loader
    if index_loader is None:
        from src.market.indices import load_indices

        def index_loader(start):
            frame = load_indices([BENCHMARK], start=start)
            return frame.set_index("date")[["open", "close"]] if not frame.empty else frame

    start = pd.Timestamp(rows["call_date"].min()) - pd.Timedelta(days=10)
    index = index_loader(start)
    current = store.calls(spec, call_date=latest_date).set_index("symbol")["call"] if latest_date else pd.Series()

    out, as_of = [], None
    for symbol, group in rows.groupby("symbol"):
        try:
            history = price_loader(symbol, start)
            bars, events = history.bars, history.events
        except Exception:  # noqa: BLE001 - one bad symbol must not hide the rest
            bars, events = pd.DataFrame(columns=["open", "high", "low", "close"]), []
        for call in group.itertuples():
            state = replay_plan(bars, call.call_date, float(call.stop_pct), style.holding_sessions, style.reward_ratio)
            if state["status"] != WAITING and state.get("last_date"):
                as_of = max(as_of or state["last_date"], state["last_date"])
            end = state.get("exit_date") or state.get("last_date")
            split_after = any(pd.Timestamp(e["date"]) > pd.Timestamp(call.call_date) for e in events)
            out.append({
                "symbol": symbol, "sector": call.sector, "call_date": call.call_date, "rank": int(call.rank),
                "p_target": call.p_target, "review_date": call.review_date, "stop_pct": float(call.stop_pct),
                "target_pct": float(call.target_pct), "ref_price": call.ref_price,
                "call_now": current.get(symbol) if len(current) else None,
                **state,
                "benchmark_return": _benchmark_return(index, call.call_date, end) if state.get("entry_price") else None,
                "note": "Split/bonus since the call: prices adjusted to today's shares." if split_after else "",
            })
    # Entries with prices first (newest entry day first, best result first), then the ones entering next.
    out.sort(key=lambda r: (r.get("entry_price") is not None, r["call_date"],
                            r["return"] if r.get("return") is not None else -np.inf), reverse=True)
    return {"entries": out, "summary": _summary(out), "latest_call_date": latest_date, "as_of": as_of,
            "benchmark": BENCHMARK}


def _summary(rows: list) -> dict:
    traded = [r for r in rows if r.get("entry_price")]
    count = lambda s: sum(1 for r in rows if r["status"] == s)  # noqa: E731
    rets = np.array([r["return"] for r in traded], dtype=float)
    bench = np.array([r["benchmark_return"] if r.get("benchmark_return") is not None else np.nan for r in traded])
    both = np.isfinite(rets) & np.isfinite(bench)
    return {
        "entries": len(rows), "waiting": count(WAITING), "open": count(OPEN), "target_hit": count(TARGET),
        "stop_hit": count(STOP), "window_over": count(DONE), "no_data": count(NO_DATA),
        "mean_return": float(rets.mean()) if len(rets) else None,
        "median_return": float(np.median(rets)) if len(rets) else None,
        "share_up": float((rets > 0).mean()) if len(rets) else None,
        "mean_r": float(np.mean([r["r"] for r in traded])) if traded else None,
        "mean_benchmark": float(bench[both].mean()) if both.any() else None,
        "mean_excess": float((rets[both] - bench[both]).mean()) if both.any() else None,
        "entry_days": len({r["call_date"] for r in rows}),
    }
