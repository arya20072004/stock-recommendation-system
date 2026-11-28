"""
src.calls.advisor
Position advisor: "I bought X on <date> at <price> -- what now?"

It rebuilds the Investor plan the scorecard tested, anchored on the user's own
entry (stop = entry - 3 x ATR at the time of purchase, target = entry + 2 x
stop distance, review after 60 sessions), replays every session since the
purchase and returns one action:

  EXIT          the stop-loss was touched (the tested plan sells there)
  BOOK PROFIT   the target was touched
  REVIEW        the 60-session window is over: roll over if the model still
                rates it a BUY, otherwise sell
  CONSIDER SELLING  plan still open but the model now ranks it SELL / AVOID
                (information only -- this early exit was NOT part of the test)
  HOLD          plan still open

Profiles
  protect  (default)  fixed stop + target. Tested: +2.2% per trade, worst 1% of
                      trades -15%, 0.2% of trades lost more than 20%.
  patient             no price stop or target, sell at the review date. Tested:
                      +4.4% per trade in 2019-2026 but worst 1% -34% and 4.7% of
                      trades lost more than 20%.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from src.calls.spec import EVIDENCE, CallSpec
from src.scorecard.trades import STYLES, atr_pct

PROFILES = {
    "protect": {"label": "Protect (stop-loss + target, the tested default)", "use_levels": True},
    "patient": {"label": "Patient (no stop-loss, sell at the review date)", "use_levels": False},
}
PROFILE_EVIDENCE = {
    "protect": "Tested 2019–2026: +2.2% per trade on average; worst 1% of trades −15%; 0.2% lost more than 20%.",
    "patient": "Tested 2019–2026: +4.4% per trade on average, but worst 1% of trades −34% and 4.7% lost more than "
               "20%. Higher average, much bigger bad cases.",
}
PATIENT_WARNING_MULT = 2.0  # warn patient holders when down more than 2x the normal stop distance


class AdvisorError(ValueError):
    pass


@dataclass
class PriceHistory:
    bars: pd.DataFrame          # open/high/low/close, split-adjusted to today's basis, indexed by session
    events: list                # detected corporate actions for the symbol


def load_price_history(symbol: str, start, end=None) -> PriceHistory:
    """Daily bars from the cached NSE archive, adjusted for splits/bonuses."""
    from src.market import prices as store

    # Fast path: the nightly per-stock price file (same adjustment, ~50x faster than the daily archive).
    if store.has_symbol(symbol) and store.store_is_current():
        bars = store.load_prices(symbol, start=start, end=end)[["open", "high", "low", "close"]].dropna(subset=["close"])
        if not bars.empty:
            events = [e for e in store.load_events(symbol) if pd.Timestamp(e["date"]) >= bars.index[0]]
            return PriceHistory(bars=bars, events=events)

    from src.scorecard.nse_archive import load_archive
    from src.scorecard.wide_universe import apply_adjustments, detect_corporate_actions

    eq = load_archive("equity", start=start, end=end, symbols=[symbol])
    if eq.empty:
        raise AdvisorError(f"No NSE price data for {symbol} since {pd.Timestamp(start).date()} "
                           "(check the symbol, e.g. RELIANCE, TATAMOTORS).")
    bars = eq.set_index("date")[["open", "high", "low", "close"]].sort_index()
    bars = bars[~bars.index.duplicated(keep="last")]
    frames = {f: bars[[f]].rename(columns={f: symbol}) for f in ("open", "high", "low", "close")}
    events = detect_corporate_actions(frames["close"], frames["open"])
    adj = apply_adjustments(frames, events)
    out = pd.DataFrame({f: adj[f][symbol] for f in ("open", "high", "low", "close")})
    return PriceHistory(bars=out, events=events)


def _entry_atr(bars: pd.DataFrame, buy_date: pd.Timestamp) -> float:
    """ATR (fraction of price) known at the purchase: through the session before the buy date."""
    h, l, c = (bars[[f]].set_axis(["x"], axis=1) for f in ("high", "low", "close"))
    lagged = atr_pct(h, l, c)["x"]
    if buy_date in lagged.index and np.isfinite(lagged.loc[buy_date]):
        return float(lagged.loc[buy_date])
    unlagged = lagged.shift(-1)
    unlagged.iloc[-1] = _latest_atr(bars)
    known = unlagged[unlagged.index < buy_date].dropna()
    if known.empty:
        raise AdvisorError("Not enough price history before the buy date to size the stop-loss.")
    return float(known.iloc[-1])


def _latest_atr(bars: pd.DataFrame) -> float:
    high, low, close = bars["high"], bars["low"], bars["close"]
    prev = close.shift(1)
    tr = pd.concat([high - low, (high - prev).abs(), (low - prev).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    return float((atr / close).iloc[-1])


def _sell_lag_text(spec: CallSpec) -> str:
    ev = EVIDENCE.get(spec.name, {})
    try:
        lag = ev["ALL"]["mean_60d"] - ev["SELL"]["mean_60d"]
    except KeyError:
        return ""
    return f" (these lagged the average stock by about {lag:.1%} over the next 3 months in testing)"


def evaluate_position(history: PriceHistory, buy_price: float, buy_date, spec: CallSpec,
                      profile: str = "protect", current_call: dict | None = None) -> dict:
    from src.calls.engine import session_offset
    from src.data.session_calendar import is_session, next_session

    if profile not in PROFILES:
        raise AdvisorError(f"profile must be one of {sorted(PROFILES)}")
    if not buy_price or buy_price <= 0:
        raise AdvisorError("Buy price must be a positive number.")
    style = STYLES[spec.style]
    bars = history.bars.dropna(subset=["close"])
    buy_date = pd.Timestamp(buy_date).normalize()
    last_day = bars.index.max()
    if buy_date > pd.Timestamp.now().normalize():
        raise AdvisorError("Buy date is in the future.")
    if buy_date < bars.index.min() + pd.Timedelta(days=30):
        raise AdvisorError("Buy date is too early for the available price history.")
    entry_session = buy_date if is_session(buy_date) else pd.Timestamp(next_session(buy_date))

    # Prices are on today's share basis; move the user's price onto it too.
    factor = 1.0
    applied = []
    for ev in history.events:
        if pd.Timestamp(ev["date"]) > buy_date:
            factor *= ev["applied_ratio"]
            applied.append(ev)
    entry = float(buy_price) * factor
    warnings = []
    if applied:
        warnings.append(f"Split/bonus since your purchase: your price {buy_price:,.2f} is shown as {entry:,.2f} "
                        "on today's share basis.")
    if entry_session in bars.index:
        day = bars.loc[entry_session]
        if not (day["low"] * 0.97 <= entry <= day["high"] * 1.03):
            warnings.append(f"Your buy price is outside that day's trading range ({day['low']:,.2f}–"
                            f"{day['high']:,.2f}). Check the price and date; the plan uses your price.")

    d = _entry_atr(bars, entry_session) * style.stop_atr_mult
    stop, target = entry * (1 - d), entry * (1 + style.reward_ratio * d)
    review = session_offset(entry_session, style.holding_sessions - 1)
    path = bars[bars.index > entry_session]
    sessions_used = int(len(path) + (1 if entry_session <= last_day else 0))
    sessions_left = max(style.holding_sessions - sessions_used, 0)
    last_price = float(bars["close"].iloc[-1])
    pnl = last_price / entry - 1.0

    hit = None
    if PROFILES[profile]["use_levels"]:
        for day, bar in path.iterrows():
            if bar["low"] <= stop:
                fill = bar["open"] if bar["open"] < stop else stop
                hit = {"kind": "STOP", "date": day, "price": float(fill)}
                break
            if bar["high"] >= target:
                fill = bar["open"] if bar["open"] > target else target
                hit = {"kind": "TARGET", "date": day, "price": float(fill)}
                break

    call = (current_call or {}).get("call")
    call_text = _call_line(current_call)
    d_now = _latest_atr(bars) * style.stop_atr_mult
    renew = {"stop": last_price * (1 - d_now), "target": last_price * (1 + style.reward_ratio * d_now),
             "review": str(session_offset(pd.Timestamp(next_session(last_day)), style.holding_sessions - 1).date())}

    if hit and hit["kind"] == "STOP":
        action = "EXIT"
        why = (f"The stop-loss ({stop:,.2f}) was hit on {hit['date']:%d %b %Y} at about {hit['price']:,.2f} "
               f"({hit['price'] / entry - 1:+.1%}). The tested plan sells there.")
        if call == "BUY":
            why += (f" The model rates it a BUY again today. If you want back in, treat it as a new trade: "
                    f"stop {renew['stop']:,.2f}, target {renew['target']:,.2f}, review by {renew['review']}.")
    elif hit and hit["kind"] == "TARGET":
        action = "BOOK PROFIT"
        why = (f"The target ({target:,.2f}) was reached on {hit['date']:%d %b %Y} at about {hit['price']:,.2f} "
               f"({hit['price'] / entry - 1:+.1%}). The tested plan books the profit there.")
        if call == "BUY":
            why += (f" The model still rates it a BUY: you could start a new plan at today's price "
                    f"(stop {renew['stop']:,.2f}, target {renew['target']:,.2f}, review by {renew['review']}).")
    elif sessions_left == 0:
        if call == "BUY":
            action = "HOLD (RENEW PLAN)"
            why = (f"The 60-session holding period ended on {review:%d %b %Y}, and the model still rates it a BUY. "
                   f"Start a new plan from today's price: stop {renew['stop']:,.2f}, target {renew['target']:,.2f}, "
                   f"review by {renew['review']}.")
        else:
            action = "SELL (TIME'S UP)"
            why = (f"The 60-session holding period ended on {review:%d %b %Y} and the model no longer rates it a "
                   "BUY. The tested plan sells at the end of the period.")
    elif call == "SELL":
        action = "CONSIDER SELLING"
        why = ("Your plan is still open, but the model now rates this stock SELL / AVOID, among the weakest "
               f"{spec.sell_keep_pct or spec.sell_bottom_pct:.0%}{_sell_lag_text(spec)}. Selling early on this signal "
               "was NOT part of the tested plan; " + ("holding with your stop-loss is also reasonable."
                                           if PROFILES[profile]["use_levels"] else
                                           "holding to the review date is also reasonable."))
    else:
        action = "HOLD"
        if PROFILES[profile]["use_levels"]:
            why = (f"Neither the stop-loss nor the target has been reached. Keep the stop at {stop:,.2f} and the "
                   f"target at {target:,.2f}; review by {review:%d %b %Y} ({sessions_left} sessions left). "
                   "Don't trail the stop: trailing stops did worse in testing.")
        else:
            why = f"Patient plan: hold until the review date {review:%d %b %Y} ({sessions_left} sessions left)."
            if pnl <= -PATIENT_WARNING_MULT * d:
                warnings.append(f"Down {pnl:.1%}, more than twice the normal stop distance ({d:.1%}). Patient "
                                "holders in testing sometimes lost over 20% (4.7% of trades); decide whether "
                                "you are comfortable holding on.")

    return {
        "symbol": (current_call or {}).get("symbol"), "profile": profile, "profile_label": PROFILES[profile]["label"],
        "profile_evidence": PROFILE_EVIDENCE[profile],
        "buy_date": str(buy_date.date()), "entry_session": str(entry_session.date()),
        "buy_price": float(buy_price), "entry_adjusted": round(entry, 2),
        "last_date": str(last_day.date()), "last_price": round(last_price, 2), "pnl": round(pnl, 4),
        "r_progress": round(pnl / d, 2) if d > 0 else None,
        "stop": round(stop, 2), "stop_pct": round(d, 4), "target": round(target, 2),
        "target_pct": round(style.reward_ratio * d, 4), "review_date": str(review.date()),
        "sessions_used": sessions_used, "sessions_left": sessions_left,
        "level_hit": None if hit is None else {**hit, "date": str(hit["date"].date())},
        "action": action, "why": why, "warnings": warnings, "model_view": call_text,
        "renew_plan": renew,
    }


def _call_line(current_call: dict | None) -> str:
    if not current_call:
        return "No current model call (not in today's top-500 universe, or calls not generated yet)."
    return (f"{current_call['call']} for {current_call['call_date']} "
            f"(rank {int(current_call['rank'])} of {int(current_call['universe_size'])}, "
            f"chance target is hit first {current_call['p_target']:.0%})")


def advise(symbol: str, buy_price: float, buy_date, spec: CallSpec, store=None, profile: str = "protect") -> dict:
    symbol = symbol.upper().replace(".NS", "").strip()
    start = pd.Timestamp(buy_date) - pd.Timedelta(days=120)
    history = load_price_history(symbol, start)
    current = None
    if store is not None:
        latest = store.latest_call_date(spec)
        if latest:
            rows = store.calls(spec, call_date=latest, symbol=symbol)
            if not rows.empty:
                current = rows.iloc[0].to_dict()
    result = evaluate_position(history, buy_price, buy_date, spec, profile, current)
    result["symbol"] = symbol
    return result
