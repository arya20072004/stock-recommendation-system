"""
src.positions.review
Runs the position advisor over the user's holdings.

The same plan as the Position Advisor (stop 3x ATR below the user's entry, target 2x the stop distance,
review after 60 sessions) is rebuilt for every open position. `review_open_positions` is the nightly
job: it stores each action so the site can flag the ones that changed since the previous session.
"""

from __future__ import annotations

import logging

import pandas as pd

from src.calls.advisor import AdvisorError, evaluate_position, load_price_history
from src.calls.spec import INVESTOR_V1, CallSpec
from src.calls.store import CallStore
from src.positions.store import PositionStore

logger = logging.getLogger(__name__)

# Actions that ask the holder to do something (anything except a plain HOLD).
ATTENTION_ACTIONS = ("EXIT", "BOOK PROFIT", "SELL (TIME'S UP)", "CONSIDER SELLING", "HOLD (RENEW PLAN)")
HISTORY_LEAD_DAYS = 120  # price history loaded before the buy date (ATR at entry needs ~14 sessions + holidays)


def latest_calls(spec: CallSpec = INVESTOR_V1, call_store: CallStore | None = None) -> dict[str, dict]:
    """The latest call sheet as {symbol: call row}; empty when no calls are stored."""
    call_store = call_store or CallStore()
    date = call_store.latest_call_date(spec)
    if not date:
        return {}
    sheet = call_store.calls(spec, call_date=date)
    return {row["symbol"]: row for row in sheet.to_dict(orient="records")}


def evaluate(position: dict, calls: dict[str, dict], spec: CallSpec = INVESTOR_V1) -> dict:
    """Advisor result for one open position, plus value figures when a quantity is known."""
    symbol = position["symbol"]
    buy_date = pd.Timestamp(position["buy_date"])
    history = load_price_history(symbol, buy_date - pd.Timedelta(days=HISTORY_LEAD_DAYS))
    advice = evaluate_position(history, position["buy_price"], buy_date, spec, position.get("profile") or "protect",
                               calls.get(symbol))
    advice["symbol"] = symbol
    advice["attention"] = advice["action"] in ATTENTION_ACTIONS
    qty = position.get("qty")
    if qty:
        # The quantity is in shares at the time of purchase; splits/bonuses since then multiply it.
        shares_now = qty * position["buy_price"] / advice["entry_adjusted"] if advice["entry_adjusted"] else qty
        advice["shares_now"] = round(shares_now, 4)
        advice["invested"] = round(qty * position["buy_price"], 2)
        advice["value"] = round(shares_now * advice["last_price"], 2)
        advice["pnl_abs"] = round(advice["value"] - advice["invested"], 2)
    return advice


def closed_result(position: dict) -> dict:
    """Realised result of a closed position (prices as entered by the user)."""
    out = {"pnl": position["sell_price"] / position["buy_price"] - 1.0}
    if position.get("qty"):
        out["invested"] = round(position["qty"] * position["buy_price"], 2)
        out["proceeds"] = round(position["qty"] * position["sell_price"], 2)
        out["pnl_abs"] = round(out["proceeds"] - out["invested"], 2)
    return out


def review_open_positions(store: PositionStore | None = None, call_store: CallStore | None = None,
                          spec: CallSpec = INVESTOR_V1) -> dict:
    """Nightly: evaluate every open position and store its action for the latest data date."""
    store = store or PositionStore()
    calls = latest_calls(spec, call_store)
    summary = {"reviewed": 0, "failed": 0, "attention": 0, "changed": []}
    for position in store.list(status="OPEN"):
        try:
            advice = evaluate(position, calls, spec)
        except AdvisorError as ex:
            summary["failed"] += 1
            logger.warning("position %s (%s) not reviewed: %s", position["id"], position["symbol"], ex)
            continue
        previous = store.previous_action(position["id"], advice["last_date"])
        store.save_review(position["id"], advice["last_date"], advice["action"],
                          {k: advice[k] for k in ("last_price", "pnl", "stop", "target", "review_date", "sessions_left")})
        summary["reviewed"] += 1
        summary["attention"] += int(advice["attention"])
        if previous and previous["action"] != advice["action"]:
            summary["changed"].append(f"{position['symbol']}: {previous['action']} -> {advice['action']}")
    return summary
