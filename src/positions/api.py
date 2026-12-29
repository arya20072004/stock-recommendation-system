"""
src.positions.api
"My Positions": the signed-in user's holdings, each with the advisor's action for the latest session.

    GET    /api/positions                 every position (?status=OPEN|CLOSED) with live advice + totals
    POST   /api/positions                 {symbol, buy_price, buy_date, qty?, profile?, note?}
    PATCH  /api/positions/<id>            any of the fields above
    POST   /api/positions/<id>/close      {sell_price, sell_date}
    POST   /api/positions/<id>/reopen
    DELETE /api/positions/<id>

Advice is computed on request (a few milliseconds per position from the per-stock price files),
so a position added during the day gets its plan straight away. Another account's position
is a 404, like one that does not exist. The nightly review
(`review_open_positions`) stores each action, which is how "changed since the last session" works.
"""

from __future__ import annotations

import logging

import pandas as pd
from flask import Blueprint, jsonify, request

from src.accounts.api import current_user, no_store
from src.calls.advisor import PROFILES, AdvisorError
from src.http_utils import gzip_json, json_safe
from src.positions.review import closed_result, evaluate, latest_calls
from src.positions.store import PositionStore

logger = logging.getLogger(__name__)

bp = Blueprint("positions", __name__, url_prefix="/api/positions")
bp.after_request(gzip_json)
bp.after_request(no_store)


class InputError(ValueError):
    pass


def _my_store() -> PositionStore:
    return PositionStore(user_id=current_user()["id"])


def _parse(body: dict, partial: bool = False) -> dict:
    out = {}
    if "symbol" in body or not partial:
        symbol = str(body.get("symbol") or "").upper().replace(".NS", "").strip()
        if not symbol:
            raise InputError("Enter the stock symbol, e.g. RELIANCE.")
        out["symbol"] = symbol
    if "buy_price" in body or not partial:
        out["buy_price"] = _positive(body.get("buy_price"), "Buy price")
    if "buy_date" in body or not partial:
        out["buy_date"] = _date(body.get("buy_date"), "Buy date")
    if "qty" in body:
        out["qty"] = None if body["qty"] in (None, "") else _positive(body["qty"], "Quantity")
    if "profile" in body or not partial:
        profile = str(body.get("profile") or "protect")
        if profile not in PROFILES:
            raise InputError(f"Profile must be one of {', '.join(sorted(PROFILES))}.")
        out["profile"] = profile
    if "note" in body:
        note = body["note"]
        out["note"] = (str(note).strip() or None) if note is not None else None
        if out["note"] and len(out["note"]) > 500:
            raise InputError("Keep the note under 500 characters.")
    return out


def _positive(value, label: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise InputError(f"{label} must be a number.") from None
    if not number > 0:
        raise InputError(f"{label} must be more than zero.")
    return number


def _date(value, label: str) -> str:
    try:
        day = pd.Timestamp(str(value)).normalize()
    except (TypeError, ValueError):
        raise InputError(f"{label} must look like 2026-09-15.") from None
    if pd.isna(day):
        raise InputError(f"{label} must look like 2026-09-15.")
    if day > pd.Timestamp.now().normalize():
        raise InputError(f"{label} is in the future.")
    return str(day.date())


def _with_advice(position: dict, store: PositionStore, calls: dict) -> dict:
    item = dict(position)
    item.update(advice=None, error=None, previous_action=None, changed=False, result=None)
    if position["status"] == "CLOSED":
        item["result"] = closed_result(position)
        return item
    try:
        advice = evaluate(position, calls)
    except AdvisorError as ex:
        item["error"] = str(ex)
        return item
    except Exception:
        logger.exception("advice failed for position %s", position["id"])
        item["error"] = "The advisor could not process this position."
        return item
    item["advice"] = advice
    previous = store.previous_action(position["id"], advice["last_date"])
    if previous:
        item["previous_action"] = previous
        item["changed"] = previous["action"] != advice["action"]
    return item


def _totals(items: list[dict]) -> dict:
    open_items = [i for i in items if i["status"] == "OPEN"]
    valued = [i for i in open_items if i["advice"] and i["advice"].get("value") is not None]
    invested = sum(i["advice"]["invested"] for i in valued)
    value = sum(i["advice"]["value"] for i in valued)
    closed = [i for i in items if i["status"] == "CLOSED" and i["result"].get("pnl_abs") is not None]
    dates = [i["advice"]["last_date"] for i in open_items if i["advice"]]
    # Per stock, not per lot: a stock with one lot to act on needs attention; one that failed is never "on plan".
    stocks = {i["symbol"] for i in open_items}
    attention = {i["symbol"] for i in open_items if i["advice"] and i["advice"]["attention"]}
    unchecked = {i["symbol"] for i in open_items if i["error"]} - attention
    actions: dict[str, int] = {}
    for i in open_items:
        if i["advice"]:
            actions[i["advice"]["action"]] = actions.get(i["advice"]["action"], 0) + 1
    return {
        "open": len(open_items), "closed": len(items) - len(open_items),
        "attention": sum(1 for i in open_items if i["advice"] and i["advice"]["attention"]),
        "stocks": len(stocks), "attention_stocks": len(attention), "unchecked_stocks": len(unchecked),
        "changed": sum(1 for i in open_items if i["changed"]),
        "errors": sum(1 for i in open_items if i["error"]),
        "actions": actions,
        "valued_positions": len(valued),
        "invested": round(invested, 2) if valued else None,
        "value": round(value, 2) if valued else None,
        "pnl_abs": round(value - invested, 2) if valued else None,
        "pnl": (value / invested - 1.0) if invested else None,
        "realised_abs": round(sum(i["result"]["pnl_abs"] for i in closed), 2) if closed else None,
        "as_of": max(dates) if dates else None,
    }


@bp.get("")
def list_positions():
    store = _my_store()
    status = (request.args.get("status") or "").upper() or None
    if status not in (None, "OPEN", "CLOSED"):
        return jsonify({"error": "status must be OPEN or CLOSED"}), 400
    calls = latest_calls()
    items = [_with_advice(p, store, calls) for p in store.list(status=status)]
    return jsonify(json_safe({"data": items, "meta": _totals(items)}))


@bp.post("")
def add_position():
    store = _my_store()
    try:
        fields = _parse(request.get_json(silent=True) or {})
        # Check the stock and date before saving: an unknown symbol or a date without prices is rejected.
        evaluate({**fields, "qty": fields.get("qty")}, {})
    except (InputError, AdvisorError) as ex:
        return jsonify({"error": str(ex)}), 400
    position = store.add(**fields)
    return jsonify(json_safe({"data": _with_advice(position, store, latest_calls())})), 201


@bp.patch("/<int:position_id>")
def update_position(position_id: int):
    store = _my_store()
    current = store.get(position_id)
    if not current:
        return jsonify({"error": "No such position."}), 404
    try:
        fields = _parse(request.get_json(silent=True) or {}, partial=True)
        if current["status"] == "OPEN" and fields.keys() & {"symbol", "buy_price", "buy_date", "profile"}:
            evaluate({**current, **fields}, {})
    except (InputError, AdvisorError) as ex:
        return jsonify({"error": str(ex)}), 400
    position = store.update(position_id, **fields)
    return jsonify(json_safe({"data": _with_advice(position, store, latest_calls())}))


@bp.post("/<int:position_id>/close")
def close_position(position_id: int):
    store = _my_store()
    current = store.get(position_id)
    if not current:
        return jsonify({"error": "No such position."}), 404
    body = request.get_json(silent=True) or {}
    try:
        sell_price = _positive(body.get("sell_price"), "Sell price")
        sell_date = _date(body.get("sell_date"), "Sell date")
    except InputError as ex:
        return jsonify({"error": str(ex)}), 400
    if sell_date < current["buy_date"]:
        return jsonify({"error": "Sell date is before the buy date."}), 400
    position = store.close(position_id, sell_price, sell_date)
    return jsonify(json_safe({"data": _with_advice(position, store, {})}))


@bp.post("/<int:position_id>/reopen")
def reopen_position(position_id: int):
    store = _my_store()
    if not store.get(position_id):
        return jsonify({"error": "No such position."}), 404
    position = store.reopen(position_id)
    return jsonify(json_safe({"data": _with_advice(position, store, latest_calls())}))


@bp.delete("/<int:position_id>")
def delete_position(position_id: int):
    if not _my_store().delete(position_id):
        return jsonify({"error": "No such position."}), 404
    return jsonify({"data": {"deleted": position_id}})
