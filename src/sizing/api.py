"""
src.sizing.api
Position sizes for the latest BUY calls, from the signed-in user's own capital and risk per trade.

    GET /api/sizing     {SYMBOL: size} for every BUY on the latest sheet; empty until settings are saved
    PUT /api/sizing     {capital, risk_pct} saves the settings; {capital: null} removes them

Sizes use the call's reference price and stop-loss. They are arithmetic, not a view on the stock.
"""

from __future__ import annotations

from flask import Blueprint, jsonify, request

from src.accounts.api import current_user, no_store
from src.accounts.store import AccountStore
from src.calls.spec import PUBLISHED
from src.calls.store import CallStore
from src.http_utils import gzip_json
from src.sizing import calc

bp = Blueprint("sizing", __name__, url_prefix="/api/sizing")
bp.after_request(gzip_json)
bp.after_request(no_store)
SPEC = PUBLISHED


def _view():
    settings = AccountStore().sizing(current_user()["id"])
    store = CallStore()
    call_date, data = store.latest_call_date(SPEC), {}
    if settings and call_date:
        sheet = store.calls(SPEC, call_date=call_date)
        for r in sheet[sheet["call"] == "BUY"].itertuples():
            data[r.symbol] = calc.size(settings["capital"], settings["risk_pct"], r.ref_price, r.stop_price)
    return jsonify({"data": data, "meta": {"settings": settings, "call_date": call_date,
                                           "max_stock_pct": calc.MAX_STOCK_PCT, "default_risk_pct": calc.DEFAULT_RISK_PCT}})


@bp.get("")
def sizes():
    return _view()


@bp.put("")
def save_settings():
    body = request.get_json(silent=True)
    if not isinstance(body, dict) or "capital" not in body:
        return jsonify({"error": "Send your capital and risk per trade."}), 400
    try:
        settings = None if body["capital"] is None else calc.check_settings(body["capital"], body.get("risk_pct"))
    except calc.SizingError as ex:
        return jsonify({"error": str(ex)}), 400
    AccountStore().set_sizing(current_user()["id"], settings)
    return _view()
