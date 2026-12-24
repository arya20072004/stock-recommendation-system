"""
src.calls.api
Read-only Flask endpoints for the Investor-mode calls and the position advisor.

    GET  /api/calls                    latest call sheet (?date=YYYY-MM-DD for an earlier one)
    GET  /api/calls/stock/<symbol>     latest call for one stock (RELIANCE or RELIANCE.NS)
    GET  /api/calls/stock/<symbol>/history   every stored call for one stock + settled results
    GET  /api/calls/changes            stocks whose call changed since the previous call sheet (?date=)
    GET  /api/calls/track-record       forward results of stored calls, by call type
    GET  /api/calls/open               how the BUY entries still inside their 60-session window are doing
                                       (?spec=investor_v1 for the comparison spec)
    POST /api/calls/advise             {symbol, buy_price, buy_date, profile} -> position advice

Calls are produced nightly by `scripts/calls.py run`; nothing here writes to the store.
"""

from __future__ import annotations

import json
import logging

import numpy as np
import pandas as pd
from flask import Blueprint, jsonify, request

from src.calls.spec import CALL_TEXT, EVIDENCE, PUBLISHED
from src.calls.store import CallStore
from src.http_utils import gzip_json

logger = logging.getLogger(__name__)

bp = Blueprint("calls", __name__, url_prefix="/api/calls")
bp.after_request(gzip_json)
SPEC = PUBLISHED
HOLDING_SESSIONS_NOTE = "60 sessions (about 3 months)"


def _clean(value):
    if isinstance(value, (np.floating, float)):
        return None if not np.isfinite(value) else float(value)
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, np.bool_):
        return bool(value)
    if value is pd.NA or value is pd.NaT:
        return None
    return value


def _records(frame: pd.DataFrame) -> list[dict]:
    out = []
    for row in frame.to_dict(orient="records"):
        rec = {k: _clean(v) for k, v in row.items() if k not in ("spec_hash", "created_at")}
        for key in ("reasons_for", "reasons_against"):
            rec[key] = [s for s in (rec.get(key) or "").split(" | ") if s]
        out.append(rec)
    return out


def _spec_meta() -> dict:
    style = SPEC.style_params()
    return {
        "name": SPEC.name, "label": SPEC.label, "spec_hash": SPEC.spec_hash(),
        "holding": HOLDING_SESSIONS_NOTE, "holding_sessions": style["holding_sessions"],
        "stop_atr_mult": style["stop_atr_mult"], "reward_ratio": style["reward_ratio"],
        "buy_rule": SPEC.buy_rule_text(),
        "sell_rule": SPEC.sell_rule_text(),
        "evidence": EVIDENCE.get(SPEC.name, {}), "call_text": CALL_TEXT,
    }


def _normalise_symbol(symbol: str) -> str:
    return symbol.upper().replace(".NS", "").strip()


@bp.get("")
def call_sheet():
    store = CallStore()
    runs = store.runs(SPEC)
    date = request.args.get("date") or store.latest_call_date(SPEC)
    meta = {"spec": _spec_meta(), "available_dates": runs["call_date"].tolist()[::-1][:60]}
    if not date:
        meta.update({"available": False, "message": "No calls have been generated yet. They are produced every "
                                                     "trading evening after the market data is published."})
        return jsonify({"data": [], "meta": meta})
    calls = store.calls(SPEC, call_date=date)
    if calls.empty:
        return jsonify({"error": f"No calls stored for {date}"}), 404
    run = runs[runs["call_date"] == date]
    train = json.loads(run["train_json"].iat[0]) if not run.empty and run["train_json"].iat[0] else {}
    counts = calls["call"].value_counts()
    meta.update({
        "available": True,
        "call_date": date,
        "data_through": calls["data_through"].iat[0],
        "generated_at": run["created_at"].iat[0] if not run.empty else None,
        "universe_size": int(len(calls)),
        "counts": {k: int(counts.get(k, 0)) for k in ("BUY", "HOLD", "SELL")},
        "nifty500_members": int(calls["in_nifty500"].sum()),
        "sectors": sorted(s for s in calls["sector"].dropna().unique() if s),
        "train_through": train.get("train_through"),
        "train_rows": train.get("train_rows"),
        "latest": date == store.latest_call_date(SPEC),
    })
    return jsonify({"data": _records(calls), "meta": meta})


@bp.get("/stock/<symbol>")
def stock_call(symbol):
    store = CallStore()
    sym = _normalise_symbol(symbol)
    latest = store.latest_call_date(SPEC)
    rows = store.calls(SPEC, call_date=latest, symbol=sym) if latest else pd.DataFrame()
    if rows.empty:
        return jsonify({"error": f"No current Investor call for {sym}", "call_date": latest,
                        "spec": _spec_meta()}), 404
    return jsonify({"data": _records(rows)[0], "meta": {"spec": _spec_meta(), "call_date": latest}})


HISTORY_FIELDS = ["call_date", "data_through", "call", "rank", "universe_size", "exp_r", "p_target", "ref_price",
                  "stop_price", "target_price", "review_date"]


@bp.get("/stock/<symbol>/history")
def stock_call_history(symbol):
    """Every stored call for one stock (oldest first), with the plan's result once its 60 sessions are over."""
    store = CallStore()
    sym = _normalise_symbol(symbol)
    rows = store.calls(SPEC, symbol=sym)
    if rows.empty:
        return jsonify({"data": [], "meta": {"symbol": sym, "spec": SPEC.name}})
    frame = rows[[c for c in HISTORY_FIELDS if c in rows.columns]].copy()
    settled = store.track_record(SPEC)
    settled = settled[settled["symbol"] == sym]
    if not settled.empty:
        frame = frame.merge(settled[["call_date", "plan_outcome", "plan_net", "ret_60", "ret_60_excess", "window_end"]],
                            on="call_date", how="left")
    data = [{k: _clean(v) for k, v in rec.items()} for rec in frame.to_dict(orient="records")]
    return jsonify({"data": data, "meta": {"symbol": sym, "spec": SPEC.name, "calls": len(data),
                                           "settled": int(settled.shape[0])}})


CHANGE_FIELDS = ["symbol", "sector", "in_nifty500", "call", "rank", "ref_price", "p_target", "stop_price",
                 "target_price"]
CALL_ORDER = {"SELL": 0, "HOLD": 1, "BUY": 2}


@bp.get("/changes")
def call_changes():
    """Stocks whose call differs from the previous call sheet: new BUYs, dropped BUYs, new SELLs..."""
    store = CallStore()
    dates = sorted(store.runs(SPEC)["call_date"].tolist())
    date = request.args.get("date") or (dates[-1] if dates else None)
    if not date or date not in dates:
        return jsonify({"data": [], "meta": {"available": False, "call_date": date}})
    i = dates.index(date)
    if i == 0:
        return jsonify({"data": [], "meta": {"available": False, "call_date": date,
                                             "message": "This is the first stored call sheet."}})
    prev_date = dates[i - 1]
    now = store.calls(SPEC, call_date=date)[CHANGE_FIELDS].set_index("symbol")
    before = store.calls(SPEC, call_date=prev_date)[["symbol", "call", "rank"]].set_index("symbol")
    joined = now.join(before.rename(columns={"call": "prev_call", "rank": "prev_rank"}), how="outer")
    changed = joined[joined["call"].fillna("") != joined["prev_call"].fillna("")].copy()
    changed["kind"] = [_change_kind(c, p) for c, p in zip(changed["call"], changed["prev_call"])]
    changed = changed.reset_index().sort_values(["kind", "rank"], na_position="last")
    data = [{k: _clean(v) for k, v in rec.items()} for rec in changed.to_dict(orient="records")]
    counts = changed["kind"].value_counts()
    return jsonify({"data": data, "meta": {
        "available": True, "call_date": date, "prev_date": prev_date,
        "counts": {k: int(v) for k, v in counts.items()},
    }})


def _change_kind(call, prev) -> str:
    if not isinstance(prev, str) or not prev:
        return "new_in_universe"
    if not isinstance(call, str) or not call:
        return "left_universe"
    if call == "BUY":
        return "new_buy"
    if prev == "BUY":
        return "dropped_buy"
    if call == "SELL":
        return "new_sell"
    return "left_sell"  # SELL -> HOLD


_OPEN_CACHE: dict = {}


def _open_view(spec):
    """Recomputed only when a new call sheet or new prices land (the nightly run)."""
    from src.calls.live import open_calls_view
    from src.market import prices

    store = CallStore()
    key = (spec.spec_hash(), store.latest_call_date(spec), prices.manifest().get("last_date"),
           prices.MANIFEST_PATH.stat().st_mtime_ns if prices.MANIFEST_PATH.exists() else None)
    cached = _OPEN_CACHE.get(spec.name)
    if cached is None or cached[0] != key:
        cached = _OPEN_CACHE[spec.name] = (key, open_calls_view(spec, store))
    return cached[1]


@bp.get("/open")
def open_calls():
    from src.calls.spec import SPECS

    name = request.args.get("spec") or SPEC.name
    if name not in SPECS:
        return jsonify({"error": f"unknown spec {name}"}), 400
    view = _open_view(SPECS[name])
    data = [{k: _clean(v) for k, v in row.items()} for row in view["entries"]]
    summary = {k: _clean(v) for k, v in view["summary"].items()}
    return jsonify({"data": data, "meta": {
        "spec": name, "as_of": view["as_of"], "latest_call_date": view["latest_call_date"],
        "benchmark": view.get("benchmark"), "summary": summary,
        "holding": HOLDING_SESSIONS_NOTE, "evidence": EVIDENCE.get(name, {}).get("BUY", {}),
    }})


@bp.get("/track-record")
def track_record():
    store = CallStore()
    record = store.track_record(SPEC)
    runs = store.runs(SPEC)
    summary = []
    for kind in ("BUY", "HOLD", "SELL"):
        g = record[record["call"] == kind] if not record.empty else record
        if g.empty:
            continue
        summary.append({
            "call": kind, "settled": int(len(g)), "call_days": int(g["call_date"].nunique()),
            "target_rate": _clean((g["plan_outcome"] == "TARGET").mean()),
            "stop_rate": _clean((g["plan_outcome"] == "STOP").mean()),
            "mean_plan_net": _clean(g["plan_net"].mean()), "mean_plan_r": _clean(g["plan_r"].mean()),
            "mean_ret_60": _clean(g["ret_60"].mean()), "mean_ret_60_excess": _clean(g["ret_60_excess"].mean()),
        })
    first = runs["call_date"].min() if not runs.empty else None
    first_results = None
    if first:
        from src.calls.engine import session_offset

        first_results = str(session_offset(pd.Timestamp(first), SPEC.style_params()["holding_sessions"]).date())
    return jsonify({"data": summary, "meta": {
        "call_days_stored": int(len(runs)), "first_call_date": first, "first_results_expected": first_results,
        "settled_calls": int(len(record)), "evidence": EVIDENCE.get(SPEC.name, {}),
    }})


@bp.post("/advise")
def advise_position():
    from src.calls.advisor import AdvisorError, advise

    body = request.get_json(silent=True) or {}
    symbol = str(body.get("symbol") or "").strip()
    profile = str(body.get("profile") or "protect")
    try:
        price = float(body.get("buy_price"))
    except (TypeError, ValueError):
        return jsonify({"error": "Enter your buy price as a number."}), 400
    if not symbol or not body.get("buy_date"):
        return jsonify({"error": "Enter the stock symbol and your buy date."}), 400
    try:
        buy_date = pd.Timestamp(body["buy_date"])
    except (TypeError, ValueError):
        return jsonify({"error": "Buy date must look like 2026-09-15."}), 400
    try:
        result = advise(symbol, price, buy_date, SPEC, CallStore(), profile)
    except AdvisorError as ex:
        return jsonify({"error": str(ex)}), 400
    except Exception:
        logger.exception("advisor failed for %s", symbol)
        return jsonify({"error": "The advisor could not process this position."}), 500
    return jsonify({"data": {k: _clean(v) if not isinstance(v, (dict, list)) else v for k, v in result.items()}})
