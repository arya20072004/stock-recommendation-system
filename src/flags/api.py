"""
src.flags.api
Read-only Flask endpoints for the red-flag checks (stored nightly by scripts/flags.py run).

    GET /api/flags             status and fired flags for every stock on the latest reviewed sheet (?date=)
    GET /api/flags/<symbol>    every check for one stock, with the date and source of its data (?date=)
"""

from __future__ import annotations

from flask import Blueprint, jsonify, request

from src.calls.spec import PUBLISHED
from src.flags import rules
from src.flags.store import FlagStore
from src.http_utils import gzip_json, json_safe

bp = Blueprint("flags", __name__, url_prefix="/api/flags")
bp.after_request(gzip_json)
SPEC = PUBLISHED

STATUS_LABELS = {"caution": "Caution", "no_flags": "No red flags found", "not_reviewed": "Not reviewed"}


def _meta(call_date: str | None) -> dict:
    return {"available": call_date is not None, "call_date": call_date, "rules": rules.RULES_NAME,
            "rules_hash": rules.rules_hash(), "status_labels": STATUS_LABELS}


def _counts(findings: list[dict]) -> dict:
    return {s: sum(f["state"] == s for f in findings) for s in ("flag", "ok", "unknown", "not_applicable")}


@bp.get("")
def flag_sheet():
    store = FlagStore()
    call_date = request.args.get("date") or store.latest_date(SPEC.spec_hash())
    rows = store.sheet(SPEC.spec_hash(), call_date) if call_date else []
    data = {r["symbol"]: {"status": r["status"], "news_reviewed": r["news_reviewed"],
                          "news_state": (r["news"] or {}).get("state"),
                          "flags": [f["title"] for f in r["findings"] if f["state"] == "flag"]
                          + [f["title"] for f in (r["news"] or {}).get("findings", [])],
                          "counts": _counts(r["findings"])} for r in rows}
    return jsonify({"data": data, "meta": _meta(call_date if rows else None)})


@bp.get("/<symbol>")
def stock_flags(symbol):
    store = FlagStore()
    sym = symbol.upper().replace(".NS", "").strip()
    call_date = request.args.get("date") or store.latest_date(SPEC.spec_hash())
    rows = store.sheet(SPEC.spec_hash(), call_date, sym) if call_date else []
    if not rows:
        return jsonify({"error": f"No red-flag checks stored for {sym}"}), 404
    row = rows[0]
    return jsonify({"data": json_safe({**row, "counts": _counts(row["findings"])}), "meta": _meta(call_date)})
