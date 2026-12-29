"""
src.shortlist.api
Read-only endpoint for the nightly shortlist (stored by scripts/shortlist.py run). Each pick carries its call's plan
and its red-flag status now, which can be worse than when the list was made.

    GET /api/shortlist    the latest list (?date= for an earlier call date)
"""

from __future__ import annotations

from collections import Counter

from flask import Blueprint, jsonify, request

from src.calls.spec import PUBLISHED
from src.calls.store import CallStore
from src.flags.store import FlagStore
from src.http_utils import json_safe
from src.shortlist import rules
from src.shortlist.store import ShortlistStore

bp = Blueprint("shortlist", __name__, url_prefix="/api/shortlist")
SPEC = PUBLISHED


def _picks(found: dict) -> list[dict]:
    picks = [v for v in found["verdicts"] if v["result"] == "picked"]
    if not picks:
        return []
    calls = CallStore().calls(SPEC, call_date=found["call_date"]).set_index("symbol")
    flags = {r["symbol"]: r["status"] for r in FlagStore().sheet(SPEC.spec_hash(), found["call_date"])}
    plan = ["ref_price", "stop_pct", "target_pct"]
    return [{**{k: v[k] for k in ("symbol", "rank", "sector")}, **calls.loc[v["symbol"], plan].to_dict(),
             "status_now": flags.get(v["symbol"])} for v in picks]


@bp.get("")
def shortlist():
    found = ShortlistStore().get(SPEC.spec_hash(), request.args.get("date"))
    verdicts = found["verdicts"] if found else []
    counts = Counter(v["result"] for v in verdicts)
    return jsonify({
        "data": json_safe(_picks(found)) if found else [],
        "meta": {"available": found is not None, "call_date": found and found["call_date"],
                 "made_at": found and found["created_at"], "rules": rules.RULES_NAME, "size": rules.SIZE,
                 "buys": len(verdicts),
                 "left_out": [{"reason": r, "text": t, "count": counts[r]} for r, t in rules.REASONS.items() if counts[r]]}})
