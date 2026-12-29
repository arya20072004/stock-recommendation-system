"""
src.shortlist.api
Read-only endpoint for the nightly shortlist (stored by scripts/shortlist.py run).

    GET /api/shortlist    the latest list (?date= for an earlier call date)
"""

from __future__ import annotations

from collections import Counter

from flask import Blueprint, jsonify, request

from src.calls.spec import PUBLISHED
from src.shortlist import rules
from src.shortlist.store import ShortlistStore

bp = Blueprint("shortlist", __name__, url_prefix="/api/shortlist")
SPEC = PUBLISHED


@bp.get("")
def shortlist():
    found = ShortlistStore().get(SPEC.spec_hash(), request.args.get("date"))
    verdicts = found["verdicts"] if found else []
    counts = Counter(v["result"] for v in verdicts)
    return jsonify({
        "data": [{k: v[k] for k in ("symbol", "rank", "sector")} for v in verdicts if v["result"] == "picked"],
        "meta": {"available": found is not None, "call_date": found and found["call_date"],
                 "made_at": found and found["created_at"], "rules": rules.RULES_NAME, "size": rules.SIZE,
                 "buys": len(verdicts),
                 "left_out": [{"reason": r, "text": t, "count": counts[r]} for r, t in rules.REASONS.items() if counts[r]]}})
