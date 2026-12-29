"""
src.shortlist.rules
Picks up to five BUYs, each from a different sector, that passed the red-flag checks. Pure functions.

This is a separate, untested product: the walk-forward evidence and the forward review judge the whole BUY list,
not these five. Changing a rule changes rules_hash() and starts a new record.
"""

from __future__ import annotations

import hashlib
import json

RULES_NAME = "shortlist_v1"
SIZE = 5
PER_SECTOR = 1
REQUIRED_STATUS = "no_flags"
# Why a BUY is not on the list, in the order the rules are applied.
REASONS = {
    "caution": "Has a red flag",
    "not_reviewed": "Red-flag checks are not complete",
    "no_sector": "Its sector is not known, so spread cannot be checked",
    "sector_taken": "A better-ranked stock from its sector is on the list",
    "list_full": "Ranked below the five on the list",
}


def rules_dict() -> dict:
    return {"name": RULES_NAME, "size": SIZE, "per_sector": PER_SECTOR, "required_status": REQUIRED_STATUS,
            "order": "call rank", "calls": "BUY", "unknown_sector": "left out"}


def rules_hash() -> str:
    return hashlib.sha256(json.dumps(rules_dict(), sort_keys=True).encode()).hexdigest()[:16]


def choose(buys: list[dict], statuses: dict[str, str]) -> list[dict]:
    """Every BUY ({symbol, rank, sector}) in rank order with `result`: "picked" or a key of REASONS."""
    out, taken = [], {}
    for b in sorted(buys, key=lambda r: (r["rank"], r["symbol"])):
        status, sector = statuses.get(b["symbol"], "not_reviewed"), b.get("sector")
        if status == "caution":
            result = "caution"
        elif status != REQUIRED_STATUS:
            result = "not_reviewed"
        elif not sector or sector == "Unknown":
            result = "no_sector"
        elif taken.get(sector, 0) >= PER_SECTOR:
            result = "sector_taken"
        elif sum(taken.values()) >= SIZE:
            result = "list_full"
        else:
            result = "picked"
            taken[sector] = taken.get(sector, 0) + 1
        out.append({"symbol": b["symbol"], "rank": int(b["rank"]), "sector": sector, "result": result})
    return out
