"""
src.flags.review
Runs the number checks for every stock on the latest published call sheet and records the result.

Only the latest sheet can be reviewed: today's fundamentals say nothing honest about an older call
(Yahoo has no point-in-time history), so there is no backfill.
"""

from __future__ import annotations

import logging
from datetime import date

from src.calls.spec import PUBLISHED
from src.calls.store import CallStore
from src.flags import rules
from src.flags.store import FlagStore
from src.market.fundamentals import load_fundamentals
from src.market.pledges import load_pledges, pledge_summary

logger = logging.getLogger(__name__)


def review_stock(symbol: str, as_of: date, pledges_fetched_at: str | None) -> list[dict]:
    pledges = pledge_summary(symbol, as_of) if pledges_fetched_at else None
    return rules.check_numbers(symbol, load_fundamentals(symbol), pledges, pledges_fetched_at, as_of)


def _failed_findings() -> list[dict]:
    return [{"check": c, "title": t, "state": "unknown", "text": "The check could not run.", "value": None,
             "threshold": None, "data_date": None, "source": None} for c, t in rules.CHECKS.items()]


def review_sheet(spec=PUBLISHED, calls: CallStore | None = None, store: FlagStore | None = None,
                 as_of: date | None = None, save: bool = True) -> dict:
    """Reviews the latest sheet once; a sheet already recorded is left as it was."""
    calls, store, as_of = calls or CallStore(), store or FlagStore(), as_of or date.today()
    call_date = calls.latest_call_date(spec)
    if not call_date:
        return {"state": "no_calls"}
    if save and store.has_sheet(spec.spec_hash(), call_date):
        return {"state": "already_reviewed", "call_date": call_date}
    fetched_at = (load_pledges().get("meta") or {}).get("fetched_at")
    sheet = calls.calls(spec, call_date=call_date)
    results, failed = [], []
    for symbol, call in zip(sheet["symbol"], sheet["call"]):
        try:
            findings = review_stock(symbol, as_of, fetched_at)
        except Exception:  # noqa: BLE001 - one unreadable file must not stop the rest; it is stored as unknown
            logger.exception("red-flag checks failed for %s", symbol)
            findings = _failed_findings()
            failed.append(symbol)
        results.append({"symbol": symbol, "call": call, "findings": findings, "news_reviewed": False,
                        "status": rules.overall_status(findings)})
    buys = [r for r in results if r["call"] == "BUY"]
    fired = {c: sum(f["state"] == "flag" for r in buys for f in r["findings"] if f["check"] == c) for c in rules.CHECKS}
    out = {"state": "reviewed" if save else "preview", "call_date": call_date, "rules": rules.RULES_NAME,
           "buys": len(buys), "buys_caution": sum(r["status"] == "caution" for r in buys), "buy_flags": fired,
           "failed": failed}
    if save:
        out["saved"] = store.save_sheet(spec.spec_hash(), call_date, results)
    else:
        out["results"] = results
    return out
