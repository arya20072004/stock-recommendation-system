"""
src.alerts.messages
What the alerts say. Every figure comes from the position advisor, the red-flag checks or the shortlist; nothing is
written by a language model. Messages pass through Telegram, so they carry no quantities or rupee totals.
"""

from __future__ import annotations

import logging

import pandas as pd

from src.calls.advisor import AdvisorError
from src.calls.spec import PUBLISHED
from src.flags.store import FlagStore
from src.positions.review import evaluate
from src.shortlist.store import ShortlistStore

logger = logging.getLogger(__name__)

NOT_CHECKED = "NOT CHECKED"
FOOTER = "Worked out from the plan you saved. Not advice. To turn these messages off, send /stop."


def _day(value) -> str:
    return f"{pd.Timestamp(value):%d %b %Y}"


def _pct(value: float) -> str:
    return f"{value * 100:+.1f}%"


def _stocks(n: int) -> str:
    return f"{n} stock{'' if n == 1 else 's'}"


def check(positions: list[dict], calls: dict[str, dict]) -> list[dict]:
    """The state of each open position. One that failed, or whose prices are behind, is never reported as on plan."""
    through = max((c["data_through"] for c in calls.values()), default=None)
    out = []
    for p in positions:
        item = {"id": p["id"], "symbol": p["symbol"], "buy_date": p["buy_date"], "pnl": None, "as_of": None}
        try:
            advice = evaluate(p, calls)
        except AdvisorError as ex:
            out.append({**item, "action": NOT_CHECKED, "why": str(ex), "attention": True})
            continue
        except Exception:
            logger.exception("alert check failed for position %s", p["id"])
            out.append({**item, "action": NOT_CHECKED, "why": "The advisor could not process this position.",
                        "attention": True})
            continue
        item.update(pnl=advice["pnl"], as_of=str(advice["last_date"])[:10], action=advice["action"],
                    why=advice["why"], attention=advice["attention"])
        if not item["attention"] and through and item["as_of"] < through:
            item.update(action=NOT_CHECKED, attention=True,
                        why=f"Its last price is from {_day(item['as_of'])}; other stocks have {_day(through)}.")
        out.append(item)
    return out


def _lines(items: list[dict]) -> list[str]:
    out = []
    for i in items:
        gain = f", now {_pct(i['pnl'])}" if i["pnl"] is not None else ""
        out += [f"{i['symbol']}: {i['action']}", f"Bought {_day(i['buy_date'])}{gain}. {i['why']}", ""]
    return out


def _as_of(items: list[dict]) -> str:
    dates = [i["as_of"] for i in items if i["as_of"]]
    return f"Prices of {_day(max(dates))}." if dates else "No prices could be read."


def alert(new: list[dict]) -> str:
    """Sent only when something about the user's stocks is new."""
    n = len({i["symbol"] for i in new})
    return "\n".join([f"StockIntel: {_stocks(n)} you own need{'s' if n == 1 else ''} a look", _as_of(new), "",
                      *_lines(new), FOOTER])


def weekly(items: list[dict], call_date: str | None) -> str:
    """The Friday summary: every stock the user owns, and the shortlist."""
    lines = ["StockIntel weekly summary"]
    if items:
        stocks = {i["symbol"] for i in items}
        due = [i for i in items if i["attention"]]
        lines += [_as_of(items), "", f"{len({i['symbol'] for i in due})} of your {_stocks(len(stocks))} to look at.", ""]
        lines += _lines(due)
        on_plan = [i for i in items if not i["attention"]]
        if on_plan:
            lines += ["On plan: " + ", ".join(f"{i['symbol']} {_pct(i['pnl'])}" for i in on_plan), ""]
        lines += _flag_lines(stocks, call_date)
    else:
        lines += ["", "You have no open positions saved.", ""]
    return "\n".join(lines + _shortlist_lines(call_date) + [FOOTER])


def _flag_lines(stocks: set[str], call_date: str | None) -> list[str]:
    rows = FlagStore().sheet(PUBLISHED.spec_hash(), call_date) if call_date else []
    status = {r["symbol"]: r["status"] for r in rows}
    flagged = sorted(s for s in stocks if status.get(s) == "caution")
    unknown = sorted(s for s in stocks if status.get(s) not in ("caution", "no_flags"))
    lines = []
    if flagged:
        lines += [f"Red flags on: {', '.join(flagged)}. Facts to read on the site, not a signal to sell.", ""]
    if unknown:
        lines += [f"Red flags not fully checked for: {', '.join(unknown)}.", ""]
    return lines


def _shortlist_lines(call_date: str | None) -> list[str]:
    found = ShortlistStore().get(PUBLISHED.spec_hash(), call_date) if call_date else None
    picks = [v["symbol"] for v in found["verdicts"] if v["result"] == "picked"] if found else []
    if not picks:
        return []
    return [f"Shortlist for {_day(call_date)}: {', '.join(picks)}. This selection is new and has no measured results.", ""]
