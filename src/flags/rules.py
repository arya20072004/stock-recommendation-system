"""
src.flags.rules
The number checks behind a red flag: plain code over the cached Yahoo statements and NSE pledge
disclosures. No LLM, no score, no change to any call.

Every check returns one finding with a state:
    flag            the rule fired
    ok              the rule was checked on recent enough data and did not fire
    unknown         the data is missing or too old (never treated as ok)
    not_applicable  the rule does not suit this kind of company, or the comparison has no meaning

THRESHOLDS were set by judgement and frozen on 28 Dec 2026, before the first review was recorded.
Like a call spec, a changed rule is a new rule set (new RULES_NAME, new hash), never an edit.
See docs/flags/red-flag-rules.md.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime

RULES_NAME = "flags_v1"
THRESHOLDS = {
    "profit_fall": 0.30,            # net profit down more than this on the year-ago quarter
    "margin_fall": 0.05,            # operating margin down more than this (fraction of revenue) year on year
    "interest_cover": 1.5,          # operating profit / interest below this
    "net_debt_ebitda": 4.0,         # net debt / EBITDA above this
    "quarter_max_age_days": 200,    # an older latest quarter is "unknown"
    "annual_max_age_days": 550,     # an older annual statement is "unknown"
    "year_ago_tolerance_days": 20,  # the comparison quarter must end within this many days of a year earlier
    "pledge_max_age_days": 7,       # an older pledge download is "unknown"
}

CHECKS = {
    "loss": "Loss-making",
    "profit_fall": "Profit falling",
    "margin_fall": "Margin falling",
    "interest_cover": "Weak interest cover",
    "heavy_debt": "Heavy debt",
    "cash_burn": "Cash burn",
    "pledge": "Promoter pledging",
}

FINANCIAL_SECTOR = "Financial Services"
LENDER_REASON = "Not checked: this measure does not suit a financial company. Asset quality is not checked either."
FINANCE_ARM_REASON = "Not checked: the group accounts include a lending business, which distorts this measure."
LEASE_REASON = "Not checked: aircraft leases distort this measure."
BALANCE_CHECKS = ("interest_cover", "heavy_debt", "cash_burn")
# Non-financial companies whose consolidated accounts include a large lender (or, for the airline, leases).
EXCEPTIONS = {
    **{sym: {check: FINANCE_ARM_REASON for check in BALANCE_CHECKS}
       for sym in ("TVSMOTOR", "M&M", "ASHOKLEY", "BAJAJ-AUTO", "GRASIM", "LT")},
    "INDIGO": {"heavy_debt": LEASE_REASON},
}

YAHOO = "Yahoo Finance"
NSE_PLEDGES = "NSE pledge disclosures (SAST Reg. 31)"


def rules_dict() -> dict:
    return {"name": RULES_NAME, "thresholds": THRESHOLDS, "checks": list(CHECKS),
            "financial_sector": FINANCIAL_SECTOR,
            "exceptions": {sym: sorted(checks) for sym, checks in sorted(EXCEPTIONS.items())}}


def rules_hash() -> str:
    return hashlib.sha256(json.dumps(rules_dict(), sort_keys=True).encode()).hexdigest()[:16]


def _finding(check, state, text, value=None, threshold=None, data_date=None, source=YAHOO) -> dict:
    return {"check": check, "title": CHECKS[check], "state": state, "text": text, "value": value,
            "threshold": threshold, "data_date": data_date, "source": source}


def _unknown(check, text, data_date=None, source=YAHOO):
    return _finding(check, "unknown", text, data_date=data_date, source=source)


def _na(check, text, data_date=None):
    return _finding(check, "not_applicable", text, data_date=data_date)


def _periods(statement: dict | None) -> list[tuple[date, dict]]:
    """[(period end, {row: value})], oldest first."""
    statement = statement or {}
    rows = statement.get("rows") or {}
    return sorted(((date.fromisoformat(p), {k: v[i] for k, v in rows.items()})
                   for i, p in enumerate(statement.get("periods") or [])), key=lambda x: x[0])


def _latest(statement, as_of: date, max_age: int):
    """(period end, values, problem): the newest period, or why it cannot be used."""
    periods = _periods(statement)
    if not periods:
        return None, {}, "No statement is available."
    end, values = periods[-1]
    if (as_of - end).days > max_age:
        return end, values, f"The latest statement is too old ({_day(end)})."
    return end, values, None


def _year_ago(statement, end: date) -> dict | None:
    tolerance = THRESHOLDS["year_ago_tolerance_days"]
    for period, values in _periods(statement):
        if abs((end - period).days - 365) <= tolerance:
            return values
    return None


def _day(d: date) -> str:
    return f"{d.day} {d:%b %Y}"


def _loss(fund, as_of):
    end, q, problem = _latest(fund.get("quarterly"), as_of, THRESHOLDS["quarter_max_age_days"])
    when = end and end.isoformat()
    net = q.get("net_income")
    if problem or net is None:
        return _unknown("loss", problem or "Net profit is missing for the latest quarter.", when)
    if net < 0:
        return _finding("loss", "flag", f"The company made a loss in the quarter to {_day(end)}.", net, 0, when)
    return _finding("loss", "ok", f"Profitable in the quarter to {_day(end)}.", net, 0, when)


def _profit_fall(fund, as_of):
    end, q, problem = _latest(fund.get("quarterly"), as_of, THRESHOLDS["quarter_max_age_days"])
    when = end and end.isoformat()
    net = q.get("net_income")
    if problem or net is None:
        return _unknown("profit_fall", problem or "Net profit is missing for the latest quarter.", when)
    prior = (_year_ago(fund.get("quarterly"), end) or {}).get("net_income")
    if prior is None:
        return _unknown("profit_fall", "Net profit for the year-ago quarter is missing.", when)
    if prior <= 0:
        if net > 0:
            return _finding("profit_fall", "ok", "Profitable now, after a loss in the year-ago quarter.", None,
                            -THRESHOLDS["profit_fall"], when)
        return _na("profit_fall", "The year-ago quarter was also a loss, so a percentage change has no meaning.", when)
    change = net / prior - 1
    fell = change < -THRESHOLDS["profit_fall"]
    if net < 0:
        text = f"Net profit turned into a loss in the quarter to {_day(end)}, from a profit a year earlier."
    else:
        text = (f"Net profit {'fell' if change < 0 else 'rose'} {abs(change):.0%} in the quarter to {_day(end)} "
                "compared with a year earlier.")
    return _finding("profit_fall", "flag" if fell else "ok", text, change, -THRESHOLDS["profit_fall"], when)


def _margin_fall(fund, as_of):
    end, q, problem = _latest(fund.get("quarterly"), as_of, THRESHOLDS["quarter_max_age_days"])
    when = end and end.isoformat()
    if problem:
        return _unknown("margin_fall", problem, when)

    def margin(values):
        revenue, profit = values.get("revenue"), values.get("operating_income")
        return None if not revenue or revenue < 0 or profit is None else profit / revenue

    now, before = margin(q), margin(_year_ago(fund.get("quarterly"), end) or {})
    if now is None or before is None:
        return _unknown("margin_fall", "Operating margin is missing for "
                        + ("the latest quarter." if now is None else "the year-ago quarter."), when)
    change = now - before
    fell = change < -THRESHOLDS["margin_fall"]
    return _finding("margin_fall", "flag" if fell else "ok",
                    f"Operating margin was {now:.1%} in the quarter to {_day(end)}, against {before:.1%} a year earlier.",
                    change, -THRESHOLDS["margin_fall"], when)


def _interest_cover(fund, as_of):
    end, a, problem = _latest(fund.get("annual"), as_of, THRESHOLDS["annual_max_age_days"])
    when = end and end.isoformat()
    profit, interest = a.get("operating_income"), a.get("interest_expense")
    if problem or profit is None or interest is None:
        return _unknown("interest_cover", problem or "Operating profit or interest cost is missing.", when)
    limit = THRESHOLDS["interest_cover"]
    if interest <= 0:
        return _finding("interest_cover", "ok", f"No interest cost in the year to {_day(end)}.", None, limit, when)
    cover = profit / interest
    if profit <= 0:
        text = f"The company made an operating loss in the year to {_day(end)}, so profit did not cover its interest."
    else:
        text = f"Operating profit was {cover:.1f} times the interest cost in the year to {_day(end)}."
    return _finding("interest_cover", "flag" if cover < limit else "ok", text, cover, limit, when)


def _heavy_debt(fund, as_of):
    end, b, problem = _latest(fund.get("balance"), as_of, THRESHOLDS["annual_max_age_days"])
    when = end and end.isoformat()
    if problem:
        return _unknown("heavy_debt", problem, when)
    net_debt = b.get("net_debt")
    if net_debt is None and b.get("total_debt") is not None and b.get("cash") is not None:
        net_debt = b["total_debt"] - b["cash"]  # Yahoo leaves Net Debt blank for net-cash companies
    if net_debt is None:
        return _unknown("heavy_debt", "Debt or cash is missing.", when)
    limit = THRESHOLDS["net_debt_ebitda"]
    if net_debt <= 0:
        return _finding("heavy_debt", "ok", f"More cash than debt on {_day(end)}.", None, limit, when)
    ebitda = dict(_periods(fund.get("annual"))).get(end, {}).get("ebitda")
    if ebitda is None:
        return _unknown("heavy_debt", "EBITDA is missing for the same year.", when)
    if ebitda <= 0:
        return _finding("heavy_debt", "flag", f"The company had net debt on {_day(end)} but no operating earnings "
                        "(EBITDA) to repay it from.", None, limit, when)
    ratio = net_debt / ebitda
    return _finding("heavy_debt", "flag" if ratio > limit else "ok",
                    f"Net debt was {ratio:.1f} times yearly operating earnings (EBITDA) on {_day(end)}.",
                    ratio, limit, when)


def _cash_burn(fund, as_of):
    end, c, problem = _latest(fund.get("cashflow"), as_of, THRESHOLDS["annual_max_age_days"])
    when = end and end.isoformat()
    cash = c.get("operating_cf")
    if problem or cash is None:
        return _unknown("cash_burn", problem or "Operating cash flow is missing.", when)
    if cash < 0:
        return _finding("cash_burn", "flag", f"Day-to-day operations used more cash than they brought in during the "
                        f"year to {_day(end)}.", cash, 0, when)
    return _finding("cash_burn", "ok", f"Operations brought in cash in the year to {_day(end)}.", cash, 0, when)


def _pledge(pledges: dict | None, fetched_at: str | None, as_of: date):
    """`pledges` is pledge_summary() (None = no disclosure in the window); fetched_at says how current the file is."""
    if not fetched_at:
        return _unknown("pledge", "Pledge disclosures have not been downloaded.", source=NSE_PLEDGES)
    day = datetime.fromisoformat(fetched_at).date()
    when = day.isoformat()
    if (as_of - day).days > THRESHOLDS["pledge_max_age_days"]:
        return _unknown("pledge", f"Pledge disclosures were last downloaded on {_day(day)}.", when, NSE_PLEDGES)
    if pledges is None:
        return _finding("pledge", "ok", "No new promoter pledge was disclosed in the last 90 sessions. Older pledges "
                        "are not checked.", 0, 0, when, NSE_PLEDGES)
    if pledges["status"] == "warning":
        text = ("A lender invoked a promoter pledge in the last 90 sessions." if pledges["invoked"] else
                "Promoters disclosed more new pledges than releases in the last 90 sessions "
                f"({pledges['created']} against {pledges['released']}).")
        return _finding("pledge", "flag", text, pledges["net"], 0, when, NSE_PLEDGES)
    return _finding("pledge", "ok", "Promoters did not disclose more pledges than releases in the last 90 sessions "
                    f"({pledges['created']} new, {pledges['released']} released).", pledges["net"], 0, when, NSE_PLEDGES)


_NUMBER_CHECKS = {"loss": _loss, "profit_fall": _profit_fall, "margin_fall": _margin_fall,
                  "interest_cover": _interest_cover, "heavy_debt": _heavy_debt, "cash_burn": _cash_burn}
_ALL_COMPANIES = ("loss", "profit_fall")


def check_numbers(symbol: str, fund: dict | None, pledges: dict | None, pledges_fetched_at: str | None,
                  as_of: date) -> list[dict]:
    """One finding per check, in CHECKS order."""
    findings = []
    sector = ((fund or {}).get("profile") or {}).get("sector")
    for check, fn in _NUMBER_CHECKS.items():
        if not fund:
            findings.append(_unknown(check, "No financial statements are available."))
        elif check not in _ALL_COMPANIES and not sector:
            findings.append(_unknown(check, "The company's sector is unknown, so this check may not suit it."))
        elif check not in _ALL_COMPANIES and sector == FINANCIAL_SECTOR:
            findings.append(_na(check, LENDER_REASON))
        elif check in EXCEPTIONS.get(symbol, {}):
            findings.append(_na(check, EXCEPTIONS[symbol][check]))
        else:
            findings.append(fn(fund, as_of))
    findings.append(_pledge(pledges, pledges_fetched_at, as_of))
    return findings


PROFIT_CHECK, BALANCE_COVERAGE = "loss", ("heavy_debt", "cash_burn")


def overall_status(findings: list[dict], news: dict | None = None) -> str:
    """
    caution        any number or verified news flag
    no_flags       nothing fired, every article was read, and profit, debt and cash flow were checked (or do not
                   suit this kind of company)
    not_reviewed   everything else, including a stock with no news to read
    """
    state = {f["check"]: f["state"] for f in findings}
    if "flag" in state.values() or (news and news["findings"]):
        return "caution"
    covered = state.get(PROFIT_CHECK) == "ok" and all(state.get(c) in ("ok", "not_applicable") for c in BALANCE_COVERAGE)
    return "no_flags" if covered and news and news["state"] == "reviewed" else "not_reviewed"
