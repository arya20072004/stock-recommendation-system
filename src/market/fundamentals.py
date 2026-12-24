"""
Company fundamentals from Yahoo Finance (via yfinance), cached per stock as JSON
under artifacts/market/fundamentals/.

Yahoo is free and covers the Nifty 500, but it is unofficial and has gaps
(missing quarters, no promoter-pledge data); every file records when it was
fetched and the page says where the numbers come from.

Refreshing all ~620 stocks takes about half an hour, so the nightly job refreshes
only the stalest `budget` stocks: every stock is refreshed about once a week.
"""

from __future__ import annotations

import json
import logging
import math
import os
import time
from datetime import datetime, timezone

import pandas as pd

from src.market import MARKET_DIR

logger = logging.getLogger(__name__)

FUND_DIR = MARKET_DIR / "fundamentals"
MAX_AGE_DAYS = 7
SOURCE = "Yahoo Finance"

STAT_KEYS = {
    "marketCap": "market_cap", "enterpriseValue": "enterprise_value", "trailingPE": "pe", "forwardPE": "forward_pe",
    "priceToBook": "pb", "priceToSalesTrailing12Months": "ps", "enterpriseToEbitda": "ev_ebitda",
    "returnOnEquity": "roe", "returnOnAssets": "roa", "profitMargins": "net_margin", "operatingMargins": "operating_margin",
    "grossMargins": "gross_margin", "revenueGrowth": "revenue_growth", "earningsGrowth": "earnings_growth",
    "debtToEquity": "debt_to_equity", "currentRatio": "current_ratio", "dividendYield": "dividend_yield",
    "payoutRatio": "payout_ratio", "beta": "beta", "bookValue": "book_value", "trailingEps": "eps_ttm",
    "heldPercentInsiders": "insiders_pct", "heldPercentInstitutions": "institutions_pct",
    "sharesOutstanding": "shares_outstanding", "totalRevenue": "revenue_ttm", "ebitda": "ebitda_ttm",
    "totalDebt": "total_debt", "totalCash": "total_cash", "freeCashflow": "free_cash_flow_ttm",
}
PROFILE_KEYS = {"longName": "name", "sector": "sector", "industry": "industry", "longBusinessSummary": "summary",
                "website": "website", "fullTimeEmployees": "employees", "city": "city"}

# statement row -> our key, first match wins
INCOME_ROWS = {
    "revenue": ["Total Revenue", "Operating Revenue"],
    "operating_income": ["Operating Income", "Total Operating Income As Reported"],
    "ebitda": ["EBITDA", "Normalized EBITDA"],
    "pretax_income": ["Pretax Income"],
    "net_income": ["Net Income Common Stockholders", "Net Income", "Net Income From Continuing Operation Net Minority Interest"],
    "eps": ["Diluted EPS", "Basic EPS"],
    "interest_expense": ["Interest Expense"],
}
BALANCE_ROWS = {
    "total_assets": ["Total Assets"],
    "total_liabilities": ["Total Liabilities Net Minority Interest"],
    "equity": ["Stockholders Equity", "Common Stock Equity"],
    "total_debt": ["Total Debt"],
    "cash": ["Cash And Cash Equivalents", "Cash Cash Equivalents And Short Term Investments"],
    "net_debt": ["Net Debt"],
    "current_assets": ["Current Assets"],
    "current_liabilities": ["Current Liabilities"],
}
CASHFLOW_ROWS = {
    "operating_cf": ["Operating Cash Flow"],
    "investing_cf": ["Investing Cash Flow"],
    "financing_cf": ["Financing Cash Flow"],
    "capex": ["Capital Expenditure"],
    "free_cf": ["Free Cash Flow"],
    "dividends_paid": ["Cash Dividends Paid"],
}


def _num(value):
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _statement(frame: pd.DataFrame, rows: dict, max_periods: int) -> dict:
    """{'periods': ['2026-09-30', ...] oldest first, 'rows': {key: [values]}} from a yfinance statement."""
    if frame is None or frame.empty:
        return {"periods": [], "rows": {}}
    frame = frame.loc[:, sorted(frame.columns)[-max_periods:]]
    out = {}
    for key, candidates in rows.items():
        for name in candidates:
            if name in frame.index:
                out[key] = [_num(v) for v in frame.loc[name].tolist()]
                break
    # drop periods where every kept row is empty (Yahoo sometimes lists a bare column)
    periods = [str(pd.Timestamp(c).date()) for c in frame.columns]
    keep = [i for i in range(len(periods)) if any(vals[i] is not None for vals in out.values())]
    return {"periods": [periods[i] for i in keep], "rows": {k: [v[i] for i in keep] for k, v in out.items()}}


def normalise_stats(info: dict) -> dict:
    stats = {ours: _num(info.get(theirs)) for theirs, ours in STAT_KEYS.items()}
    # yfinance (1.x) reports dividendYield and debtToEquity in percent (0.11 = 0.11%, 33.8 = 0.338x);
    # every other ratio is already a fraction.
    if stats["dividend_yield"] is not None:
        stats["dividend_yield"] /= 100.0
    if stats["debt_to_equity"] is not None:
        stats["debt_to_equity"] /= 100.0
    return stats


def fetch_fundamentals(symbol: str) -> dict:
    import yfinance as yf

    tk = yf.Ticker(f"{symbol}.NS")
    info = tk.info or {}
    if not info or (info.get("quoteType") not in (None, "EQUITY") and not info.get("marketCap")):
        raise ValueError(f"Yahoo has no equity data for {symbol}")
    out = {
        "symbol": symbol,
        "source": SOURCE,
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "currency": info.get("financialCurrency") or info.get("currency") or "INR",
        "profile": {ours: info.get(theirs) for theirs, ours in PROFILE_KEYS.items()},
        "stats": normalise_stats(info),
        "quarterly": _statement(tk.quarterly_income_stmt, INCOME_ROWS, 8),
        "annual": _statement(tk.income_stmt, INCOME_ROWS, 5),
        "balance": _statement(tk.balance_sheet, BALANCE_ROWS, 5),
        "cashflow": _statement(tk.cashflow, CASHFLOW_ROWS, 5),
    }
    return out


def _path(symbol: str):
    return FUND_DIR / f"{symbol}.json"


def load_fundamentals(symbol: str) -> dict | None:
    path = _path(symbol)
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        return None


def _age_days(symbol: str) -> float:
    path = _path(symbol)
    if not path.exists():
        return float("inf")
    return (time.time() - path.stat().st_mtime) / 86400


def _failed_recently(symbol: str, days: float = 3.0) -> bool:
    marker = FUND_DIR / f"{symbol}.failed"
    return marker.exists() and (time.time() - marker.stat().st_mtime) / 86400 < days


def refresh_fundamentals(symbols, budget: int | None = 150, max_age_days: float = MAX_AGE_DAYS,
                         pause: float = 0.8) -> dict:
    """Refreshes the stalest stocks first (never-fetched before old), at most `budget` per call."""
    from src.market.universe import remember_names

    FUND_DIR.mkdir(parents=True, exist_ok=True)
    due = [s for s in symbols if _age_days(s) >= max_age_days and not _failed_recently(s)]
    due.sort(key=_age_days, reverse=True)
    if budget is not None:
        due = due[:budget]
    counts, names, t0 = {"ok": 0, "failed": 0, "due": len(due)}, {}, time.time()
    consecutive_failures = 0
    for i, sym in enumerate(due, 1):
        try:
            data = fetch_fundamentals(sym)
            tmp = _path(sym).with_suffix(".tmp")
            tmp.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
            os.replace(tmp, _path(sym))
            (FUND_DIR / f"{sym}.failed").unlink(missing_ok=True)
            names[sym] = (data["profile"] or {}).get("name")
            counts["ok"] += 1
            consecutive_failures = 0
        except Exception as ex:
            (FUND_DIR / f"{sym}.failed").write_text(str(ex)[:500], encoding="utf-8")
            counts["failed"] += 1
            consecutive_failures += 1
            logger.warning("fundamentals %s failed: %s", sym, ex)
            if consecutive_failures >= 15:  # Yahoo is throttling or down; stop and try again tomorrow
                logger.warning("fundamentals: 15 failures in a row, stopping early")
                break
        if i % 25 == 0:
            logger.info("fundamentals %s/%s (%.0fs)", i, len(due), time.time() - t0)
        time.sleep(pause)
    if names:
        remember_names(names)
    counts["seconds"] = round(time.time() - t0, 1)
    return counts


def fundamentals_summary(symbol: str) -> dict:
    """The few numbers the market snapshot carries for every stock."""
    data = load_fundamentals(symbol)
    if not data:
        return {}
    s = data.get("stats", {})
    def r(v, d):
        return None if v is None else round(v, d)

    mcap = s.get("market_cap")
    return {"mcap_cr": None if mcap is None else int(round(mcap / 1e7)), "pe": r(s.get("pe"), 1),
            "pb": r(s.get("pb"), 2), "roe": r(s.get("roe"), 3), "div_yield": r(s.get("dividend_yield"), 4),
            "de": r(s.get("debt_to_equity"), 2)}
