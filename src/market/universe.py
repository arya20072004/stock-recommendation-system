"""
The site's stock universe: the official Nifty 500 list (with company names and
industries) plus every stock that has a call on the latest Investor call sheet.
"""

from __future__ import annotations

import io
import json
import logging
import re
import time

import pandas as pd

from src.market import MARKET_DIR

logger = logging.getLogger(__name__)

NIFTY500_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"
NIFTY500_PATH = MARKET_DIR / "nifty500.csv"
NIFTY500_MAX_AGE_DAYS = 14  # NSE reconstitutes the index twice a year; a fortnightly check is plenty

_SUFFIXES = re.compile(r"\s*(\(india\)|\bltd\.?|\blimited\b|\bltd\b|\bco\.?\b)\s*$", re.IGNORECASE)


def clean_company_name(name: str) -> str:
    """'Tata Chemicals Ltd.' -> 'Tata Chemicals'; 'ABB India Ltd.' -> 'ABB India'."""
    out = (name or "").strip()
    for _ in range(3):
        new = _SUFFIXES.sub("", out).strip().rstrip(",").strip()
        if new == out:
            break
        out = new
    return out


def refresh_nifty500(force: bool = False) -> pd.DataFrame:
    """Downloads the official list when the cached copy is missing or older than two weeks."""
    fresh = NIFTY500_PATH.exists() and (time.time() - NIFTY500_PATH.stat().st_mtime) < NIFTY500_MAX_AGE_DAYS * 86400
    if force or not fresh:
        from src.scorecard.nse_archive import _get

        content = _get(NIFTY500_URL)
        if content:
            table = pd.read_csv(io.BytesIO(content))
            if {"Symbol", "Company Name", "Industry"} <= set(table.columns) and len(table) >= 450:
                NIFTY500_PATH.parent.mkdir(parents=True, exist_ok=True)
                table.to_csv(NIFTY500_PATH, index=False)
            else:
                logger.warning("Nifty 500 list looked wrong (%s rows); keeping the cached copy", len(table))
        else:
            logger.warning("Nifty 500 list download failed; keeping the cached copy")
    return load_nifty500()


def load_nifty500() -> pd.DataFrame:
    if not NIFTY500_PATH.exists():
        return pd.DataFrame(columns=["symbol", "name", "industry", "isin"])
    table = pd.read_csv(NIFTY500_PATH)
    return pd.DataFrame({
        "symbol": table["Symbol"].str.strip(),
        "name": table["Company Name"].map(clean_company_name),
        "industry": table["Industry"].str.strip(),
        "isin": table.get("ISIN Code", pd.Series([None] * len(table))),
    })


def latest_call_symbols() -> dict:
    """symbol -> sector for every stock on the latest stored Investor call sheet."""
    try:
        from src.calls.spec import INVESTOR_V1
        from src.calls.store import CallStore

        store = CallStore()
        day = store.latest_call_date(INVESTOR_V1)
        if not day:
            return {}
        calls = store.calls(INVESTOR_V1, call_date=day)
        return dict(zip(calls["symbol"], calls["sector"]))
    except Exception as ex:  # the site still works from the Nifty 500 list alone
        logger.warning("could not read the latest call sheet: %s", ex)
        return {}


def site_universe() -> pd.DataFrame:
    """
    One row per stock shown on the site: symbol, name, industry, in_nifty500.
    Stocks that only appear on the call sheet keep their NSE sector and use the
    symbol as the name until the next list refresh names them.
    """
    n500 = load_nifty500()
    names = _names_cache()
    rows = {r.symbol: {"symbol": r.symbol, "name": r.name, "industry": r.industry, "in_nifty500": True}
            for r in n500.itertuples()}
    for sym, sector in latest_call_symbols().items():
        rows.setdefault(sym, {"symbol": sym, "name": clean_company_name(names.get(sym) or sym),
                              "industry": sector or "Unknown", "in_nifty500": False})
    out = pd.DataFrame(list(rows.values()), columns=["symbol", "name", "industry", "in_nifty500"])
    return out.sort_values("symbol").reset_index(drop=True)


NAMES_PATH = MARKET_DIR / "company_names.json"


def _names_cache() -> dict:
    """Company names for non-Nifty-500 stocks, filled by the fundamentals fetcher."""
    if NAMES_PATH.exists():
        try:
            return json.loads(NAMES_PATH.read_text(encoding="utf-8"))
        except ValueError:
            return {}
    return {}


def remember_names(names: dict) -> None:
    current = _names_cache()
    current.update({k: v for k, v in names.items() if v})
    NAMES_PATH.parent.mkdir(parents=True, exist_ok=True)
    NAMES_PATH.write_text(json.dumps(current, indent=1, sort_keys=True), encoding="utf-8")
