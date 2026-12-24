"""
src.scorecard.insider_data
Raw NSE disclosures for the insider / promoter research family, cached locally:

  insider trades   SEBI PIT Reg. 7(2) disclosures (promoters, directors, employees ...),
                   from /api/corporates-pit, one row per reported transaction, 2016 -> early May 2026.
                   NSE moved new filings to /api/corporates-pit-gg in May 2026; that feed only lists
                   filings (each trade's detail is in a per-filing XBRL file), so it is not used for
                   the backtest. Live use would need an XBRL reader for it.
  shareholding     quarterly promoter / public holding %, from /api/corporate-share-holdings-master,
                   per symbol, with the date NSE published each quarter's pattern.

Point in time: every row keeps NSE's broadcast timestamp. `usable_from` is the first session a
nightly run (21:30 IST) could have seen it: the next session after the broadcast day, or one
session later for anything broadcast at or after 21:00.
"""

from __future__ import annotations

import logging
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "artifacts" / "scorecard" / "raw"
PIT_DIR = RAW_DIR / "pit"
SHP_PATH = RAW_DIR / "shareholding.parquet"
SHP_ATTEMPTED = RAW_DIR / "shareholding_attempted.txt"

PIT_URL = "https://www.nseindia.com/api/corporates-pit?index=equities&from_date={a:%d-%m-%Y}&to_date={b:%d-%m-%Y}"
SHP_URL = "https://www.nseindia.com/api/corporate-share-holdings-master?index=equities&symbol={symbol}"
PIT_FIRST, PIT_LAST = date(2016, 1, 1), date(2026, 5, 31)
NIGHTLY_CUTOFF_HOUR = 21

PIT_COLUMNS = {
    "did": "did", "pid": "pid", "symbol": "symbol", "personCategory": "person_category", "acqName": "person",
    "acqMode": "mode", "tdpTransactionType": "side", "secType": "sec_type", "secAcq": "qty", "secVal": "value",
    "befAcqSharesPer": "before_pct", "afterAcqSharesPer": "after_pct", "acqfromDt": "trade_from",
    "acqtoDt": "trade_to", "intimDt": "intimated", "date": "broadcast", "anex": "regulation",
    "derivativeType": "derivative_type",
}


def _session(referer: str):
    from src.market.events_calendar import _session as nse_session

    s = nse_session()
    s.headers["Referer"] = referer
    return s


def usable_from(broadcast: pd.Series) -> pd.Series:
    """First session whose (next-morning) call could have used a disclosure broadcast at this time."""
    from src.data.session_calendar import sessions_between

    ts = pd.to_datetime(broadcast, errors="coerce", dayfirst=True)
    day = ts.dt.normalize()
    late = ts.dt.hour >= NIGHTLY_CUTOFF_HOUR
    valid = day.dropna()
    if valid.empty:
        return pd.Series(pd.NaT, index=broadcast.index)
    sessions = pd.DatetimeIndex(sessions_between(valid.min(), valid.max() + pd.Timedelta(days=20)))
    pos = sessions.searchsorted(day, side="right") + late.astype(int).to_numpy()
    out = pd.Series(pd.NaT, index=broadcast.index, dtype="datetime64[ns]")
    ok = day.notna().to_numpy() & (pos < len(sessions))
    out[ok] = sessions[pos[ok]]
    return out


# ---------------------------------------------------------------- insider trades

def _normalise_pit(rows: list) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    if frame.empty:
        return pd.DataFrame(columns=list(PIT_COLUMNS.values()) + ["usable_from"])
    frame = frame.reindex(columns=list(PIT_COLUMNS)).rename(columns=PIT_COLUMNS)
    for col in ("qty", "value", "before_pct", "after_pct"):
        frame[col] = pd.to_numeric(frame[col].replace({"Nil": "0", "-": None}), errors="coerce")
    for col in ("trade_from", "trade_to", "intimated"):
        frame[col] = pd.to_datetime(frame[col], format="%d-%b-%Y", errors="coerce")
    frame["broadcast"] = pd.to_datetime(frame["broadcast"], format="%d-%b-%Y %H:%M", errors="coerce")
    frame["usable_from"] = usable_from(frame["broadcast"])
    return frame


def fetch_pit_month(month: date, session=None, chunk_days: int = 8, throttle: float = 1.2) -> pd.DataFrame:
    """All PIT rows broadcast in one calendar month, fetched in chunks (large ranges time out)."""
    session = session or _session("https://www.nseindia.com/companies-listing/corporate-filings-insider-trading")
    end = (pd.Timestamp(month) + pd.offsets.MonthEnd(0)).date()
    rows, a = [], month
    while a <= end:
        b = min(a + timedelta(days=chunk_days - 1), end)
        for attempt in range(4):
            try:
                r = session.get(PIT_URL.format(a=a, b=b), timeout=60)
                r.raise_for_status()
                rows.extend(r.json().get("data", []))
                break
            except Exception as ex:  # noqa: BLE001
                logger.warning("PIT %s..%s attempt %d: %s", a, b, attempt + 1, ex)
                time.sleep(5 * (attempt + 1))
                session = _session("https://www.nseindia.com/companies-listing/corporate-filings-insider-trading")
        else:
            raise RuntimeError(f"PIT fetch failed for {a}..{b}")
        time.sleep(throttle)
        a = b + timedelta(days=1)
    frame = _normalise_pit(rows)
    # did = one reported transaction; pid = the filing, which can hold dozens of transactions.
    return frame.drop_duplicates("did") if "did" in frame else frame


def update_pit_cache(first: date = PIT_FIRST, last: date = PIT_LAST, refresh_last_months: int = 0) -> int:
    """Download every missing month (one parquet per month). Returns the number of months fetched."""
    PIT_DIR.mkdir(parents=True, exist_ok=True)
    months = pd.period_range(first, last, freq="M")
    session, fetched = None, 0
    for i, period in enumerate(months):
        path = PIT_DIR / f"{period}.parquet"
        if path.exists() and i < len(months) - refresh_last_months:
            continue
        session = session or _session("https://www.nseindia.com/companies-listing/corporate-filings-insider-trading")
        frame = fetch_pit_month(period.start_time.date(), session=session)
        tmp = path.with_suffix(".tmp")
        frame.to_parquet(tmp, index=False)
        tmp.replace(path)
        fetched += 1
        logger.info("PIT %s: %d rows", period, len(frame))
    return fetched


def load_pit() -> pd.DataFrame:
    files = sorted(PIT_DIR.glob("*.parquet"))
    if not files:
        return _normalise_pit([])
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True).drop_duplicates("did")


# ---------------------------------------------------------------- shareholding

def _normalise_shp(symbol: str, rows: list) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=["symbol", "quarter_end", "promoter_pct", "public_pct", "employee_trust_pct",
                                     "broadcast", "revised", "usable_from"])
    f = pd.DataFrame(rows)
    out = pd.DataFrame({
        "symbol": symbol,
        "quarter_end": pd.to_datetime(f.get("date"), format="%d-%b-%Y", errors="coerce"),
        "promoter_pct": pd.to_numeric(f.get("pr_and_prgrp"), errors="coerce"),
        "public_pct": pd.to_numeric(f.get("public_val"), errors="coerce"),
        "employee_trust_pct": pd.to_numeric(f.get("employeeTrusts"), errors="coerce"),
        "broadcast": pd.to_datetime(f.get("broadcastDate"), format="%d-%b-%Y %H:%M:%S", errors="coerce"),
        "revised": f.get("revisedData", pd.Series("N", index=f.index)).fillna("N"),
    })
    out["usable_from"] = usable_from(out["broadcast"])
    return out


def update_shareholding_cache(symbols, throttle: float = 1.0, refresh: bool = False) -> pd.DataFrame:
    """One request per symbol; symbols already attempted are skipped unless refresh."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    have = pd.read_parquet(SHP_PATH) if SHP_PATH.exists() else _normalise_shp("", [])
    attempted = set(SHP_ATTEMPTED.read_text().split()) if SHP_ATTEMPTED.exists() and not refresh else set()
    todo = [s for s in symbols if s not in attempted]
    session, frames = None, [have]
    for n, symbol in enumerate(todo, 1):
        session = session or _session("https://www.nseindia.com/companies-listing/corporate-filings-shareholding-pattern")
        try:
            r = session.get(SHP_URL.format(symbol=symbol), timeout=60)
            r.raise_for_status()
            rows = r.json() if r.text.strip() else []
        except Exception as ex:  # noqa: BLE001
            logger.warning("shareholding %s: %s", symbol, ex)
            session = None
            time.sleep(5)
            continue
        frames.append(_normalise_shp(symbol, rows if isinstance(rows, list) else []))
        attempted.add(symbol)
        time.sleep(throttle)
        if n % 50 == 0 or n == len(todo):
            _save_shp(frames, attempted)
            logger.info("shareholding: %d / %d symbols", n, len(todo))
    return _save_shp(frames, attempted)


def _save_shp(frames, attempted) -> pd.DataFrame:
    frame = pd.concat([f for f in frames if len(f)], ignore_index=True) if any(len(f) for f in frames) else frames[0]
    if len(frame):
        frame = frame.sort_values("broadcast").drop_duplicates(["symbol", "quarter_end"], keep="first")
    tmp = SHP_PATH.with_suffix(".tmp")
    frame.to_parquet(tmp, index=False)
    tmp.replace(SHP_PATH)
    SHP_ATTEMPTED.write_text("\n".join(sorted(attempted)))
    return frame
