"""
NSE index closes (Nifty 50, Nifty 500, Bank, sector and size indices, India VIX)
from NSE's public daily archive file ind_close_all_DDMMYYYY.csv. One cached
parquet per day, combined into artifacts/market/indices.parquet.
"""

from __future__ import annotations

import io
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

from src.market import MARKET_DIR

logger = logging.getLogger(__name__)

INDEX_URL = "https://nsearchives.nseindia.com/content/indices/ind_close_all_{d:%d%m%Y}.csv"
RAW_DIR = MARKET_DIR / "raw" / "indices"
COMBINED_PATH = MARKET_DIR / "indices.parquet"
INDEX_HISTORY_START = "2017-01-01"

# Shown in the market strip / dashboard, in this order.
KEY_INDICES = ["Nifty 50", "Nifty 500", "Nifty Bank", "Nifty Midcap 150", "Nifty Smallcap 250", "India VIX"]

_COLUMNS = {
    "Index Name": "index", "Open Index Value": "open", "High Index Value": "high", "Low Index Value": "low",
    "Closing Index Value": "close", "Change(%)": "chg_pct", "P/E": "pe", "P/B": "pb", "Div Yield": "div_yield",
}


def parse_index_file(content: bytes, day: pd.Timestamp) -> pd.DataFrame:
    raw = pd.read_csv(io.BytesIO(content))
    raw.columns = [c.strip() for c in raw.columns]
    frame = raw[[c for c in _COLUMNS if c in raw.columns]].rename(columns=_COLUMNS)
    frame["index"] = frame["index"].astype(str).str.strip()
    for col in frame.columns.drop("index"):
        frame[col] = pd.to_numeric(frame[col].astype(str).str.replace(",", "").str.strip().replace({"-": None}),
                                   errors="coerce")
    frame.insert(0, "date", day.normalize())
    return frame


def _fetch_day(day: pd.Timestamp) -> str:
    from src.scorecard.nse_archive import _get

    path = RAW_DIR / f"{day:%Y%m%d}.parquet"
    missing = RAW_DIR / f"{day:%Y%m%d}.missing"
    if path.exists() or missing.exists():
        return "cached"
    content = _get(INDEX_URL.format(d=day))
    if not content:
        # Only remember a miss for days that are safely in the past (the file may not be published yet).
        if day < pd.Timestamp.now().normalize() - pd.Timedelta(days=5):
            missing.touch()
        return "missing"
    frame = parse_index_file(content, day)
    tmp = path.with_suffix(".tmp")
    frame.to_parquet(tmp, index=False)
    os.replace(tmp, path)
    return "ok"


def update_indices(start=None, end=None, workers: int = 4, throttle: float = 0.15) -> dict:
    """Downloads every missing weekday in [start, end] and rebuilds the combined file."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    start = pd.Timestamp(start or INDEX_HISTORY_START)
    end = pd.Timestamp(end or pd.Timestamp.now().normalize())
    days = [d for d in pd.bdate_range(start, end)]
    counts = {"ok": 0, "missing": 0, "cached": 0, "error": 0}

    def work(day):
        try:
            res = _fetch_day(day)
        except Exception as ex:
            logger.warning("index file %s failed: %s", day.date(), ex)
            res = "error"
        if res != "cached":
            time.sleep(throttle)
        return res

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for res in pool.map(work, days):
            counts[res] += 1
    combine()
    return counts


def combine() -> pd.DataFrame:
    files = sorted(RAW_DIR.glob("*.parquet"))
    if not files:
        return pd.DataFrame()
    frame = pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)
    frame = frame.drop_duplicates(["date", "index"], keep="last").sort_values(["index", "date"])
    tmp = COMBINED_PATH.with_suffix(".tmp")
    frame.to_parquet(tmp, index=False)
    os.replace(tmp, COMBINED_PATH)
    return frame


def load_indices(names=None, start=None) -> pd.DataFrame:
    if not COMBINED_PATH.exists():
        return pd.DataFrame(columns=["date", "index", "open", "high", "low", "close", "chg_pct", "pe", "pb", "div_yield"])
    filters = [("index", "in", list(names))] if names else None
    frame = pd.read_parquet(COMBINED_PATH, filters=filters)
    frame["date"] = pd.to_datetime(frame["date"])
    if start is not None:
        frame = frame[frame["date"] >= pd.Timestamp(start)]
    return frame.sort_values(["index", "date"]).reset_index(drop=True)


def available_indices() -> list:
    if not COMBINED_PATH.exists():
        return []
    frame = pd.read_parquet(COMBINED_PATH, columns=["index", "date"])
    last = frame["date"].max()
    return sorted(frame.loc[frame["date"] == last, "index"].unique())
