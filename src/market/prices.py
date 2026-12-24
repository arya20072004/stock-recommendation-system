"""
Per-stock daily price files for the web app and the position advisor.

The NSE archive is stored one file per trading day, which is right for building
research panels but slow for "show me one stock" (thousands of files per read).
This module rebuilds one small parquet file per stock every night:

  date, open, high, low, close, volume, deliv_per, turnover_lacs,
  fut_oi, call_oi, put_oi

Prices and quantities are adjusted for splits/bonuses with the same detector the
research panel uses (src.scorecard.wide_universe), applied per stock, so a chart
shows one continuous series and the advisor sees exactly the bars it would have
built itself. Detected corporate actions are saved alongside.
"""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path

import numpy as np
import pandas as pd

from src.market import MARKET_DIR

logger = logging.getLogger(__name__)

PRICE_DIR = MARKET_DIR / "prices"
EVENTS_PATH = MARKET_DIR / "corporate_actions.json"
MANIFEST_PATH = MARKET_DIR / "prices_manifest.json"
HISTORY_START = "2016-01-01"

PRICE_COLUMNS = ["date", "open", "high", "low", "close", "volume", "deliv_per", "turnover_lacs",
                 "fut_oi", "call_oi", "put_oi"]


def _file_for(symbol: str) -> Path:
    # Symbols like M&M or BAJAJ-AUTO are fine on Windows/Linux; '/' never occurs in NSE symbols.
    return PRICE_DIR / f"{symbol}.parquet"


def _atomic_parquet(frame: pd.DataFrame, path: Path) -> None:
    tmp = path.with_suffix(".tmp")
    frame.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def adjust_one(bars: pd.DataFrame, symbol: str) -> tuple[pd.DataFrame, list]:
    """Split/bonus-adjusts one stock's bars (indexed by date); returns (adjusted bars, events)."""
    from src.scorecard.wide_universe import PRICE_FIELDS, QUANTITY_FIELDS, apply_adjustments, detect_corporate_actions

    close = bars[["close"]].rename(columns={"close": symbol})
    open_ = bars[["open"]].rename(columns={"open": symbol})
    events = detect_corporate_actions(close, open_)
    if not events:
        return bars, []
    fields = [c for c in bars.columns if c in PRICE_FIELDS or c in QUANTITY_FIELDS]
    matrices = {f: bars[[f]].rename(columns={f: symbol}) for f in fields}
    adjusted = apply_adjustments(matrices, events)
    out = bars.copy()
    for f in fields:
        out[f] = adjusted[f][symbol]
    return out, events


def build_price_store(symbols, start: str = HISTORY_START) -> dict:
    """
    Rebuilds every stock's file from the cached NSE archive (run after the archive
    update). Returns {symbol: adjusted DataFrame indexed by date} so the snapshot
    can be built in the same pass without re-reading the files.
    """
    from src.scorecard.nse_archive import load_archive

    t0 = time.time()
    symbols = sorted(set(symbols))
    eq = load_archive("equity", start=start, symbols=symbols)
    fo = load_archive("fo", start=start, symbols=symbols)
    logger.info("price store: read %s equity rows, %s F&O rows in %.0fs", len(eq), len(fo), time.time() - t0)
    if eq.empty:
        raise RuntimeError("the NSE equity archive is empty; run the archive update first")

    eq = eq.drop_duplicates(["date", "symbol"], keep="last")
    if not fo.empty:
        fo = fo.drop_duplicates(["date", "symbol"], keep="last")
        eq = eq.merge(fo[["date", "symbol", "fut_oi", "call_oi", "put_oi"]], on=["date", "symbol"], how="left")
    else:
        for c in ("fut_oi", "call_oi", "put_oi"):
            eq[c] = np.nan

    PRICE_DIR.mkdir(parents=True, exist_ok=True)
    frames, all_events = {}, []
    for sym, group in eq.groupby("symbol", sort=True):
        bars = group.set_index("date").sort_index()[PRICE_COLUMNS[1:]].astype("float64")
        bars, events = adjust_one(bars, sym)
        frames[sym] = bars
        all_events.extend(events)
        _atomic_parquet(bars.reset_index().rename(columns={"index": "date"}), _file_for(sym))

    last = max(f.index.max() for f in frames.values())
    manifest = {
        "built_at": pd.Timestamp.now(tz="Asia/Kolkata").isoformat(timespec="seconds"),
        "start": str(pd.Timestamp(start).date()),
        "last_date": str(last.date()),
        "symbols": len(frames),
        "missing": sorted(set(symbols) - set(frames)),
        "corporate_actions": len(all_events),
        "seconds": round(time.time() - t0, 1),
    }
    EVENTS_PATH.write_text(json.dumps(all_events, indent=1), encoding="utf-8")
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    logger.info("price store: %s stocks through %s (%.0fs)", len(frames), manifest["last_date"], manifest["seconds"])
    return frames


def manifest() -> dict:
    if not MANIFEST_PATH.exists():
        return {}
    try:
        return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    except ValueError:
        return {}


def has_symbol(symbol: str) -> bool:
    return _file_for(symbol).exists()


def load_prices(symbol: str, start=None, end=None) -> pd.DataFrame:
    """Adjusted daily bars for one stock, indexed by date (empty frame if unknown)."""
    path = _file_for(symbol)
    if not path.exists():
        return pd.DataFrame(columns=PRICE_COLUMNS[1:], index=pd.DatetimeIndex([], name="date"))
    frame = pd.read_parquet(path).set_index("date").sort_index()
    frame.index = pd.to_datetime(frame.index)
    if start is not None:
        frame = frame[frame.index >= pd.Timestamp(start)]
    if end is not None:
        frame = frame[frame.index <= pd.Timestamp(end)]
    return frame


def load_events(symbol: str | None = None) -> list:
    if not EVENTS_PATH.exists():
        return []
    events = json.loads(EVENTS_PATH.read_text(encoding="utf-8"))
    return [e for e in events if symbol is None or e["symbol"] == symbol]


_CURRENT_CACHE: dict = {}
CURRENT_CACHE_SECONDS = 60


def store_is_current() -> bool:
    """True when the store includes the newest session in the NSE archive.

    Cached for a minute per manifest version: the archive folder holds thousands of files and the
    position advisor asks once per holding.
    """
    import os
    import time

    from src.scorecard.nse_archive import EQUITY_DIR

    try:
        key = (str(MANIFEST_PATH), MANIFEST_PATH.stat().st_mtime_ns, str(EQUITY_DIR))
    except OSError:
        return False
    cached = _CURRENT_CACHE.get(key)
    if cached and time.monotonic() - cached[0] < CURRENT_CACHE_SECONDS:
        return cached[1]
    info = manifest()
    if not info:
        return False
    try:
        newest = max((e.name for e in os.scandir(EQUITY_DIR) if e.name.endswith(".parquet")), default=None)
    except OSError:
        newest = None
    value = True if newest is None else info.get("last_date", "") >= str(pd.Timestamp(newest[:-len(".parquet")]).date())
    _CURRENT_CACHE.clear()
    _CURRENT_CACHE[key] = (time.monotonic(), value)
    return value
