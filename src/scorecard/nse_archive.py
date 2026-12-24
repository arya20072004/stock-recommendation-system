"""
src.scorecard.nse_archive
Local research cache of NSE's official daily archives, for EVERY listed stock:

  equity   OHLC, previous close, volume, turnover and delivery for all EQ-series
           symbols. Source: sec_bhavdata_full (Nov 2019 onward), otherwise the
           legacy CM bhavcopy + MTO delivery file.
  fo       per-symbol stock F&O aggregates: call/put option OI, futures OI and
           the near-month futures close. Source: the F&O bhavcopy (legacy or
           UDiFF, via src.data.pcr_builder).

Because the archives list every security that traded that day (including
companies that later delisted or left the index), a universe built from them is
point-in-time and free of survivorship bias.

Prices are as traded (NOT adjusted for splits/bonuses; NSE's PREV_CLOSE is not
adjusted either). Adjustment happens in src.scorecard.wide_universe.

Files: artifacts/scorecard/raw/nse/{equity,fo}/YYYYMMDD.parquet, plus an empty
YYYYMMDD.missing marker when NSE has no file for that session.
"""

from __future__ import annotations

import io
import logging
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import requests

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ARCHIVE_DIR = PROJECT_ROOT / "artifacts" / "scorecard" / "raw" / "nse"
EQUITY_DIR = ARCHIVE_DIR / "equity"
FO_DIR = ARCHIVE_DIR / "fo"

SEC_FULL_URL = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{d:%d%m%Y}.csv"
LEGACY_CM_URL = "https://nsearchives.nseindia.com/content/historical/EQUITIES/{year}/{mon}/cm{dd}{mon}{year}bhav.csv.zip"
MTO_URL = "https://nsearchives.nseindia.com/archives/equities/mto/MTO_{d:%d%m%Y}.DAT"
SEC_FULL_FIRST_DATE = pd.Timestamp("2019-11-01")

EQUITY_COLUMNS = ["date", "symbol", "open", "high", "low", "close", "prev_close",
                  "volume", "turnover_lacs", "deliv_qty", "deliv_per"]
FO_COLUMNS = ["date", "symbol", "call_oi", "put_oi", "fut_oi", "fut_close_near"]
STOCK_OPTION_CODES = {"OPTSTK", "STO"}
STOCK_FUTURE_CODES = {"FUTSTK", "STF"}

_thread_local = threading.local()


def _session() -> requests.Session:
    """One requests.Session per worker thread, with NSE-friendly headers."""
    if not hasattr(_thread_local, "session"):
        from src.data.equity_bhavcopy import SESSION as TEMPLATE

        s = requests.Session()
        s.headers.update(TEMPLATE.headers)
        _thread_local.session = s
    return _thread_local.session


def _get(url: str, timeout: int = 25) -> bytes | None:
    for attempt in range(3):
        try:
            resp = _session().get(url, timeout=timeout)
            if resp.status_code == 404:
                return None
            if resp.status_code == 200 and len(resp.content) > 200:
                return resp.content
        except requests.RequestException as ex:
            logger.debug("GET %s attempt %d failed: %s", url, attempt + 1, ex)
        time.sleep(1.5 * (attempt + 1))
    return None


def _num(series) -> pd.Series:
    return pd.to_numeric(pd.Series(series).astype(str).str.strip().replace({"-": np.nan, "": np.nan}),
                         errors="coerce")


# ---------------------------------------------------------------- equity

class StaleArchiveFile(Exception):
    """NSE served a file whose trade date is not the requested session (e.g. a holiday)."""


def _check_trade_date(values: pd.Series, day: pd.Timestamp, fmt: str) -> None:
    dates = pd.to_datetime(values.astype(str).str.strip(), format=fmt, errors="coerce").dropna()
    if dates.empty:
        raise StaleArchiveFile(f"{day.date()}: no trade date in file")
    actual = dates.mode().iloc[0].normalize()
    if actual != day:
        raise StaleArchiveFile(f"{day.date()}: file holds trade date {actual.date()}")


def _parse_sec_full(content: bytes, day: pd.Timestamp) -> pd.DataFrame:
    df = pd.read_csv(io.BytesIO(content))
    df.columns = [c.strip() for c in df.columns]
    _check_trade_date(df["DATE1"], day, "%d-%b-%Y")
    df["SERIES"] = df["SERIES"].astype(str).str.strip()
    df = df[df["SERIES"] == "EQ"]
    return pd.DataFrame({
        "date": day,
        "symbol": df["SYMBOL"].astype(str).str.strip().to_numpy(),
        "open": _num(df["OPEN_PRICE"]).to_numpy(),
        "high": _num(df["HIGH_PRICE"]).to_numpy(),
        "low": _num(df["LOW_PRICE"]).to_numpy(),
        "close": _num(df["CLOSE_PRICE"]).to_numpy(),
        "prev_close": _num(df["PREV_CLOSE"]).to_numpy(),
        "volume": _num(df["TTL_TRD_QNTY"]).to_numpy(),
        "turnover_lacs": _num(df["TURNOVER_LACS"]).to_numpy(),
        "deliv_qty": _num(df["DELIV_QTY"]).to_numpy(),
        "deliv_per": _num(df["DELIV_PER"]).to_numpy(),
    })


def _parse_legacy(cm_content: bytes, mto_content: bytes | None, day: pd.Timestamp) -> pd.DataFrame:
    with zipfile.ZipFile(io.BytesIO(cm_content)) as zf:
        cm = pd.read_csv(zf.open(zf.namelist()[0]))
    cm.columns = [c.strip() for c in cm.columns]
    _check_trade_date(cm["TIMESTAMP"], day, "%d-%b-%Y")
    cm["SERIES"] = cm["SERIES"].astype(str).str.strip()
    cm = cm[cm["SERIES"] == "EQ"].copy()
    cm["SYMBOL"] = cm["SYMBOL"].astype(str).str.strip()
    out = pd.DataFrame({
        "date": day,
        "symbol": cm["SYMBOL"].to_numpy(),
        "open": _num(cm["OPEN"]).to_numpy(),
        "high": _num(cm["HIGH"]).to_numpy(),
        "low": _num(cm["LOW"]).to_numpy(),
        "close": _num(cm["CLOSE"]).to_numpy(),
        "prev_close": _num(cm["PREVCLOSE"]).to_numpy(),
        "volume": _num(cm["TOTTRDQTY"]).to_numpy(),
        "turnover_lacs": (_num(cm["TOTTRDVAL"]) / 1e5).to_numpy(),
    })
    deliv = pd.DataFrame(columns=["symbol", "deliv_qty", "deliv_per"])
    if mto_content:
        rows = []
        for line in mto_content.decode("latin-1").splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 7 and parts[0] == "20" and parts[3] == "EQ":
                rows.append((parts[2], parts[5], parts[6]))
        if rows:
            deliv = pd.DataFrame(rows, columns=["symbol", "deliv_qty", "deliv_per"])
            deliv["deliv_qty"] = _num(deliv["deliv_qty"]).to_numpy()
            deliv["deliv_per"] = _num(deliv["deliv_per"]).to_numpy()
    return out.merge(deliv, on="symbol", how="left")[EQUITY_COLUMNS]


def fetch_equity_day(day: pd.Timestamp) -> pd.DataFrame | None:
    day = pd.Timestamp(day).normalize()
    if day >= SEC_FULL_FIRST_DATE:
        content = _get(SEC_FULL_URL.format(d=day))
        if content:
            return _parse_sec_full(content, day)[EQUITY_COLUMNS]
    mon = day.strftime("%b").upper()
    cm = _get(LEGACY_CM_URL.format(year=day.year, mon=mon, dd=day.strftime("%d")))
    if not cm:
        return None
    return _parse_legacy(cm, _get(MTO_URL.format(d=day)), day)


# ---------------------------------------------------------------- F&O

def _expiry(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series.astype(str).str.strip(), errors="coerce", format="mixed", dayfirst=False)


def fetch_fo_day(day: pd.Timestamp) -> pd.DataFrame | None:
    from src.data.pcr_builder import _fetch_bhavcopy, _normalize

    day = pd.Timestamp(day).normalize()
    raw = _fetch_bhavcopy(day.to_pydatetime())
    if raw is None or raw.empty:
        return None
    df = _normalize(raw, day.to_pydatetime())
    df["OPEN_INT"] = pd.to_numeric(df["OPEN_INT"], errors="coerce")
    df["CLOSE"] = pd.to_numeric(df["CLOSE"], errors="coerce")
    opts = df[df["INSTRUMENT"].isin(STOCK_OPTION_CODES)]
    futs = df[df["INSTRUMENT"].isin(STOCK_FUTURE_CODES)].copy()

    call = opts[opts["OPTION_TYP"] == "CE"].groupby("SYMBOL")["OPEN_INT"].sum()
    put = opts[opts["OPTION_TYP"] == "PE"].groupby("SYMBOL")["OPEN_INT"].sum()
    fut_oi = futs.groupby("SYMBOL")["OPEN_INT"].sum()
    futs["_expiry"] = _expiry(futs["EXPIRY_DT"])
    near = futs.sort_values("_expiry").groupby("SYMBOL")["CLOSE"].first()
    out = pd.concat({"call_oi": call, "put_oi": put, "fut_oi": fut_oi, "fut_close_near": near}, axis=1)
    out = out.rename_axis("symbol").reset_index()
    out.insert(0, "date", day)
    return out[FO_COLUMNS]


# ---------------------------------------------------------------- security type (ISIN)

ISIN_MAP_PATH = ARCHIVE_DIR / "symbol_isin.json"
UDIFF_CM_URL = "https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"


def _isins_for_day(day: pd.Timestamp) -> dict:
    mon = day.strftime("%b").upper()
    content = _get(LEGACY_CM_URL.format(year=day.year, mon=mon, dd=day.strftime("%d")))
    if content:
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            df = pd.read_csv(zf.open(zf.namelist()[0]))
        df.columns = [c.strip() for c in df.columns]
        return dict(zip(df["SYMBOL"].astype(str).str.strip(), df["ISIN"].astype(str).str.strip()))
    content = _get(UDIFF_CM_URL.format(d=day))
    if content:
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            df = pd.read_csv(zf.open(zf.namelist()[0]))
        df.columns = [c.strip() for c in df.columns]
        return dict(zip(df["TckrSymb"].astype(str).str.strip(), df["ISIN"].astype(str).str.strip()))
    return {}


def update_isin_map(start="2016-01-01", end=None) -> dict:
    """
    symbol -> ISIN from one exchange file per month (cached). Equity shares
    have ISINs starting 'INE'; ETFs and mutual-fund units start 'INF'.
    """
    import json

    from src.data.session_calendar import sessions_between

    mapping = json.loads(ISIN_MAP_PATH.read_text()) if ISIN_MAP_PATH.exists() else {}
    done_months = set(mapping.pop("__months__", []))
    end = pd.Timestamp(end) if end is not None else pd.Timestamp(datetime.now().date())
    sessions = sessions_between(pd.Timestamp(start), end)
    firsts = pd.Series(sessions, index=sessions).groupby(sessions.to_period("M")).first()
    for period, day in firsts.items():
        if str(period) in done_months:
            continue
        found = _isins_for_day(day)
        if found:
            mapping.update({s: i for s, i in found.items() if s not in mapping or i.startswith("INE")})
            done_months.add(str(period))
        time.sleep(0.2)
    ISIN_MAP_PATH.parent.mkdir(parents=True, exist_ok=True)
    ISIN_MAP_PATH.write_text(json.dumps({**mapping, "__months__": sorted(done_months)}))
    return mapping


def is_equity_share(symbol: str, isin_map: dict) -> bool:
    """True unless the symbol is known to be a fund unit / ETF (non-INE ISIN)."""
    isin = isin_map.get(symbol)
    return isin is None or isin.startswith("INE")


# ---------------------------------------------------------------- cache

def _paths(kind: str, day: pd.Timestamp) -> tuple[Path, Path]:
    folder = EQUITY_DIR if kind == "equity" else FO_DIR
    stem = pd.Timestamp(day).strftime("%Y%m%d")
    return folder / f"{stem}.parquet", folder / f"{stem}.missing"


def _is_done(kind: str, day) -> bool:
    data, missing = _paths(kind, day)
    return data.exists() or missing.exists()


def _download_one(kind: str, day: pd.Timestamp, throttle: float) -> str:
    data, missing = _paths(kind, day)
    try:
        frame = fetch_equity_day(day) if kind == "equity" else fetch_fo_day(day)
    except (StaleArchiveFile, UnicodeDecodeError, zipfile.BadZipFile, pd.errors.ParserError, KeyError) as ex:
        # Holiday placeholder / corrupt file: record as missing so it is not refetched every run.
        logger.info("nse archive %s %s unusable: %s", kind, day.date(), ex)
        frame = None
    data.parent.mkdir(parents=True, exist_ok=True)
    if frame is None or frame.empty:
        missing.touch()
        result = "missing"
    else:
        tmp = data.with_suffix(".tmp")
        frame.to_parquet(tmp, engine="pyarrow", index=False)
        tmp.replace(data)
        result = "ok"
    time.sleep(throttle)
    return result


def update_archive(start, end, kinds=("equity", "fo"), workers: int = 4, throttle: float = 0.2) -> dict:
    """Downloads every not-yet-cached session in [start, end]. Resumable."""
    from src.data.session_calendar import sessions_between

    today = pd.Timestamp(datetime.now().date())
    sessions = [d for d in sessions_between(pd.Timestamp(start), min(pd.Timestamp(end), today))]
    todo = [(k, d) for k in kinds for d in sessions if not _is_done(k, d)]
    logger.info("nse archive: %d sessions, %d files to fetch", len(sessions), len(todo))
    stats = {"ok": 0, "missing": 0, "error": 0}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_download_one, k, d, throttle): (k, d) for k, d in todo}
        for i, fut in enumerate(as_completed(futures), start=1):
            try:
                stats[fut.result()] += 1
            except Exception as ex:
                stats["error"] += 1
                logger.warning("nse archive %s %s failed: %s", *futures[fut], ex)
            if i % 250 == 0 or i == len(todo):
                logger.info("nse archive: %d/%d %s", i, len(todo), stats)
    return stats


def retry_missing(kinds=("equity", "fo"), since=None) -> int:
    """Removes .missing markers (optionally only on/after `since`) so they are fetched again."""
    removed = 0
    for kind in kinds:
        folder = EQUITY_DIR if kind == "equity" else FO_DIR
        for marker in folder.glob("*.missing"):
            if since is None or pd.Timestamp(marker.stem) >= pd.Timestamp(since):
                marker.unlink()
                removed += 1
    return removed


def load_archive(kind: str, start=None, end=None, symbols=None) -> pd.DataFrame:
    """Cached daily files in [start, end]; `symbols` reads only those rows (much faster for one stock)."""
    folder = EQUITY_DIR if kind == "equity" else FO_DIR
    files = sorted(folder.glob("*.parquet"))
    if start is not None:
        files = [f for f in files if pd.Timestamp(f.stem) >= pd.Timestamp(start)]
    if end is not None:
        files = [f for f in files if pd.Timestamp(f.stem) <= pd.Timestamp(end)]
    if not files:
        return pd.DataFrame(columns=EQUITY_COLUMNS if kind == "equity" else FO_COLUMNS)
    filters = [("symbol", "in", list(symbols))] if symbols is not None else None
    frame = pd.concat((pd.read_parquet(f, filters=filters) for f in files), ignore_index=True)
    frame["date"] = pd.to_datetime(frame["date"]).dt.normalize()
    return frame
