"""
src.scorecard.extra_features
Candidate feature families for the pooled cross-sectional model.

All families follow the production timing convention: the value on row t uses
only information available at the close of the previous session (t-1). Daily
raw series are built on the NSE session index and shifted by one session.

Families
  pv    price/volume characteristics (historical_data)
  oi    stock options open-interest dynamics (pcr_data call_oi/put_oi)
  dlv   NSE delivery statistics (sec_bhavdata_full archive, cached locally)
  earn  earnings announcements and EPS surprise (yfinance, cached locally)
"""

from __future__ import annotations

import io
import logging
import time
from pathlib import Path

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_CACHE_DIR = PROJECT_ROOT / "artifacts" / "scorecard" / "raw"

FAMILIES = {
    "pv": [
        "pv_rel_ret_5d", "pv_rel_ret_20d", "pv_rev_1d", "pv_dist_52w_high", "pv_vol_20d",
        "pv_beta_60d", "pv_idio_vol_60d", "pv_max_ret_20d", "pv_volume_shock",
        "pv_log_turnover_20d", "pv_amihud_20d", "pv_sector_rel_5d", "pv_sector_rel_20d",
    ],
    "oi": [
        "oi_total_chg_5d", "oi_total_chg_20d", "oi_call_chg_5d", "oi_put_chg_5d",
        "oi_pcr_z_60d", "oi_buildup_5d", "oi_fut_chg_5d", "oi_fut_buildup_5d",
    ],
    "dlv": ["dlv_pct_5d", "dlv_pct_abnormal", "dlv_qty_shock", "dlv_accumulation"],
    "earn": ["earn_sessions_since", "earn_last_surprise", "earn_recent_surprise", "earn_post_window"],
}

# Historical NSE symbols for tickers that were renamed.
SYMBOL_ALIASES = {"ETERNAL.NS": ("ETERNAL", "ZOMATO")}


def nse_symbols(ticker: str) -> tuple[str, ...]:
    from src.data.pcr_builder import TICKER_TO_FO_SYMBOL_OVERRIDES

    if ticker in SYMBOL_ALIASES:
        return SYMBOL_ALIASES[ticker]
    return (TICKER_TO_FO_SYMBOL_OVERRIDES.get(ticker, ticker.replace(".NS", "")),)


# ---------------------------------------------------------------- helpers

def _lag(frame: pd.DataFrame) -> pd.DataFrame:
    """Information known at close of t-1 -> row t."""
    return frame.shift(1)


def _safe_log_ratio(a: pd.DataFrame, b: pd.DataFrame) -> pd.DataFrame:
    return np.log(a.where(a > 0) / b.where(b > 0))


def load_field_matrices(db, tickers, start, fields=("open", "high", "low", "close", "volume")) -> dict:
    docs = db.historical_data.find(
        {"ticker": {"$in": list(tickers)}, "date": {"$gte": pd.Timestamp(start).to_pydatetime()}},
        {"_id": 0, "ticker": 1, "date": 1, **{f: 1 for f in fields}},
    )
    long = pd.DataFrame(list(docs))
    long["date"] = pd.to_datetime(long["date"]).dt.tz_localize(None).dt.normalize()
    out = {}
    for f in fields:
        long[f] = pd.to_numeric(long[f], errors="coerce")
        out[f] = long.pivot_table(index="date", columns="ticker", values=f, aggfunc="last").sort_index()
    return out


# ---------------------------------------------------------------- pv

def price_volume_features(ohlcv: dict, nifty_close: pd.Series, sector_map: dict) -> dict:
    close, high, volume = ohlcv["close"], ohlcv["high"], ohlcv["volume"]
    ret = close.pct_change(fill_method=None)
    mret = nifty_close.pct_change(fill_method=None)

    def rel_ret(n):
        return (close / close.shift(n) - 1.0).sub(nifty_close / nifty_close.shift(n) - 1.0, axis=0)

    cov = ret.rolling(60, min_periods=40).cov(mret)
    var_m = mret.rolling(60, min_periods=40).var()
    beta = cov.div(var_m, axis=0)
    var_r = ret.rolling(60, min_periods=40).var()
    idio_var = (var_r - beta.pow(2).mul(var_m, axis=0)).clip(lower=0)
    turnover = close * volume

    rel5, rel20 = rel_ret(5), rel_ret(20)
    sectors = pd.Series({t: sector_map.get(t, "Unknown") for t in close.columns})

    def sector_relative(frame):
        sector_mean = frame.T.groupby(sectors).transform("mean").T
        return frame - sector_mean

    raw = {
        "pv_rel_ret_5d": rel5,
        "pv_rel_ret_20d": rel20,
        "pv_rev_1d": -ret,
        "pv_dist_52w_high": close / high.rolling(252, min_periods=200).max() - 1.0,
        "pv_vol_20d": ret.rolling(20, min_periods=15).std(),
        "pv_beta_60d": beta,
        "pv_idio_vol_60d": np.sqrt(idio_var),
        "pv_max_ret_20d": ret.rolling(20, min_periods=15).max(),
        "pv_volume_shock": _safe_log_ratio(volume.rolling(5).mean(), volume.rolling(60, min_periods=40).mean()),
        "pv_log_turnover_20d": np.log(turnover.rolling(20, min_periods=15).mean().where(lambda x: x > 0)),
        "pv_amihud_20d": np.log((ret.abs() / turnover.where(turnover > 0)).rolling(20, min_periods=15).mean() * 1e9),
        "pv_sector_rel_5d": sector_relative(rel5),
        "pv_sector_rel_20d": sector_relative(rel20),
    }
    return {name: _lag(frame) for name, frame in raw.items()}


# ---------------------------------------------------------------- oi

def options_oi_from_matrices(call: pd.DataFrame, put: pd.DataFrame, close: pd.DataFrame,
                             fut_oi: pd.DataFrame | None = None) -> dict:
    """OI features from (session x stock) matrices. Quantities must be split-adjusted."""
    total = call + put
    pcr = put / call.where(call > 0)
    pcr_z = (pcr - pcr.rolling(60, min_periods=40).mean()) / pcr.rolling(60, min_periods=40).std()
    ret5 = close / close.shift(5) - 1.0
    total_chg5 = _safe_log_ratio(total, total.shift(5))
    raw = {
        "oi_total_chg_5d": total_chg5,
        "oi_total_chg_20d": _safe_log_ratio(total, total.shift(20)),
        "oi_call_chg_5d": _safe_log_ratio(call, call.shift(5)),
        "oi_put_chg_5d": _safe_log_ratio(put, put.shift(5)),
        "oi_pcr_z_60d": pcr_z,
        # Long build-up (price up, OI up) positive; short build-up negative.
        "oi_buildup_5d": np.sign(ret5) * total_chg5,
    }
    if fut_oi is not None:
        fut_chg5 = _safe_log_ratio(fut_oi, fut_oi.shift(5))
        raw["oi_fut_chg_5d"] = fut_chg5
        raw["oi_fut_buildup_5d"] = np.sign(ret5) * fut_chg5
    return {name: _lag(frame.reindex(columns=close.columns)) for name, frame in raw.items()}


def options_oi_features(db, tickers, sessions: pd.DatetimeIndex, close: pd.DataFrame) -> dict:
    """OI features for the 51-stock universe from MongoDB pcr_data."""
    docs = db.pcr_data.find(
        {"ticker": {"$in": list(tickers)}, "date": {"$gte": sessions.min().to_pydatetime()}},
        {"_id": 0, "ticker": 1, "date": 1, "call_oi": 1, "put_oi": 1},
    )
    long = pd.DataFrame(list(docs))
    if long.empty:
        return {}
    long["date"] = pd.to_datetime(long["date"]).dt.tz_localize(None).dt.normalize()
    call = long.pivot_table(index="date", columns="ticker", values="call_oi", aggfunc="last").reindex(sessions)
    put = long.pivot_table(index="date", columns="ticker", values="put_oi", aggfunc="last").reindex(sessions)
    return options_oi_from_matrices(call, put, close.reindex(sessions))


# ---------------------------------------------------------------- dlv

DELIVERY_URL = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{ddmmyyyy}.csv"
DELIVERY_CACHE = RAW_CACHE_DIR / "delivery.parquet"


def _fetch_delivery_day(day: pd.Timestamp, symbols: set) -> pd.DataFrame | None:
    from src.data.equity_bhavcopy import SESSION

    resp = SESSION.get(DELIVERY_URL.format(ddmmyyyy=day.strftime("%d%m%Y")), timeout=20)
    if resp.status_code != 200 or len(resp.content) < 500:
        return None
    df = pd.read_csv(io.BytesIO(resp.content))
    df.columns = [c.strip() for c in df.columns]
    df["SYMBOL"] = df["SYMBOL"].astype(str).str.strip()
    df["SERIES"] = df["SERIES"].astype(str).str.strip()
    df = df[(df["SERIES"] == "EQ") & df["SYMBOL"].isin(symbols)]
    out = pd.DataFrame({
        "date": day,
        "symbol": df["SYMBOL"].to_numpy(),
        "deliv_qty": pd.to_numeric(df["DELIV_QTY"], errors="coerce").to_numpy(),
        "deliv_per": pd.to_numeric(df["DELIV_PER"], errors="coerce").to_numpy(),
        "traded_qty": pd.to_numeric(df["TTL_TRD_QNTY"], errors="coerce").to_numpy(),
    })
    return out


def update_delivery_cache(sessions: pd.DatetimeIndex, tickers, throttle_seconds: float = 0.25) -> pd.DataFrame:
    """Downloads missing session files into the local cache (incremental, resumable)."""
    symbols = {s for t in tickers for s in nse_symbols(t)}
    cached = pd.read_parquet(DELIVERY_CACHE) if DELIVERY_CACHE.exists() else pd.DataFrame()
    have = set(pd.to_datetime(cached["date"]).dt.normalize()) if not cached.empty else set()
    missing_marker = RAW_CACHE_DIR / "delivery_unavailable.txt"
    unavailable = set(pd.to_datetime(missing_marker.read_text().split())) if missing_marker.exists() else set()
    todo = [d for d in sessions if d not in have and d not in unavailable and d <= pd.Timestamp.today().normalize()]
    logger.info("delivery: %d sessions cached, %d to download", len(have), len(todo))
    new_frames = []
    for i, day in enumerate(todo, start=1):
        frame = None
        for attempt in range(3):
            try:
                frame = _fetch_delivery_day(day, symbols)
                break
            except Exception as ex:
                logger.warning("delivery %s attempt %d failed: %s", day.date(), attempt + 1, ex)
                time.sleep(2.0 * (attempt + 1))
        if frame is None or frame.empty:
            unavailable.add(day)
        else:
            new_frames.append(frame)
        if i % 100 == 0 or i == len(todo):
            logger.info("delivery: %d/%d downloaded", i, len(todo))
            cached = pd.concat([cached] + new_frames, ignore_index=True) if new_frames else cached
            new_frames = []
            RAW_CACHE_DIR.mkdir(parents=True, exist_ok=True)
            cached.to_parquet(DELIVERY_CACHE, engine="pyarrow")
            missing_marker.write_text("\n".join(str(d.date()) for d in sorted(unavailable)))
        time.sleep(throttle_seconds)
    if new_frames:
        cached = pd.concat([cached] + new_frames, ignore_index=True)
        cached.to_parquet(DELIVERY_CACHE, engine="pyarrow")
    return cached


def delivery_features(delivery: pd.DataFrame, tickers, sessions: pd.DatetimeIndex, close: pd.DataFrame) -> dict:
    if delivery.empty:
        return {}
    symbol_to_ticker = {s: t for t in tickers for s in nse_symbols(t)}
    d = delivery.copy()
    d["ticker"] = d["symbol"].map(symbol_to_ticker)
    d["date"] = pd.to_datetime(d["date"]).dt.normalize()
    d = d.dropna(subset=["ticker"])
    per = d.pivot_table(index="date", columns="ticker", values="deliv_per", aggfunc="last").reindex(sessions)
    qty = d.pivot_table(index="date", columns="ticker", values="deliv_qty", aggfunc="last").reindex(sessions)
    return delivery_from_matrices(per, qty, close.reindex(sessions))


def delivery_from_matrices(per: pd.DataFrame, qty: pd.DataFrame, close: pd.DataFrame) -> dict:
    """Delivery features from (session x stock) matrices. qty must be split-adjusted."""
    pct5 = per.rolling(5, min_periods=4).mean()
    shock = _safe_log_ratio(qty.rolling(5, min_periods=4).mean(), qty.rolling(60, min_periods=40).mean())
    ret5 = close / close.shift(5) - 1.0
    raw = {
        "dlv_pct_5d": pct5,
        "dlv_pct_abnormal": pct5 - per.rolling(60, min_periods=40).mean(),
        "dlv_qty_shock": shock,
        # Rising price on unusually high delivery = accumulation; falling = distribution.
        "dlv_accumulation": np.sign(ret5) * shock,
    }
    return {name: _lag(frame.reindex(columns=close.columns)) for name, frame in raw.items()}


# ---------------------------------------------------------------- earn

EARNINGS_CACHE = RAW_CACHE_DIR / "earnings.parquet"
SURPRISE_CLIP = 50.0  # percent
POST_EARNINGS_WINDOW = 20  # sessions


EARNINGS_ATTEMPTED = RAW_CACHE_DIR / "earnings_attempted.txt"
EARNINGS_COLUMNS = ["ticker", "announce_date", "surprise_pct", "reported_eps"]


def update_earnings_cache(tickers, refresh: bool = False) -> pd.DataFrame:
    """
    Incremental yfinance earnings cache. Only tickers never attempted are fetched
    (refresh=True re-fetches the given tickers); failures are remembered so
    delisted symbols are not retried on every run.
    """
    import yfinance as yf

    cached = pd.read_parquet(EARNINGS_CACHE) if EARNINGS_CACHE.exists() else pd.DataFrame(columns=EARNINGS_COLUMNS)
    attempted = set(EARNINGS_ATTEMPTED.read_text().split()) if EARNINGS_ATTEMPTED.exists() else set(cached["ticker"])
    todo = list(tickers) if refresh else [t for t in tickers if t not in attempted]
    if not todo:
        return cached
    logger.info("earnings: fetching %d tickers from yfinance", len(todo))
    rows = []
    for ticker in todo:
        attempted.add(ticker)
        try:
            e = yf.Ticker(ticker).get_earnings_dates(limit=60)
        except Exception as ex:
            logger.debug("earnings: %s failed: %s", ticker, ex)
            continue
        if e is None or e.empty:
            continue
        for ts, rec in e.iterrows():
            rows.append({
                "ticker": ticker,
                # yfinance stamps a placeholder clock time; the calendar date is the event date.
                "announce_date": pd.Timestamp(ts.date()),
                "surprise_pct": rec.get("Surprise(%)"),
                "reported_eps": rec.get("Reported EPS"),
            })
        time.sleep(0.2)
    fresh = pd.DataFrame(rows, columns=EARNINGS_COLUMNS)
    if refresh:
        cached = cached[~cached["ticker"].isin(todo)]
    cached = pd.concat([cached, fresh], ignore_index=True)
    RAW_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cached.to_parquet(EARNINGS_CACHE, engine="pyarrow")
    EARNINGS_ATTEMPTED.write_text("\n".join(sorted(attempted)))
    return cached


def refresh_earnings_if_stale(tickers, max_age_days: int = 7) -> pd.DataFrame:
    """Re-fetches the given tickers when the cache is older than max_age_days (new quarters)."""
    if EARNINGS_CACHE.exists():
        age_days = (time.time() - EARNINGS_CACHE.stat().st_mtime) / 86400
        if age_days < max_age_days:
            return update_earnings_cache(tickers)
    return update_earnings_cache(tickers, refresh=True)


def earnings_features(events: pd.DataFrame, sessions: pd.DatetimeIndex, tickers) -> dict:
    """
    An announcement is treated as known at the close of the first session
    strictly after its calendar date (conservative for after-hours releases),
    then lagged one more session like every other feature. Only reported
    quarters (non-null EPS) are used; scheduled future dates are ignored.
    """
    if events.empty:
        return {}
    reported = events.dropna(subset=["reported_eps"]).copy()
    since = pd.DataFrame(np.nan, index=sessions, columns=list(tickers))
    surprise = pd.DataFrame(np.nan, index=sessions, columns=list(tickers))
    positions = np.arange(len(sessions), dtype=float)
    for ticker, ev in reported.groupby("ticker"):
        if ticker not in since.columns:
            continue
        known_pos = sessions.searchsorted(pd.to_datetime(ev["announce_date"]).to_numpy(), side="right")
        valid = known_pos < len(sessions)
        marker = pd.Series(np.nan, index=sessions)
        surp = pd.Series(np.nan, index=sessions)
        marker.iloc[known_pos[valid]] = positions[known_pos[valid]]
        surp.iloc[known_pos[valid]] = ev["surprise_pct"].astype(float).to_numpy()[valid]
        last_pos = marker.ffill()
        since[ticker] = positions - last_pos.to_numpy()
        surprise[ticker] = surp.ffill().clip(-SURPRISE_CLIP, SURPRISE_CLIP)
    recent = surprise.where(since <= POST_EARNINGS_WINDOW, 0.0)
    raw = {
        "earn_sessions_since": since.clip(upper=70),
        "earn_last_surprise": surprise,
        "earn_recent_surprise": recent,
        "earn_post_window": (since <= 10).astype(float).where(since.notna()),
    }
    return {name: _lag(frame) for name, frame in raw.items()}


# ---------------------------------------------------------------- assemble

def build_extra_features(db, tickers, sessions: pd.DatetimeIndex, nifty_close: pd.Series,
                         families=("pv", "oi", "dlv", "earn"), download=True,
                         download_sessions: pd.DatetimeIndex | None = None) -> tuple[pd.DataFrame, dict]:
    """
    Returns (long frame indexed (date, ticker), {family: [columns built]}).
    download_sessions limits which delivery files are fetched (defaults to all sessions).
    """
    from src.features.v1.engineering import SECTOR_MAP

    ohlcv = {k: v.reindex(sessions) for k, v in load_field_matrices(db, tickers, sessions.min()).items()}
    nifty_close = nifty_close.reindex(sessions)
    built, columns = {}, {}
    if "pv" in families:
        built.update(price_volume_features(ohlcv, nifty_close, SECTOR_MAP))
    if "oi" in families:
        built.update(options_oi_features(db, tickers, sessions, ohlcv["close"]))
    if "dlv" in families:
        to_fetch = download_sessions if download_sessions is not None else sessions
        delivery = update_delivery_cache(to_fetch, tickers) if download else (
            pd.read_parquet(DELIVERY_CACHE) if DELIVERY_CACHE.exists() else pd.DataFrame())
        built.update(delivery_features(delivery, tickers, sessions, ohlcv["close"]))
    if "earn" in families:
        events = update_earnings_cache(tickers) if download else (
            pd.read_parquet(EARNINGS_CACHE) if EARNINGS_CACHE.exists() else pd.DataFrame())
        built.update(earnings_features(events, sessions, tickers))

    for family in families:
        columns[family] = [c for c in FAMILIES[family] if c in built]
    series = []
    for name, frame in built.items():
        s = frame.reindex(columns=list(tickers)).stack(future_stack=True)
        s.index = s.index.set_names(["date", "ticker"])
        series.append(s.rename(name).replace([np.inf, -np.inf], np.nan))
    return pd.concat(series, axis=1), columns
