"""
The nightly market snapshot: one compact row per stock on the site (price,
returns, 52-week range, volume, delivery, trend, the Investor call and headline
valuation) plus market-wide context (breadth, key indices, sectors).

The browser downloads it once (about 50 KB gzipped) and every page searches,
filters and sorts it locally, which is what keeps a 600-stock site fast.
All percentages are fractions (0.034 = 3.4%). On disk and over the wire `stocks` is
columnar ({"columns": [...], "rows": [[...]]}); `spark` is a string, one char per point.
"""

from __future__ import annotations

import gzip
import json
import logging
import math
import os

import numpy as np
import pandas as pd

from src.market import MARKET_DIR

logger = logging.getLogger(__name__)

SNAPSHOT_PATH = MARKET_DIR / "snapshot.json"
SNAPSHOT_GZ_PATH = MARKET_DIR / "snapshot.json.gz"
SNAPSHOT_VERSION = 1
STALE_AFTER_SESSIONS = 10      # a stock that has not traded for this long is flagged (suspended / delisted)
SPARK_POINTS = 24
SPARK_SESSIONS = 120

RETURN_WINDOWS = {"r1w": 5, "r1m": 21, "r3m": 63, "r6m": 126, "r1y": 252}


def _r(value, digits=4):
    if value is None:
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None
    return round(value, digits)


def rsi(close: pd.Series, period: int = 14) -> float | None:
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    if len(close) <= period or not np.isfinite(loss.iloc[-1]):
        return None
    if loss.iloc[-1] == 0:
        return 100.0
    return float(100 - 100 / (1 + gain.iloc[-1] / loss.iloc[-1]))


def atr_fraction(bars: pd.DataFrame, period: int = 14) -> float | None:
    prev = bars["close"].shift(1)
    tr = pd.concat([bars["high"] - bars["low"], (bars["high"] - prev).abs(), (bars["low"] - prev).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    if len(bars) <= period or not np.isfinite(atr.iloc[-1]) or not bars["close"].iloc[-1]:
        return None
    return float(atr.iloc[-1] / bars["close"].iloc[-1])


_SPARK_DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz"


def spark(close: pd.Series) -> str:
    """
    The last ~6 months' shape as one character per point, '0' (low) to 'z' (high):
    36 levels is plenty for a sparkline and costs one byte per point.
    """
    tail = close.dropna().iloc[-SPARK_SESSIONS:]
    if tail.empty:
        return ""
    idx = np.unique(np.linspace(0, len(tail) - 1, min(SPARK_POINTS, len(tail))).round().astype(int))
    points = tail.iloc[idx].to_numpy(dtype=float)
    lo, hi = points.min(), points.max()
    if hi <= lo:
        return "i" * len(points)
    levels = np.round((points - lo) / (hi - lo) * (len(_SPARK_DIGITS) - 1)).astype(int)
    return "".join(_SPARK_DIGITS[v] for v in levels)


def stock_row(bars: pd.DataFrame, market_last: pd.Timestamp, sessions: pd.DatetimeIndex) -> dict:
    """Price-derived fields for one stock (bars = adjusted daily bars indexed by date)."""
    bars = bars.dropna(subset=["close"])
    if bars.empty:
        return {"has_prices": False}
    close, last_date = bars["close"], bars.index[-1]
    last = float(close.iloc[-1])
    prev = float(close.iloc[-2]) if len(close) > 1 else None
    year = close[close.index > last_date - pd.Timedelta(days=365)]
    vol = bars["volume"]
    lag = int(sessions[sessions > last_date].size) if len(sessions) else 0
    sma50 = close.iloc[-50:].mean() if len(close) >= 50 else None
    sma200 = close.iloc[-200:].mean() if len(close) >= 200 else None
    out = {
        "has_prices": True,
        "date": str(last_date.date()),
        "stale": lag >= STALE_AFTER_SESSIONS,
        "close": _r(last, 2),
        "chg": _r(last - prev, 2) if prev else None,
        "chg_pct": _r(last / prev - 1) if prev else None,
        "hi52": _r(year.max(), 2), "lo52": _r(year.min(), 2),
        "from_hi52": _r(last / year.max() - 1, 3) if len(year) else None,
        "vol": int(vol.iloc[-1]) if pd.notna(vol.iloc[-1]) else None,
        "vol_x20": _r(vol.iloc[-1] / vol.iloc[-21:-1].mean(), 2) if len(vol) > 21 and vol.iloc[-21:-1].mean() > 0 else None,
        "turnover_cr": _r(bars["turnover_lacs"].iloc[-20:].mean() / 100.0, 1),  # 20-day average, in crore
        "deliv": _r(bars["deliv_per"].iloc[-1] / 100.0, 3) if pd.notna(bars["deliv_per"].iloc[-1]) else None,
        "deliv20": _r(bars["deliv_per"].iloc[-20:].mean() / 100.0, 3),
        "rsi14": _r(rsi(close), 0),
        "atr_pct": _r(atr_fraction(bars), 3),
        "fo": bool(bars["fut_oi"].iloc[-5:].notna().any()) if "fut_oi" in bars else False,
        "above50": None if sma50 is None else bool(last > sma50),
        "above200": None if sma200 is None else bool(last > sma200),
        "spark": spark(close),
    }
    for key, n in RETURN_WINDOWS.items():
        out[key] = _r(last / close.iloc[-1 - n] - 1, 3) if len(close) > n else None
    prior_year = close[close.index.year < last_date.year]
    out["ytd"] = _r(last / prior_year.iloc[-1] - 1, 3) if len(prior_year) else None
    return out


def _call_fields(calls: pd.DataFrame) -> dict:
    out = {}
    if calls is None or calls.empty:
        return out
    for r in calls.itertuples():
        row = {"call": r.call, "call_rank": int(r.rank) if pd.notna(r.rank) else None, "exp_r": _r(r.exp_r, 3),
               "p_target": _r(r.p_target, 2)}
        if r.call == "BUY":  # the plan's levels only apply to a BUY; the call API has them for every stock
            row.update(stop=_r(r.stop_price, 2), target=_r(r.target_price, 2))
        out[r.symbol] = row
    return out


def _index_summary() -> list:
    from src.market.indices import KEY_INDICES, load_indices

    frame = load_indices(KEY_INDICES, start=pd.Timestamp.now() - pd.Timedelta(days=400))
    out = []
    for name in KEY_INDICES:
        s = frame[frame["index"] == name].set_index("date")["close"].dropna()
        if s.empty:
            continue
        last = float(s.iloc[-1])
        row = {"name": name, "date": str(s.index[-1].date()), "close": _r(last, 2),
               "chg_pct": _r(last / s.iloc[-2] - 1) if len(s) > 1 else None,
               "r1m": _r(last / s.iloc[-22] - 1) if len(s) > 22 else None,
               "r1y": _r(last / s.iloc[-253] - 1) if len(s) > 253 else None,
               "spark": spark(s)}
        out.append(row)
    return out


def _sector_summary(rows: list) -> list:
    frame = pd.DataFrame([r for r in rows if r.get("n500") and r.get("has_prices") and not r.get("stale")])
    if frame.empty:
        return []
    out = []
    for sector, g in frame.groupby("sector"):
        out.append({
            "sector": sector, "stocks": int(len(g)),
            "chg_pct": _r(g["chg_pct"].median()), "r1w": _r(g["r1w"].median()), "r1m": _r(g["r1m"].median()),
            "r3m": _r(g["r3m"].median()), "advancers": int((g["chg_pct"] > 0).sum()),
            "buy": int((g.get("call") == "BUY").sum()) if "call" in g else 0,
            "sell": int((g.get("call") == "SELL").sum()) if "call" in g else 0,
        })
    return sorted(out, key=lambda r: -r["stocks"])


def _results_fields() -> dict:
    """{symbol: {res_date, res_est}}: the next results meeting (res_est True when it is only an estimate)."""
    try:
        from datetime import date

        from src.market.events_calendar import load_calendar, next_results

        upcoming = next_results(load_calendar().get("events", []), date.today())
    except Exception as ex:   # the calendar is optional: the snapshot builds without it
        logger.warning("snapshot without results dates: %s", ex)
        return {}
    return {s: {"res_date": v.get("date"), "res_est": not v.get("confirmed")} for s, v in upcoming.items() if v.get("date")}


def build_snapshot(frames: dict | None = None) -> dict:
    """Builds and writes the snapshot. `frames` = {symbol: bars} from build_price_store, else read from disk."""
    from src.market.fundamentals import fundamentals_summary
    from src.market.prices import load_prices, manifest
    from src.market.universe import site_universe

    universe = site_universe()
    universe = universe[~universe["symbol"].str.startswith("DUMMY")]
    if frames is None:
        frames = {s: load_prices(s) for s in universe["symbol"]}
    nonempty = [f for f in frames.values() if len(f)]
    if not nonempty:
        raise RuntimeError("no price data; build the price store first")
    market_last = max(f.index.max() for f in nonempty)
    sessions = pd.DatetimeIndex(sorted(set().union(*(set(f.index[-30:]) for f in nonempty))))

    calls, call_meta = None, {}
    try:
        from src.calls.spec import INVESTOR_V1
        from src.calls.store import CallStore

        store = CallStore()
        day = store.latest_call_date(INVESTOR_V1)
        if day:
            calls = store.calls(INVESTOR_V1, call_date=day)
            call_meta = {"call_date": day, "data_through": str(calls["data_through"].iat[0]),
                         "counts": {k: int(v) for k, v in calls["call"].value_counts().items()},
                         "spec": INVESTOR_V1.name}
    except Exception as ex:
        logger.warning("snapshot without calls: %s", ex)
    call_fields = _call_fields(calls)
    results = _results_fields()

    rows = []
    for u in universe.itertuples():
        bars = frames.get(u.symbol)
        row = {"symbol": u.symbol, "name": u.name, "sector": u.industry, "n500": bool(u.in_nifty500)}
        row.update(stock_row(bars, market_last, sessions) if bars is not None and len(bars) else {"has_prices": False})
        row.update(call_fields.get(u.symbol, {"call": None}))
        row.update(fundamentals_summary(u.symbol))
        row.update(results.get(u.symbol, {"res_date": None, "res_est": None}))
        rows.append(row)

    live = [r for r in rows if r.get("n500") and r.get("has_prices") and not r.get("stale")]
    breadth = {
        "advancers": sum(1 for r in live if (r.get("chg_pct") or 0) > 0),
        "decliners": sum(1 for r in live if (r.get("chg_pct") or 0) < 0),
        "unchanged": sum(1 for r in live if r.get("chg_pct") == 0),
        "above200_pct": _r(np.mean([r["above200"] for r in live if r.get("above200") is not None]) if live else None),
        "above50_pct": _r(np.mean([r["above50"] for r in live if r.get("above50") is not None]) if live else None),
        "new_highs": sum(1 for r in live if r.get("hi52") and r["close"] >= r["hi52"] * 0.999),
        "new_lows": sum(1 for r in live if r.get("lo52") and r["close"] <= r["lo52"] * 1.001),
        "stocks": len(live),
    }
    snapshot = {
        "meta": {
            "version": SNAPSHOT_VERSION,
            "generated_at": pd.Timestamp.now(tz="Asia/Kolkata").isoformat(timespec="seconds"),
            "data_through": str(market_last.date()),
            "stocks": len(rows),
            "nifty500": int(sum(r["n500"] for r in rows)),
            "prices_built_at": manifest().get("built_at"),
            "calls": call_meta,
            "units": "percentages are fractions; prices in INR; turnover_cr in INR crore (20-day average)",
        },
        "market": {"breadth": breadth, "indices": _index_summary(), "sectors": _sector_summary(rows)},
        "stocks": rows,
    }
    write_snapshot(snapshot)
    return snapshot


def to_columnar(rows: list) -> dict:
    """[{...}, ...] -> {"columns": [...], "rows": [[...], ...]}: no repeated keys, ~30% smaller gzipped."""
    columns = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    return {"columns": columns, "rows": [[row.get(c) for c in columns] for row in rows]}


def from_columnar(table: dict) -> list:
    return [dict(zip(table["columns"], values)) for values in table["rows"]]


def write_snapshot(snapshot: dict) -> None:
    """Writes the snapshot with `stocks` in columnar form (plain JSON and a pre-gzipped copy)."""
    SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload_obj = {**snapshot, "stocks": to_columnar(snapshot["stocks"])}
    raw = json.dumps(payload_obj, separators=(",", ":"), allow_nan=False).encode("utf-8")
    for path, payload in ((SNAPSHOT_PATH, raw), (SNAPSHOT_GZ_PATH, gzip.compress(raw, compresslevel=9))):
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_bytes(payload)
        os.replace(tmp, path)
    logger.info("snapshot: %s stocks, %.0f KB (%.0f KB gzipped)", len(snapshot["stocks"]), len(raw) / 1024,
                SNAPSHOT_GZ_PATH.stat().st_size / 1024)


def read_snapshot() -> dict | None:
    """The written snapshot with `stocks` back as a list of dicts."""
    if not SNAPSHOT_PATH.exists():
        return None
    data = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    data["stocks"] = from_columnar(data["stocks"])
    return data
