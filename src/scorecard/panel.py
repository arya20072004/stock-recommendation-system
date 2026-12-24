"""
src.scorecard.panel
Pooled (date, ticker) evaluation panel.

Features come from the production training pipeline (trainer.create_dataset), so
the scorecard measures exactly what production trains on. Forward returns, the
Nifty benchmark, reference signals and corporate-action exclusions are computed
here on the NSE session calendar.

Timing convention (same as production): the feature row dated t uses data up to
the close of the previous session; the label measures close(t) -> close(t+h).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

PANEL_FORMAT_VERSION = 2
DEFAULT_EXTRA_FAMILIES = ("pv", "oi", "dlv", "earn")
# Longest lookback any extra family needs before the first panel date
# (delivery/OI use 60 sessions, pv uses 252 via the price history below).
EXTRA_DOWNLOAD_LOOKBACK_DAYS = 150
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_PANEL_DIR = PROJECT_ROOT / "artifacts" / "scorecard" / "panels"

# A close-to-close move at least this large whose price ratio sits on a common
# split/bonus factor is treated as an unadjusted corporate action, not a return.
CORP_ACTION_MIN_ABS_RETURN = 0.20
CORP_ACTION_FACTORS = (1.25, 4 / 3, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 10.0)
CORP_ACTION_TOLERANCE = 0.015
# Rows whose feature lookback (longest window ~30 sessions) or label window
# touches a suspected jump are excluded from evaluation.
CORP_ACTION_LOOKBACK_SESSIONS = 30

REFERENCE_SIGNALS = ("mom_20d", "rev_5d", "mom_12_1")
PANEL_AUX_COLUMNS = (
    "close", "fwd_ret", "nifty_fwd_ret", "rel_fwd_ret", "excluded", "sector",
) + REFERENCE_SIGNALS


# ---------------------------------------------------------------- price matrices

def load_close_matrix(db, tickers, start) -> pd.DataFrame:
    """Raw stored closes as a (date x ticker) matrix."""
    docs = db.historical_data.find(
        {"ticker": {"$in": list(tickers)}, "date": {"$gte": pd.Timestamp(start).to_pydatetime()}},
        {"_id": 0, "ticker": 1, "date": 1, "close": 1},
    )
    long = pd.DataFrame(list(docs))
    if long.empty:
        return pd.DataFrame()
    long["date"] = pd.to_datetime(long["date"]).dt.tz_localize(None).dt.normalize()
    long["close"] = pd.to_numeric(long["close"], errors="coerce")
    long = long[long["close"] > 0]
    return long.pivot_table(index="date", columns="ticker", values="close", aggfunc="last").sort_index()


def forward_returns(close: pd.DataFrame | pd.Series, horizon: int):
    """close(t+h) / close(t) - 1 on the session index (NaN across gaps)."""
    return close.shift(-horizon) / close - 1.0


def reference_signals(close: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Classic price signals, using only closes up to the previous session."""
    prev = close.shift(1)
    return {
        "mom_20d": prev / close.shift(21) - 1.0,
        "rev_5d": -(prev / close.shift(6) - 1.0),
        "mom_12_1": close.shift(21) / close.shift(252) - 1.0,
    }


def detect_corporate_action_jumps(close: pd.DataFrame, benchmark: pd.Series | None = None) -> list[dict]:
    """
    Close-to-close jumps that look like unadjusted splits/bonuses.

    The split-factor test uses the move net of the benchmark over the same
    interval, so a genuine market-wide crash (e.g. 2024-06-04, Nifty -5.9%)
    that happens to land near a factor is not mistaken for a corporate action.
    """
    bench = benchmark.dropna().sort_index() if benchmark is not None else None
    jumps = []
    for ticker in close.columns:
        series = close[ticker].dropna()
        ratio = series / series.shift(1)
        move = (ratio - 1.0).abs()
        for day in move.index[move >= CORP_ACTION_MIN_ABS_RETURN]:
            r = float(ratio.loc[day])
            if bench is not None:
                prev_day = series.index[series.index.get_loc(day) - 1]
                b_now, b_prev = bench.asof(day), bench.asof(prev_day)
                if pd.notna(b_now) and pd.notna(b_prev) and b_prev > 0:
                    r = r / (b_now / b_prev)
            factor = max(r, 1.0 / r)
            nearest = min(CORP_ACTION_FACTORS, key=lambda f: abs(factor - f))
            if abs(factor / nearest - 1.0) <= CORP_ACTION_TOLERANCE:
                jumps.append({
                    "ticker": ticker,
                    "date": str(day.date()),
                    "ratio": round(float(ratio.loc[day]), 4),
                    "market_adjusted_ratio": round(r, 4),
                    "matched_factor": round(nearest, 4),
                })
    return jumps


def exclusion_matrix(sessions: pd.DatetimeIndex, tickers, jumps, horizon: int) -> pd.DataFrame:
    """True where a (date, ticker) row's lookback or label window spans a jump."""
    excluded = pd.DataFrame(False, index=sessions, columns=list(tickers))
    for jump in jumps:
        if jump["ticker"] not in excluded.columns:
            continue
        pos = sessions.searchsorted(pd.Timestamp(jump["date"]))
        lo = max(0, pos - horizon)
        hi = min(len(sessions), pos + CORP_ACTION_LOOKBACK_SESSIONS)
        excluded.iloc[lo:hi, excluded.columns.get_loc(jump["ticker"])] = True
    return excluded


# ---------------------------------------------------------------- panel build

def _stack(matrix: pd.DataFrame, name: str) -> pd.Series:
    s = matrix.stack(future_stack=True)
    s.index = s.index.set_names(["date", "ticker"])
    return s.rename(name)


def _engineering_source_sha256() -> str:
    path = PROJECT_ROOT / "src" / "features" / "v1" / "engineering.py"
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _git_commit() -> str | None:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=PROJECT_ROOT, capture_output=True, text=True, timeout=10
        )
        return out.stdout.strip() or None
    except Exception:
        return None


def build_panel(
    tickers,
    client,
    horizon: int = 10,
    extra_families=DEFAULT_EXTRA_FAMILIES,
    download: bool = True,
) -> tuple[pd.DataFrame, dict]:
    """
    Builds the evaluation panel. Returns (panel, metadata).

    panel: MultiIndex (date, ticker); production feature columns, candidate
    feature families (src.scorecard.extra_features) and PANEL_AUX_COLUMNS.
    """
    from src.ml import trainer
    from src.features.v1 import engineering as eng
    from src.data.session_calendar import sessions_between

    if os.getenv("TRAINING_CUTOFF_DATE"):
        raise RuntimeError(
            "TRAINING_CUTOFF_DATE is set; it truncates create_dataset() and would silently "
            "shorten the evaluation panel. Unset it before building the panel."
        )

    db = client["stock_market_db"]
    frames, failures, feature_columns = [], {}, None
    for i, ticker in enumerate(tickers, start=1):
        logger.info("panel: [%d/%d] building features for %s", i, len(tickers), ticker)
        try:
            df = trainer.create_dataset(ticker, client, keep_unlabeled=True)
        except Exception as ex:  # keep going; report at the end
            failures[ticker] = f"{type(ex).__name__}: {ex}"
            continue
        if df.empty:
            failures[ticker] = "create_dataset returned empty"
            continue
        cols = trainer._make_feature_list(df)
        if feature_columns is None:
            feature_columns = cols
        elif cols != feature_columns:
            failures[ticker] = f"feature list differs ({len(cols)} vs {len(feature_columns)})"
            continue
        frame = df[cols].copy()
        frame.index = pd.to_datetime(frame.index).normalize()
        frame.index.name = "date"
        frame["ticker"] = ticker
        frames.append(frame.set_index("ticker", append=True))

    if not frames:
        raise RuntimeError(f"No ticker produced features: {failures}")

    features = pd.concat(frames).sort_index()
    dates = features.index.get_level_values("date")
    start, end = dates.min(), dates.max()

    # Prices / benchmark on the exchange calendar, with enough history for
    # 12-1 momentum and enough future for the last forward windows.
    price_start = start - pd.Timedelta(days=400)
    closes = load_close_matrix(db, tickers, price_start)
    sessions = sessions_between(price_start, closes.index.max())
    closes = closes.reindex(sessions)

    nifty = eng._fetch_cached_macro("^NSEI", price_start, closes.index.max())["Close"]
    nifty.index = pd.to_datetime(nifty.index).tz_localize(None).normalize()
    nifty = nifty.reindex(sessions)

    fwd = forward_returns(closes, horizon)
    nifty_fwd = forward_returns(nifty, horizon)
    rel = fwd.sub(nifty_fwd, axis=0)
    jumps = detect_corporate_action_jumps(closes, benchmark=nifty)
    excluded = exclusion_matrix(sessions, closes.columns, jumps, horizon)

    aux = [
        _stack(closes, "close"),
        _stack(fwd, "fwd_ret"),
        _stack(pd.DataFrame({t: nifty_fwd for t in closes.columns}), "nifty_fwd_ret"),
        _stack(rel, "rel_fwd_ret"),
        _stack(excluded, "excluded"),
    ] + [_stack(m, name) for name, m in reference_signals(closes).items()]
    panel = features.join(pd.concat(aux, axis=1), how="left")
    panel["excluded"] = panel["excluded"].fillna(False).astype(bool)
    panel["sector"] = panel.index.get_level_values("ticker").map(eng.SECTOR_MAP).fillna("Unknown")

    extra_columns = {}
    if extra_families:
        from src.scorecard.extra_features import build_extra_features

        feature_sessions = sessions[sessions >= start - pd.Timedelta(days=EXTRA_DOWNLOAD_LOOKBACK_DAYS)]
        extra, extra_columns = build_extra_features(
            db, list(closes.columns), sessions, nifty, families=tuple(extra_families),
            download=download, download_sessions=feature_sessions,
        )
        panel = panel.join(extra, how="left")

    metadata = {
        "panel_format_version": PANEL_FORMAT_VERSION,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "git_commit": _git_commit(),
        "engineering_source_sha256": _engineering_source_sha256(),
        "horizon": horizon,
        "tickers_requested": list(tickers),
        "tickers_built": sorted(panel.index.get_level_values("ticker").unique()),
        "failures": failures,
        "feature_columns": feature_columns,
        "extra_feature_columns": extra_columns,
        "rows": int(len(panel)),
        "date_start": str(start.date()),
        "date_end": str(end.date()),
        "corporate_action_jumps": jumps,
        "excluded_rows": int(panel["excluded"].sum()),
    }
    return panel, metadata


# ---------------------------------------------------------------- cache

def panel_paths(panel_dir: Path, name: str) -> tuple[Path, Path]:
    panel_dir = Path(panel_dir)
    return panel_dir / f"{name}.parquet", panel_dir / f"{name}.json"


def save_panel(panel: pd.DataFrame, metadata: dict, panel_dir: Path = DEFAULT_PANEL_DIR, name: str = "panel_h10"):
    data_path, meta_path = panel_paths(panel_dir, name)
    data_path.parent.mkdir(parents=True, exist_ok=True)
    panel.to_parquet(data_path, engine="pyarrow")
    meta_path.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return data_path, meta_path


def load_panel(panel_dir: Path = DEFAULT_PANEL_DIR, name: str = "panel_h10") -> tuple[pd.DataFrame, dict]:
    data_path, meta_path = panel_paths(panel_dir, name)
    if not data_path.exists() or not meta_path.exists():
        raise FileNotFoundError(f"No cached panel at {data_path}; build it with --rebuild-panel")
    metadata = json.loads(meta_path.read_text(encoding="utf-8"))
    if metadata.get("panel_format_version") != PANEL_FORMAT_VERSION:
        raise RuntimeError("Cached panel format is outdated; rebuild it with --rebuild-panel")
    return pd.read_parquet(data_path, engine="pyarrow"), metadata


def panel_is_stale(metadata: dict) -> bool:
    """True when the feature code changed since the panel was built."""
    return metadata.get("engineering_source_sha256") != _engineering_source_sha256()
