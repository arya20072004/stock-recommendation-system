"""
src.scorecard.live
Scores the predictions production actually made (prediction_history +
prediction_provenance) with the same metrics as the offline scorecard.

Outcome definition matches src/ml/settlement.py: base = the ticker's close on
the prediction's market_date; outcome = the close on the horizon-th later
session that the ticker has data for; class via the stored
target_return_threshold. Benchmark = Nifty over the same sessions.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from src.scorecard.metrics import class_return_metrics, classification_metrics, ranking_metrics, _round
from src.scorecard.panel import load_close_matrix

CLASS_INDEX = {"SELL": 0, "HOLD": 1, "BUY": 2}


def load_live_predictions(db) -> pd.DataFrame:
    hist = pd.DataFrame(list(db.prediction_history.find(
        {"status": {"$in": ["PENDING", "EVALUATED"]}},
        {"_id": 0, "symbol": 1, "market_date": 1, "prediction_horizon": 1, "raw_prediction": 1,
         "recommendation": 1, "confidence_tier": 1, "target_return_threshold": 1, "model_version": 1},
    )))
    prov = pd.DataFrame(list(db.prediction_provenance.find(
        {}, {"_id": 0, "symbol": 1, "market_date": 1, "prediction_horizon": 1, "model_probabilities": 1},
    )))
    if hist.empty or prov.empty:
        return pd.DataFrame()
    live = hist.merge(prov, on=["symbol", "market_date", "prediction_horizon"], how="inner")
    live["market_date"] = pd.to_datetime(live["market_date"]).dt.normalize()
    live = live[live["model_probabilities"].map(lambda p: isinstance(p, list) and len(p) == 3)]
    return live.reset_index(drop=True)


def _nth_session_after(series: pd.Series, base_dates: pd.Series, horizons: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """(close at base date, close at the h-th valid session after it) for each row."""
    s = series.dropna().sort_index()
    idx = s.index
    base_pos = idx.searchsorted(base_dates.to_numpy())
    base_ok = (base_pos < len(idx)) & (idx[np.minimum(base_pos, len(idx) - 1)] == base_dates.to_numpy())
    out_pos = base_pos + horizons.to_numpy()
    out_ok = base_ok & (out_pos < len(idx))
    values = s.to_numpy()
    base = np.where(base_ok, values[np.minimum(base_pos, len(idx) - 1)], np.nan)
    outcome = np.where(out_ok, values[np.minimum(out_pos, len(idx) - 1)], np.nan)
    return base, outcome


def settle_live(live: pd.DataFrame, db) -> pd.DataFrame:
    from src.features.v1 import engineering as eng

    start = live["market_date"].min() - pd.Timedelta(days=10)
    closes = load_close_matrix(db, live["symbol"].unique(), start)
    nifty = eng._fetch_cached_macro("^NSEI", start, pd.Timestamp.today().normalize())["Close"]
    nifty.index = pd.to_datetime(nifty.index).tz_localize(None).normalize()

    live = live.copy()
    live["fwd_ret"] = np.nan
    live["nifty_fwd_ret"] = np.nan
    for ticker, rows in live.groupby("symbol"):
        if ticker not in closes.columns:
            continue
        base, out = _nth_session_after(closes[ticker], rows["market_date"], rows["prediction_horizon"].astype(int))
        live.loc[rows.index, "fwd_ret"] = out / base - 1.0
        nb, no = _nth_session_after(nifty, rows["market_date"], rows["prediction_horizon"].astype(int))
        live.loc[rows.index, "nifty_fwd_ret"] = no / nb - 1.0
    live["rel_fwd_ret"] = live["fwd_ret"] - live["nifty_fwd_ret"]

    thr = live["target_return_threshold"].astype(float)
    actual = pd.Series(1.0, index=live.index)
    actual[live["fwd_ret"] > thr] = 2.0
    actual[live["fwd_ret"] < -thr] = 0.0
    actual[live["fwd_ret"].isna() | thr.isna()] = np.nan
    live["y"] = actual
    return live


def score_live(db, horizon: int = 10, min_names: int = 20) -> dict:
    live = load_live_predictions(db)
    if live.empty:
        return {"status": "NO_LIVE_PREDICTIONS"}
    live = settle_live(live, db)
    settled = live[live["y"].notna() & live["rel_fwd_ret"].notna()].copy()
    if settled.empty:
        return {"status": "NO_SETTLED_PREDICTIONS", "n_predictions": int(len(live))}

    proba = np.vstack(settled["model_probabilities"].to_numpy()).astype(float)
    y = settled["y"].astype(int).to_numpy()
    raw_pred = settled["raw_prediction"].map(CLASS_INDEX).to_numpy()
    always_hold = np.ones_like(y)

    framed = settled.set_index(["market_date", "symbol"]).rename_axis(["date", "ticker"])
    framed["score"] = proba[:, 2] - proba[:, 0]

    cls = classification_metrics(y, proba, always_hold, framed.index.get_level_values("date"))
    cls["always_hold_accuracy"] = cls.pop("majority_baseline_accuracy")
    cls["accuracy_lift_vs_always_hold"] = cls.pop("accuracy_lift_vs_majority")
    cls["hindsight_most_common_class_accuracy"] = _round(np.bincount(y, minlength=3).max() / len(y))
    cls["raw_prediction_accuracy"] = _round((raw_pred == y).mean())
    rec = settled["recommendation"].map(CLASS_INDEX).to_numpy()
    cls["recommendation_accuracy"] = _round((rec == y).mean())

    by_tier = {
        tier: {"n": int(len(g)), "accuracy": _round((g["raw_prediction"].map(CLASS_INDEX) == g["y"]).mean())}
        for tier, g in settled.groupby("confidence_tier")
    }
    return {
        "status": "OK",
        "n_predictions_total": int(len(live)),
        "n_settled": int(len(settled)),
        "market_date_range": [str(settled["market_date"].min().date()), str(settled["market_date"].max().date())],
        "classification": cls,
        "ranking": ranking_metrics(framed, horizon, min_names),
        "class_returns": class_return_metrics(raw_pred, settled["fwd_ret"], settled["rel_fwd_ret"]),
        "accuracy_by_confidence_tier": by_tier,
    }
