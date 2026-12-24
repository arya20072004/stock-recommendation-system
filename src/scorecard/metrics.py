"""
src.scorecard.metrics
Classification, calibration, ranking and economic metrics.

Ranking/economic metrics are computed per date (cross-section of stocks) and
then averaged over dates. Because consecutive dates share 9 of their 10
forward-return sessions, t-statistics use only every `horizon`-th date
(non-overlapping windows).
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
from sklearn.metrics import balanced_accuracy_score, f1_score, log_loss

from src.ml.training.metrics import (
    compute_expected_calibration_error,
    compute_multiclass_brier_score,
)

CLASS_NAMES = ("SELL", "HOLD", "BUY")


def _round(value, digits=4):
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return None
    return round(float(value), digits)


def _non_overlapping_tstat(series: pd.Series, horizon: int) -> tuple[float | None, int]:
    sample = series.dropna().sort_index().iloc[::max(horizon, 1)]
    n = len(sample)
    if n < 3 or sample.std(ddof=1) == 0:
        return None, n
    return float(sample.mean() / (sample.std(ddof=1) / math.sqrt(n))), n


def classification_metrics(y_true, proba, majority_pred, dates) -> dict:
    y_true = np.asarray(y_true, dtype=int)
    proba = np.clip(np.asarray(proba, dtype=float), 1e-12, 1.0)
    proba = proba / proba.sum(axis=1, keepdims=True)
    pred = proba.argmax(axis=1)
    majority_pred = np.asarray(majority_pred, dtype=int)
    correct = pd.Series((pred == y_true).astype(float), index=pd.Index(dates, name="date"))

    max_p = proba.max(axis=1)
    conf_bucket = pd.qcut(pd.Series(max_p).rank(method="first"), 3, labels=False)
    acc_low = float((pred == y_true)[conf_bucket.to_numpy() == 0].mean())
    acc_high = float((pred == y_true)[conf_bucket.to_numpy() == 2].mean())

    accuracy = float((pred == y_true).mean())
    majority_accuracy = float((majority_pred == y_true).mean())
    return {
        "n_rows": int(len(y_true)),
        "accuracy": _round(accuracy),
        "accuracy_per_date_mean": _round(correct.groupby(level="date").mean().mean()),
        "majority_baseline_accuracy": _round(majority_accuracy),
        "accuracy_lift_vs_majority": _round(accuracy - majority_accuracy),
        "balanced_accuracy": _round(balanced_accuracy_score(y_true, pred)),
        "macro_f1": _round(f1_score(y_true, pred, labels=[0, 1, 2], average="macro", zero_division=0)),
        "log_loss": _round(log_loss(y_true, proba, labels=[0, 1, 2])),
        "brier": _round(compute_multiclass_brier_score(y_true, proba)),
        "ece": _round(compute_expected_calibration_error(y_true, proba)),
        "accuracy_low_confidence_third": _round(acc_low),
        "accuracy_high_confidence_third": _round(acc_high),
        "true_distribution": {n: _round((y_true == i).mean(), 3) for i, n in enumerate(CLASS_NAMES)},
        "pred_distribution": {n: _round((pred == i).mean(), 3) for i, n in enumerate(CLASS_NAMES)},
    }


def daily_rank_ic(frame: pd.DataFrame, min_names: int) -> pd.Series:
    """Spearman correlation between score and rel_fwd_ret across stocks, per date."""
    valid = frame[["score", "rel_fwd_ret"]].dropna()
    grouped = valid.groupby(level="date")
    ranks = grouped.rank()
    counts = grouped["score"].transform("count")
    ranks = ranks[counts >= min_names]

    def _corr(g):
        if g["score"].nunique() < 2:
            return np.nan
        return g["score"].corr(g["rel_fwd_ret"])

    return ranks.groupby(level="date").apply(_corr).dropna()


def daily_long_short(frame: pd.DataFrame, min_names: int) -> pd.Series:
    """Per date: mean rel return of the top score tercile minus the bottom tercile."""
    valid = frame[["score", "rel_fwd_ret"]].dropna()
    counts = valid.groupby(level="date")["score"].transform("count")
    valid = valid[counts >= min_names]
    pct = valid.groupby(level="date")["score"].rank(pct=True, method="first")
    top = valid["rel_fwd_ret"][pct > 2 / 3].groupby(level="date").mean()
    bottom = valid["rel_fwd_ret"][pct <= 1 / 3].groupby(level="date").mean()
    return (top - bottom).dropna()


def ranking_metrics(frame: pd.DataFrame, horizon: int, min_names: int) -> dict:
    ic = daily_rank_ic(frame, min_names)
    ls = daily_long_short(frame, min_names)
    ic_t, ic_n = _non_overlapping_tstat(ic, horizon)
    ls_t, _ = _non_overlapping_tstat(ls, horizon)
    return {
        "n_dates": int(len(ic)),
        "n_independent_windows": ic_n,
        "rank_ic_mean": _round(ic.mean()),
        "rank_ic_std": _round(ic.std()),
        "rank_ic_ir": _round(ic.mean() / ic.std()) if len(ic) > 1 and ic.std() > 0 else None,
        "rank_ic_tstat": _round(ic_t, 2),
        "rank_ic_pct_positive": _round((ic > 0).mean(), 3),
        "long_short_mean_rel_return": _round(ls.mean(), 5),
        "long_short_tstat": _round(ls_t, 2),
        "long_short_pct_positive": _round((ls > 0).mean(), 3),
    }


def feature_ic_table(panel: pd.DataFrame, columns, horizon: int, split_date, min_names: int) -> pd.DataFrame:
    """
    Univariate daily rank IC of each feature vs the forward return relative to
    the Nifty, before split_date (the training era of fold 1) and from it
    onwards (the walk-forward test era). Sign agreement across both eras is
    the minimum bar for treating a feature as a real, stable signal.
    """
    usable = panel[~panel["excluded"] & panel["rel_fwd_ret"].notna()]
    dates = usable.index.get_level_values("date")
    rows = []
    for col in columns:
        if col not in usable.columns:
            continue
        frame = pd.DataFrame({"score": usable[col], "rel_fwd_ret": usable["rel_fwd_ret"]})
        ic = daily_rank_ic(frame, min_names)
        if ic.empty:
            continue
        early, late = ic[ic.index < split_date], ic[ic.index >= split_date]
        t_all, n_all = _non_overlapping_tstat(ic, horizon)
        t_early, _ = _non_overlapping_tstat(early, horizon)
        t_late, _ = _non_overlapping_tstat(late, horizon)
        rows.append({
            "feature": col,
            "coverage": _round(usable[col].notna().mean(), 3),
            "ic_mean": _round(ic.mean()),
            "ic_tstat": _round(t_all, 2),
            "ic_early": _round(early.mean()),
            "ic_early_tstat": _round(t_early, 2),
            "ic_late": _round(late.mean()),
            "ic_late_tstat": _round(t_late, 2),
            "sign_stable": bool(len(early) and len(late) and np.sign(early.mean()) == np.sign(late.mean())),
            "n_windows": n_all,
        })
    table = pd.DataFrame(rows)
    if not table.empty:
        table = table.reindex(table["ic_tstat"].abs().sort_values(ascending=False).index)
    return table.reset_index(drop=True)


LONG_ONLY_COST_PER_SIDE = (0.0015, 0.0030)  # ~15 bps (liquid, discount broker) / ~30 bps per side


def long_only_metrics(frame: pd.DataFrame, horizon: int, min_names: int) -> dict:
    """
    Tradable view: hold the top-scored third (equal weight), rebalance every
    `horizon` sessions (non-overlapping), measured against the equal-weight
    universe of the same date. Cash equities cannot be shorted overnight in
    India, so this long-only excess -- after costs -- is what a user could earn.
    """
    valid = frame[["score", "rel_fwd_ret"]].dropna()
    dates = sorted(valid.index.get_level_values("date").unique())[:: max(horizon, 1)]
    prev, rows = None, []
    for d in dates:
        g = valid.xs(d, level="date")
        if len(g) < min_names:
            continue
        top = set(g.index[g["score"].rank(pct=True, method="first") > 2 / 3])
        excess = g.loc[list(top), "rel_fwd_ret"].mean() - g["rel_fwd_ret"].mean()
        turnover = 1.0 if prev is None else 1 - len(top & prev) / max(len(top), 1)
        rows.append((excess, turnover))
        prev = top
    if len(rows) < 3:
        return {}
    excess, turnover = (np.array(x) for x in zip(*rows))
    out = {
        "windows": len(rows),
        "gross_excess": _round(excess.mean(), 5),
        "gross_tstat": _round(excess.mean() / (excess.std(ddof=1) / math.sqrt(len(excess))), 2),
        "hit_rate": _round((excess > 0).mean(), 3),
        "turnover_per_rebalance": _round(turnover.mean(), 3),
    }
    for cost in LONG_ONLY_COST_PER_SIDE:
        net = excess - 2 * cost * turnover
        out[f"net_excess_{int(cost * 1e4)}bps"] = _round(net.mean(), 5)
    return out


def class_return_metrics(pred, fwd_ret, rel_fwd_ret) -> dict:
    frame = pd.DataFrame({"pred": np.asarray(pred), "fwd": np.asarray(fwd_ret), "rel": np.asarray(rel_fwd_ret)})
    out = {}
    for i, name in enumerate(CLASS_NAMES):
        sub = frame[frame["pred"] == i]
        out[f"{name}_count"] = int(len(sub))
        out[f"{name}_mean_fwd_return"] = _round(sub["fwd"].mean(), 5) if len(sub) else None
        out[f"{name}_mean_rel_return"] = _round(sub["rel"].mean(), 5) if len(sub) else None
    if out["BUY_count"] and out["SELL_count"]:
        out["buy_minus_sell_rel_return"] = _round(out["BUY_mean_rel_return"] - out["SELL_mean_rel_return"], 5)
    else:
        out["buy_minus_sell_rel_return"] = None
    return out
