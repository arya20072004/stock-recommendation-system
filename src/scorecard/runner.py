"""
src.scorecard.runner
Runs every model through the same purged walk-forward folds and scores the
pooled out-of-sample predictions.
"""

from __future__ import annotations

import logging
import time
from dataclasses import asdict, dataclass
from typing import Callable

import numpy as np
import pandas as pd

from src.scorecard.metrics import (
    class_return_metrics, classification_metrics, long_only_metrics, ranking_metrics,
)
from src.scorecard.models import ScorecardModel
from src.scorecard.splits import fold_frames, walk_forward_folds
from src.scorecard.targets import MIN_NAMES_PER_DATE, TARGETS

logger = logging.getLogger(__name__)


@dataclass
class ScorecardConfig:
    horizon: int = 10
    min_train_sessions: int = 500
    test_sessions: int = 63
    min_names_per_date: int = MIN_NAMES_PER_DATE


def _majority_by_ticker(y_train: pd.Series, test_index: pd.MultiIndex) -> np.ndarray:
    """Honest trivial baseline: each ticker's most common TRAINING class."""
    global_mode = int(y_train.mode().iloc[0])
    by_ticker = y_train.groupby(level="ticker").agg(lambda s: int(s.mode().iloc[0]))
    return test_index.get_level_values("ticker").map(by_ticker).fillna(global_mode).to_numpy(dtype=int)


def run_model(
    panel: pd.DataFrame,
    labels: pd.Series,
    factory: Callable[[], ScorecardModel],
    folds,
) -> pd.DataFrame:
    """Out-of-sample predictions of one model across all folds."""
    usable = panel[~panel["excluded"] & labels.notna()]
    y_all = labels.loc[usable.index].astype(int)
    outputs = []
    importances = []
    for fold in folds:
        train, test = fold_frames(usable, fold)
        if train.empty or test.empty:
            continue
        y_train = y_all.loc[train.index]
        model = factory()
        model.fit(train, y_train)
        if hasattr(model, "feature_importance"):
            importances.append(pd.Series(model.feature_importance(), dtype=float))
        proba = model.predict_proba(test)
        outputs.append(pd.DataFrame({
            "fold": fold.fold_id,
            "y": y_all.loc[test.index].to_numpy(),
            "p_sell": proba[:, 0],
            "p_hold": proba[:, 1],
            "p_buy": proba[:, 2],
            "score": model.score(test, proba),
            "majority": _majority_by_ticker(y_train, test.index),
            "fwd_ret": test["fwd_ret"].to_numpy(),
            "rel_fwd_ret": test["rel_fwd_ret"].to_numpy(),
        }, index=test.index))
    oos = pd.concat(outputs) if outputs else pd.DataFrame()
    if importances and any(len(s) for s in importances):
        mean_imp = pd.concat(importances, axis=1).fillna(0.0).mean(axis=1).sort_values(ascending=False)
        oos.attrs["feature_importance"] = {k: round(float(v), 4) for k, v in mean_imp.head(20).items()}
    return oos


def score_predictions(oos: pd.DataFrame, cfg: ScorecardConfig) -> dict:
    proba = oos[["p_sell", "p_hold", "p_buy"]].to_numpy()
    dates = oos.index.get_level_values("date")
    result = {
        "classification": classification_metrics(oos["y"], proba, oos["majority"], dates),
        "ranking": ranking_metrics(oos, cfg.horizon, cfg.min_names_per_date),
        "class_returns": class_return_metrics(proba.argmax(axis=1), oos["fwd_ret"], oos["rel_fwd_ret"]),
        "long_only": long_only_metrics(oos, cfg.horizon, cfg.min_names_per_date),
    }
    per_fold = []
    for fold_id, part in oos.groupby("fold"):
        p = part[["p_sell", "p_hold", "p_buy"]].to_numpy().argmax(axis=1)
        rank = ranking_metrics(part, cfg.horizon, cfg.min_names_per_date)
        per_fold.append({
            "fold": int(fold_id),
            "accuracy": round(float((p == part["y"].to_numpy()).mean()), 4),
            "majority_accuracy": round(float((part["majority"] == part["y"]).mean()), 4),
            "rank_ic_mean": rank["rank_ic_mean"],
            "long_short_mean_rel_return": rank["long_short_mean_rel_return"],
        })
    result["per_fold"] = per_fold
    return result


def run_scorecard(
    panel: pd.DataFrame,
    model_factories: dict[str, Callable[[], ScorecardModel]],
    targets: list[str],
    cfg: ScorecardConfig,
    feature_ic_columns=None,
) -> tuple[dict, dict[str, pd.DataFrame]]:
    """Returns (results, oos_predictions keyed by 'target/model')."""
    eligible_dates = panel.index.get_level_values("date")[panel["rel_fwd_ret"].notna().to_numpy()]
    folds = walk_forward_folds(eligible_dates, cfg.horizon, cfg.min_train_sessions, cfg.test_sessions)
    results = {
        "config": asdict(cfg),
        "folds": [f.as_dict() for f in folds],
        "targets": {},
    }
    if feature_ic_columns:
        from src.scorecard.metrics import feature_ic_table

        logger.info("scorecard: univariate feature IC for %d features ...", len(feature_ic_columns))
        table = feature_ic_table(panel, feature_ic_columns, cfg.horizon, folds[0].test_start, cfg.min_names_per_date)
        results["feature_ic"] = table.to_dict("records")
        results["feature_ic_split_date"] = str(folds[0].test_start.date())
    predictions = {}
    for target in targets:
        labels = TARGETS[target](panel)
        results["targets"][target] = {}
        for name, factory in model_factories.items():
            started = time.time()
            logger.info("scorecard: target=%s model=%s ...", target, name)
            oos = run_model(panel, labels, factory, folds)
            if oos.empty:
                logger.warning("scorecard: %s produced no predictions", name)
                continue
            scored = score_predictions(oos, cfg)
            scored["description"] = getattr(factory(), "description", "")
            if oos.attrs.get("feature_importance"):
                scored["top_feature_importance"] = oos.attrs["feature_importance"]
            scored["runtime_seconds"] = round(time.time() - started, 1)
            results["targets"][target][name] = scored
            predictions[f"{target}/{name}"] = oos
            c, r = scored["classification"], scored["ranking"]
            logger.info(
                "scorecard: %-28s acc=%.3f (majority %.3f) IC=%s LS=%s  [%.0fs]",
                name, c["accuracy"], c["majority_baseline_accuracy"],
                r["rank_ic_mean"], r["long_short_mean_rel_return"], scored["runtime_seconds"],
            )
    return results, predictions
