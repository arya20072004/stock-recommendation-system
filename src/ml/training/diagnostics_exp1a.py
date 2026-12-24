"""
src.ml.training.diagnostics_exp1a
EXP-1A: Horizon Unification Diagnostic Engine.

Compares historical legacy mixed horizon behavior vs canonical V2 H=10 horizon
across target distributions, class balances, fold stability, and out-of-time economic returns.
Strictly isolated from production.
"""

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple

import numpy as np
import pandas as pd
from pymongo import MongoClient
from scipy import stats
from xgboost import XGBClassifier

from src.ml.training.validation import PurgedWalkForwardCV
from src.ml.training.metrics import (
    compute_classification_metrics,
    compute_probability_metrics,
    compute_economic_metrics,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig

logger = logging.getLogger(__name__)

# The 7 tickers specifically evaluated in the EXP-1A audit scope:
SCOPE_TICKERS = [
    "INFY.NS",
    "TCS.NS",
    "WIPRO.NS",
    "HCLTECH.NS",
    "TECHM.NS",
    "NESTLEIND.NS",
    "HINDUNILVR.NS",
]

# Additional historical override tickers for exhaustive diagnostic coverage:
ADDITIONAL_OVERRIDE_TICKERS = [
    "NTPC.NS",
    "POWERGRID.NS",
    "BAJAJFINSV.NS",
    "SBIN.NS",
]

# The documented historical legacy horizon mapping:
# 5 sessions for historically overridden tickers; 10 sessions for default
LEGACY_HORIZON_MAP = {
    "INFY.NS": 5,
    "TCS.NS": 10,
    "WIPRO.NS": 5,
    "HCLTECH.NS": 5,
    "TECHM.NS": 10,
    "NESTLEIND.NS": 10,
    "HINDUNILVR.NS": 10,
    "NTPC.NS": 5,
    "POWERGRID.NS": 5,
    "BAJAJFINSV.NS": 5,
    "SBIN.NS": 5,
}


@dataclass
class TargetDistributionStats:
    ticker: str
    condition: str
    horizon: int
    sample_count: int
    mean_return: float
    median_return: float
    std_return: float
    min_return: float
    max_return: float
    p10_return: float
    p25_return: float
    p75_return: float
    p90_return: float
    buy_count: int
    buy_pct: float
    hold_count: int
    hold_pct: float
    sell_count: int
    sell_pct: float
    mean_hurdle: float
    median_hurdle: float
    min_hurdle: float
    max_hurdle: float


def compute_forward_return(close_series: pd.Series, horizon: int) -> pd.Series:
    """
    Computes forward return R(t, H) = C(t+H) / C(t) - 1.
    Strictly assumes close_series is ordered by valid exchange sessions.
    """
    if horizon <= 0:
        raise ValueError(f"Horizon must be > 0. Got: {horizon}")
    future_close = close_series.shift(-horizon)
    current_close = close_series.replace(0.0, np.nan)
    return (future_close / current_close) - 1.0


def assign_diagnostic_labels(
    returns: pd.Series,
    atr_pct: pd.Series,
    theta_min: float = 0.0100,
    alpha: float = 1.0,
) -> Tuple[pd.Series, pd.Series]:
    """
    Assigns three-class labels using dynamic ATR hurdle theta = max(alpha * atr_pct, theta_min).
    Returns (target_series, hurdle_series).
    """
    hurdle = np.maximum(alpha * atr_pct, theta_min)
    labels = pd.Series(1, index=returns.index, dtype=int)
    labels[returns > hurdle] = 2
    labels[returns < -hurdle] = 0
    # Mask NaNs where returns are missing
    labels[returns.isna()] = -1
    return labels, hurdle


class Exp1aDiagnosticEngine:
    """
    Executes the EXP-1A Horizon Unification Diagnostic experiment.
    Operates in strictly read-only mode on MongoDB and saved features.
    """

    def __init__(
        self,
        mongo_uri: str,
        features_dir: Path = Path("saved_features"),
        output_dir: Path = Path("saved_experiments/exp_1a"),
        theta_min: float = 0.0100,
        random_seed: int = 42,
    ):
        self.mongo_uri = mongo_uri
        self.features_dir = Path(features_dir)
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.theta_min = theta_min
        self.random_seed = random_seed
        self.client = MongoClient(mongo_uri)
        self.db = self.client["stock_market_db"]

    def load_ticker_data(self, ticker: str) -> pd.DataFrame:
        """
        Loads the active feature dataset from saved_features and joins
        valid trading session close prices from historical_data.
        """
        active_rec = self.db.model_registry.find_one({"ticker": ticker, "status": "ACTIVE"})
        if not active_rec:
            raise RuntimeError(f"No ACTIVE model record found for ticker: {ticker}")
        version = active_rec["version"]
        dataset_path = self.features_dir / f"dataset_{ticker}_{version}.parquet"
        if not dataset_path.exists():
            raise FileNotFoundError(f"Feature dataset not found: {dataset_path}")

        features_df = pd.read_parquet(dataset_path)

        # Query MongoDB historical prices
        prices_cursor = self.db.historical_data.find(
            {"ticker": ticker},
            {"date": 1, "close": 1, "_id": 0}
        )
        prices_df = pd.DataFrame(list(prices_cursor))
        if prices_df.empty:
            raise RuntimeError(f"No historical price data found in MongoDB for {ticker}")

        prices_df["date"] = pd.to_datetime(prices_df["date"]).dt.tz_localize(None)
        prices_df.set_index("date", inplace=True)
        prices_df.sort_index(inplace=True)

        # Merge close price
        merged = features_df.join(prices_df[["close"]], how="inner")
        merged.sort_index(inplace=True)
        return merged

    def compute_target_stats(
        self,
        df: pd.DataFrame,
        ticker: str,
        condition: str,
        horizon: int,
    ) -> Tuple[TargetDistributionStats, pd.DataFrame]:
        """
        Computes forward return, hurdle, labels, and summary statistics.
        Returns (stats, df_with_target).
        """
        df_target = df.copy()
        df_target["future_return"] = compute_forward_return(df_target["close"], horizon=horizon)
        labels, hurdle = assign_diagnostic_labels(
            df_target["future_return"],
            df_target["atr_pct"],
            theta_min=self.theta_min,
        )
        df_target["target"] = labels
        df_target["hurdle"] = hurdle

        # Drop sessions with NaN return (last H sessions)
        valid = df_target[df_target["target"] >= 0].copy()
        rets = valid["future_return"]
        hurdles = valid["hurdle"]

        counts = valid["target"].value_counts()
        buy_c = int(counts.get(2, 0))
        hold_c = int(counts.get(1, 0))
        sell_c = int(counts.get(0, 0))
        tot = len(valid)

        stats_obj = TargetDistributionStats(
            ticker=ticker,
            condition=condition,
            horizon=horizon,
            sample_count=tot,
            mean_return=float(rets.mean()),
            median_return=float(rets.median()),
            std_return=float(rets.std()),
            min_return=float(rets.min()),
            max_return=float(rets.max()),
            p10_return=float(np.percentile(rets, 10)),
            p25_return=float(np.percentile(rets, 25)),
            p75_return=float(np.percentile(rets, 75)),
            p90_return=float(np.percentile(rets, 90)),
            buy_count=buy_c,
            buy_pct=float(buy_c / tot) if tot else 0.0,
            hold_count=hold_c,
            hold_pct=float(hold_c / tot) if tot else 0.0,
            sell_count=sell_c,
            sell_pct=float(sell_c / tot) if tot else 0.0,
            mean_hurdle=float(hurdles.mean()),
            median_hurdle=float(hurdles.median()),
            min_hurdle=float(hurdles.min()),
            max_hurdle=float(hurdles.max()),
        )
        return stats_obj, valid

    def run_walk_forward_evaluation(
        self,
        df_valid: pd.DataFrame,
        feature_cols: List[str],
        condition_name: str,
        ticker: str,
    ) -> List[Dict[str, Any]]:
        """
        Runs 4-fold expanding purged walk-forward cross validation.
        """
        cv = PurgedWalkForwardCV(
            n_splits=4,
            purge_sessions=10,
            calib_sessions=60,
            test_sessions=60,
            min_train_sessions=200,
        )

        X = df_valid[feature_cols].values
        y = df_valid["target"].values
        future_rets = df_valid["future_return"].values

        fold_results = []
        for fold in cv.split(df_valid):
            X_tr, y_tr = X[fold.train_indices], y[fold.train_indices]
            X_te, y_te = X[fold.test_indices], y[fold.test_indices]
            rets_te = future_rets[fold.test_indices]

            # Fit estimator with deterministic seed
            clf = XGBClassifier(
                objective="multi:softprob",
                num_class=3,
                eval_metric="mlogloss",
                random_state=self.random_seed,
                n_jobs=1,
                n_estimators=150,
                max_depth=4,
                learning_rate=0.05,
                subsample=0.8,
                colsample_bytree=0.8,
                min_child_weight=8,
                reg_lambda=5.0,
                reg_alpha=1.0,
            )
            clf.fit(X_tr, y_tr)

            probs_te = clf.predict_proba(X_te)
            preds_te = np.argmax(probs_te, axis=1)

            cls_m = compute_classification_metrics(y_te, preds_te, num_classes=3)
            prob_m = compute_probability_metrics(y_te, probs_te)
            econ_m = compute_economic_metrics(preds_te, rets_te)

            fold_record = {
                "ticker": ticker,
                "condition": condition_name,
                "fold_id": fold.fold_id,
                "train_count": fold.train_count,
                "calibration_count": fold.calib_count,
                "test_count": fold.test_count,
                "accuracy": cls_m["accuracy"],
                "balanced_accuracy": cls_m["balanced_accuracy"],
                "macro_f1": cls_m["macro_f1"],
                "buy_precision": cls_m["per_class"]["BUY"]["precision"],
                "buy_recall": cls_m["per_class"]["BUY"]["recall"],
                "sell_precision": cls_m["per_class"]["SELL"]["precision"],
                "sell_recall": cls_m["per_class"]["SELL"]["recall"],
                "hold_precision": cls_m["per_class"]["HOLD"]["precision"],
                "hold_recall": cls_m["per_class"]["HOLD"]["recall"],
                "log_loss": prob_m["log_loss"],
                "brier_score": prob_m["brier_score"],
                "mean_return": float(np.mean(rets_te)),
                "buy_mean_return": econ_m["BUY"]["mean_return"],
                "sell_mean_return": econ_m["SELL"]["mean_return"],
                "actionable_rate": float((econ_m["BUY"]["count"] + econ_m["SELL"]["count"]) / len(y_te)) if len(y_te) else 0.0,
            }
            fold_results.append(fold_record)

        return fold_results

    def execute(self, tickers: Optional[List[str]] = None) -> Dict[str, Any]:
        """
        Executes EXP-1A diagnostic across specified tickers.
        """
        tickers_to_run = tickers or (SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS)
        logger.info(f"Executing EXP-1A for {len(tickers_to_run)} tickers: {tickers_to_run}")

        target_stats_list = []
        all_fold_records = []
        ticker_summary_list = []
        paired_diff_list = []

        config_obj = ExperimentConfig(
            experiment_id="EXP-1A",
            description="Horizon Unification Diagnostic: Legacy Mixed Horizon vs Canonical H=10.",
            target_horizon=10,
            theta_min=self.theta_min,
            alpha=1.0,
            random_seed=self.random_seed,
        )
        config_hash = compute_config_hash(config_obj)

        for ticker in tickers_to_run:
            logger.info(f"Processing ticker: {ticker}")
            raw_data = self.load_ticker_data(ticker)

            # Feature columns (exclude target, close, dates)
            feature_cols = [c for c in raw_data.columns if c not in ["target", "close", "future_return", "hurdle"]]

            legacy_h = LEGACY_HORIZON_MAP.get(ticker, 10)
            canonical_h = 10

            # Condition A: Legacy Horizon
            stat_a, df_a = self.compute_target_stats(
                raw_data, ticker=ticker, condition="Legacy", horizon=legacy_h
            )
            folds_a = self.run_walk_forward_evaluation(df_a, feature_cols, "Legacy", ticker)

            # Condition B: Canonical H=10
            stat_b, df_b = self.compute_target_stats(
                raw_data, ticker=ticker, condition="Canonical_H10", horizon=canonical_h
            )
            folds_b = self.run_walk_forward_evaluation(df_b, feature_cols, "Canonical_H10", ticker)

            target_stats_list.extend([stat_a, stat_b])
            all_fold_records.extend(folds_a + folds_b)

            # Aggregate fold metrics
            df_fa = pd.DataFrame(folds_a)
            df_fb = pd.DataFrame(folds_b)

            summary_a = {
                "ticker": ticker,
                "condition": "Legacy",
                "horizon": legacy_h,
                "macro_f1_mean": float(df_fa["macro_f1"].mean()),
                "macro_f1_std": float(df_fa["macro_f1"].std()),
                "balanced_acc_mean": float(df_fa["balanced_accuracy"].mean()),
                "buy_precision_mean": float(df_fa["buy_precision"].mean()),
                "buy_recall_mean": float(df_fa["buy_recall"].mean()),
                "sell_precision_mean": float(df_fa["sell_precision"].mean()),
                "sell_recall_mean": float(df_fa["sell_recall"].mean()),
                "mean_return_mean": float(df_fa["mean_return"].mean()),
                "actionable_rate_mean": float(df_fa["actionable_rate"].mean()),
                "log_loss_mean": float(df_fa["log_loss"].mean()),
            }
            summary_b = {
                "ticker": ticker,
                "condition": "Canonical_H10",
                "horizon": canonical_h,
                "macro_f1_mean": float(df_fb["macro_f1"].mean()),
                "macro_f1_std": float(df_fb["macro_f1"].std()),
                "balanced_acc_mean": float(df_fb["balanced_accuracy"].mean()),
                "buy_precision_mean": float(df_fb["buy_precision"].mean()),
                "buy_recall_mean": float(df_fb["buy_recall"].mean()),
                "sell_precision_mean": float(df_fb["sell_precision"].mean()),
                "sell_recall_mean": float(df_fb["sell_recall"].mean()),
                "mean_return_mean": float(df_fb["mean_return"].mean()),
                "actionable_rate_mean": float(df_fb["actionable_rate"].mean()),
                "log_loss_mean": float(df_fb["log_loss"].mean()),
            }
            ticker_summary_list.extend([summary_a, summary_b])

            # Paired differences (H=10 minus Legacy)
            delta_record = {
                "ticker": ticker,
                "legacy_horizon": legacy_h,
                "v2_horizon": canonical_h,
                "is_override_ticker": (legacy_h != canonical_h),
                "delta_macro_f1": float(df_fb["macro_f1"].mean() - df_fa["macro_f1"].mean()),
                "delta_balanced_accuracy": float(df_fb["balanced_accuracy"].mean() - df_fa["balanced_accuracy"].mean()),
                "delta_buy_precision": float(df_fb["buy_precision"].mean() - df_fa["buy_precision"].mean()),
                "delta_buy_recall": float(df_fb["buy_recall"].mean() - df_fa["buy_recall"].mean()),
                "delta_sell_precision": float(df_fb["sell_precision"].mean() - df_fa["sell_precision"].mean()),
                "delta_sell_recall": float(df_fb["sell_recall"].mean() - df_fa["sell_recall"].mean()),
                "delta_mean_return": float(df_fb["mean_return"].mean() - df_fa["mean_return"].mean()),
                "delta_actionable_rate": float(df_fb["actionable_rate"].mean() - df_fa["actionable_rate"].mean()),
                "delta_log_loss": float(df_fb["log_loss"].mean() - df_fa["log_loss"].mean()),
            }
            paired_diff_list.append(delta_record)

        # Persist structured outputs to output_dir
        df_targets = pd.DataFrame([asdict(s) for s in target_stats_list])
        df_targets.to_csv(self.output_dir / "target_comparison.csv", index=False)

        df_classes = df_targets[[
            "ticker", "condition", "horizon", "sample_count",
            "buy_count", "buy_pct", "hold_count", "hold_pct", "sell_count", "sell_pct"
        ]]
        df_classes.to_csv(self.output_dir / "class_distribution.csv", index=False)

        df_folds = pd.DataFrame(all_fold_records)
        df_folds.to_csv(self.output_dir / "fold_metrics.csv", index=False)

        df_ticker_metrics = pd.DataFrame(ticker_summary_list)
        df_ticker_metrics.to_csv(self.output_dir / "ticker_metrics.csv", index=False)

        df_paired = pd.DataFrame(paired_diff_list)
        df_paired.to_csv(self.output_dir / "paired_comparison.csv", index=False)

        # Build provenance document
        provenance = {
            "experiment_id": "EXP-1A",
            "experiment_name": "Horizon Unification Diagnostic",
            "config_hash": config_hash,
            "git_commit": "eae3c1bde514a42b936551b66ae6165e8a71c48d",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scope_tickers": SCOPE_TICKERS,
            "additional_override_tickers": ADDITIONAL_OVERRIDE_TICKERS,
            "legacy_horizon_map": LEGACY_HORIZON_MAP,
            "v2_horizon": 10,
            "theta_min": self.theta_min,
            "alpha": 1.0,
            "random_seed": self.random_seed,
            "model_architecture": "XGBClassifier(max_depth=4, lr=0.05, n_est=150)",
            "validation_scheme": "PurgedWalkForwardCV(n_splits=4, purge=10, calib=60, test=60)",
        }
        with open(self.output_dir / "provenance.json", "w") as f:
            json.dump(provenance, f, indent=2)

        with open(self.output_dir / "config.json", "w") as f:
            json.dump(asdict(config_obj), f, indent=2)

        summary_results = {
            "config_hash": config_hash,
            "total_tickers_evaluated": len(tickers_to_run),
            "paired_deltas": paired_diff_list,
        }
        with open(self.output_dir / "summary.json", "w") as f:
            json.dump(summary_results, f, indent=2)

        logger.info(f"EXP-1A completed successfully. Results saved to {self.output_dir}")
        return {
            "provenance": provenance,
            "summary": summary_results,
            "target_stats": df_targets,
            "fold_metrics": df_folds,
            "paired_deltas": df_paired,
        }
