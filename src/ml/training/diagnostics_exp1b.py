"""
src.ml.training.diagnostics_exp1b
EXP-1B: Target Hurdle Sensitivity Diagnostic Engine.

Compares theta_min in {1.00%, 1.25%, 1.50%} under canonical H=10 horizon
across target distributions, class balances, fold stability, probability quality,
and out-of-time economic returns.
Strictly isolated from production.
"""

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import hashlib
import json
import logging
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple

import numpy as np
import pandas as pd
from pymongo import MongoClient
from xgboost import XGBClassifier

from src.ml.training.validation import PurgedWalkForwardCV
from src.ml.training.metrics import (
    compute_classification_metrics,
    compute_probability_metrics,
    compute_economic_metrics,
    paired_clustered_bootstrap,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig

logger = logging.getLogger(__name__)

# Primary scope (7 tickers) from EXP-1A
SCOPE_TICKERS = [
    "INFY.NS",
    "TCS.NS",
    "WIPRO.NS",
    "HCLTECH.NS",
    "TECHM.NS",
    "NESTLEIND.NS",
    "HINDUNILVR.NS",
]

# Extended diagnostic scope (4 tickers) from EXP-1A
ADDITIONAL_OVERRIDE_TICKERS = [
    "NTPC.NS",
    "POWERGRID.NS",
    "BAJAJFINSV.NS",
    "SBIN.NS",
]

# The 3 conditions evaluated in EXP-1B
THETA_CONDITIONS = {
    "EXP-1B-A": 0.0100,  # 1.00% Locked Baseline
    "EXP-1B-B": 0.0125,  # 1.25% Moderate Friction
    "EXP-1B-C": 0.0150,  # 1.50% High Friction
}


def compute_forward_return(close_series: pd.Series, horizon: int = 10) -> pd.Series:
    """
    Computes forward return R(t, H) = C(t+H) / C(t) - 1.
    Strictly enforces H=10 canonical horizon.
    """
    if horizon != 10:
        raise ValueError(f"EXP-1B strictly locks horizon to 10 sessions. Got: {horizon}")
    if close_series.empty:
        return pd.Series(dtype=float)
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
    Assigns three-class labels using dynamic ATR hurdle:
      theta = max(alpha * atr_pct, theta_min)
      BUY  = 2  if return >  theta
      SELL = 0  if return < -theta
      HOLD = 1  otherwise
    Returns (labels, hurdle).
    """
    hurdle = np.maximum(alpha * atr_pct, theta_min)
    labels = pd.Series(1, index=returns.index, dtype=int)
    labels[returns > hurdle] = 2
    labels[returns < -hurdle] = 0
    # Mask NaNs where forward returns are missing (e.g. final H sessions)
    labels[returns.isna()] = -1
    return labels, hurdle


def compute_shannon_entropy(proportions: List[float]) -> float:
    """Computes Shannon entropy in bits for discrete class probabilities."""
    ent = 0.0
    for p in proportions:
        if p > 0.0:
            ent -= p * np.log2(p)
    return float(ent)


@dataclass
class TargetDistributionRecord:
    ticker: str
    condition: str
    theta_min: float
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
    entropy: float
    actionable_rate: float
    mean_hurdle: float
    median_hurdle: float
    min_hurdle: float
    max_hurdle: float
    hurdle_bound_pct: float  # Percentage of sessions where theta == theta_min


class Exp1bDiagnosticEngine:
    """
    Executes the EXP-1B Target Hurdle Sensitivity experiment.
    Evaluates theta_min in {1.00%, 1.25%, 1.50%} under canonical H=10.
    Operates in strictly read-only mode on MongoDB and saved features.
    """

    def __init__(
        self,
        mongo_uri: str,
        features_dir: Path = Path("saved_features"),
        output_dir: Path = Path("saved_experiments/exp_1b"),
        random_seed: int = 42,
    ):
        self.mongo_uri = mongo_uri
        self.features_dir = Path(features_dir)
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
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

        merged = features_df.join(prices_df[["close"]], how="inner")
        merged.sort_index(inplace=True)
        return merged

    def compute_target_stats(
        self,
        df: pd.DataFrame,
        ticker: str,
        condition_name: str,
        theta_min: float,
    ) -> Tuple[TargetDistributionRecord, pd.DataFrame]:
        """
        Computes forward return (H=10), dynamic hurdle, discrete labels, and distribution stats.
        """
        df_target = df.copy()
        df_target["future_return"] = compute_forward_return(df_target["close"], horizon=10)
        labels, hurdle = assign_diagnostic_labels(
            df_target["future_return"],
            df_target["atr_pct"],
            theta_min=theta_min,
            alpha=1.0,
        )
        df_target["target"] = labels
        df_target["hurdle"] = hurdle

        valid = df_target[df_target["target"] >= 0].copy()
        rets = valid["future_return"]
        hurdles = valid["hurdle"]

        counts = valid["target"].value_counts()
        buy_c = int(counts.get(2, 0))
        hold_c = int(counts.get(1, 0))
        sell_c = int(counts.get(0, 0))
        tot = len(valid)

        buy_p = float(buy_c / tot) if tot else 0.0
        hold_p = float(hold_c / tot) if tot else 0.0
        sell_p = float(sell_c / tot) if tot else 0.0
        entropy = compute_shannon_entropy([buy_p, hold_p, sell_p])
        actionable_p = buy_p + sell_p

        # Check bound fraction where hurdle equals theta_min within 1e-6
        bound_count = int(np.sum(np.isclose(hurdles.values, theta_min, atol=1e-6)))
        bound_pct = float(bound_count / tot) if tot else 0.0

        rec = TargetDistributionRecord(
            ticker=ticker,
            condition=condition_name,
            theta_min=theta_min,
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
            buy_pct=round(buy_p, 4),
            hold_count=hold_c,
            hold_pct=round(hold_p, 4),
            sell_count=sell_c,
            sell_pct=round(sell_p, 4),
            entropy=round(entropy, 4),
            actionable_rate=round(actionable_p, 4),
            mean_hurdle=round(float(hurdles.mean()), 4),
            median_hurdle=round(float(hurdles.median()), 4),
            min_hurdle=round(float(hurdles.min()), 4),
            max_hurdle=round(float(hurdles.max()), 4),
            hurdle_bound_pct=round(bound_pct, 4),
        )
        return rec, valid

    def run_walk_forward_evaluation(
        self,
        df_valid: pd.DataFrame,
        feature_cols: List[str],
        condition_name: str,
        theta_min: float,
        ticker: str,
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """
        Runs 4-fold expanding purged walk-forward cross validation.
        Returns (fold_records, observation_records).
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
        hurdles = df_valid["hurdle"].values

        fold_results = []
        obs_results = []

        for fold in cv.split(df_valid):
            X_tr, y_tr = X[fold.train_indices], y[fold.train_indices]
            X_te, y_te = X[fold.test_indices], y[fold.test_indices]
            rets_te = future_rets[fold.test_indices]
            hurdles_te = hurdles[fold.test_indices]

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

            # Specific negative-return rates
            buy_mask = (preds_te == 2)
            buy_negative_rate = float(np.mean(rets_te[buy_mask] < 0)) if np.sum(buy_mask) > 0 else 0.0

            sell_mask = (preds_te == 0)
            sell_adverse_rate = float(np.mean(rets_te[sell_mask] > 0)) if np.sum(sell_mask) > 0 else 0.0
            sell_negative_rate = float(np.mean(rets_te[sell_mask] < 0)) if np.sum(sell_mask) > 0 else 0.0

            act_count = int(np.sum(preds_te != 1))
            act_rate = float(act_count / len(y_te)) if len(y_te) else 0.0

            fold_record = {
                "ticker": ticker,
                "condition": condition_name,
                "theta_min": theta_min,
                "fold_id": fold.fold_id,
                "train_count": fold.train_count,
                "calibration_count": fold.calib_count,
                "test_count": fold.test_count,
                "test_start": fold.test_start,
                "test_end": fold.test_end,
                "accuracy": cls_m["accuracy"],
                "balanced_accuracy": cls_m["balanced_accuracy"],
                "macro_f1": cls_m["macro_f1"],
                "buy_precision": cls_m["per_class"]["BUY"]["precision"],
                "buy_recall": cls_m["per_class"]["BUY"]["recall"],
                "sell_precision": cls_m["per_class"]["SELL"]["precision"],
                "sell_recall": cls_m["per_class"]["SELL"]["recall"],
                "hold_precision": cls_m["per_class"]["HOLD"]["precision"],
                "hold_recall": cls_m["per_class"]["HOLD"]["recall"],
                "pred_buy_count": cls_m["per_class"]["BUY"]["predicted_count"],
                "pred_sell_count": cls_m["per_class"]["SELL"]["predicted_count"],
                "pred_hold_count": cls_m["per_class"]["HOLD"]["predicted_count"],
                "log_loss": prob_m["log_loss"],
                "brier_score": prob_m["brier_score"],
                "expected_calibration_error": prob_m["expected_calibration_error"],
                "mean_confidence": prob_m["mean_confidence"],
                "mean_return": float(np.mean(rets_te)),
                "median_return": float(np.median(rets_te)),
                "buy_mean_return": econ_m["BUY"]["mean_return"],
                "sell_mean_return": econ_m["SELL"]["mean_return"],
                "buy_negative_return_rate": round(buy_negative_rate, 4),
                "sell_adverse_return_rate": round(sell_adverse_rate, 4),
                "sell_negative_return_rate": round(sell_negative_rate, 4),
                "actionable_rate": round(act_rate, 4),
            }
            fold_results.append(fold_record)

            # Record sample-level observation rows for clustered paired bootstrap
            for i, idx in enumerate(fold.test_indices):
                market_date = str(df_valid.index[idx])[:10]
                obs_results.append({
                    "ticker": ticker,
                    "market_date": market_date,
                    "fold_id": fold.fold_id,
                    "condition": condition_name,
                    "theta_min": theta_min,
                    "actual_return": float(rets_te[i]),
                    "hurdle": float(hurdles_te[i]),
                    "y_true": int(y_te[i]),
                    "y_pred": int(preds_te[i]),
                    "is_correct": int(y_te[i] == preds_te[i]),
                    "p_sell": float(probs_te[i, 0]),
                    "p_hold": float(probs_te[i, 1]),
                    "p_buy": float(probs_te[i, 2]),
                    "confidence": float(np.max(probs_te[i])),
                })

        return fold_results, obs_results

    def execute(self, tickers: Optional[List[str]] = None) -> Dict[str, Any]:
        """
        Executes EXP-1B target hurdle sensitivity diagnostic across specified tickers.
        """
        tickers_to_run = tickers or (SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS)
        logger.info(f"Executing EXP-1B for {len(tickers_to_run)} tickers: {tickers_to_run}")

        target_stats_list: List[TargetDistributionRecord] = []
        all_fold_records: List[Dict[str, Any]] = []
        all_obs_records: List[Dict[str, Any]] = []
        ticker_summary_list: List[Dict[str, Any]] = []

        config_obj = ExperimentConfig(
            experiment_id="EXP-1B",
            description="Target Hurdle Sensitivity Diagnostic: theta_min in {1.00%, 1.25%, 1.50%} under canonical H=10.",
            target_horizon=10,
            theta_min=0.0100,  # Baseline specification; experimental variations are tracked explicitly
            alpha=1.0,
            weighting_strategy="uniform",
            calibration_method="none",
            feature_variant="canonical_v1",
            random_seed=self.random_seed,
        )
        config_hash = compute_config_hash(config_obj)

        for ticker in tickers_to_run:
            logger.info(f"Processing ticker: {ticker}")
            raw_data = self.load_ticker_data(ticker)

            feature_cols = [c for c in raw_data.columns if c not in ["target", "close", "future_return", "hurdle"]]

            for cond_name, theta_val in THETA_CONDITIONS.items():
                stat, df_labeled = self.compute_target_stats(
                    raw_data, ticker=ticker, condition_name=cond_name, theta_min=theta_val
                )
                target_stats_list.append(stat)

                folds, obs = self.run_walk_forward_evaluation(
                    df_labeled, feature_cols, cond_name, theta_val, ticker
                )
                all_fold_records.extend(folds)
                all_obs_records.extend(obs)

                df_f = pd.DataFrame(folds)
                summary = {
                    "ticker": ticker,
                    "scope_group": "primary" if ticker in SCOPE_TICKERS else "extended",
                    "condition": cond_name,
                    "theta_min": theta_val,
                    "macro_f1_mean": float(df_f["macro_f1"].mean()),
                    "macro_f1_std": float(df_f["macro_f1"].std()),
                    "balanced_acc_mean": float(df_f["balanced_accuracy"].mean()),
                    "balanced_acc_std": float(df_f["balanced_accuracy"].std()),
                    "accuracy_mean": float(df_f["accuracy"].mean()),
                    "buy_precision_mean": float(df_f["buy_precision"].mean()),
                    "buy_recall_mean": float(df_f["buy_recall"].mean()),
                    "sell_precision_mean": float(df_f["sell_precision"].mean()),
                    "sell_recall_mean": float(df_f["sell_recall"].mean()),
                    "hold_precision_mean": float(df_f["hold_precision"].mean()),
                    "hold_recall_mean": float(df_f["hold_recall"].mean()),
                    "mean_return_mean": float(df_f["mean_return"].mean()),
                    "buy_mean_return_mean": float(df_f["buy_mean_return"].mean()),
                    "sell_mean_return_mean": float(df_f["sell_mean_return"].mean()),
                    "buy_negative_return_rate_mean": float(df_f["buy_negative_return_rate"].mean()),
                    "sell_adverse_return_rate_mean": float(df_f["sell_adverse_return_rate"].mean()),
                    "actionable_rate_mean": float(df_f["actionable_rate"].mean()),
                    "log_loss_mean": float(df_f["log_loss"].mean()),
                    "brier_score_mean": float(df_f["brier_score"].mean()),
                    "ece_mean": float(df_f["expected_calibration_error"].mean()),
                }
                ticker_summary_list.append(summary)

        # Build Paired Comparison Table across conditions:
        # Pairs:
        # (EXP-1B-B - EXP-1B-A) -> 1.25% vs 1.00%
        # (EXP-1B-C - EXP-1B-A) -> 1.50% vs 1.00%
        # (EXP-1B-C - EXP-1B-B) -> 1.50% vs 1.25%
        paired_diff_list = []
        df_tsum = pd.DataFrame(ticker_summary_list)

        comparisons = [
            ("EXP-1B-B", "EXP-1B-A", "1.25% - 1.00%"),
            ("EXP-1B-C", "EXP-1B-A", "1.50% - 1.00%"),
            ("EXP-1B-C", "EXP-1B-B", "1.50% - 1.25%"),
        ]

        for chal, inc, pair_name in comparisons:
            for ticker in tickers_to_run:
                sub_chal = df_tsum[(df_tsum["ticker"] == ticker) & (df_tsum["condition"] == chal)].iloc[0]
                sub_inc = df_tsum[(df_tsum["ticker"] == ticker) & (df_tsum["condition"] == inc)].iloc[0]

                paired_diff_list.append({
                    "ticker": ticker,
                    "scope_group": sub_chal["scope_group"],
                    "comparison": pair_name,
                    "challenger_condition": chal,
                    "baseline_condition": inc,
                    "delta_macro_f1": round(float(sub_chal["macro_f1_mean"] - sub_inc["macro_f1_mean"]), 4),
                    "delta_balanced_accuracy": round(float(sub_chal["balanced_acc_mean"] - sub_inc["balanced_acc_mean"]), 4),
                    "delta_accuracy": round(float(sub_chal["accuracy_mean"] - sub_inc["accuracy_mean"]), 4),
                    "delta_buy_precision": round(float(sub_chal["buy_precision_mean"] - sub_inc["buy_precision_mean"]), 4),
                    "delta_buy_recall": round(float(sub_chal["buy_recall_mean"] - sub_inc["buy_recall_mean"]), 4),
                    "delta_sell_precision": round(float(sub_chal["sell_precision_mean"] - sub_inc["sell_precision_mean"]), 4),
                    "delta_sell_recall": round(float(sub_chal["sell_recall_mean"] - sub_inc["sell_recall_mean"]), 4),
                    "delta_actionable_rate": round(float(sub_chal["actionable_rate_mean"] - sub_inc["actionable_rate_mean"]), 4),
                    "delta_mean_return": round(float(sub_chal["mean_return_mean"] - sub_inc["mean_return_mean"]), 4),
                    "delta_buy_mean_return": round(float(sub_chal["buy_mean_return_mean"] - sub_inc["buy_mean_return_mean"]), 4),
                    "delta_sell_mean_return": round(float(sub_chal["sell_mean_return_mean"] - sub_inc["sell_mean_return_mean"]), 4),
                    "delta_log_loss": round(float(sub_chal["log_loss_mean"] - sub_inc["log_loss_mean"]), 4),
                    "delta_brier_score": round(float(sub_chal["brier_score_mean"] - sub_inc["brier_score_mean"]), 4),
                    "delta_ece": round(float(sub_chal["ece_mean"] - sub_inc["ece_mean"]), 4),
                })

        # Paired Clustered Bootstrap on Out-Of-Time Observations
        # Resamples by market_date cluster (N=2000)
        df_obs = pd.DataFrame(all_obs_records)
        bootstrap_results = []

        # Pivot observations to align pairs: (market_date, ticker, fold_id)
        pivot_correct = df_obs.pivot(
            index=["ticker", "market_date", "fold_id"],
            columns="condition",
            values="is_correct"
        ).reset_index()

        for chal, inc, pair_name in comparisons:
            if chal in pivot_correct.columns and inc in pivot_correct.columns:
                pair_df = pivot_correct[["ticker", "market_date", "fold_id", chal, inc]].dropna().copy()
                boot = paired_clustered_bootstrap(
                    df=pair_df,
                    incumbent_correct_col=inc,
                    challenger_correct_col=chal,
                    cluster_col="market_date",
                    n_bootstrap=2000,
                    ci_level=0.95,
                    random_seed=self.random_seed,
                )
                bootstrap_results.append({
                    "comparison": pair_name,
                    "challenger": chal,
                    "baseline": inc,
                    "metric": "accuracy_delta",
                    "point_estimate": boot["point_estimate"],
                    "lower_ci_95": boot["lower_ci"],
                    "upper_ci_95": boot["upper_ci"],
                    "p_value_two_sided": boot["p_value_two_sided"],
                    "n_clusters": boot["n_clusters"],
                    "n_bootstrap": boot["n_bootstrap"],
                    "statistically_superior": boot["statistically_superior"],
                })

        # Persist structured outputs to output_dir
        df_targets = pd.DataFrame([asdict(s) for s in target_stats_list])
        df_targets.to_csv(self.output_dir / "target_distribution.csv", index=False)

        df_folds = pd.DataFrame(all_fold_records)
        df_folds.to_csv(self.output_dir / "fold_metrics.csv", index=False)

        df_ticker_metrics = pd.DataFrame(ticker_summary_list)
        df_ticker_metrics.to_csv(self.output_dir / "ticker_metrics.csv", index=False)

        df_paired = pd.DataFrame(paired_diff_list)
        df_paired.to_csv(self.output_dir / "paired_comparison.csv", index=False)

        df_boot = pd.DataFrame(bootstrap_results)
        df_boot.to_csv(self.output_dir / "bootstrap_significance.csv", index=False)

        # Build provenance document
        provenance = {
            "experiment_id": "EXP-1B",
            "experiment_name": "Target Hurdle Sensitivity Diagnostic",
            "config_hash": config_hash,
            "git_commit": "eae3c1bd5fa735cede2699a167a35bfec5bb095a",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scope_tickers": SCOPE_TICKERS,
            "additional_override_tickers": ADDITIONAL_OVERRIDE_TICKERS,
            "theta_conditions": THETA_CONDITIONS,
            "canonical_horizon": 10,
            "alpha": 1.0,
            "random_seed": self.random_seed,
            "model_architecture": "XGBClassifier(max_depth=4, lr=0.05, n_est=150, subsample=0.8, colsample=0.8, min_child_weight=8)",
            "validation_scheme": "PurgedWalkForwardCV(n_splits=4, purge=10, calib=60, test=60)",
            "bootstrap_methodology": "Paired clustered bootstrap on out-of-time test predictions, clustered by market_date, 2000 resamples",
        }
        with open(self.output_dir / "exp_1b_provenance.json", "w") as f:
            json.dump(provenance, f, indent=2)

        with open(self.output_dir / "exp_1b_config.json", "w") as f:
            json.dump(asdict(config_obj), f, indent=2)

        summary_results = {
            "experiment_id": "EXP-1B",
            "config_hash": config_hash,
            "total_tickers_evaluated": len(tickers_to_run),
            "primary_scope_tickers": len(SCOPE_TICKERS),
            "extended_scope_tickers": len(ADDITIONAL_OVERRIDE_TICKERS),
            "bootstrap_significance": bootstrap_results,
            "paired_deltas": paired_diff_list,
        }
        with open(self.output_dir / "exp_1b_results.json", "w") as f:
            json.dump(summary_results, f, indent=2)

        logger.info(f"EXP-1B completed successfully. Results saved to {self.output_dir}")
        return {
            "provenance": provenance,
            "summary": summary_results,
            "target_stats": df_targets,
            "fold_metrics": df_folds,
            "ticker_metrics": df_ticker_metrics,
            "paired_deltas": df_paired,
            "bootstrap_results": df_boot,
        }
