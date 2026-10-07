"""
src.ml.training.diagnostics_exp2
EXP-2: Class Weighting Strategy Comparison Diagnostic Engine.

Compares:
  - EXP-2-UNI: Uniform / unweighted cross-entropy loss
  - EXP-2-INV: Exact normalized inverse-frequency sample weighting
  - EXP-2-SQRT: Square-root smoothed inverse-frequency sample weighting
under canonical H=10 horizon and theta_min=1.00% across target distributions,
fold stability, class recall/precision, confidence behavior, and out-of-time economic returns.
Strictly isolated from production.
"""

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple

import numpy as np
import pandas as pd
from pymongo import MongoClient
from xgboost import XGBClassifier

from src.ml.training.validation import PurgedWalkForwardCV
from src.ml.training.weighting import (
    compute_inverse_frequency_weights,
    compute_sqrt_inverse_frequency_weights,
    WeightingStrategy,
)
from src.ml.training.metrics import (
    compute_classification_metrics,
    compute_probability_metrics,
    compute_economic_metrics,
    paired_clustered_bootstrap,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig

logger = logging.getLogger(__name__)

# Primary scope (7 tickers) from EXP-1A and EXP-1B
SCOPE_TICKERS = [
    "INFY.NS",
    "TCS.NS",
    "WIPRO.NS",
    "HCLTECH.NS",
    "TECHM.NS",
    "NESTLEIND.NS",
    "HINDUNILVR.NS",
]

# Extended diagnostic scope (4 tickers)
ADDITIONAL_OVERRIDE_TICKERS = [
    "NTPC.NS",
    "POWERGRID.NS",
    "BAJAJFINSV.NS",
    "SBIN.NS",
]

WEIGHTING_CONDITIONS = {
    "EXP-2-UNI": "uniform",
    "EXP-2-INV": "inverse_frequency",
    "EXP-2-SQRT": "sqrt_inverse_frequency",
}


def compute_forward_return(close_series: pd.Series, horizon: int = 10) -> pd.Series:
    """Computes forward return R(t, H) = C(t+H) / C(t) - 1. Enforces H=10."""
    if horizon != 10:
        raise ValueError(f"EXP-2 strictly locks horizon to 10 sessions. Got: {horizon}")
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
    Assigns three-class labels using locked dynamic ATR hurdle:
      theta = max(alpha * atr_pct, theta_min)
      BUY  = 2  if return >  theta
      SELL = 0  if return < -theta
      HOLD = 1  otherwise
    """
    hurdle = np.maximum(alpha * atr_pct, theta_min)
    labels = pd.Series(1, index=returns.index, dtype=int)
    labels[returns > hurdle] = 2
    labels[returns < -hurdle] = 0
    labels[returns.isna()] = -1
    return labels, hurdle


def compute_shannon_entropy(proportions: List[float]) -> float:
    """Shannon entropy in bits for discrete class probabilities."""
    ent = 0.0
    for p in proportions:
        if p > 0.0:
            ent -= p * np.log2(p)
    return float(ent)


def compute_kl_divergence(p: np.ndarray, q: np.ndarray, eps: float = 1e-12) -> float:
    """KL divergence D_KL(P || Q) in bits."""
    p = np.clip(p, eps, 1.0)
    q = np.clip(q, eps, 1.0)
    p = p / p.sum()
    q = q / q.sum()
    return float(np.sum(p * np.log2(p / q)))


@dataclass
class FoldWeightRecord:
    ticker: str
    condition: str
    fold_id: int
    train_count: int
    train_buy_count: int
    train_hold_count: int
    train_sell_count: int
    train_buy_pct: float
    train_hold_pct: float
    train_sell_pct: float
    buy_weight: float
    hold_weight: float
    sell_weight: float
    mean_sample_weight: float


class Exp2DiagnosticEngine:
    """
    Executes the EXP-2 Class Weighting Strategy Comparison experiment.
    Evaluates UNI vs INV vs SQRT under locked H=10 and theta_min=1.00%.
    Operates in strictly read-only mode on MongoDB and saved features.
    """

    def __init__(
        self,
        mongo_uri: str,
        features_dir: Path = Path("saved_features"),
        output_dir: Path = Path("saved_experiments/exp_2"),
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
        """Loads feature dataset from saved_features and joins MongoDB close prices."""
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

    def compute_fold_sample_weights(
        self,
        y_train: np.ndarray,
        strategy: str,
    ) -> Tuple[np.ndarray, Dict[str, float]]:
        """
        Calculates sample weights strictly from training fold labels.
        Returns (sample_weights_array, class_weight_dict).
        """
        n_total = len(y_train)
        counts = np.bincount(y_train, minlength=3)
        buy_c, hold_c, sell_c = int(counts[2]), int(counts[1]), int(counts[0])

        if strategy == "uniform":
            weights = np.ones(n_total, dtype=float)
            class_weights = {"BUY": 1.0, "HOLD": 1.0, "SELL": 1.0}
        elif strategy == "inverse_frequency":
            weights = compute_inverse_frequency_weights(y_train, num_classes=3, normalize=True)
            w_buy = float(weights[y_train == 2][0]) if buy_c > 0 else 0.0
            w_hold = float(weights[y_train == 1][0]) if hold_c > 0 else 0.0
            w_sell = float(weights[y_train == 0][0]) if sell_c > 0 else 0.0
            class_weights = {"BUY": w_buy, "HOLD": w_hold, "SELL": w_sell}
        elif strategy == "sqrt_inverse_frequency":
            weights = compute_sqrt_inverse_frequency_weights(y_train, num_classes=3, normalize=True)
            w_buy = float(weights[y_train == 2][0]) if buy_c > 0 else 0.0
            w_hold = float(weights[y_train == 1][0]) if hold_c > 0 else 0.0
            w_sell = float(weights[y_train == 0][0]) if sell_c > 0 else 0.0
            class_weights = {"BUY": w_buy, "HOLD": w_hold, "SELL": w_sell}
        else:
            raise ValueError(f"Unknown strategy: {strategy}")

        return weights, class_weights

    def run_walk_forward_evaluation(
        self,
        df_valid: pd.DataFrame,
        feature_cols: List[str],
        condition_name: str,
        strategy: str,
        ticker: str,
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[FoldWeightRecord]]:
        """
        Runs 4-fold expanding purged walk-forward CV under the given weighting strategy.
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
        obs_results = []
        weight_records = []

        for fold in cv.split(df_valid):
            X_tr, y_tr = X[fold.train_indices], y[fold.train_indices]
            X_te, y_te = X[fold.test_indices], y[fold.test_indices]
            rets_te = future_rets[fold.test_indices]

            # Compute sample weights inside training fold ONLY
            sample_weights, class_weights_dict = self.compute_fold_sample_weights(y_tr, strategy)

            tr_counts = np.bincount(y_tr, minlength=3)
            weight_rec = FoldWeightRecord(
                ticker=ticker,
                condition=condition_name,
                fold_id=fold.fold_id,
                train_count=len(y_tr),
                train_buy_count=int(tr_counts[2]),
                train_hold_count=int(tr_counts[1]),
                train_sell_count=int(tr_counts[0]),
                train_buy_pct=round(float(tr_counts[2] / len(y_tr)), 4),
                train_hold_pct=round(float(tr_counts[1] / len(y_tr)), 4),
                train_sell_pct=round(float(tr_counts[0] / len(y_tr)), 4),
                buy_weight=round(class_weights_dict["BUY"], 4),
                hold_weight=round(class_weights_dict["HOLD"], 4),
                sell_weight=round(class_weights_dict["SELL"], 4),
                mean_sample_weight=round(float(sample_weights.mean()), 4),
            )
            weight_records.append(weight_rec)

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
            clf.fit(X_tr, y_tr, sample_weight=sample_weights)

            probs_te = clf.predict_proba(X_te)
            preds_te = np.argmax(probs_te, axis=1)

            cls_m = compute_classification_metrics(y_te, preds_te, num_classes=3)
            prob_m = compute_probability_metrics(y_te, probs_te)
            econ_m = compute_economic_metrics(preds_te, rets_te)

            # Prediction distribution
            pred_counts = np.bincount(preds_te, minlength=3)
            n_te = len(preds_te)
            p_buy_pct = float(pred_counts[2] / n_te) if n_te else 0.0
            p_hold_pct = float(pred_counts[1] / n_te) if n_te else 0.0
            p_sell_pct = float(pred_counts[0] / n_te) if n_te else 0.0
            pred_entropy = compute_shannon_entropy([p_buy_pct, p_hold_pct, p_sell_pct])

            # Actual distribution in test fold
            true_counts = np.bincount(y_te, minlength=3)
            t_buy_pct = float(true_counts[2] / n_te) if n_te else 0.0
            t_hold_pct = float(true_counts[1] / n_te) if n_te else 0.0
            t_sell_pct = float(true_counts[0] / n_te) if n_te else 0.0
            kl_div = compute_kl_divergence(
                np.array([p_sell_pct, p_hold_pct, p_buy_pct]),
                np.array([t_sell_pct, t_hold_pct, t_buy_pct])
            )

            # Economic loss rates
            buy_mask = (preds_te == 2)
            buy_loss_rate = float(np.mean(rets_te[buy_mask] < 0)) if np.sum(buy_mask) > 0 else 0.0

            sell_mask = (preds_te == 0)
            sell_adverse_rate = float(np.mean(rets_te[sell_mask] > 0)) if np.sum(sell_mask) > 0 else 0.0
            sell_negative_rate = float(np.mean(rets_te[sell_mask] < 0)) if np.sum(sell_mask) > 0 else 0.0

            act_rate = float((pred_counts[2] + pred_counts[0]) / n_te) if n_te else 0.0

            # Confidence by class
            confidences = np.max(probs_te, axis=1)
            buy_conf = float(np.mean(confidences[buy_mask])) if np.sum(buy_mask) > 0 else 0.0
            hold_conf = float(np.mean(confidences[preds_te == 1])) if np.sum(preds_te == 1) > 0 else 0.0
            sell_conf = float(np.mean(confidences[sell_mask])) if np.sum(sell_mask) > 0 else 0.0

            fold_record = {
                "ticker": ticker,
                "condition": condition_name,
                "strategy": strategy,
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
                "buy_f1": cls_m["per_class"]["BUY"]["f1"],
                "sell_precision": cls_m["per_class"]["SELL"]["precision"],
                "sell_recall": cls_m["per_class"]["SELL"]["recall"],
                "sell_f1": cls_m["per_class"]["SELL"]["f1"],
                "hold_precision": cls_m["per_class"]["HOLD"]["precision"],
                "hold_recall": cls_m["per_class"]["HOLD"]["recall"],
                "hold_f1": cls_m["per_class"]["HOLD"]["f1"],
                "pred_buy_count": int(pred_counts[2]),
                "pred_hold_count": int(pred_counts[1]),
                "pred_sell_count": int(pred_counts[0]),
                "pred_buy_pct": round(p_buy_pct, 4),
                "pred_hold_pct": round(p_hold_pct, 4),
                "pred_sell_pct": round(p_sell_pct, 4),
                "pred_entropy": round(pred_entropy, 4),
                "kl_divergence": round(kl_div, 4),
                "actionable_rate": round(act_rate, 4),
                "log_loss": prob_m["log_loss"],
                "brier_score": prob_m["brier_score"],
                "expected_calibration_error": prob_m["expected_calibration_error"],
                "mean_confidence": prob_m["mean_confidence"],
                "median_confidence": round(float(np.median(confidences)), 4),
                "buy_confidence": round(buy_conf, 4),
                "hold_confidence": round(hold_conf, 4),
                "sell_confidence": round(sell_conf, 4),
                "mean_return": float(np.mean(rets_te)),
                "median_return": float(np.median(rets_te)),
                "buy_mean_return": econ_m["BUY"]["mean_return"],
                "sell_mean_return": econ_m["SELL"]["mean_return"],
                "buy_loss_rate": round(buy_loss_rate, 4),
                "sell_adverse_rate": round(sell_adverse_rate, 4),
                "sell_negative_return_rate": round(sell_negative_rate, 4),
            }
            fold_results.append(fold_record)

            for i, idx in enumerate(fold.test_indices):
                market_date = str(df_valid.index[idx])[:10]
                obs_results.append({
                    "ticker": ticker,
                    "market_date": market_date,
                    "fold_id": fold.fold_id,
                    "condition": condition_name,
                    "strategy": strategy,
                    "actual_return": float(rets_te[i]),
                    "y_true": int(y_te[i]),
                    "y_pred": int(preds_te[i]),
                    "is_correct": int(y_te[i] == preds_te[i]),
                    "confidence": float(np.max(probs_te[i])),
                    "p_sell": float(probs_te[i, 0]),
                    "p_hold": float(probs_te[i, 1]),
                    "p_buy": float(probs_te[i, 2]),
                })

        return fold_results, obs_results, weight_records

    def execute(self, tickers: Optional[List[str]] = None) -> Dict[str, Any]:
        """Executes EXP-2 class weighting strategy experiment across specified tickers."""
        tickers_to_run = tickers or (SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS)
        logger.info(f"Executing EXP-2 for {len(tickers_to_run)} tickers: {tickers_to_run}")

        all_fold_records: List[Dict[str, Any]] = []
        all_obs_records: List[Dict[str, Any]] = []
        all_weight_records: List[FoldWeightRecord] = []
        ticker_summary_list: List[Dict[str, Any]] = []
        target_check_records = []

        config_obj = ExperimentConfig(
            experiment_id="EXP-2",
            description="Class Weighting Strategy Comparison: UNI vs INV vs SQRT under locked H=10 and theta_min=1.00%.",
            target_horizon=10,
            theta_min=0.0100,
            alpha=1.0,
            weighting_strategy="multi_condition_comparison",
            calibration_method="none",
            feature_variant="canonical_v1",
            random_seed=self.random_seed,
        )
        config_hash = compute_config_hash(config_obj)

        for ticker in tickers_to_run:
            logger.info(f"Processing ticker: {ticker}")
            raw_data = self.load_ticker_data(ticker)

            feature_cols = [c for c in raw_data.columns if c not in ["target", "close", "future_return", "hurdle"]]

            # Compute frozen target labels once
            raw_data["future_return"] = compute_forward_return(raw_data["close"], horizon=10)
            labels, hurdle = assign_diagnostic_labels(
                raw_data["future_return"],
                raw_data["atr_pct"],
                theta_min=0.0100,
                alpha=1.0,
            )
            raw_data["target"] = labels
            raw_data["hurdle"] = hurdle
            df_valid = raw_data[raw_data["target"] >= 0].copy()

            # Verify target distribution
            tc = df_valid["target"].value_counts()
            tot = len(df_valid)
            target_check_records.append({
                "ticker": ticker,
                "scope_group": "primary" if ticker in SCOPE_TICKERS else "extended",
                "sample_count": tot,
                "buy_count": int(tc.get(2, 0)),
                "hold_count": int(tc.get(1, 0)),
                "sell_count": int(tc.get(0, 0)),
                "buy_pct": round(float(tc.get(2, 0) / tot), 4),
                "hold_pct": round(float(tc.get(1, 0) / tot), 4),
                "sell_pct": round(float(tc.get(0, 0) / tot), 4),
            })

            # Run 3 weighting conditions on identical dataset and folds
            for cond_name, strat in WEIGHTING_CONDITIONS.items():
                folds, obs, w_recs = self.run_walk_forward_evaluation(
                    df_valid, feature_cols, cond_name, strat, ticker
                )
                all_fold_records.extend(folds)
                all_obs_records.extend(obs)
                all_weight_records.extend(w_recs)

                df_f = pd.DataFrame(folds)
                ticker_summary_list.append({
                    "ticker": ticker,
                    "scope_group": "primary" if ticker in SCOPE_TICKERS else "extended",
                    "condition": cond_name,
                    "strategy": strat,
                    "macro_f1_mean": round(float(df_f["macro_f1"].mean()), 4),
                    "macro_f1_std": round(float(df_f["macro_f1"].std()), 4),
                    "balanced_acc_mean": round(float(df_f["balanced_accuracy"].mean()), 4),
                    "balanced_acc_std": round(float(df_f["balanced_accuracy"].std()), 4),
                    "accuracy_mean": round(float(df_f["accuracy"].mean()), 4),
                    "buy_precision_mean": round(float(df_f["buy_precision"].mean()), 4),
                    "buy_recall_mean": round(float(df_f["buy_recall"].mean()), 4),
                    "buy_f1_mean": round(float(df_f["buy_f1"].mean()), 4),
                    "sell_precision_mean": round(float(df_f["sell_precision"].mean()), 4),
                    "sell_recall_mean": round(float(df_f["sell_recall"].mean()), 4),
                    "sell_f1_mean": round(float(df_f["sell_f1"].mean()), 4),
                    "hold_precision_mean": round(float(df_f["hold_precision"].mean()), 4),
                    "hold_recall_mean": round(float(df_f["hold_recall"].mean()), 4),
                    "hold_f1_mean": round(float(df_f["hold_f1"].mean()), 4),
                    "pred_buy_pct_mean": round(float(df_f["pred_buy_pct"].mean()), 4),
                    "pred_hold_pct_mean": round(float(df_f["pred_hold_pct"].mean()), 4),
                    "pred_sell_pct_mean": round(float(df_f["pred_sell_pct"].mean()), 4),
                    "actionable_rate_mean": round(float(df_f["actionable_rate"].mean()), 4),
                    "pred_entropy_mean": round(float(df_f["pred_entropy"].mean()), 4),
                    "kl_divergence_mean": round(float(df_f["kl_divergence"].mean()), 4),
                    "mean_return_mean": round(float(df_f["mean_return"].mean()), 4),
                    "buy_mean_return_mean": round(float(df_f["buy_mean_return"].mean()), 4),
                    "sell_mean_return_mean": round(float(df_f["sell_mean_return"].mean()), 4),
                    "buy_loss_rate_mean": round(float(df_f["buy_loss_rate"].mean()), 4),
                    "sell_adverse_rate_mean": round(float(df_f["sell_adverse_rate"].mean()), 4),
                    "log_loss_mean": round(float(df_f["log_loss"].mean()), 4),
                    "brier_score_mean": round(float(df_f["brier_score"].mean()), 4),
                    "ece_mean": round(float(df_f["expected_calibration_error"].mean()), 4),
                    "mean_confidence_mean": round(float(df_f["mean_confidence"].mean()), 4),
                })

        # Paired Comparisons:
        # INV - UNI, SQRT - UNI, INV - SQRT
        paired_diff_list = []
        df_tsum = pd.DataFrame(ticker_summary_list)

        comparisons = [
            ("EXP-2-INV", "EXP-2-UNI", "INV - UNI"),
            ("EXP-2-SQRT", "EXP-2-UNI", "SQRT - UNI"),
            ("EXP-2-INV", "EXP-2-SQRT", "INV - SQRT"),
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
                    "delta_buy_f1": round(float(sub_chal["buy_f1_mean"] - sub_inc["buy_f1_mean"]), 4),
                    "delta_sell_precision": round(float(sub_chal["sell_precision_mean"] - sub_inc["sell_precision_mean"]), 4),
                    "delta_sell_recall": round(float(sub_chal["sell_recall_mean"] - sub_inc["sell_recall_mean"]), 4),
                    "delta_sell_f1": round(float(sub_chal["sell_f1_mean"] - sub_inc["sell_f1_mean"]), 4),
                    "delta_hold_recall": round(float(sub_chal["hold_recall_mean"] - sub_inc["hold_recall_mean"]), 4),
                    "delta_actionable_rate": round(float(sub_chal["actionable_rate_mean"] - sub_inc["actionable_rate_mean"]), 4),
                    "delta_pred_entropy": round(float(sub_chal["pred_entropy_mean"] - sub_inc["pred_entropy_mean"]), 4),
                    "delta_buy_mean_return": round(float(sub_chal["buy_mean_return_mean"] - sub_inc["buy_mean_return_mean"]), 4),
                    "delta_sell_mean_return": round(float(sub_chal["sell_mean_return_mean"] - sub_inc["sell_mean_return_mean"]), 4),
                    "delta_buy_loss_rate": round(float(sub_chal["buy_loss_rate_mean"] - sub_inc["buy_loss_rate_mean"]), 4),
                    "delta_sell_adverse_rate": round(float(sub_chal["sell_adverse_rate_mean"] - sub_inc["sell_adverse_rate_mean"]), 4),
                    "delta_log_loss": round(float(sub_chal["log_loss_mean"] - sub_inc["log_loss_mean"]), 4),
                    "delta_brier_score": round(float(sub_chal["brier_score_mean"] - sub_inc["brier_score_mean"]), 4),
                    "delta_ece": round(float(sub_chal["ece_mean"] - sub_inc["ece_mean"]), 4),
                })

        # Paired Clustered Bootstrap on Out-Of-Time Observations (cluster = market_date, N=2000)
        df_obs = pd.DataFrame(all_obs_records)
        bootstrap_results = []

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

        # Persist structured artifacts
        df_target_check = pd.DataFrame(target_check_records)
        df_target_check.to_csv(self.output_dir / "target_distribution.csv", index=False)

        df_weights = pd.DataFrame([asdict(w) for w in all_weight_records])
        df_weights.to_csv(self.output_dir / "weight_diagnostics.csv", index=False)

        df_folds = pd.DataFrame(all_fold_records)
        df_folds.to_csv(self.output_dir / "fold_metrics.csv", index=False)

        df_ticker_metrics = pd.DataFrame(ticker_summary_list)
        df_ticker_metrics.to_csv(self.output_dir / "ticker_metrics.csv", index=False)

        df_paired = pd.DataFrame(paired_diff_list)
        df_paired.to_csv(self.output_dir / "paired_comparison.csv", index=False)

        df_boot = pd.DataFrame(bootstrap_results)
        df_boot.to_csv(self.output_dir / "bootstrap_significance.csv", index=False)

        provenance = {
            "experiment_id": "EXP-2",
            "experiment_name": "Class Weighting Strategy Comparison",
            "config_hash": config_hash,
            "git_commit": "eae3c1bd5fa735cede2699a167a35bfec5bb095a",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scope_tickers": SCOPE_TICKERS,
            "additional_override_tickers": ADDITIONAL_OVERRIDE_TICKERS,
            "weighting_conditions": WEIGHTING_CONDITIONS,
            "canonical_horizon": 10,
            "theta_min": 0.0100,
            "alpha": 1.0,
            "random_seed": self.random_seed,
            "model_architecture": "XGBClassifier(max_depth=4, lr=0.05, n_est=150, subsample=0.8, colsample=0.8, min_child_weight=8)",
            "validation_scheme": "PurgedWalkForwardCV(n_splits=4, purge=10, calib=60, test=60)",
            "weight_computation": "In-fold training labels only; normalized so mean(sample_weight) == 1.0",
            "bootstrap_methodology": "Paired clustered bootstrap on out-of-time test predictions, clustered by market_date, 2000 resamples",
        }
        with open(self.output_dir / "exp_2_provenance.json", "w") as f:
            json.dump(provenance, f, indent=2)

        with open(self.output_dir / "exp_2_config.json", "w") as f:
            json.dump(asdict(config_obj), f, indent=2)

        summary_results = {
            "experiment_id": "EXP-2",
            "config_hash": config_hash,
            "total_tickers_evaluated": len(tickers_to_run),
            "primary_scope_tickers": len(SCOPE_TICKERS),
            "extended_scope_tickers": len(ADDITIONAL_OVERRIDE_TICKERS),
            "bootstrap_significance": bootstrap_results,
            "paired_deltas": paired_diff_list,
        }
        with open(self.output_dir / "exp_2_results.json", "w") as f:
            json.dump(summary_results, f, indent=2)

        logger.info(f"EXP-2 completed successfully. Results saved to {self.output_dir}")
        return {
            "provenance": provenance,
            "summary": summary_results,
            "target_check": df_target_check,
            "weight_records": df_weights,
            "fold_metrics": df_folds,
            "ticker_metrics": df_ticker_metrics,
            "paired_deltas": df_paired,
            "bootstrap_results": df_boot,
        }
