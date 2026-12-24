"""
src.ml.training.diagnostics_exp3
EXP-3: Post-Hoc Probability Calibration Diagnostic Engine.

Compares:
  - EXP-3-RAW: Raw uncalibrated softmax probabilities (Control)
  - EXP-3-SIGMOID: One-vs-Rest Platt Sigmoid calibration with vector normalization
  - EXP-3-TEMP: Multiclass Temperature Scaling
under locked H=10 horizon, theta_min=1.00%, alpha=1.0, and SQRT inverse-frequency weighting
across calibration metrics (ECE, Brier, Log Loss), confidence reliability, classification
preservation (argmax shifts), fold stability, and out-of-time economic returns.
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
from src.ml.training.weighting import compute_sqrt_inverse_frequency_weights
from src.ml.training.calibration import (
    PlattSigmoidCalibrator,
    TemperatureScalingCalibrator,
    UncalibratedWrapper,
)
from src.ml.training.metrics import (
    compute_classification_metrics,
    compute_probability_metrics,
    compute_economic_metrics,
    compute_expected_calibration_error,
    paired_clustered_bootstrap,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig

logger = logging.getLogger(__name__)

# Primary scope (7 tickers) from EXP-1A, EXP-1B, and EXP-2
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

CALIBRATION_CONDITIONS = {
    "EXP-3-RAW": "none",
    "EXP-3-SIGMOID": "platt_sigmoid",
    "EXP-3-TEMP": "temperature_scaling",
}


def compute_forward_return(close_series: pd.Series, horizon: int = 10) -> pd.Series:
    """Computes forward return R(t, H) = C(t+H) / C(t) - 1. Enforces H=10."""
    if horizon != 10:
        raise ValueError(f"EXP-3 strictly locks horizon to 10 sessions. Got: {horizon}")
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


def compute_ovr_binary_ece(y_true: np.ndarray, probs: np.ndarray, target_class: int, n_bins: int = 10) -> float:
    """Computes One-vs-Rest binary ECE for a specific target class."""
    y_binary = (y_true == target_class).astype(float)
    p_k = probs[:, target_class]
    bin_boundaries = np.linspace(0.0, 1.0, n_bins + 1)
    ece = 0.0
    n = len(y_binary)
    if n == 0:
        return 0.0
    for i in range(n_bins):
        mask = (p_k > bin_boundaries[i]) & (p_k <= bin_boundaries[i + 1])
        if np.sum(mask) > 0:
            bin_acc = np.mean(y_binary[mask])
            bin_conf = np.mean(p_k[mask])
            ece += (np.sum(mask) / n) * np.abs(bin_acc - bin_conf)
    return float(ece)


@dataclass
class CalibrationFoldDiagnostic:
    ticker: str
    fold_id: int
    condition: str
    method: str
    temperature: Optional[float]
    sigmoid_coeffs: Optional[str]
    calib_count: int
    test_count: int
    calib_log_loss: float
    calib_brier_score: float
    calib_ece: float
    test_log_loss: float
    test_brier_score: float
    test_ece: float
    buy_ece: float
    hold_ece: float
    sell_ece: float
    mean_max_confidence: float
    median_max_confidence: float
    min_prob: float
    max_prob: float
    max_row_sum_err: float


class Exp3DiagnosticEngine:
    """
    Executes the EXP-3 Post-Hoc Probability Calibration Comparison experiment.
    Evaluates RAW vs SIGMOID vs TEMP under locked H=10, theta_min=1.00%, and SQRT weighting.
    Operates in strictly read-only mode on MongoDB and saved features.
    """

    def __init__(
        self,
        mongo_uri: str,
        features_dir: Path = Path("saved_features"),
        output_dir: Path = Path("saved_experiments/exp_3"),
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

    def run_walk_forward_evaluation(
        self,
        df_valid: pd.DataFrame,
        feature_cols: List[str],
        ticker: str,
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[CalibrationFoldDiagnostic], List[Dict[str, Any]]]:
        """
        Runs 4-fold expanding walk-forward cross validation.
        Trains XGBoost with SQRT weighting ONCE per fold, then evaluates RAW, SIGMOID, and TEMP.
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

        fold_records = []
        obs_records = []
        calib_diagnostics = []
        transition_records = []

        for fold in cv.split(df_valid):
            X_tr, y_tr = X[fold.train_indices], y[fold.train_indices]
            X_cal, y_cal = X[fold.calib_indices], y[fold.calib_indices]
            X_te, y_te = X[fold.test_indices], y[fold.test_indices]
            rets_te = future_rets[fold.test_indices]

            # In-fold SQRT sample weighting strictly on training labels
            sample_weights = compute_sqrt_inverse_frequency_weights(y_tr, num_classes=3, normalize=True)

            # Train single authoritative XGBoost model per fold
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

            # Generate raw probabilities on calibration and test windows
            raw_probs_cal = clf.predict_proba(X_cal)
            raw_probs_te = clf.predict_proba(X_te)

            # Fit calibrators strictly on the 60-session calibration window
            # 1. Uncalibrated Wrapper (Pass-through)
            cal_raw = UncalibratedWrapper().fit(raw_probs_cal, y_cal)
            # 2. Platt Sigmoid Calibrator (OvR)
            cal_sig = PlattSigmoidCalibrator().fit(raw_probs_cal, y_cal)
            # 3. Temperature Scaling Calibrator
            cal_temp = TemperatureScalingCalibrator().fit(raw_probs_cal, y_cal)

            calibrator_map = {
                "EXP-3-RAW": (cal_raw, "none"),
                "EXP-3-SIGMOID": (cal_sig, "platt_sigmoid"),
                "EXP-3-TEMP": (cal_temp, "temperature_scaling"),
            }

            # Predictions container for argmax transition comparison
            fold_preds = {}

            for cond_name, (calibrator, method_name) in calibrator_map.items():
                # Calibration-window predictions for overfitting audit
                probs_cal_calibrated = calibrator.calibrate(raw_probs_cal)
                prob_m_cal = compute_probability_metrics(y_cal, probs_cal_calibrated)

                # Test-window calibrated predictions
                probs_te_calibrated = calibrator.calibrate(raw_probs_te)

                # Hard probability sanity check
                min_p = float(np.min(probs_te_calibrated))
                max_p = float(np.max(probs_te_calibrated))
                row_sums = probs_te_calibrated.sum(axis=1)
                max_row_sum_err = float(np.max(np.abs(row_sums - 1.0)))

                if min_p < -1e-6 or max_p > 1.0 + 1e-6 or max_row_sum_err > 1e-4:
                    raise ValueError(f"Invalid probability output in {ticker} Fold {fold.fold_id} {cond_name}: min={min_p}, max={max_p}, sum_err={max_row_sum_err}")

                preds_te = np.argmax(probs_te_calibrated, axis=1)
                fold_preds[cond_name] = preds_te

                cls_m = compute_classification_metrics(y_te, preds_te, num_classes=3)
                prob_m_te = compute_probability_metrics(y_te, probs_te_calibrated)
                econ_m = compute_economic_metrics(preds_te, rets_te)

                # Class-wise OvR ECE
                buy_ece = compute_ovr_binary_ece(y_te, probs_te_calibrated, target_class=2)
                hold_ece = compute_ovr_binary_ece(y_te, probs_te_calibrated, target_class=1)
                sell_ece = compute_ovr_binary_ece(y_te, probs_te_calibrated, target_class=0)

                # Economic loss rates
                buy_mask = (preds_te == 2)
                buy_loss_rate = float(np.mean(rets_te[buy_mask] < 0)) if np.sum(buy_mask) > 0 else 0.0

                sell_mask = (preds_te == 0)
                sell_adverse_rate = float(np.mean(rets_te[sell_mask] > 0)) if np.sum(sell_mask) > 0 else 0.0
                sell_negative_rate = float(np.mean(rets_te[sell_mask] < 0)) if np.sum(sell_mask) > 0 else 0.0

                act_count = int(np.sum(preds_te != 1))
                act_rate = float(act_count / len(y_te)) if len(y_te) else 0.0

                confidences = np.max(probs_te_calibrated, axis=1)
                buy_conf = float(np.mean(confidences[buy_mask])) if np.sum(buy_mask) > 0 else 0.0
                hold_conf = float(np.mean(confidences[preds_te == 1])) if np.sum(preds_te == 1) > 0 else 0.0
                sell_conf = float(np.mean(confidences[sell_mask])) if np.sum(sell_mask) > 0 else 0.0

                # Calibration parameters
                temp_val = cal_temp.temperature if method_name == "temperature_scaling" else None
                sig_coeffs = str(cal_sig.params_) if method_name == "platt_sigmoid" else None

                # Record calibration diagnostic
                diag = CalibrationFoldDiagnostic(
                    ticker=ticker,
                    fold_id=fold.fold_id,
                    condition=cond_name,
                    method=method_name,
                    temperature=temp_val,
                    sigmoid_coeffs=sig_coeffs,
                    calib_count=len(y_cal),
                    test_count=len(y_te),
                    calib_log_loss=prob_m_cal["log_loss"],
                    calib_brier_score=prob_m_cal["brier_score"],
                    calib_ece=prob_m_cal["expected_calibration_error"],
                    test_log_loss=prob_m_te["log_loss"],
                    test_brier_score=prob_m_te["brier_score"],
                    test_ece=prob_m_te["expected_calibration_error"],
                    buy_ece=round(buy_ece, 4),
                    hold_ece=round(hold_ece, 4),
                    sell_ece=round(sell_ece, 4),
                    mean_max_confidence=prob_m_te["mean_confidence"],
                    median_max_confidence=round(float(np.median(confidences)), 4),
                    min_prob=round(min_p, 6),
                    max_prob=round(max_p, 6),
                    max_row_sum_err=round(max_row_sum_err, 6),
                )
                calib_diagnostics.append(diag)

                fold_record = {
                    "ticker": ticker,
                    "condition": cond_name,
                    "method": method_name,
                    "fold_id": fold.fold_id,
                    "train_count": fold.train_count,
                    "calibration_count": fold.calib_count,
                    "test_count": fold.test_count,
                    "test_start": fold.test_start,
                    "test_end": fold.test_end,
                    "temperature": temp_val,
                    "log_loss": prob_m_te["log_loss"],
                    "brier_score": prob_m_te["brier_score"],
                    "expected_calibration_error": prob_m_te["expected_calibration_error"],
                    "buy_ece": round(buy_ece, 4),
                    "hold_ece": round(hold_ece, 4),
                    "sell_ece": round(sell_ece, 4),
                    "mean_confidence": prob_m_te["mean_confidence"],
                    "median_confidence": round(float(np.median(confidences)), 4),
                    "buy_confidence": round(buy_conf, 4),
                    "hold_confidence": round(hold_conf, 4),
                    "sell_confidence": round(sell_conf, 4),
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
                    "pred_buy_count": cls_m["per_class"]["BUY"]["predicted_count"],
                    "pred_hold_count": cls_m["per_class"]["HOLD"]["predicted_count"],
                    "pred_sell_count": cls_m["per_class"]["SELL"]["predicted_count"],
                    "actionable_rate": round(act_rate, 4),
                    "mean_return": float(np.mean(rets_te)),
                    "median_return": float(np.median(rets_te)),
                    "buy_mean_return": econ_m["BUY"]["mean_return"],
                    "sell_mean_return": econ_m["SELL"]["mean_return"],
                    "buy_loss_rate": round(buy_loss_rate, 4),
                    "sell_adverse_rate": round(sell_adverse_rate, 4),
                    "sell_negative_return_rate": round(sell_negative_rate, 4),
                }
                fold_records.append(fold_record)

                for i, idx in enumerate(fold.test_indices):
                    market_date = str(df_valid.index[idx])[:10]
                    obs_records.append({
                        "ticker": ticker,
                        "market_date": market_date,
                        "fold_id": fold.fold_id,
                        "condition": cond_name,
                        "method": method_name,
                        "actual_return": float(rets_te[i]),
                        "y_true": int(y_te[i]),
                        "y_pred": int(preds_te[i]),
                        "is_correct": int(y_te[i] == preds_te[i]),
                        "confidence": float(np.max(probs_te_calibrated[i])),
                        "p_sell": float(probs_te_calibrated[i, 0]),
                        "p_hold": float(probs_te_calibrated[i, 1]),
                        "p_buy": float(probs_te_calibrated[i, 2]),
                    })

            # Prediction transition analysis: RAW vs SIGMOID and RAW vs TEMP
            raw_p = fold_preds["EXP-3-RAW"]
            sig_p = fold_preds["EXP-3-SIGMOID"]
            temp_p = fold_preds["EXP-3-TEMP"]

            for chal_name, chal_p in [("EXP-3-SIGMOID", sig_p), ("EXP-3-TEMP", temp_p)]:
                diff_mask = (raw_p != chal_p)
                n_changed = int(np.sum(diff_mask))
                n_total = len(raw_p)

                # Transitions
                transitions = {
                    "BUY_to_HOLD": int(np.sum((raw_p == 2) & (chal_p == 1))),
                    "BUY_to_SELL": int(np.sum((raw_p == 2) & (chal_p == 0))),
                    "HOLD_to_BUY": int(np.sum((raw_p == 1) & (chal_p == 2))),
                    "HOLD_to_SELL": int(np.sum((raw_p == 1) & (chal_p == 0))),
                    "SELL_to_BUY": int(np.sum((raw_p == 0) & (chal_p == 2))),
                    "SELL_to_HOLD": int(np.sum((raw_p == 0) & (chal_p == 1))),
                }

                transition_records.append({
                    "ticker": ticker,
                    "fold_id": fold.fold_id,
                    "challenger": chal_name,
                    "n_total": n_total,
                    "n_changed": n_changed,
                    "pct_changed": round(float(n_changed / n_total), 4) if n_total else 0.0,
                    **transitions,
                })

        return fold_records, obs_records, calib_diagnostics, transition_records

    def execute(self, tickers: Optional[List[str]] = None) -> Dict[str, Any]:
        """Executes EXP-3 probability calibration experiment across specified tickers."""
        tickers_to_run = tickers or (SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS)
        logger.info(f"Executing EXP-3 for {len(tickers_to_run)} tickers: {tickers_to_run}")

        all_fold_records: List[Dict[str, Any]] = []
        all_obs_records: List[Dict[str, Any]] = []
        all_calib_diags: List[CalibrationFoldDiagnostic] = []
        all_transitions: List[Dict[str, Any]] = []
        ticker_summary_list: List[Dict[str, Any]] = []

        config_obj = ExperimentConfig(
            experiment_id="EXP-3",
            description="Post-Hoc Probability Calibration: RAW vs SIGMOID vs TEMP under locked H=10, theta_min=1.00%, and SQRT weighting.",
            target_horizon=10,
            theta_min=0.0100,
            alpha=1.0,
            weighting_strategy="sqrt_inverse_frequency",
            calibration_method="multi_condition_comparison",
            feature_variant="canonical_v1",
            random_seed=self.random_seed,
        )
        config_hash = compute_config_hash(config_obj)

        for ticker in tickers_to_run:
            logger.info(f"Processing ticker: {ticker}")
            raw_data = self.load_ticker_data(ticker)

            feature_cols = [c for c in raw_data.columns if c not in ["target", "close", "future_return", "hurdle"]]

            # Compute locked target labels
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

            folds, obs, diags, trans = self.run_walk_forward_evaluation(df_valid, feature_cols, ticker)
            all_fold_records.extend(folds)
            all_obs_records.extend(obs)
            all_calib_diags.extend(diags)
            all_transitions.extend(trans)

            df_f = pd.DataFrame(folds)
            for cond_name in CALIBRATION_CONDITIONS.keys():
                sub_c = df_f[df_f["condition"] == cond_name]
                ticker_summary_list.append({
                    "ticker": ticker,
                    "scope_group": "primary" if ticker in SCOPE_TICKERS else "extended",
                    "condition": cond_name,
                    "method": CALIBRATION_CONDITIONS[cond_name],
                    "macro_f1_mean": round(float(sub_c["macro_f1"].mean()), 4),
                    "macro_f1_std": round(float(sub_c["macro_f1"].std()), 4),
                    "balanced_acc_mean": round(float(sub_c["balanced_accuracy"].mean()), 4),
                    "balanced_acc_std": round(float(sub_c["balanced_accuracy"].std()), 4),
                    "accuracy_mean": round(float(sub_c["accuracy"].mean()), 4),
                    "buy_precision_mean": round(float(sub_c["buy_precision"].mean()), 4),
                    "buy_recall_mean": round(float(sub_c["buy_recall"].mean()), 4),
                    "buy_f1_mean": round(float(sub_c["buy_f1"].mean()), 4),
                    "sell_precision_mean": round(float(sub_c["sell_precision"].mean()), 4),
                    "sell_recall_mean": round(float(sub_c["sell_recall"].mean()), 4),
                    "sell_f1_mean": round(float(sub_c["sell_f1"].mean()), 4),
                    "hold_precision_mean": round(float(sub_c["hold_precision"].mean()), 4),
                    "hold_recall_mean": round(float(sub_c["hold_recall"].mean()), 4),
                    "hold_f1_mean": round(float(sub_c["hold_f1"].mean()), 4),
                    "actionable_rate_mean": round(float(sub_c["actionable_rate"].mean()), 4),
                    "log_loss_mean": round(float(sub_c["log_loss"].mean()), 4),
                    "brier_score_mean": round(float(sub_c["brier_score"].mean()), 4),
                    "ece_mean": round(float(sub_c["expected_calibration_error"].mean()), 4),
                    "buy_ece_mean": round(float(sub_c["buy_ece"].mean()), 4),
                    "hold_ece_mean": round(float(sub_c["hold_ece"].mean()), 4),
                    "sell_ece_mean": round(float(sub_c["sell_ece"].mean()), 4),
                    "mean_confidence_mean": round(float(sub_c["mean_confidence"].mean()), 4),
                    "buy_mean_return_mean": round(float(sub_c["buy_mean_return"].mean()), 4),
                    "sell_mean_return_mean": round(float(sub_c["sell_mean_return"].mean()), 4),
                    "buy_loss_rate_mean": round(float(sub_c["buy_loss_rate"].mean()), 4),
                    "sell_adverse_rate_mean": round(float(sub_c["sell_adverse_rate"].mean()), 4),
                })

        # Paired Comparisons:
        # SIGMOID - RAW, TEMP - RAW, TEMP - SIGMOID
        paired_diff_list = []
        df_tsum = pd.DataFrame(ticker_summary_list)

        comparisons = [
            ("EXP-3-SIGMOID", "EXP-3-RAW", "SIGMOID - RAW"),
            ("EXP-3-TEMP", "EXP-3-RAW", "TEMP - RAW"),
            ("EXP-3-TEMP", "EXP-3-SIGMOID", "TEMP - SIGMOID"),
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
                    "delta_ece": round(float(sub_chal["ece_mean"] - sub_inc["ece_mean"]), 4),
                    "delta_brier_score": round(float(sub_chal["brier_score_mean"] - sub_inc["brier_score_mean"]), 4),
                    "delta_log_loss": round(float(sub_chal["log_loss_mean"] - sub_inc["log_loss_mean"]), 4),
                    "delta_macro_f1": round(float(sub_chal["macro_f1_mean"] - sub_inc["macro_f1_mean"]), 4),
                    "delta_balanced_accuracy": round(float(sub_chal["balanced_acc_mean"] - sub_inc["balanced_acc_mean"]), 4),
                    "delta_accuracy": round(float(sub_chal["accuracy_mean"] - sub_inc["accuracy_mean"]), 4),
                    "delta_buy_precision": round(float(sub_chal["buy_precision_mean"] - sub_inc["buy_precision_mean"]), 4),
                    "delta_buy_recall": round(float(sub_chal["buy_recall_mean"] - sub_inc["buy_recall_mean"]), 4),
                    "delta_sell_precision": round(float(sub_chal["sell_precision_mean"] - sub_inc["sell_precision_mean"]), 4),
                    "delta_sell_recall": round(float(sub_chal["sell_recall_mean"] - sub_inc["sell_recall_mean"]), 4),
                    "delta_actionable_rate": round(float(sub_chal["actionable_rate_mean"] - sub_inc["actionable_rate_mean"]), 4),
                    "delta_mean_confidence": round(float(sub_chal["mean_confidence_mean"] - sub_inc["mean_confidence_mean"]), 4),
                    "delta_buy_mean_return": round(float(sub_chal["buy_mean_return_mean"] - sub_inc["buy_mean_return_mean"]), 4),
                    "delta_sell_mean_return": round(float(sub_chal["sell_mean_return_mean"] - sub_inc["sell_mean_return_mean"]), 4),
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
        df_folds = pd.DataFrame(all_fold_records)
        df_folds.to_csv(self.output_dir / "fold_metrics.csv", index=False)

        df_ticker_metrics = pd.DataFrame(ticker_summary_list)
        df_ticker_metrics.to_csv(self.output_dir / "ticker_metrics.csv", index=False)

        df_diags = pd.DataFrame([asdict(d) for d in all_calib_diags])
        df_diags.to_csv(self.output_dir / "calibration_diagnostics.csv", index=False)

        df_trans = pd.DataFrame(all_transitions)
        df_trans.to_csv(self.output_dir / "prediction_transitions.csv", index=False)

        df_paired = pd.DataFrame(paired_diff_list)
        df_paired.to_csv(self.output_dir / "paired_comparison.csv", index=False)

        df_boot = pd.DataFrame(bootstrap_results)
        df_boot.to_csv(self.output_dir / "bootstrap_significance.csv", index=False)

        provenance = {
            "experiment_id": "EXP-3",
            "experiment_name": "Post-Hoc Probability Calibration Comparison",
            "config_hash": config_hash,
            "git_commit": "eae3c1bd5fa735cede2699a167a35bfec5bb095a",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scope_tickers": SCOPE_TICKERS,
            "additional_override_tickers": ADDITIONAL_OVERRIDE_TICKERS,
            "calibration_conditions": CALIBRATION_CONDITIONS,
            "canonical_horizon": 10,
            "theta_min": 0.0100,
            "alpha": 1.0,
            "weighting_strategy": "sqrt_inverse_frequency",
            "random_seed": self.random_seed,
            "model_architecture": "XGBClassifier(max_depth=4, lr=0.05, n_est=150, subsample=0.8, colsample=0.8, min_child_weight=8)",
            "validation_scheme": "PurgedWalkForwardCV(n_splits=4, purge=10, calib=60, test=60)",
            "calibration_isolation": "Fitted strictly on 60-session calibration window; zero test leakage",
            "bootstrap_methodology": "Paired clustered bootstrap on out-of-time test predictions, clustered by market_date, 2000 resamples",
        }
        with open(self.output_dir / "exp_3_provenance.json", "w") as f:
            json.dump(provenance, f, indent=2)

        with open(self.output_dir / "exp_3_config.json", "w") as f:
            json.dump(asdict(config_obj), f, indent=2)

        summary_results = {
            "experiment_id": "EXP-3",
            "config_hash": config_hash,
            "total_tickers_evaluated": len(tickers_to_run),
            "primary_scope_tickers": len(SCOPE_TICKERS),
            "extended_scope_tickers": len(ADDITIONAL_OVERRIDE_TICKERS),
            "bootstrap_significance": bootstrap_results,
            "paired_deltas": paired_diff_list,
        }
        with open(self.output_dir / "exp_3_results.json", "w") as f:
            json.dump(summary_results, f, indent=2)

        logger.info(f"EXP-3 completed successfully. Results saved to {self.output_dir}")
        return {
            "provenance": provenance,
            "summary": summary_results,
            "fold_metrics": df_folds,
            "ticker_metrics": df_ticker_metrics,
            "calibration_diagnostics": df_diags,
            "prediction_transitions": df_trans,
            "paired_deltas": df_paired,
            "bootstrap_results": df_boot,
        }
