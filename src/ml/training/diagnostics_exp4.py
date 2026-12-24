"""
src.ml.training.diagnostics_exp4
EXP-4: Regime-Aware & Anti-Dip Feature Ablation Diagnostic Engine.

Compares:
  - EXP-4-BASE: Canonical V1 57 features + SQRT weighting + TEMP calibration (Control)
  - EXP-4-REGIME: Canonical 57 + 3 Market Regime Features (vix_regime, macro_drag, nifty_trend_strength)
  - EXP-4-ANTIDIP: Canonical 57 + 3 Anti-Dip Interaction Features (rsi_x_regime, oversold_in_downtrend, anti_dip_drag)
  - EXP-4-COMBINED: Canonical 57 + 3 Regime + 3 Anti-Dip Features (63 features total)

All under locked H=10 horizon, theta_min=1.00%, alpha=1.0, SQRT weighting, and PurgedWalkForwardCV (4 folds).
Strictly isolated from production. Zero production mutation.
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
from src.ml.training.calibration import TemperatureScalingCalibrator
from src.ml.training.metrics import (
    compute_classification_metrics,
    compute_probability_metrics,
    compute_economic_metrics,
    paired_clustered_bootstrap,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig

logger = logging.getLogger(__name__)

# Primary scope (7 tickers) from EXP-1A, EXP-1B, EXP-2, EXP-3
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

EXP4_CONDITIONS = [
    "EXP-4-BASE",
    "EXP-4-REGIME",
    "EXP-4-ANTIDIP",
    "EXP-4-COMBINED",
]

# Feature definitions for EXP-4
REGIME_FEATURE_NAMES = [
    "vix_regime",
    "macro_drag",
    "nifty_trend_strength",
]

ANTIDIP_FEATURE_NAMES = [
    "rsi_x_regime",
    "oversold_in_downtrend",
    "anti_dip_drag",
]


def compute_forward_return(close_series: pd.Series, horizon: int = 10) -> pd.Series:
    """Computes forward return R(t, H) = C(t+H) / C(t) - 1. Enforces H=10."""
    if horizon != 10:
        raise ValueError(f"EXP-4 strictly locks horizon to 10 sessions. Got: {horizon}")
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


def engineer_exp4_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Constructs the 3 market-regime features and 3 anti-dip interaction features
    strictly from existing point-in-time features in df.
    All inputs use information available at or before session t (no lookahead).
    """
    df_feat = df.copy()

    # 1. Regime Features
    # vix_regime: binary indicator whether VIX > 18.0 (elevated market fear / volatility)
    df_feat["vix_regime"] = (df_feat["vix_level"] > 18.0).astype(float)

    # macro_drag: simultaneous market downtrend (market_regime == 0) and negative 20-day NIFTY return
    df_feat["macro_drag"] = ((df_feat["market_regime"] == 0) & (df_feat["nifty_ret_20d"] < 0)).astype(float)

    # nifty_trend_strength: 20-day NIFTY return standardized by 10-day NIFTY volatility
    safe_vol = df_feat["nifty_vol_10d"].replace(0.0, np.nan).fillna(0.01)
    df_feat["nifty_trend_strength"] = (df_feat["nifty_ret_20d"] / safe_vol).clip(-10.0, 10.0)

    # 2. Anti-Dip Interaction Features
    # rsi_x_regime: interaction of stock RSI with binary market_regime (isolates RSI level in bullish vs bearish)
    df_feat["rsi_x_regime"] = df_feat["rsi"] * df_feat["market_regime"]

    # oversold_in_downtrend: binary indicator for dangerous dip-buying (stock RSI < 35 during bearish market_regime)
    df_feat["oversold_in_downtrend"] = ((df_feat["rsi"] < 35.0) & (df_feat["market_regime"] == 0)).astype(float)

    # anti_dip_drag: continuous penalty quantifying depth of oversold condition under active macro drag
    oversold_depth = np.maximum(0.0, 50.0 - df_feat["rsi"])
    df_feat["anti_dip_drag"] = oversold_depth * df_feat["macro_drag"]

    return df_feat


def get_feature_manifest() -> Dict[str, Any]:
    """Generates complete machine-readable feature manifest for EXP-4."""
    return {
        "regime_features": [
            {
                "feature_name": "vix_regime",
                "feature_group": "regime",
                "formula": "(vix_level > 18.0).astype(float)",
                "source_features": ["vix_level"],
                "lookback_window": "Point-in-time closing level",
                "market_calendar": "NSE",
                "availability_timestamp": "session t close",
                "shift_alignment_rule": "Direct point-in-time from canonical macro alignment",
                "expected_semantics": "Elevated market volatility / regime stress indicator",
                "leakage_status": "none",
            },
            {
                "feature_name": "macro_drag",
                "feature_group": "regime",
                "formula": "((market_regime == 0) & (nifty_ret_20d < 0)).astype(float)",
                "source_features": ["market_regime", "nifty_ret_20d"],
                "lookback_window": "20 sessions (rolling return and 200 SMA)",
                "market_calendar": "NSE",
                "availability_timestamp": "session t close (market_regime lagged 1 session)",
                "shift_alignment_rule": "Uses lagged market_regime and 20d return prior to session t",
                "expected_semantics": "Compound bearish macro drag condition",
                "leakage_status": "none",
            },
            {
                "feature_name": "nifty_trend_strength",
                "feature_group": "regime",
                "formula": "clip(nifty_ret_20d / nifty_vol_10d, -10, 10)",
                "source_features": ["nifty_ret_20d", "nifty_vol_10d"],
                "lookback_window": "20 sessions return, 10 sessions volatility",
                "market_calendar": "NSE",
                "availability_timestamp": "session t close",
                "shift_alignment_rule": "Standardized rolling trailing metrics prior to target",
                "expected_semantics": "Volatility-adjusted directional trend momentum of benchmark",
                "leakage_status": "none",
            },
        ],
        "antidip_features": [
            {
                "feature_name": "rsi_x_regime",
                "feature_group": "anti_dip",
                "formula": "rsi * market_regime",
                "source_features": ["rsi", "market_regime"],
                "lookback_window": "14 sessions RSI * 200 SMA regime",
                "market_calendar": "NSE",
                "availability_timestamp": "session t close",
                "shift_alignment_rule": "Trailing stock technicals interacted with macro state",
                "expected_semantics": "Modulates stock momentum by whether broader market supports trend",
                "leakage_status": "none",
            },
            {
                "feature_name": "oversold_in_downtrend",
                "feature_group": "anti_dip",
                "formula": "((rsi < 35.0) & (market_regime == 0)).astype(float)",
                "source_features": ["rsi", "market_regime"],
                "lookback_window": "14 sessions RSI, 200 SMA regime",
                "market_calendar": "NSE",
                "availability_timestamp": "session t close",
                "shift_alignment_rule": "Direct boolean interaction",
                "expected_semantics": "Flags high-risk falling-knife / oversold dip in hostile market",
                "leakage_status": "none",
            },
            {
                "feature_name": "anti_dip_drag",
                "feature_group": "anti_dip",
                "formula": "max(0.0, 50.0 - rsi) * macro_drag",
                "source_features": ["rsi", "macro_drag"],
                "lookback_window": "14 sessions RSI * compound macro drag",
                "market_calendar": "NSE",
                "availability_timestamp": "session t close",
                "shift_alignment_rule": "Continuous penalty interaction",
                "expected_semantics": "Graded penalty for dip-buying severity during macro headwinds",
                "leakage_status": "none",
            },
        ],
    }


class Exp4DiagnosticEngine:
    """
    Executes the EXP-4 Regime-Aware & Anti-Dip Feature Ablation experiment.
    Compares BASE vs REGIME vs ANTIDIP vs COMBINED across walk-forward folds.
    All models inherit locked SQRT class weighting and TEMP calibration.
    """

    def __init__(
        self,
        mongo_uri: str,
        features_dir: Path = Path("saved_features"),
        output_dir: Path = Path("saved_experiments/exp_4"),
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
        base_feature_cols: List[str],
        ticker: str,
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
        """
        Runs 4-fold expanding walk-forward cross validation across the 4 EXP-4 conditions.
        """
        cv = PurgedWalkForwardCV(
            n_splits=4,
            purge_sessions=10,
            calib_sessions=60,
            test_sessions=60,
            min_train_sessions=200,
        )

        y = df_valid["target"].values
        future_rets = df_valid["future_return"].values
        regimes = df_valid["market_regime"].values  # 1 = Bullish, 0 = Bearish

        # Define feature column sets for each condition
        condition_feature_map = {
            "EXP-4-BASE": base_feature_cols,
            "EXP-4-REGIME": base_feature_cols + REGIME_FEATURE_NAMES,
            "EXP-4-ANTIDIP": base_feature_cols + ANTIDIP_FEATURE_NAMES,
            "EXP-4-COMBINED": base_feature_cols + REGIME_FEATURE_NAMES + ANTIDIP_FEATURE_NAMES,
        }

        fold_records = []
        obs_records = []
        regime_records = []
        importance_records = []

        for fold in cv.split(df_valid):
            train_idx = fold.train_indices
            calib_idx = fold.calib_indices
            test_idx = fold.test_indices

            y_tr = y[train_idx]
            y_cal = y[calib_idx]
            y_te = y[test_idx]
            rets_te = future_rets[test_idx]
            regimes_te = regimes[test_idx]

            # In-fold SQRT sample weighting strictly on training labels
            sample_weights_tr = compute_sqrt_inverse_frequency_weights(y_tr, num_classes=3, normalize=True)

            for cond_name, feat_cols in condition_feature_map.items():
                X_all = df_valid[feat_cols].values
                X_tr = X_all[train_idx]
                X_cal = X_all[calib_idx]
                X_te = X_all[test_idx]

                # Train XGBoost model with locked parameters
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
                clf.fit(X_tr, y_tr, sample_weight=sample_weights_tr)

                # Record feature importances for new features if present
                importances = clf.feature_importances_
                for f_name, f_imp in zip(feat_cols, importances):
                    if f_name in (REGIME_FEATURE_NAMES + ANTIDIP_FEATURE_NAMES):
                        importance_records.append({
                            "ticker": ticker,
                            "fold_id": fold.fold_id,
                            "condition": cond_name,
                            "feature_name": f_name,
                            "importance_gain": float(f_imp),
                        })

                # In-fold and out-of-fold probability outputs
                raw_probs_cal = clf.predict_proba(X_cal)
                raw_probs_te = clf.predict_proba(X_te)

                # Fit locked TemperatureScalingCalibrator strictly on calibration window
                temp_cal = TemperatureScalingCalibrator().fit(raw_probs_cal, y_cal)
                T = temp_cal.temperature

                # Generate calibrated probabilities on test window
                probs_te = temp_cal.calibrate(raw_probs_te)
                preds_te = np.argmax(probs_te, axis=1)

                # Metrics computation
                cls_m = compute_classification_metrics(y_te, preds_te, num_classes=3)
                prob_m = compute_probability_metrics(y_te, probs_te)
                econ_m = compute_economic_metrics(preds_te, rets_te)

                # Directional & Economic rates
                buy_mask = (preds_te == 2)
                sell_mask = (preds_te == 0)
                buy_loss_rate = float(np.mean(rets_te[buy_mask] < 0)) if np.sum(buy_mask) > 0 else 0.0
                sell_adverse_rate = float(np.mean(rets_te[sell_mask] > 0)) if np.sum(sell_mask) > 0 else 0.0

                act_count = int(np.sum(preds_te != 1))
                act_rate = float(act_count / len(y_te)) if len(y_te) else 0.0
                confidences = np.max(probs_te, axis=1)

                # Bearish regime specific metrics (regime == 0 is Bearish)
                bear_mask = (regimes_te == 0)
                n_bear = int(np.sum(bear_mask))
                if n_bear > 0:
                    bear_preds = preds_te[bear_mask]
                    bear_y = y_te[bear_mask]
                    bear_rets = rets_te[bear_mask]

                    bear_buy_mask = (bear_preds == 2)
                    n_bear_buys = int(np.sum(bear_buy_mask))
                    bear_buy_rate = float(n_bear_buys / n_bear)

                    if n_bear_buys > 0:
                        bear_buy_prec = float(np.mean(bear_y[bear_buy_mask] == 2))
                        bear_buy_neg_rate = float(np.mean(bear_rets[bear_buy_mask] < 0))
                        bear_buy_mean_ret = float(np.mean(bear_rets[bear_buy_mask]))
                    else:
                        bear_buy_prec = 0.0
                        bear_buy_neg_rate = 0.0
                        bear_buy_mean_ret = 0.0
                else:
                    n_bear_buys = 0
                    bear_buy_rate = 0.0
                    bear_buy_prec = 0.0
                    bear_buy_neg_rate = 0.0
                    bear_buy_mean_ret = 0.0

                fold_records.append({
                    "ticker": ticker,
                    "condition": cond_name,
                    "fold_id": fold.fold_id,
                    "features_count": len(feat_cols),
                    "temperature": round(float(T), 4),
                    "log_loss": prob_m["log_loss"],
                    "brier_score": prob_m["brier_score"],
                    "expected_calibration_error": prob_m["expected_calibration_error"],
                    "mean_confidence": prob_m["mean_confidence"],
                    "median_confidence": round(float(np.median(confidences)), 4),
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
                    "buy_mean_return": econ_m["BUY"]["mean_return"],
                    "sell_mean_return": econ_m["SELL"]["mean_return"],
                    "buy_loss_rate": round(buy_loss_rate, 4),
                    "sell_adverse_rate": round(sell_adverse_rate, 4),
                    "bearish_samples": n_bear,
                    "bearish_pred_buys": n_bear_buys,
                    "bearish_buy_rate": round(bear_buy_rate, 4),
                    "bearish_buy_precision": round(bear_buy_prec, 4),
                    "bearish_buy_neg_rate": round(bear_buy_neg_rate, 4),
                    "bearish_buy_mean_return": round(bear_buy_mean_ret, 4),
                })

                # Breakdown by regime (0 = Bearish, 1 = Bullish)
                for r_val, r_name in [(0, "bearish"), (1, "bullish")]:
                    r_mask = (regimes_te == r_val)
                    n_r = int(np.sum(r_mask))
                    if n_r > 0:
                        r_preds = preds_te[r_mask]
                        r_y = y_te[r_mask]
                        r_rets = rets_te[r_mask]

                        r_b_mask = (r_preds == 2)
                        n_r_buys = int(np.sum(r_b_mask))
                        regime_records.append({
                            "ticker": ticker,
                            "fold_id": fold.fold_id,
                            "condition": cond_name,
                            "regime": r_name,
                            "samples": n_r,
                            "actual_buy_pct": round(float(np.mean(r_y == 2)), 4),
                            "actual_hold_pct": round(float(np.mean(r_y == 1)), 4),
                            "actual_sell_pct": round(float(np.mean(r_y == 0)), 4),
                            "pred_buy_pct": round(float(np.mean(r_preds == 2)), 4),
                            "pred_hold_pct": round(float(np.mean(r_preds == 1)), 4),
                            "pred_sell_pct": round(float(np.mean(r_preds == 0)), 4),
                            "buy_precision": round(float(np.mean(r_y[r_b_mask] == 2)), 4) if n_r_buys > 0 else 0.0,
                            "buy_recall": round(float(np.sum((r_preds == 2) & (r_y == 2)) / np.sum(r_y == 2)), 4) if np.sum(r_y == 2) > 0 else 0.0,
                            "buy_mean_return": round(float(np.mean(r_rets[r_b_mask])), 4) if n_r_buys > 0 else 0.0,
                            "buy_neg_rate": round(float(np.mean(r_rets[r_b_mask] < 0)), 4) if n_r_buys > 0 else 0.0,
                        })

                # Observation record for paired bootstrap and anti-dip mechanism test
                for i, idx in enumerate(test_idx):
                    market_date = str(df_valid.index[idx])[:10]
                    stock_rsi = float(df_valid.loc[df_valid.index[idx], "rsi"])
                    obs_records.append({
                        "ticker": ticker,
                        "market_date": market_date,
                        "fold_id": fold.fold_id,
                        "condition": cond_name,
                        "market_regime": int(regimes_te[i]),
                        "stock_rsi": stock_rsi,
                        "is_oversold": int(stock_rsi < 35.0),
                        "actual_return": float(rets_te[i]),
                        "y_true": int(y_te[i]),
                        "y_pred": int(preds_te[i]),
                        "is_correct": int(y_te[i] == preds_te[i]),
                        "is_pred_buy": int(preds_te[i] == 2),
                        "is_false_buy": int((preds_te[i] == 2) and (y_te[i] != 2)),
                        "confidence": float(np.max(probs_te[i])),
                        "p_sell": float(probs_te[i, 0]),
                        "p_hold": float(probs_te[i, 1]),
                        "p_buy": float(probs_te[i, 2]),
                    })

        return fold_records, obs_records, regime_records, importance_records

    def execute(self, tickers: Optional[List[str]] = None) -> Dict[str, Any]:
        """Executes EXP-4 ablation across specified tickers."""
        tickers_to_run = tickers or (SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS)
        logger.info(f"Executing EXP-4 for {len(tickers_to_run)} tickers: {tickers_to_run}")

        all_fold_records: List[Dict[str, Any]] = []
        all_obs_records: List[Dict[str, Any]] = []
        all_regime_records: List[Dict[str, Any]] = []
        all_importance_records: List[Dict[str, Any]] = []
        ticker_summary_list: List[Dict[str, Any]] = []

        config_obj = ExperimentConfig(
            experiment_id="EXP-4",
            description="Regime-Aware & Anti-Dip Feature Ablation under locked H=10, theta_min=1.00%, SQRT weighting, and TEMP calibration.",
            target_horizon=10,
            theta_min=0.0100,
            alpha=1.0,
            weighting_strategy="sqrt_inverse_frequency",
            calibration_method="temperature_scaling",
            feature_variant="feature_ablation_v2",
            random_seed=self.random_seed,
        )
        config_hash = compute_config_hash(config_obj)

        for ticker in tickers_to_run:
            logger.info(f"Processing ticker: {ticker}")
            raw_data = self.load_ticker_data(ticker)

            # Canonical 57 feature columns
            base_feature_cols = [c for c in raw_data.columns if c not in ["target", "close", "future_return", "hurdle"]]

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

            # Engineer the 6 new regime & anti-dip features
            df_valid = engineer_exp4_features(df_valid)

            folds, obs, reg_recs, imps = self.run_walk_forward_evaluation(df_valid, base_feature_cols, ticker)
            all_fold_records.extend(folds)
            all_obs_records.extend(obs)
            all_regime_records.extend(reg_recs)
            all_importance_records.extend(imps)

            df_f = pd.DataFrame(folds)
            for cond_name in EXP4_CONDITIONS:
                sub_c = df_f[df_f["condition"] == cond_name]
                ticker_summary_list.append({
                    "ticker": ticker,
                    "scope_group": "primary" if ticker in SCOPE_TICKERS else "extended",
                    "condition": cond_name,
                    "features_count": int(sub_c["features_count"].iloc[0]),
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
                    "actionable_rate_mean": round(float(sub_c["actionable_rate"].mean()), 4),
                    "log_loss_mean": round(float(sub_c["log_loss"].mean()), 4),
                    "brier_score_mean": round(float(sub_c["brier_score"].mean()), 4),
                    "ece_mean": round(float(sub_c["expected_calibration_error"].mean()), 4),
                    "mean_confidence_mean": round(float(sub_c["mean_confidence"].mean()), 4),
                    "buy_mean_return_mean": round(float(sub_c["buy_mean_return"].mean()), 4),
                    "sell_mean_return_mean": round(float(sub_c["sell_mean_return"].mean()), 4),
                    "buy_loss_rate_mean": round(float(sub_c["buy_loss_rate"].mean()), 4),
                    "bearish_buy_rate_mean": round(float(sub_c["bearish_buy_rate"].mean()), 4),
                    "bearish_buy_prec_mean": round(float(sub_c["bearish_buy_precision"].mean()), 4),
                    "bearish_buy_neg_rate_mean": round(float(sub_c["bearish_buy_neg_rate"].mean()), 4),
                    "bearish_buy_mean_ret_mean": round(float(sub_c["bearish_buy_mean_return"].mean()), 4),
                })

        # Paired Comparisons against EXP-4-BASE
        paired_diff_list = []
        df_tsum = pd.DataFrame(ticker_summary_list)

        comparisons = [
            ("EXP-4-REGIME", "EXP-4-BASE", "REGIME - BASE"),
            ("EXP-4-ANTIDIP", "EXP-4-BASE", "ANTIDIP - BASE"),
            ("EXP-4-COMBINED", "EXP-4-BASE", "COMBINED - BASE"),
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
                    "delta_sell_recall": round(float(sub_chal["sell_recall_mean"] - sub_inc["sell_recall_mean"]), 4),
                    "delta_ece": round(float(sub_chal["ece_mean"] - sub_inc["ece_mean"]), 4),
                    "delta_brier_score": round(float(sub_chal["brier_score_mean"] - sub_inc["brier_score_mean"]), 4),
                    "delta_log_loss": round(float(sub_chal["log_loss_mean"] - sub_inc["log_loss_mean"]), 4),
                    "delta_bearish_buy_rate": round(float(sub_chal["bearish_buy_rate_mean"] - sub_inc["bearish_buy_rate_mean"]), 4),
                    "delta_bearish_buy_prec": round(float(sub_chal["bearish_buy_prec_mean"] - sub_inc["bearish_buy_prec_mean"]), 4),
                    "delta_bearish_buy_neg_rate": round(float(sub_chal["bearish_buy_neg_rate_mean"] - sub_inc["bearish_buy_neg_rate_mean"]), 4),
                    "delta_bearish_buy_mean_ret": round(float(sub_chal["bearish_buy_mean_ret_mean"] - sub_inc["bearish_buy_mean_ret_mean"]), 4),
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

        # Feature Manifest
        manifest = get_feature_manifest()
        with open(self.output_dir / "feature_manifest.json", "w") as f:
            json.dump(manifest, f, indent=2)

        # Persist structured artifacts
        df_folds = pd.DataFrame(all_fold_records)
        df_folds.to_csv(self.output_dir / "fold_metrics.csv", index=False)

        df_ticker_metrics = pd.DataFrame(ticker_summary_list)
        df_ticker_metrics.to_csv(self.output_dir / "ticker_metrics.csv", index=False)

        df_regimes = pd.DataFrame(all_regime_records)
        df_regimes.to_csv(self.output_dir / "regime_metrics.csv", index=False)

        df_econ = df_folds[["ticker", "fold_id", "condition", "mean_return", "buy_mean_return", "sell_mean_return", "buy_loss_rate", "sell_adverse_rate", "bearish_buy_mean_return", "bearish_buy_neg_rate"]].copy()
        df_econ.to_csv(self.output_dir / "economic_metrics.csv", index=False)

        df_imps = pd.DataFrame(all_importance_records)
        df_imps.to_csv(self.output_dir / "feature_importance.csv", index=False)

        df_paired = pd.DataFrame(paired_diff_list)
        df_paired.to_csv(self.output_dir / "paired_comparison.csv", index=False)

        df_boot = pd.DataFrame(bootstrap_results)
        df_boot.to_csv(self.output_dir / "bootstrap_significance.csv", index=False)

        # Ablation Comparison Matrix
        ablation_summary = df_folds.groupby("condition").agg({
            "macro_f1": "mean",
            "balanced_accuracy": "mean",
            "accuracy": "mean",
            "buy_precision": "mean",
            "buy_recall": "mean",
            "buy_f1": "mean",
            "sell_precision": "mean",
            "sell_recall": "mean",
            "sell_f1": "mean",
            "expected_calibration_error": "mean",
            "brier_score": "mean",
            "log_loss": "mean",
            "actionable_rate": "mean",
            "bearish_buy_rate": "mean",
            "bearish_buy_precision": "mean",
            "bearish_buy_neg_rate": "mean",
            "buy_mean_return": "mean",
            "bearish_buy_mean_return": "mean",
        }).round(4).reset_index()
        ablation_summary.to_csv(self.output_dir / "ablation_comparison.csv", index=False)

        provenance = {
            "experiment_id": "EXP-4",
            "parent_experiment": "EXP-3",
            "experiment_name": "Regime-Aware & Anti-Dip Feature Ablation",
            "config_hash": config_hash,
            "git_commit": "eae3c1bd5fa735cede2699a167a35bfec5bb095a",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scope_tickers": SCOPE_TICKERS,
            "additional_override_tickers": ADDITIONAL_OVERRIDE_TICKERS,
            "conditions": EXP4_CONDITIONS,
            "canonical_horizon": 10,
            "theta_min": 0.0100,
            "alpha": 1.0,
            "weighting_strategy": "sqrt_inverse_frequency",
            "calibration_method": "temperature_scaling",
            "random_seed": self.random_seed,
            "validation_scheme": "PurgedWalkForwardCV(n_splits=4, purge=10, calib=60, test=60)",
            "feature_groups": {
                "base": "Canonical 57 features",
                "regime": REGIME_FEATURE_NAMES,
                "antidip": ANTIDIP_FEATURE_NAMES,
                "combined": REGIME_FEATURE_NAMES + ANTIDIP_FEATURE_NAMES,
            },
        }
        with open(self.output_dir / "exp_4_provenance.json", "w") as f:
            json.dump(provenance, f, indent=2)

        with open(self.output_dir / "exp_4_config.json", "w") as f:
            json.dump(asdict(config_obj), f, indent=2)

        summary_results = {
            "experiment_id": "EXP-4",
            "config_hash": config_hash,
            "total_tickers_evaluated": len(tickers_to_run),
            "primary_scope_tickers": len(SCOPE_TICKERS),
            "extended_scope_tickers": len(ADDITIONAL_OVERRIDE_TICKERS),
            "bootstrap_significance": bootstrap_results,
            "ablation_comparison": ablation_summary.to_dict(orient="records"),
        }
        with open(self.output_dir / "exp_4_results.json", "w") as f:
            json.dump(summary_results, f, indent=2)

        logger.info(f"EXP-4 completed successfully. Results saved to {self.output_dir}")
        return {
            "provenance": provenance,
            "summary": summary_results,
            "fold_metrics": df_folds,
            "ticker_metrics": df_ticker_metrics,
            "regime_metrics": df_regimes,
            "economic_metrics": df_econ,
            "feature_importance": df_imps,
            "paired_deltas": df_paired,
            "bootstrap_results": df_boot,
            "ablation_comparison": ablation_summary,
        }
