"""
src.ml.candidate_runner
Phase 6.4 - Candidate Training Runner & Freeze-Compliance Implementation.

Executes isolated V2 candidate-model training across the 51 canonical
PROJECT_UNIVERSE_V1 tickers using verified Phase 6.3T candidate datasets under POLICY_A.

Key Invariants:
- Universe: PROJECT_UNIVERSE_V1 (51 tickers, hash: 658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011)
- Policy: POLICY_A (PCR-Aligned Historical Truncation)
- Target: H=10 valid NSE trading sessions, theta = max(alpha * ATR%(14), theta_min), classes: 0=SELL, 1=HOLD, 2=BUY
- Features: canonical_v1 (57 features, hash: f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862)
- Weighting: sqrt_inverse_frequency (SMOTE permanently disabled)
- Validation: PurgedWalkForwardCV (n_splits=4, purge=10, calib=60, test=60, min_train=200)
- Calibration: Multiclass Temperature Scaling (60-session calibration window)
- XGBoost: Frozen pre-EXP-5 baseline parameters (n_estimators=150, max_depth=4, lr=0.05, etc.)
- Candidate Isolation: All candidate models stored in saved_models_v2_candidates/
- Candidate Registry: Isolated collection candidate_model_registry (status: CANDIDATE)
- Production Protection: Zero mutations to saved_models/ or active production records.
"""

import os
import sys
import json
import logging
import hashlib
import argparse
import subprocess
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple

import numpy as np
import pandas as pd
import joblib
from xgboost import XGBClassifier
from pymongo import MongoClient
from dotenv import load_dotenv

from src.universe import (
    PROJECT_UNIVERSE_V1_ID,
    PROJECT_UNIVERSE_V1_MEMBERS,
    PROJECT_UNIVERSE_V1_HASH,
)
from src.features.router import (
    get_feature_pipeline_hash,
    CANONICAL_V1_HASH,
)
from src.ml.training.validation import (
    PurgedWalkForwardCV,
    WalkForwardFold,
)
from src.ml.training.weighting import (
    compute_sqrt_inverse_frequency_weights,
    WeightingStrategy,
)
from src.ml.training.calibration import (
    TemperatureScalingCalibrator,
    CalibrationMethod,
)
from src.ml.training.metrics import (
    evaluate_full_metrics_suite,
)
from src.ml.training.provenance import (
    ExperimentConfig,
    compute_config_hash,
)
from src.ml.training.dataset_resolver import (
    resolve_candidate_dataset_v2,
    get_candidate_dataset_inventory,
)

logger = logging.getLogger(__name__)

# --- AUTHORITATIVE FROZEN SPECIFICATION CONSTANTS ---
SPECIFICATION_ID = "SPEC-V2-TRAINER-FROZEN"
UNIVERSE_ID = PROJECT_UNIVERSE_V1_ID
UNIVERSE_HASH = PROJECT_UNIVERSE_V1_HASH
UNIVERSE_MEMBERS = list(PROJECT_UNIVERSE_V1_MEMBERS)
UNIVERSE_MEMBER_COUNT = 51

ELIGIBILITY_POLICY = "POLICY_A"
ELIGIBILITY_POLICY_VERSION = "1.0"

CANONICAL_FEATURE_PIPELINE = "canonical_v1"
CANONICAL_FEATURE_HASH = CANONICAL_V1_HASH
CANONICAL_FEATURE_COUNT = 57

TARGET_HORIZON = 10
THETA_MIN = 0.0100
ALPHA = 1.0
CLASS_MAPPING = {"SELL": 0, "HOLD": 1, "BUY": 2}
NUM_CLASSES = 3

WEIGHTING_STRATEGY = WeightingStrategy.SQRT_INVERSE_FREQUENCY.value
SMOTE_ENABLED = False

CALIBRATION_METHOD = CalibrationMethod.TEMPERATURE_SCALING.value
CALIBRATION_WINDOW_SESSIONS = 60

CV_N_SPLITS = 4
CV_PURGE_SESSIONS = 10
CV_CALIB_SESSIONS = 60
CV_TEST_SESSIONS = 60
CV_MIN_TRAIN_SESSIONS = 200

FROZEN_XGBOOST_PARAMS = {
    "objective": "multi:softprob",
    "num_class": 3,
    "eval_metric": "mlogloss",
    "max_depth": 4,
    "learning_rate": 0.05,
    "n_estimators": 150,
    "subsample": 0.80,
    "colsample_bytree": 0.80,
    "min_child_weight": 8,
    "reg_lambda": 5.0,
    "reg_alpha": 1.0,
    "gamma": 0.0,
    "random_state": 42,
    "n_jobs": 1,
}

# Isolated Output Directories & Registry
DEFAULT_CANDIDATE_OUTPUT_DIR = Path("saved_models_v2_candidates")
DEFAULT_CANDIDATE_REGISTRY_COLLECTION = "candidate_model_registry"
PHASE_6_3T_INVENTORY_CSV = Path("saved_experiments/v2_readiness/phase_6_3t/candidate_dataset_readiness_51.csv")
PHASE_6_3T_HASHES_CSV = Path("saved_experiments/v2_readiness/phase_6_3t/candidate_dataset_hashes.csv")


def get_git_commit() -> str:
    """Retrieves current git commit hash."""
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"]).decode().strip()
    except Exception:
        return "UNKNOWN_COMMIT"


def build_frozen_config() -> ExperimentConfig:
    """Builds the authoritative frozen ExperimentConfig for Phase 6.4."""
    return ExperimentConfig(
        experiment_id="PHASE_6_4_CANDIDATE_TRAINING",
        experiment_version=SPECIFICATION_ID,
        description="Phase 6.4 Isolated V2 Candidate Training across PROJECT_UNIVERSE_V1",
        target_horizon=TARGET_HORIZON,
        theta_min=THETA_MIN,
        alpha=ALPHA,
        weighting_strategy=WEIGHTING_STRATEGY,
        calibration_method=CALIBRATION_METHOD,
        feature_variant=CANONICAL_FEATURE_PIPELINE,
        hyperparameters=FROZEN_XGBOOST_PARAMS,
        random_seed=42,
        dataset_version="phase_6_3t_policy_a",
    )


class CandidateTrainingRunner:
    """
    Orchestrates the Phase 6.4 Candidate Training Runner.
    Enforces strict freeze-compliance, dataset verification, walk-forward validation,
    final candidate model training, and candidate artifact isolation.
    """

    def __init__(
        self,
        output_dir: Optional[Path] = None,
        registry_collection: str = DEFAULT_CANDIDATE_REGISTRY_COLLECTION,
        inventory_path: Optional[Path] = None,
        hashes_path: Optional[Path] = None,
        dry_run: bool = False,
    ):
        self.output_dir = Path(output_dir or DEFAULT_CANDIDATE_OUTPUT_DIR)
        self.registry_collection = registry_collection
        self.inventory_path = Path(inventory_path or PHASE_6_3T_INVENTORY_CSV)
        self.hashes_path = Path(hashes_path or PHASE_6_3T_HASHES_CSV)
        self.dry_run = dry_run

        self.config = build_frozen_config()
        self.config_hash = compute_config_hash(self.config)
        self.git_commit = get_git_commit()

        # SMOTE Safety Assertion
        self.verify_smote_disabled()

        # Load candidate inventory
        if not self.inventory_path.exists():
            raise FileNotFoundError(f"Candidate dataset inventory not found: {self.inventory_path}")
        self.inventory = pd.read_csv(self.inventory_path)

        # Load candidate hashes
        if not self.hashes_path.exists():
            raise FileNotFoundError(f"Candidate dataset hashes not found: {self.hashes_path}")
        self.hashes_df = pd.read_csv(self.hashes_path)

    @staticmethod
    def verify_smote_disabled():
        """Permanently prevents SMOTE or any synthetic oversampling."""
        if SMOTE_ENABLED is not False:
            raise RuntimeError("SMOTE is permanently forbidden in V2 candidate training.")

    def run_preflight_safety_checks(self) -> Dict[str, Any]:
        """
        Executes all 30 mandatory safety checks before any training.
        Returns a detailed dictionary of check results.
        If any mandatory check fails, raises RuntimeError immediately.
        """
        checks: Dict[str, Dict[str, Any]] = {}

        # 1. 51 PROJECT_UNIVERSE_V1 members discovered
        discovered_members = sorted(self.inventory["ticker"].unique().tolist())
        check_1_pass = (
            len(discovered_members) == UNIVERSE_MEMBER_COUNT
            and discovered_members == UNIVERSE_MEMBERS
        )
        checks["01_universe_members"] = {
            "name": "51 PROJECT_UNIVERSE_V1 members discovered",
            "passed": check_1_pass,
            "details": f"{len(discovered_members)}/51 members verified",
        }

        # 2. 51 Phase 6.3T datasets discovered
        missing_datasets = [
            r["ticker"]
            for _, r in self.inventory.iterrows()
            if not Path(r["dataset_path"]).exists()
        ]
        check_2_pass = len(missing_datasets) == 0 and len(self.inventory) == 51
        checks["02_datasets_discovered"] = {
            "name": "51 Phase 6.3T datasets discovered on disk",
            "passed": check_2_pass,
            "details": f"{51 - len(missing_datasets)}/51 datasets found",
        }

        # 3. 51 dataset hashes match manifests
        hash_mismatches = []
        for _, r in self.inventory.iterrows():
            ticker = r["ticker"]
            p = Path(r["dataset_path"])
            if not p.exists():
                hash_mismatches.append(ticker)
                continue
            with open(p, "rb") as f:
                actual_sha = hashlib.sha256(f.read()).hexdigest()
            expected_sha = r["dataset_hash"]
            if actual_sha != expected_sha:
                hash_mismatches.append(f"{ticker} (hash mismatch)")
        check_3_pass = len(hash_mismatches) == 0
        checks["03_dataset_hashes_match"] = {
            "name": "51 dataset hashes match manifests",
            "passed": check_3_pass,
            "details": "All 51 SHA-256 hashes verified" if check_3_pass else f"Mismatches: {hash_mismatches}",
        }

        # 4. Canonical feature hash matches
        actual_pipeline_hash = get_feature_pipeline_hash("v1")
        check_4_pass = actual_pipeline_hash == CANONICAL_FEATURE_HASH
        checks["04_feature_pipeline_hash"] = {
            "name": "Feature pipeline hash matches canonical v1",
            "passed": check_4_pass,
            "details": f"Hash: {actual_pipeline_hash}",
        }

        # 5. 51 datasets contain exactly 57 canonical features
        feature_count_mismatches = []
        target_presence_failures = []
        invalid_label_tickers = []
        nan_inf_failures = []

        canonical_feature_names: Optional[List[str]] = None

        for _, r in self.inventory.iterrows():
            ticker = r["ticker"]
            p = Path(r["dataset_path"])
            if not p.exists():
                continue
            df = pd.read_parquet(p)
            feat_cols = [c for c in df.columns if c != "target"]
            if len(feat_cols) != CANONICAL_FEATURE_COUNT:
                feature_count_mismatches.append(f"{ticker}: {len(feat_cols)} cols")
            if canonical_feature_names is None:
                canonical_feature_names = feat_cols
            elif feat_cols != canonical_feature_names:
                feature_count_mismatches.append(f"{ticker}: column order mismatch")

            # 6. H10 target exists
            if "target" not in df.columns:
                target_presence_failures.append(ticker)
            else:
                # 7. No invalid labels
                unique_labels = set(df["target"].unique())
                if not unique_labels.issubset({0, 1, 2}):
                    invalid_label_tickers.append(f"{ticker}: {unique_labels}")

                # 8. No NaN/Inf in features or target
                if df[feat_cols].isna().any().any() or np.isinf(df[feat_cols].values).any():
                    nan_inf_failures.append(f"{ticker}: NaN/Inf in features")
                if df["target"].isna().any():
                    nan_inf_failures.append(f"{ticker}: NaN in target")

        check_5_pass = len(feature_count_mismatches) == 0
        checks["05_feature_count_and_columns"] = {
            "name": "51 datasets contain 57 canonical features",
            "passed": check_5_pass,
            "details": "All 51 datasets contain 57 features in canonical order" if check_5_pass else str(feature_count_mismatches),
        }

        # 6. H10 target exists
        check_6_pass = len(target_presence_failures) == 0
        checks["06_h10_target_exists"] = {
            "name": "H10 target exists in all datasets",
            "passed": check_6_pass,
            "details": "Target present in 51/51 datasets" if check_6_pass else str(target_presence_failures),
        }

        # 7. No invalid labels
        check_7_pass = len(invalid_label_tickers) == 0
        checks["07_no_invalid_labels"] = {
            "name": "All labels strictly in {0, 1, 2}",
            "passed": check_7_pass,
            "details": "Labels strictly {0, 1, 2}" if check_7_pass else str(invalid_label_tickers),
        }

        # 8. No NaN/Inf in training columns
        check_8_pass = len(nan_inf_failures) == 0
        checks["08_no_nan_or_inf"] = {
            "name": "No NaN/Inf in required training columns",
            "passed": check_8_pass,
            "details": "Zero NaNs/Infs verified" if check_8_pass else str(nan_inf_failures),
        }

        # 9. SMOTE permanently disabled
        check_9_pass = (SMOTE_ENABLED is False)
        checks["09_smote_disabled"] = {
            "name": "SMOTE is False / permanently disabled",
            "passed": check_9_pass,
            "details": "SMOTE == False enforced",
        }

        # 10. Weighting strategy = sqrt_inverse_frequency
        check_10_pass = (WEIGHTING_STRATEGY == "sqrt_inverse_frequency")
        checks["10_weighting_strategy"] = {
            "name": "Weighting is SQRT inverse-frequency",
            "passed": check_10_pass,
            "details": f"Strategy: {WEIGHTING_STRATEGY}",
        }

        # 11-14. PurgedWalkForwardCV parameters
        check_11_pass = (CV_N_SPLITS == 4)
        check_12_pass = (CV_PURGE_SESSIONS == 10)
        check_13_pass = (CV_CALIB_SESSIONS == 60)
        check_14_pass = (CV_TEST_SESSIONS == 60)
        checks["11_folds_count"] = {"name": "Validation folds = 4", "passed": check_11_pass, "details": f"folds={CV_N_SPLITS}"}
        checks["12_purge_sessions"] = {"name": "Purge sessions = 10", "passed": check_12_pass, "details": f"purge={CV_PURGE_SESSIONS}"}
        checks["13_calib_sessions"] = {"name": "Calibration sessions = 60", "passed": check_13_pass, "details": f"calib={CV_CALIB_SESSIONS}"}
        checks["14_test_sessions"] = {"name": "Test sessions = 60", "passed": check_14_pass, "details": f"test={CV_TEST_SESSIONS}"}

        # 15-16. Target parameters
        check_15_pass = (THETA_MIN == 0.0100)
        check_16_pass = (ALPHA == 1.0)
        checks["15_theta_min"] = {"name": "theta_min = 0.0100 (1.00%)", "passed": check_15_pass, "details": f"theta_min={THETA_MIN}"}
        checks["16_alpha"] = {"name": "alpha = 1.0", "passed": check_16_pass, "details": f"alpha={ALPHA}"}

        # 17-27. XGBoost Frozen Parameters
        xgb = FROZEN_XGBOOST_PARAMS
        checks["17_xgb_n_estimators"] = {"name": "XGB n_estimators = 150", "passed": xgb.get("n_estimators") == 150, "details": str(xgb.get("n_estimators"))}
        checks["18_xgb_max_depth"] = {"name": "XGB max_depth = 4", "passed": xgb.get("max_depth") == 4, "details": str(xgb.get("max_depth"))}
        checks["19_xgb_learning_rate"] = {"name": "XGB learning_rate = 0.05", "passed": xgb.get("learning_rate") == 0.05, "details": str(xgb.get("learning_rate"))}
        checks["20_xgb_min_child_weight"] = {"name": "XGB min_child_weight = 8", "passed": xgb.get("min_child_weight") == 8, "details": str(xgb.get("min_child_weight"))}
        checks["21_xgb_subsample"] = {"name": "XGB subsample = 0.80", "passed": xgb.get("subsample") == 0.80, "details": str(xgb.get("subsample"))}
        checks["22_xgb_colsample_bytree"] = {"name": "XGB colsample_bytree = 0.80", "passed": xgb.get("colsample_bytree") == 0.80, "details": str(xgb.get("colsample_bytree"))}
        checks["23_xgb_reg_lambda"] = {"name": "XGB reg_lambda = 5.0", "passed": xgb.get("reg_lambda") == 5.0, "details": str(xgb.get("reg_lambda"))}
        checks["24_xgb_reg_alpha"] = {"name": "XGB reg_alpha = 1.0", "passed": xgb.get("reg_alpha") == 1.0, "details": str(xgb.get("reg_alpha"))}
        checks["25_xgb_gamma"] = {"name": "XGB gamma = 0.0", "passed": xgb.get("gamma") == 0.0, "details": str(xgb.get("gamma"))}
        checks["26_xgb_random_state"] = {"name": "XGB random_state = 42", "passed": xgb.get("random_state") == 42, "details": str(xgb.get("random_state"))}
        checks["27_xgb_n_jobs"] = {"name": "XGB n_jobs = 1", "passed": xgb.get("n_jobs") == 1, "details": str(xgb.get("n_jobs"))}

        # 28. Calibration = temperature_scaling
        check_28_pass = (CALIBRATION_METHOD == "temperature_scaling")
        checks["28_calibration_method"] = {
            "name": "Calibration method = temperature_scaling",
            "passed": check_28_pass,
            "details": f"method={CALIBRATION_METHOD}",
        }

        # 29-30. Candidate Isolation Verification
        check_29_pass = str(self.output_dir) != "saved_models"
        checks["29_candidate_output_isolated"] = {
            "name": "Candidate output path isolated from saved_models/",
            "passed": check_29_pass,
            "details": f"Output dir: {self.output_dir}",
        }

        check_30_pass = (self.registry_collection != "model_registry")
        checks["30_candidate_registry_isolated"] = {
            "name": "Candidate registry isolated from production model_registry collection",
            "passed": check_30_pass,
            "details": f"Target collection: {self.registry_collection}",
        }

        # Overall Status
        all_passed = all(c["passed"] for c in checks.values())
        if not all_passed:
            failed_keys = [k for k, v in checks.items() if not v["passed"]]
            raise RuntimeError(f"Pre-flight safety check failed on: {failed_keys}")

        return {
            "all_passed": all_passed,
            "total_checks": len(checks),
            "passed_checks": sum(1 for c in checks.values() if c["passed"]),
            "checks": checks,
        }

    def plan_ticker(self, ticker: str) -> Dict[str, Any]:
        """
        Creates the complete execution plan for a ticker without fitting any models.
        Verifies row count, feature count, PurgedWalkForwardCV split feasibility,
        calibration window, and evidence level.
        """
        row = self.inventory[self.inventory["ticker"] == ticker]
        if row.empty:
            raise ValueError(f"Ticker '{ticker}' not found in candidate inventory.")
        row_data = row.iloc[0]

        dataset_path = Path(row_data["dataset_path"])
        df = pd.read_parquet(dataset_path)

        n_samples = len(df)
        feat_cols = [c for c in df.columns if c != "target"]

        # Instantiate PurgedWalkForwardCV
        cv = PurgedWalkForwardCV(
            n_splits=CV_N_SPLITS,
            purge_sessions=CV_PURGE_SESSIONS,
            calib_sessions=CV_CALIB_SESSIONS,
            test_sessions=CV_TEST_SESSIONS,
            min_train_sessions=CV_MIN_TRAIN_SESSIONS,
        )

        folds = list(cv.split(df))
        fold_count = len(folds)

        # Evidence Level Verification
        evidence_level = row_data["evidence_level"]
        if ticker in ["ETERNAL.NS", "JIOFIN.NS", "MAXHEALTH.NS"]:
            assert evidence_level == "LIMITED", f"{ticker} must have evidence_level=LIMITED"
        else:
            assert evidence_level == "STANDARD", f"{ticker} must have evidence_level=STANDARD"

        # Final Candidate Training Plan
        # Dedicate last 60 sessions to Calibration, preceding observations to Train
        final_calib_count = CALIBRATION_WINDOW_SESSIONS
        final_train_count = n_samples - final_calib_count
        assert final_train_count >= CV_MIN_TRAIN_SESSIONS, (
            f"Insufficient final training sessions ({final_train_count}) for {ticker}"
        )

        # Version string
        dataset_hash = row_data["dataset_hash"]
        version = f"v2_cand_{ticker.replace('.NS', '')}_{self.config_hash[:8]}_{dataset_hash[:8]}"

        ticker_output_dir = self.output_dir / ticker

        return {
            "ticker": ticker,
            "version": version,
            "universe_id": UNIVERSE_ID,
            "dataset_path": str(dataset_path),
            "dataset_hash": dataset_hash,
            "dataset_rows": n_samples,
            "feature_count": len(feat_cols),
            "evidence_level": evidence_level,
            "wf_fold_count": fold_count,
            "folds": [
                {
                    "fold_id": f.fold_id,
                    "train_count": f.train_count,
                    "purge_count": f.purge_count,
                    "calib_count": f.calib_count,
                    "test_count": f.test_count,
                    "train_start": f.train_start,
                    "train_end": f.train_end,
                    "test_start": f.test_start,
                    "test_end": f.test_end,
                }
                for f in folds
            ],
            "final_train_rows": final_train_count,
            "final_calib_rows": final_calib_count,
            "candidate_dir": str(ticker_output_dir),
            "expected_model_file": f"model_{ticker}_{version}.json",
            "expected_calibrator_file": f"calibrator_{ticker}_{version}.json",
            "expected_manifest_file": f"manifest_{ticker}_{version}.json",
            "expected_provenance_file": f"provenance_{ticker}_{version}.json",
        }

    def train_ticker(self, ticker: str) -> Dict[str, Any]:
        """
        Executes the full training pipeline for a single ticker.
        Strictly prohibited during dry-run or testing phases.
        """
        if self.dry_run:
            raise RuntimeError("Cannot execute train_ticker during --dry-run mode.")

        plan = self.plan_ticker(ticker)
        dataset_path = Path(plan["dataset_path"])
        df = pd.read_parquet(dataset_path)

        feat_cols = [c for c in df.columns if c != "target"]
        X = df[feat_cols].values
        y = df["target"].values

        cv = PurgedWalkForwardCV(
            n_splits=CV_N_SPLITS,
            purge_sessions=CV_PURGE_SESSIONS,
            calib_sessions=CV_CALIB_SESSIONS,
            test_sessions=CV_TEST_SESSIONS,
            min_train_sessions=CV_MIN_TRAIN_SESSIONS,
        )

        fold_reports = []
        all_y_true = []
        all_y_pred = []
        all_probs = []

        # 1. Walk-Forward Cross-Validation
        for fold in cv.split(df):
            X_tr, y_tr = X[fold.train_indices], y[fold.train_indices]
            X_ca, y_ca = X[fold.calib_indices], y[fold.calib_indices]
            X_te, y_te = X[fold.test_indices], y[fold.test_indices]

            # Fold model training
            w_tr = compute_sqrt_inverse_frequency_weights(y_tr, num_classes=NUM_CLASSES, normalize=True)
            fold_clf = XGBClassifier(**FROZEN_XGBOOST_PARAMS)
            fold_clf.fit(X_tr, y_tr, sample_weight=w_tr)

            # Fold calibration
            fold_cal = TemperatureScalingCalibrator()
            raw_cal_probs = fold_clf.predict_proba(X_ca)
            fold_cal.fit(raw_cal_probs, y_ca)

            # Fold test prediction
            raw_test_probs = fold_clf.predict_proba(X_te)
            cal_test_probs = fold_cal.calibrate(raw_test_probs)
            test_preds = np.argmax(cal_test_probs, axis=1)

            fold_metrics = evaluate_full_metrics_suite(y_te, test_preds, cal_test_probs)
            fold_reports.append({
                "fold_id": fold.fold_id,
                "train_count": fold.train_count,
                "test_count": fold.test_count,
                "temperature": fold_cal.temperature,
                "metrics": fold_metrics,
            })

            all_y_true.extend(y_te)
            all_y_pred.extend(test_preds)
            all_probs.extend(cal_test_probs)

        aggregate_metrics = evaluate_full_metrics_suite(
            np.array(all_y_true),
            np.array(all_y_pred),
            np.array(all_probs),
        )

        # 2. Final Candidate Model Training
        # Dedicated Calibration Partition: last 60 sessions
        # Candidate Training Partition: preceding observations
        n_samples = len(df)
        train_idx = np.arange(0, n_samples - CALIBRATION_WINDOW_SESSIONS)
        calib_idx = np.arange(n_samples - CALIBRATION_WINDOW_SESSIONS, n_samples)

        X_train_final, y_train_final = X[train_idx], y[train_idx]
        X_calib_final, y_calib_final = X[calib_idx], y[calib_idx]

        w_train_final = compute_sqrt_inverse_frequency_weights(
            y_train_final, num_classes=NUM_CLASSES, normalize=True
        )

        final_model = XGBClassifier(**FROZEN_XGBOOST_PARAMS)
        final_model.fit(X_train_final, y_train_final, sample_weight=w_train_final)

        # Final Temperature Scaling Calibration
        final_calibrator = TemperatureScalingCalibrator()
        raw_final_calib_probs = final_model.predict_proba(X_calib_final)
        final_calibrator.fit(raw_final_calib_probs, y_calib_final)

        # 3. Serialization to Isolated Candidate Directory
        ticker_output_dir = Path(plan["candidate_dir"])
        ticker_output_dir.mkdir(parents=True, exist_ok=True)
        version = plan["version"]

        model_json_path = ticker_output_dir / plan["expected_model_file"]
        model_joblib_path = ticker_output_dir / f"model_{ticker}_{version}.joblib"
        calibrator_json_path = ticker_output_dir / plan["expected_calibrator_file"]
        manifest_json_path = ticker_output_dir / plan["expected_manifest_file"]
        provenance_json_path = ticker_output_dir / plan["expected_provenance_file"]
        registry_record_path = ticker_output_dir / "registry_record.json"

        # Save model JSON & joblib
        final_model.save_model(str(model_json_path))
        joblib.dump(final_model, model_joblib_path)

        with open(model_json_path, "rb") as f:
            model_json_hash = hashlib.sha256(f.read()).hexdigest()
        with open(model_joblib_path, "rb") as f:
            model_joblib_hash = hashlib.sha256(f.read()).hexdigest()

        # Save calibrator JSON
        calibrator_data = {
            "method": CALIBRATION_METHOD,
            "temperature": float(final_calibrator.temperature),
            "calibration_window_sessions": CALIBRATION_WINDOW_SESSIONS,
            "fitted": True,
            "calibration_samples": len(y_calib_final),
        }
        with open(calibrator_json_path, "w", encoding="utf-8") as f:
            json.dump(calibrator_data, f, indent=2)

        # Build candidate manifest
        manifest_data = {
            "ticker": ticker,
            "version": version,
            "status": "CANDIDATE",
            "universe_id": UNIVERSE_ID,
            "universe_membership_hash": UNIVERSE_HASH,
            "eligibility_policy": ELIGIBILITY_POLICY,
            "eligibility_policy_version": ELIGIBILITY_POLICY_VERSION,
            "dataset_path": plan["dataset_path"],
            "dataset_hash": plan["dataset_hash"],
            "feature_pipeline_hash": CANONICAL_FEATURE_HASH,
            "feature_count": CANONICAL_FEATURE_COUNT,
            "features": feat_cols,
            "target_horizon": TARGET_HORIZON,
            "theta_min": THETA_MIN,
            "alpha": ALPHA,
            "class_mapping": CLASS_MAPPING,
            "weighting_strategy": WEIGHTING_STRATEGY,
            "smote_enabled": SMOTE_ENABLED,
            "validation_fold_count": plan["wf_fold_count"],
            "validation_evidence_level": plan["evidence_level"],
            "calibration_method": CALIBRATION_METHOD,
            "calibration_window": CALIBRATION_WINDOW_SESSIONS,
            "xgboost_parameters": FROZEN_XGBOOST_PARAMS,
            "git_sha": self.git_commit,
            "config_hash": self.config_hash,
            "model_json_hash": model_json_hash,
            "model_joblib_hash": model_joblib_hash,
            "creation_timestamp": datetime.now(timezone.utc).isoformat(),
            "training_sample_count": len(train_idx),
            "calibration_sample_count": len(calib_idx),
            "calibrator": calibrator_data,
            "validation_metrics": {
                "folds": fold_reports,
                "aggregate": aggregate_metrics,
            },
        }
        with open(manifest_json_path, "w", encoding="utf-8") as f:
            json.dump(manifest_data, f, indent=2)

        with open(manifest_json_path, "rb") as f:
            manifest_hash = hashlib.sha256(f.read()).hexdigest()

        # Build provenance
        provenance_data = {
            "ticker": ticker,
            "version": version,
            "config": self.config.to_dict(),
            "config_hash": self.config_hash,
            "git_commit": self.git_commit,
            "executed_at": datetime.now(timezone.utc).isoformat(),
            "dataset_hash": plan["dataset_hash"],
            "artifact_hashes": {
                "model_json_hash": model_json_hash,
                "model_joblib_hash": model_joblib_hash,
                "manifest_hash": manifest_hash,
            },
            "status": "COMPLETED",
        }
        with open(provenance_json_path, "w", encoding="utf-8") as f:
            json.dump(provenance_data, f, indent=2)

        # Candidate registry record
        registry_record = {
            "ticker": ticker,
            "version": version,
            "status": "CANDIDATE",
            "model_hash": model_joblib_hash[:12],
            "feature_hash": CANONICAL_FEATURE_HASH,
            "feature_pipeline_version": CANONICAL_FEATURE_PIPELINE,
            "feature_pipeline_hash": CANONICAL_FEATURE_HASH,
            "dataset_hash": plan["dataset_hash"],
            "dataset_row_count": n_samples,
            "dataset_path": plan["dataset_path"],
            "target_definition": f"H={TARGET_HORIZON}_dynamic_atr",
            "evidence_level": plan["evidence_level"],
            "validation_folds": plan["wf_fold_count"],
            "metrics": aggregate_metrics,
            "artifact_dir": str(ticker_output_dir),
            "trained_at": datetime.now(timezone.utc).isoformat(),
        }
        with open(registry_record_path, "w", encoding="utf-8") as f:
            json.dump(registry_record, f, indent=2)

        # Attempt to insert into dedicated candidate MongoDB collection
        try:
            load_dotenv()
            mongo_uri = os.getenv("MONGO_URI")
            if mongo_uri:
                client = MongoClient(mongo_uri, serverSelectionTimeoutMS=3000)
                db = client["stock_market_db"]
                db[self.registry_collection].update_one(
                    {"ticker": ticker, "version": version},
                    {"$set": registry_record},
                    upsert=True,
                )
                logger.info(f"Registered {ticker} candidate in {self.registry_collection}")
        except Exception as e:
            logger.warning(f"Failed to record in MongoDB {self.registry_collection}: {e}")

        return {
            "ticker": ticker,
            "version": version,
            "status": "SUCCESS",
            "model_json_path": str(model_json_path),
            "model_joblib_path": str(model_joblib_path),
            "calibrator_path": str(calibrator_json_path),
            "manifest_path": str(manifest_json_path),
            "provenance_path": str(provenance_json_path),
            "metrics": aggregate_metrics,
        }

    def run_dry_run(self, tickers: Optional[List[str]] = None) -> Dict[str, Any]:
        """
        Executes complete non-training dry-run.
        Validates datasets, verifies split feasibility, generates plans,
        and saves diagnostic artifacts without fitting any models.
        """
        safety_report = self.run_preflight_safety_checks()

        target_tickers = tickers or UNIVERSE_MEMBERS
        plans = []
        validation_rows = []

        for ticker in target_tickers:
            plan = self.plan_ticker(ticker)
            plans.append(plan)

            validation_rows.append({
                "ticker": ticker,
                "status": "VALIDATED",
                "dataset_rows": plan["dataset_rows"],
                "feature_count": plan["feature_count"],
                "evidence_level": plan["evidence_level"],
                "wf_folds": plan["wf_fold_count"],
                "final_train_rows": plan["final_train_rows"],
                "final_calib_rows": plan["final_calib_rows"],
                "candidate_version": plan["version"],
                "dataset_path": plan["dataset_path"],
            })

        df_validation = pd.DataFrame(validation_rows)
        df_plans = pd.DataFrame([
            {
                "ticker": p["ticker"],
                "candidate_version": p["version"],
                "evidence_level": p["evidence_level"],
                "wf_folds": p["wf_fold_count"],
                "final_train_rows": p["final_train_rows"],
                "final_calib_rows": p["final_calib_rows"],
                "output_dir": p["candidate_dir"],
            }
            for p in plans
        ])

        dry_run_summary = {
            "phase": "PHASE_6_4_DRY_RUN",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "dry_run_status": "PASS",
            "universe_id": UNIVERSE_ID,
            "universe_membership_hash": UNIVERSE_HASH,
            "universe_members_count": len(target_tickers),
            "preflight_safety_checks": safety_report,
            "config_hash": self.config_hash,
            "git_commit": self.git_commit,
            "total_planned_candidates": len(plans),
            "models_fitted": 0,
            "candidate_output_dir": str(self.output_dir),
            "candidate_registry_collection": self.registry_collection,
            "manual_training_command": "python -m src.ml.candidate_runner --all",
        }

        return {
            "summary": dry_run_summary,
            "validation_df": df_validation,
            "plans_df": df_plans,
            "plans": plans,
        }


def main():
    parser = argparse.ArgumentParser(
        description="Phase 6.4 Candidate Training Runner & Freeze-Compliance Tool"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Execute preflight checks, plan validation, and artifact export without fitting models.",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Train candidate models for all 51 PROJECT_UNIVERSE_V1 tickers.",
    )
    parser.add_argument(
        "--ticker",
        type=str,
        help="Train a specific ticker candidate (e.g. INFY.NS).",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="saved_models_v2_candidates",
        help="Directory to save isolated candidate models.",
    )
    parser.add_argument(
        "--registry-collection",
        type=str,
        default=DEFAULT_CANDIDATE_REGISTRY_COLLECTION,
        help="MongoDB collection name for candidate registry records.",
    )

    args = parser.parse_args()

    # Logging setup
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )

    runner = CandidateTrainingRunner(
        output_dir=Path(args.output_dir),
        registry_collection=args.registry_collection,
        dry_run=args.dry_run,
    )

    if args.dry_run or (not args.all and not args.ticker):
        print("\n" + "=" * 80)
        print(" PHASE 6.4 — CANDIDATE TRAINING RUNNER DRY-RUN")
        print("=" * 80)

        result = runner.run_dry_run()
        summary = result["summary"]
        validation_df = result["validation_df"]

        print(f"\n[+] Universe: {summary['universe_id']} (Members: {summary['universe_members_count']})")
        print(f"[+] Universe Hash: {summary['universe_membership_hash']}")
        print(f"[+] Config Hash: {summary['config_hash']}")
        print(f"[+] Git Commit: {summary['git_commit']}")
        print(f"[+] Safety Checks: {summary['preflight_safety_checks']['passed_checks']}/{summary['preflight_safety_checks']['total_checks']} PASSED")
        print(f"[+] Models Fitted: {summary['models_fitted']} (Strict Zero Training Gate)")
        print(f"[+] Output Directory: {summary['candidate_output_dir']}")
        print(f"[+] Candidate Registry Collection: {summary['candidate_registry_collection']}")
        print(f"\n[+] Training Plan Summary:")
        print(validation_df[["ticker", "status", "dataset_rows", "evidence_level", "wf_folds", "final_train_rows", "final_calib_rows"]].to_string(index=False))

        print("\n" + "=" * 80)
        print(" MANUAL TRAINING COMMAND FOR USER EXECUTION:")
        print(f"   {summary['manual_training_command']}")
        print("=" * 80 + "\n")
        sys.exit(0)

    if args.all:
        print("\n" + "=" * 80)
        print(f" EXECUTING V2 CANDIDATE TRAINING ACROSS ALL {len(UNIVERSE_MEMBERS)} TICKERS")
        print("=" * 80)
        safety = runner.run_preflight_safety_checks()
        print(f"[+] Preflight checks verified: {safety['passed_checks']}/{safety['total_checks']}")

        success_count = 0
        for idx, ticker in enumerate(UNIVERSE_MEMBERS, start=1):
            print(f"\n[{idx}/{len(UNIVERSE_MEMBERS)}] Training candidate model for {ticker}...")
            res = runner.train_ticker(ticker)
            print(f"    --> Candidate {res['version']} saved to {res['model_joblib_path']}")
            print(f"    --> Agg Macro F1: {res['metrics'].get('macro_f1', 0.0):.4f}, LogLoss: {res['metrics'].get('logloss', 0.0):.4f}")
            success_count += 1

        print("\n" + "=" * 80)
        print(f" TRAINING COMPLETE: {success_count}/{len(UNIVERSE_MEMBERS)} Candidate Models Generated.")
        print(f" Artifacts: {runner.output_dir}/")
        print("=" * 80 + "\n")
        sys.exit(0)

    if args.ticker:
        print(f"\n[+] Training single candidate model for {args.ticker}...")
        runner.run_preflight_safety_checks()
        res = runner.train_ticker(args.ticker)
        print(f"    --> Candidate {res['version']} saved to {res['model_joblib_path']}")
        print(f"    --> Metrics: {res['metrics']}")
        sys.exit(0)


if __name__ == "__main__":
    main()
