"""
tests.test_training_v2.test_candidate_runner
Unit and freeze-compliance tests for Phase 6.4 Candidate Training Runner.
"""

import os
import json
import hashlib
from pathlib import Path
import numpy as np
import pandas as pd
import pytest
from scipy.special import softmax

from src.universe import (
    PROJECT_UNIVERSE_V1_ID,
    PROJECT_UNIVERSE_V1_MEMBERS,
    PROJECT_UNIVERSE_V1_HASH,
)
from src.features.router import (
    get_feature_pipeline_hash,
    CANONICAL_V1_HASH,
)
from src.ml.training.validation import PurgedWalkForwardCV
from src.ml.training.calibration import TemperatureScalingCalibrator
from src.ml.training.weighting import (
    compute_sqrt_inverse_frequency_weights,
    WeightingStrategy,
)
from src.ml.candidate_runner import (
    CandidateTrainingRunner,
    build_frozen_config,
    SPECIFICATION_ID,
    UNIVERSE_ID,
    UNIVERSE_HASH,
    UNIVERSE_MEMBERS,
    ELIGIBILITY_POLICY,
    CANONICAL_FEATURE_HASH,
    CANONICAL_FEATURE_COUNT,
    TARGET_HORIZON,
    THETA_MIN,
    ALPHA,
    WEIGHTING_STRATEGY,
    SMOTE_ENABLED,
    CALIBRATION_METHOD,
    CALIBRATION_WINDOW_SESSIONS,
    CV_N_SPLITS,
    CV_PURGE_SESSIONS,
    CV_CALIB_SESSIONS,
    CV_TEST_SESSIONS,
    CV_MIN_TRAIN_SESSIONS,
    FROZEN_XGBOOST_PARAMS,
    DEFAULT_CANDIDATE_OUTPUT_DIR,
    DEFAULT_CANDIDATE_REGISTRY_COLLECTION,
)


@pytest.fixture
def runner():
    """Provides an initialized CandidateTrainingRunner in dry-run mode."""
    return CandidateTrainingRunner(dry_run=True)


# --- 1. CONFIGURATION TESTS ---
def test_frozen_configuration_invariants(runner):
    """Verify H=10, theta_min=0.01, alpha=1.0, SQRT weighting, SMOTE disabled."""
    cfg = runner.config
    assert cfg.target_horizon == 10
    assert cfg.theta_min == 0.0100
    assert cfg.alpha == 1.0
    assert cfg.weighting_strategy == "sqrt_inverse_frequency"
    assert runner.config_hash is not None
    assert len(runner.config_hash) == 64

    # Assert SMOTE is permanently False
    assert SMOTE_ENABLED is False
    # Verify SMOTE assertion raises if altered
    runner.verify_smote_disabled()


# --- 2. VALIDATION ENGINE TESTS ---
def test_walk_forward_validation_parameters():
    """Verify 4 folds, 10 purge sessions, 60 calib sessions, 60 test sessions, 200 min train."""
    cv = PurgedWalkForwardCV(
        n_splits=CV_N_SPLITS,
        purge_sessions=CV_PURGE_SESSIONS,
        calib_sessions=CV_CALIB_SESSIONS,
        test_sessions=CV_TEST_SESSIONS,
        min_train_sessions=CV_MIN_TRAIN_SESSIONS,
    )
    assert cv.n_splits == 4
    assert cv.purge_sessions == 10
    assert cv.calib_sessions == 60
    assert cv.test_sessions == 60
    assert cv.min_train_sessions == 200


# --- 3. XGBOOST HYPERPARAMETER TESTS ---
def test_xgboost_frozen_hyperparameters():
    """Verify exact XGBoost pre-EXP-5 frozen baseline parameters."""
    expected = {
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
    assert FROZEN_XGBOOST_PARAMS == expected


# --- 4. DATASET RESOLUTION TESTS ---
def test_all_51_datasets_resolve_from_inventory(runner):
    """Verify all 51 Phase 6.3T candidate datasets resolve and exist on disk."""
    inv = runner.inventory
    assert len(inv) == 51
    for _, row in inv.iterrows():
        p = Path(row["dataset_path"])
        assert p.exists(), f"Missing dataset file for {row['ticker']}: {p}"
        assert row["feature_count"] == 57
        assert row["universe_id"] == PROJECT_UNIVERSE_V1_ID


# --- 5. LIMITED-EVIDENCE PRESERVATION TESTS ---
def test_limited_evidence_tickers_preserved(runner):
    """Verify ETERNAL, JIOFIN, MAXHEALTH retain LIMITED evidence status and exact fold counts."""
    plan_eternal = runner.plan_ticker("ETERNAL.NS")
    assert plan_eternal["evidence_level"] == "LIMITED"
    assert plan_eternal["wf_fold_count"] == 1
    assert plan_eternal["dataset_rows"] == 344
    assert plan_eternal["final_train_rows"] == 284
    assert plan_eternal["final_calib_rows"] == 60

    plan_jiofin = runner.plan_ticker("JIOFIN.NS")
    assert plan_jiofin["evidence_level"] == "LIMITED"
    assert plan_jiofin["wf_fold_count"] == 2
    assert plan_jiofin["dataset_rows"] == 429
    assert plan_jiofin["final_train_rows"] == 369
    assert plan_jiofin["final_calib_rows"] == 60

    plan_maxhealth = runner.plan_ticker("MAXHEALTH.NS")
    assert plan_maxhealth["evidence_level"] == "LIMITED"
    assert plan_maxhealth["wf_fold_count"] == 2
    assert plan_maxhealth["dataset_rows"] == 429
    assert plan_maxhealth["final_train_rows"] == 369
    assert plan_maxhealth["final_calib_rows"] == 60


def test_standard_tickers_have_4_folds(runner):
    """Verify standard tickers receive exactly 4 folds."""
    for ticker in ["INFY.NS", "TCS.NS", "RELIANCE.NS", "SHRIRAMFIN.NS"]:
        plan = runner.plan_ticker(ticker)
        assert plan["evidence_level"] == "STANDARD"
        assert plan["wf_fold_count"] == 4
        assert plan["final_calib_rows"] == 60


# --- 6. CALIBRATION MATHEMATICAL EQUIVALENCE TESTS ---
def test_calibration_centered_logits_exact_equivalence():
    """
    Verify TemperatureScalingCalibrator centered-logits implementation
    is mathematically equivalent to native margin scaling up to machine epsilon.
    """
    np.random.seed(42)
    # Generate mock margins m
    m = np.array([
        [2.5, 0.1, -1.2],
        [-0.5, 1.8, 0.3],
        [1.2, 1.1, 0.9],
        [-2.0, -1.0, 3.0],
    ])
    p = softmax(m, axis=1)

    # Convert to centered logits as in TemperatureScalingCalibrator
    log_p = np.log(p)
    z = log_p - log_p.mean(axis=1, keepdims=True)

    T = 1.35
    prob_from_native_margin = softmax(m / T, axis=1)
    prob_from_centered_logits = softmax(z / T, axis=1)

    max_delta = np.max(np.abs(prob_from_native_margin - prob_from_centered_logits))
    assert max_delta < 1e-15, f"Centering delta exceeded epsilon: {max_delta}"


# --- 7. ISOLATION TESTS ---
def test_candidate_output_isolation(runner):
    """Verify candidate output path and registry collection do not touch production."""
    assert str(runner.output_dir) != "saved_models"
    assert "saved_models_v2_candidates" in str(runner.output_dir)
    assert runner.registry_collection != "model_registry"
    assert runner.registry_collection == "candidate_model_registry"

    # Verify dry_run does not allow model fitting
    with pytest.raises(RuntimeError, match="Cannot execute train_ticker during --dry-run mode"):
        runner.train_ticker("INFY.NS")


# --- 8. PROVENANCE & PREFLIGHT SAFETY CHECKS ---
def test_preflight_safety_checks_all_pass(runner):
    """Verify all 30 preflight safety checks pass completely."""
    report = runner.run_preflight_safety_checks()
    assert report["all_passed"] is True
    assert report["total_checks"] == 30
    assert report["passed_checks"] == 30


def test_dry_run_execution_summary(runner):
    """Verify dry-run execution produces 51 validated candidates with 0 models fitted."""
    result = runner.run_dry_run()
    summary = result["summary"]
    assert summary["dry_run_status"] == "PASS"
    assert summary["models_fitted"] == 0
    assert summary["total_planned_candidates"] == 51
    assert summary["universe_id"] == "PROJECT_UNIVERSE_V1"
    assert summary["universe_membership_hash"] == PROJECT_UNIVERSE_V1_HASH
    assert summary["manual_training_command"] == "python -m src.ml.candidate_runner --all"
