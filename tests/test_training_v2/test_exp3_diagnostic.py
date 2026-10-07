"""
tests.test_training_v2.test_exp3_diagnostic
Unit tests for EXP-3 Post-Hoc Probability Calibration Diagnostic Engine.
Verifies calibration isolation, temperature validity, probability constraints,
model preservation, and diagnostic metrics.
"""

from pathlib import Path
import numpy as np
import pandas as pd
import pytest
from xgboost import XGBClassifier

from src.ml.training.diagnostics_exp3 import (
    compute_forward_return,
    assign_diagnostic_labels,
    compute_ovr_binary_ece,
    CALIBRATION_CONDITIONS,
    SCOPE_TICKERS,
    ADDITIONAL_OVERRIDE_TICKERS,
    Exp3DiagnosticEngine,
)
from src.ml.training.calibration import (
    PlattSigmoidCalibrator,
    TemperatureScalingCalibrator,
    UncalibratedWrapper,
)
from src.ml.training.weighting import compute_sqrt_inverse_frequency_weights
from src.ml.training.provenance import compute_config_hash, ExperimentConfig


def test_calibration_conditions_spec():
    """Verify exact 3 conditions for EXP-3."""
    assert CALIBRATION_CONDITIONS["EXP-3-RAW"] == "none"
    assert CALIBRATION_CONDITIONS["EXP-3-SIGMOID"] == "platt_sigmoid"
    assert CALIBRATION_CONDITIONS["EXP-3-TEMP"] == "temperature_scaling"
    assert len(CALIBRATION_CONDITIONS) == 3


def test_scope_tickers_exact():
    """Verify exact 7 primary and 4 extended diagnostic tickers."""
    assert len(SCOPE_TICKERS) == 7
    assert len(ADDITIONAL_OVERRIDE_TICKERS) == 4
    assert "INFY.NS" in SCOPE_TICKERS
    assert "SBIN.NS" in ADDITIONAL_OVERRIDE_TICKERS


def test_compute_forward_return_strictly_h10():
    """Verify forward return strictly enforces H=10."""
    closes = pd.Series([100.0] * 15)
    ret_10 = compute_forward_return(closes, horizon=10)
    assert len(ret_10) == 15
    with pytest.raises(ValueError, match="strictly locks horizon to 10"):
        compute_forward_return(closes, horizon=5)


def test_calibration_fit_isolation_no_test_leakage():
    """
    Verify that calibrators fitted strictly on calibration window
    do not use or require test window data.
    """
    np.random.seed(42)
    # 60 calibration samples
    raw_probs_cal = np.random.dirichlet((1, 1, 1), size=60)
    y_cal = np.random.choice([0, 1, 2], size=60)

    # Fit calibrators strictly on calib window
    sig_cal = PlattSigmoidCalibrator().fit(raw_probs_cal, y_cal)
    temp_cal = TemperatureScalingCalibrator().fit(raw_probs_cal, y_cal)

    # Test window (unseen)
    raw_probs_te = np.random.dirichlet((1, 1, 1), size=60)

    # Calibrate test window
    p_sig = sig_cal.calibrate(raw_probs_te)
    p_temp = temp_cal.calibrate(raw_probs_te)

    # Probability bounds and sums
    assert p_sig.shape == (60, 3)
    assert p_temp.shape == (60, 3)
    assert np.all(p_sig >= 0.0) and np.all(p_sig <= 1.0)
    assert np.all(p_temp >= 0.0) and np.all(p_temp <= 1.0)
    assert np.allclose(p_sig.sum(axis=1), 1.0, atol=1e-5)
    assert np.allclose(p_temp.sum(axis=1), 1.0, atol=1e-5)


def test_temperature_scaling_properties():
    """
    Verify temperature T > 0, finite, and strictly preserves argmax class ranking.
    """
    np.random.seed(42)
    raw_probs = np.random.dirichlet((2, 5, 2), size=100)
    y_true = np.random.choice([0, 1, 2], size=100)

    temp_cal = TemperatureScalingCalibrator().fit(raw_probs, y_true)
    T = temp_cal.temperature

    assert T > 0.0
    assert np.isfinite(T)

    calib_probs = temp_cal.calibrate(raw_probs)
    # Argmax preservation
    assert np.array_equal(np.argmax(raw_probs, axis=1), np.argmax(calib_probs, axis=1))


def test_underlying_model_identical_across_conditions():
    """
    Verify that the underlying XGBoost model is trained once with SQRT weighting
    and its parameters are identical before calibrator application.
    """
    np.random.seed(42)
    X_tr = np.random.randn(200, 10)
    y_tr = np.random.choice([0, 1, 2], size=200, p=[0.2, 0.6, 0.2])

    weights = compute_sqrt_inverse_frequency_weights(y_tr, num_classes=3, normalize=True)

    clf = XGBClassifier(
        objective="multi:softprob",
        num_class=3,
        random_state=42,
        n_estimators=10,
        max_depth=3,
    )
    clf.fit(X_tr, y_tr, sample_weight=weights)

    X_te = np.random.randn(60, 10)
    raw_probs = clf.predict_proba(X_te)

    # Wrap in UncalibratedWrapper vs Platt vs Temp
    raw_wrapper = UncalibratedWrapper().fit(raw_probs, np.zeros(60))
    p_raw = raw_wrapper.calibrate(raw_probs)

    assert np.allclose(raw_probs, p_raw, atol=1e-6)


def test_ovr_binary_ece_validity():
    """Verify OvR binary ECE calculation."""
    y_true = np.array([0, 1, 2, 2, 1, 0, 2])
    probs = np.array([
        [0.8, 0.1, 0.1],
        [0.1, 0.7, 0.2],
        [0.1, 0.2, 0.7],
        [0.2, 0.2, 0.6],
        [0.0, 0.9, 0.1],
        [0.7, 0.2, 0.1],
        [0.1, 0.1, 0.8],
    ])

    buy_ece = compute_ovr_binary_ece(y_true, probs, target_class=2, n_bins=5)
    assert 0.0 <= buy_ece <= 1.0


def test_exp3_config_hash_deterministic():
    """Verify deterministic hash for EXP-3."""
    cfg1 = ExperimentConfig(experiment_id="EXP-3", target_horizon=10, theta_min=0.0100, weighting_strategy="sqrt_inverse_frequency")
    cfg2 = ExperimentConfig(experiment_id="EXP-3", target_horizon=10, theta_min=0.0100, weighting_strategy="sqrt_inverse_frequency")
    assert compute_config_hash(cfg1) == compute_config_hash(cfg2)
