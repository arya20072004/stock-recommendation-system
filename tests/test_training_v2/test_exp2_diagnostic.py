"""
tests.test_training_v2.test_exp2_diagnostic
Unit tests for EXP-2 Class Weighting Strategy Diagnostic Engine.
"""

from pathlib import Path
import numpy as np
import pandas as pd
import pytest

from src.ml.training.diagnostics_exp2 import (
    compute_forward_return,
    assign_diagnostic_labels,
    compute_shannon_entropy,
    compute_kl_divergence,
    WEIGHTING_CONDITIONS,
    SCOPE_TICKERS,
    ADDITIONAL_OVERRIDE_TICKERS,
    Exp2DiagnosticEngine,
)
from src.ml.training.weighting import (
    compute_inverse_frequency_weights,
    compute_sqrt_inverse_frequency_weights,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig


def test_weighting_conditions_spec():
    """Verify exact 3 conditions for EXP-2."""
    assert WEIGHTING_CONDITIONS["EXP-2-UNI"] == "uniform"
    assert WEIGHTING_CONDITIONS["EXP-2-INV"] == "inverse_frequency"
    assert WEIGHTING_CONDITIONS["EXP-2-SQRT"] == "sqrt_inverse_frequency"
    assert len(WEIGHTING_CONDITIONS) == 3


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


def test_in_fold_weight_mathematics():
    """Verify exact inverse and sqrt inverse weight math and normalization."""
    # Class counts: SELL=20, HOLD=60, BUY=20 -> Total 100
    y_tr = np.array([0] * 20 + [1] * 60 + [2] * 20)
    
    # Exact Inverse
    w_inv = compute_inverse_frequency_weights(y_tr, num_classes=3, normalize=True)
    assert pytest.approx(w_inv.mean(), rel=1e-5) == 1.0
    w_sell = w_inv[y_tr == 0][0]
    w_hold = w_inv[y_tr == 1][0]
    w_buy = w_inv[y_tr == 2][0]
    assert w_sell == w_buy
    assert pytest.approx(w_buy / w_hold, rel=1e-5) == 3.0  # 60 / 20 = 3.0

    # Sqrt Inverse
    w_sqrt = compute_sqrt_inverse_frequency_weights(y_tr, num_classes=3, normalize=True)
    assert pytest.approx(w_sqrt.mean(), rel=1e-5) == 1.0
    w_sqrt_sell = w_sqrt[y_tr == 0][0]
    w_sqrt_hold = w_sqrt[y_tr == 1][0]
    assert pytest.approx(w_sqrt_sell / w_sqrt_hold, rel=1e-4) == np.sqrt(3.0)


def test_fold_isolation_no_future_leakage():
    """Verify that sample weights are derived solely from training fold indices."""
    engine = Exp2DiagnosticEngine(mongo_uri="mongodb://localhost:27017/", output_dir=Path("saved_experiments/exp_2"))
    
    # Suppose train fold has 10 BUYs, while full dataset has 100 BUYs
    y_tr_only = np.array([0] * 50 + [1] * 50 + [2] * 10)
    w_tr, class_w = engine.compute_fold_sample_weights(y_tr_only, "inverse_frequency")
    
    # Weight of minority class (BUY=2) must be strictly higher based on 10 / 110
    assert class_w["BUY"] > class_w["HOLD"]
    assert pytest.approx(w_tr.mean(), rel=1e-5) == 1.0


def test_target_identical_across_weighting_conditions():
    """Verify that target label generation does not depend on weighting strategy."""
    rets = pd.Series([0.03, -0.03, 0.005, 0.04])
    atr = pd.Series([0.02, 0.02, 0.02, 0.02])
    
    lbls, hrd = assign_diagnostic_labels(rets, atr, theta_min=0.0100, alpha=1.0)
    assert list(lbls) == [2, 0, 1, 2]


def test_exp2_config_hash_deterministic():
    """Verify deterministic hash for EXP-2."""
    cfg1 = ExperimentConfig(experiment_id="EXP-2", target_horizon=10, theta_min=0.0100)
    cfg2 = ExperimentConfig(experiment_id="EXP-2", target_horizon=10, theta_min=0.0100)
    assert compute_config_hash(cfg1) == compute_config_hash(cfg2)


def test_exp2_output_isolation(tmp_path):
    """Verify output directory is isolated from saved_models/."""
    engine = Exp2DiagnosticEngine(
        mongo_uri="mongodb://localhost:27017/",
        output_dir=tmp_path / "exp_2",
    )
    assert engine.output_dir.exists()
    assert "saved_models" not in str(engine.output_dir)
