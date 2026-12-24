"""
tests.test_training_v2.test_exp1b_diagnostic
Unit tests for the EXP-1B Target Hurdle Sensitivity Diagnostic Engine.
"""

from pathlib import Path
import numpy as np
import pandas as pd
import pytest

from src.ml.training.diagnostics_exp1b import (
    compute_forward_return,
    assign_diagnostic_labels,
    compute_shannon_entropy,
    THETA_CONDITIONS,
    SCOPE_TICKERS,
    ADDITIONAL_OVERRIDE_TICKERS,
    Exp1bDiagnosticEngine,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig


def test_theta_conditions_spec():
    """Verify exact experimental conditions for EXP-1B."""
    assert THETA_CONDITIONS["EXP-1B-A"] == 0.0100
    assert THETA_CONDITIONS["EXP-1B-B"] == 0.0125
    assert THETA_CONDITIONS["EXP-1B-C"] == 0.0150
    assert len(THETA_CONDITIONS) == 3


def test_scope_tickers_exact():
    """Verify exact 7 primary and 4 extended tickers."""
    assert len(SCOPE_TICKERS) == 7
    assert "INFY.NS" in SCOPE_TICKERS
    assert "TCS.NS" in SCOPE_TICKERS
    assert len(ADDITIONAL_OVERRIDE_TICKERS) == 4
    assert "SBIN.NS" in ADDITIONAL_OVERRIDE_TICKERS


def test_compute_forward_return_strictly_h10():
    """Verify compute_forward_return enforces canonical H=10."""
    closes = pd.Series([100.0] * 15)
    ret_10 = compute_forward_return(closes, horizon=10)
    assert len(ret_10) == 15
    assert pytest.approx(ret_10.iloc[0], rel=1e-5) == 0.0

    # Strict rejection of non-10 horizons
    with pytest.raises(ValueError, match="strictly locks horizon to 10"):
        compute_forward_return(closes, horizon=5)

    with pytest.raises(ValueError, match="strictly locks horizon to 10"):
        compute_forward_return(closes, horizon=1)


def test_assign_diagnostic_labels_theta_sensitivity():
    """Verify label sensitivity as theta_min rises from 1.00% to 1.50%."""
    # A return of +1.10% (0.0110) with low ATR (0.0080)
    # Under theta_min = 1.00% (hurdle=0.0100): return > hurdle -> BUY (2)
    # Under theta_min = 1.25% (hurdle=0.0125): return < hurdle -> HOLD (1)
    # Under theta_min = 1.50% (hurdle=0.0150): return < hurdle -> HOLD (1)
    rets = pd.Series([0.0110])
    atr = pd.Series([0.0080])

    lbl_a, hrd_a = assign_diagnostic_labels(rets, atr, theta_min=0.0100)
    assert lbl_a.iloc[0] == 2  # BUY
    assert pytest.approx(hrd_a.iloc[0], rel=1e-5) == 0.0100

    lbl_b, hrd_b = assign_diagnostic_labels(rets, atr, theta_min=0.0125)
    assert lbl_b.iloc[0] == 1  # HOLD
    assert pytest.approx(hrd_b.iloc[0], rel=1e-5) == 0.0125

    lbl_c, hrd_c = assign_diagnostic_labels(rets, atr, theta_min=0.0150)
    assert lbl_c.iloc[0] == 1  # HOLD
    assert pytest.approx(hrd_c.iloc[0], rel=1e-5) == 0.0150


def test_compute_shannon_entropy():
    """Verify Shannon entropy math for uniform vs collapsed distributions."""
    # Perfectly balanced 3 classes: log2(3) = 1.58496 bits
    uniform_ent = compute_shannon_entropy([1/3, 1/3, 1/3])
    assert pytest.approx(uniform_ent, rel=1e-4) == 1.58496

    # Fully collapsed to 1 class: 0 bits
    collapsed_ent = compute_shannon_entropy([0.0, 1.0, 0.0])
    assert pytest.approx(collapsed_ent, abs=1e-5) == 0.0


def test_exp1b_config_hash_deterministic():
    """Verify deterministic hash generation for EXP-1B."""
    cfg1 = ExperimentConfig(experiment_id="EXP-1B", target_horizon=10, theta_min=0.0100)
    cfg2 = ExperimentConfig(experiment_id="EXP-1B", target_horizon=10, theta_min=0.0100)
    assert compute_config_hash(cfg1) == compute_config_hash(cfg2)


def test_exp1b_output_isolation(tmp_path):
    """Verify engine creates isolated output directory and protects saved_models/."""
    engine = Exp1bDiagnosticEngine(
        mongo_uri="mongodb://localhost:27017/",
        output_dir=tmp_path / "exp_1b",
    )
    assert engine.output_dir.exists()
    assert "saved_models" not in str(engine.output_dir)
