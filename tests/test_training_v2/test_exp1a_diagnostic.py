"""
tests.test_training_v2.test_exp1a_diagnostic
Unit tests for the EXP-1A Horizon Unification Diagnostic Engine.
"""

from pathlib import Path
import numpy as np
import pandas as pd
import pytest

from src.ml.training.diagnostics_exp1a import (
    compute_forward_return,
    assign_diagnostic_labels,
    LEGACY_HORIZON_MAP,
    SCOPE_TICKERS,
    Exp1aDiagnosticEngine,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig


def test_legacy_horizon_mapping_values():
    """Verify exact documented historical horizons for diagnostic tickers."""
    # Overridden IT tickers
    assert LEGACY_HORIZON_MAP["INFY.NS"] == 5
    assert LEGACY_HORIZON_MAP["WIPRO.NS"] == 5
    assert LEGACY_HORIZON_MAP["HCLTECH.NS"] == 5

    # Non-overridden control tickers
    assert LEGACY_HORIZON_MAP["TCS.NS"] == 10
    assert LEGACY_HORIZON_MAP["TECHM.NS"] == 10
    assert LEGACY_HORIZON_MAP["NESTLEIND.NS"] == 10
    assert LEGACY_HORIZON_MAP["HINDUNILVR.NS"] == 10

    # Other legacy overrides
    assert LEGACY_HORIZON_MAP["NTPC.NS"] == 5
    assert LEGACY_HORIZON_MAP["POWERGRID.NS"] == 5
    assert LEGACY_HORIZON_MAP["BAJAJFINSV.NS"] == 5
    assert LEGACY_HORIZON_MAP["SBIN.NS"] == 5


def test_compute_forward_return_exact():
    """Verify forward return math across horizons."""
    closes = pd.Series([100.0, 102.0, 105.0, 110.0, 108.0, 120.0])
    
    # H=1
    ret_1 = compute_forward_return(closes, horizon=1)
    assert pytest.approx(ret_1.iloc[0], rel=1e-5) == 0.02  # 102/100 - 1
    assert pd.isna(ret_1.iloc[-1])

    # H=5
    ret_5 = compute_forward_return(closes, horizon=5)
    assert pytest.approx(ret_5.iloc[0], rel=1e-5) == 0.20  # 120/100 - 1
    assert pd.isna(ret_5.iloc[1])

    # Invalid horizon
    with pytest.raises(ValueError):
        compute_forward_return(closes, horizon=0)


def test_assign_diagnostic_labels_exact():
    """Verify dynamic hurdle thresholding and label disjunction."""
    rets = pd.Series([0.05, -0.05, 0.005, -0.005, np.nan])
    atr_pct = pd.Series([0.02, 0.02, 0.02, 0.02, 0.02])

    labels, hurdles = assign_diagnostic_labels(rets, atr_pct, theta_min=0.0100)

    assert labels.iloc[0] == 2   # BUY (0.05 > 0.02)
    assert labels.iloc[1] == 0   # SELL (-0.05 < -0.02)
    assert labels.iloc[2] == 1   # HOLD (0.005 in [-0.02, 0.02])
    assert labels.iloc[3] == 1   # HOLD (-0.005 in [-0.02, 0.02])
    assert labels.iloc[4] == -1  # Masked NaN


def test_exp1a_config_hash_deterministic():
    """Verify deterministic hash generation for EXP-1A."""
    cfg1 = ExperimentConfig(experiment_id="EXP-1A", target_horizon=10, theta_min=0.0100)
    cfg2 = ExperimentConfig(experiment_id="EXP-1A", target_horizon=10, theta_min=0.0100)
    assert compute_config_hash(cfg1) == compute_config_hash(cfg2)


def test_exp1a_output_isolation(tmp_path):
    """Verify engine creates isolated output directory and does not touch saved_models/."""
    engine = Exp1aDiagnosticEngine(
        mongo_uri="mongodb://localhost:27017/",
        output_dir=tmp_path / "exp_1a",
    )
    assert engine.output_dir.exists()
    assert str(engine.output_dir) != "saved_models"
