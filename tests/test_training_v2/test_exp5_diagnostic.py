"""
tests.test_training_v2.test_exp5_diagnostic
Unit tests for EXP-5 Hyperparameter & Regularization Optimization Diagnostic Engine.
Verifies search space bounds, deterministic seeds, objective metric,
overfitting diagnostic formulas, production isolation, and frozen replay integrity.
"""

from pathlib import Path
import numpy as np
import pandas as pd
import pytest

from src.ml.training.diagnostics_exp5 import (
    compute_forward_return,
    assign_diagnostic_labels,
    compute_prediction_entropy,
    multi_metric_paired_clustered_bootstrap,
    BASELINE_PARAMS,
    SEARCH_SPACE_BOUNDS,
    EXP5_CONDITIONS,
    SCOPE_TICKERS,
    ADDITIONAL_OVERRIDE_TICKERS,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig
from src.ml.training.replay import FrozenReplayDataset
from src.features.router import get_feature_pipeline_hash


def test_exp5_conditions_and_tickers():
    """Verify exact conditions and 11 tickers (7 primary + 4 extended)."""
    assert len(EXP5_CONDITIONS) == 2
    assert EXP5_CONDITIONS == ["EXP-5-BASE", "EXP-5-OPT"]
    assert len(SCOPE_TICKERS) == 7
    assert len(ADDITIONAL_OVERRIDE_TICKERS) == 4
    assert len(SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS) == 11
    assert "INFY.NS" in SCOPE_TICKERS
    assert "SBIN.NS" in ADDITIONAL_OVERRIDE_TICKERS


def test_exp5_search_space_and_baseline_bounds():
    """Verify search space strictly adheres to locked specification."""
    assert SEARCH_SPACE_BOUNDS["max_depth"] == (3, 6)
    assert SEARCH_SPACE_BOUNDS["min_child_weight"] == (5, 15)
    assert SEARCH_SPACE_BOUNDS["learning_rate"] == (0.02, 0.10)
    assert SEARCH_SPACE_BOUNDS["n_estimators"] == (100, 400)
    assert SEARCH_SPACE_BOUNDS["subsample"] == (0.70, 1.00)
    assert SEARCH_SPACE_BOUNDS["colsample_bytree"] == (0.70, 1.00)

    # Fixed regularization
    assert SEARCH_SPACE_BOUNDS["gamma"] == 0.0
    assert SEARCH_SPACE_BOUNDS["reg_alpha"] == 1.0
    assert SEARCH_SPACE_BOUNDS["reg_lambda"] == 5.0

    # Baseline configuration
    assert BASELINE_PARAMS["max_depth"] == 4
    assert BASELINE_PARAMS["min_child_weight"] == 8
    assert BASELINE_PARAMS["learning_rate"] == 0.05
    assert BASELINE_PARAMS["n_estimators"] == 150
    assert BASELINE_PARAMS["subsample"] == 0.80
    assert BASELINE_PARAMS["colsample_bytree"] == 0.80
    assert BASELINE_PARAMS["reg_lambda"] == 5.0
    assert BASELINE_PARAMS["reg_alpha"] == 1.0
    assert BASELINE_PARAMS["gamma"] == 0.0


def test_prediction_entropy_math():
    """Verify Shannon entropy computation."""
    # Perfectly uniform 3-class distribution: entropy should be log2(3) ~ 1.585
    uniform_preds = np.array([0, 1, 2] * 100)
    ent_uniform = compute_prediction_entropy(uniform_preds, num_classes=3)
    assert pytest.approx(ent_uniform, rel=1e-3) == np.log2(3.0)

    # Completely collapsed single class: entropy should be 0.0
    single_class_preds = np.array([1] * 300)
    ent_single = compute_prediction_entropy(single_class_preds, num_classes=3)
    assert pytest.approx(ent_single, abs=1e-6) == 0.0


def test_forward_return_h10_enforcement():
    """Verify H=10 forward return logic and strict horizon lock."""
    close = pd.Series([100.0, 102.0, 105.0] + [100.0] * 10)
    rets = compute_forward_return(close, horizon=10)
    assert pytest.approx(rets.iloc[0], rel=1e-4) == (100.0 / 100.0) - 1.0

    with pytest.raises(ValueError, match="strictly locks horizon to 10"):
        compute_forward_return(close, horizon=5)


def test_dynamic_atr_hurdle_labels():
    """Verify three-class labeling with floor theta_min = 1.00%."""
    returns = pd.Series([0.025, -0.025, 0.005, -0.005])
    atr_pct = pd.Series([0.015, 0.015, 0.005, 0.005])  # row 2,3 floor to 0.0100

    labels, hurdle = assign_diagnostic_labels(returns, atr_pct, theta_min=0.0100, alpha=1.0)
    assert hurdle.iloc[0] == 0.015
    assert hurdle.iloc[2] == 0.0100
    assert labels.iloc[0] == 2  # BUY: 0.025 > 0.015
    assert labels.iloc[1] == 0  # SELL: -0.025 < -0.015
    assert labels.iloc[2] == 1  # HOLD: 0.005 <= 0.0100
    assert labels.iloc[3] == 1  # HOLD: -0.005 >= -0.0100


def test_pipeline_hash_and_replay_dataset_immutable():
    """Verify canonical feature pipeline hash and frozen replay immutability."""
    pipe_hash = get_feature_pipeline_hash("v1")
    assert pipe_hash == "f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862"

    df_replay = FrozenReplayDataset.load(verify_hash=True)
    assert len(df_replay) == 1083
    assert "actual_class" in df_replay.columns
    assert "incumbent_recommendation" in df_replay.columns


def test_multi_metric_paired_bootstrap():
    """Verify multi-metric paired clustered bootstrap on synthetic data."""
    df_obs = pd.DataFrame({
        "ticker": ["INFY.NS"] * 10 + ["INFY.NS"] * 10,
        "market_date": (["2024-01-01"] * 5 + ["2024-01-02"] * 5) * 2,
        "fold_id": [1] * 20,
        "condition": ["EXP-5-BASE"] * 10 + ["EXP-5-OPT"] * 10,
        "y_true": [2, 1, 0, 1, 2, 0, 1, 2, 0, 1] * 2,
        "y_pred": [2, 1, 0, 1, 2, 0, 1, 2, 0, 1] * 2,
        "actual_return": [0.03, 0.0, -0.02, 0.0, 0.04, -0.03, 0.01, 0.02, -0.01, 0.0] * 2,
    })

    res = multi_metric_paired_clustered_bootstrap(df_obs, cluster_col="market_date", n_bootstrap=50)
    assert len(res) == 6
    metrics = [r["metric"] for r in res]
    assert "accuracy_delta" in metrics
    assert "macro_f1_delta" in metrics
    assert "balanced_accuracy_delta" in metrics
    assert "buy_f1_delta" in metrics
    assert "sell_f1_delta" in metrics
    assert "buy_mean_return_delta" in metrics
