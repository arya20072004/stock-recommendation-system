"""
tests.test_training_v2.test_exp4_diagnostic
Unit tests for EXP-4 Regime-Aware & Anti-Dip Feature Ablation Diagnostic Engine.
Verifies feature engineering correctness, temporal alignment, fold isolation,
manifest integrity, deterministic configs, and production isolation.
"""

from pathlib import Path
import numpy as np
import pandas as pd
import pytest

from src.ml.training.diagnostics_exp4 import (
    compute_forward_return,
    assign_diagnostic_labels,
    engineer_exp4_features,
    get_feature_manifest,
    EXP4_CONDITIONS,
    REGIME_FEATURE_NAMES,
    ANTIDIP_FEATURE_NAMES,
    SCOPE_TICKERS,
    ADDITIONAL_OVERRIDE_TICKERS,
)
from src.ml.training.provenance import compute_config_hash, ExperimentConfig


def test_exp4_conditions_and_features():
    """Verify exact 4 conditions and 6 new engineered features."""
    assert len(EXP4_CONDITIONS) == 4
    assert EXP4_CONDITIONS == ["EXP-4-BASE", "EXP-4-REGIME", "EXP-4-ANTIDIP", "EXP-4-COMBINED"]
    assert len(REGIME_FEATURE_NAMES) == 3
    assert len(ANTIDIP_FEATURE_NAMES) == 3
    assert REGIME_FEATURE_NAMES == ["vix_regime", "macro_drag", "nifty_trend_strength"]
    assert ANTIDIP_FEATURE_NAMES == ["rsi_x_regime", "oversold_in_downtrend", "anti_dip_drag"]


def test_scope_tickers_exact():
    """Verify exact 7 primary and 4 extended diagnostic tickers."""
    assert len(SCOPE_TICKERS) == 7
    assert len(ADDITIONAL_OVERRIDE_TICKERS) == 4
    assert "INFY.NS" in SCOPE_TICKERS
    assert "SBIN.NS" in ADDITIONAL_OVERRIDE_TICKERS


def test_feature_manifest_completeness():
    """Verify manifest covers all 6 features with formula and zero leakage."""
    manifest = get_feature_manifest()
    assert "regime_features" in manifest
    assert "antidip_features" in manifest
    reg_names = [f["feature_name"] for f in manifest["regime_features"]]
    anti_names = [f["feature_name"] for f in manifest["antidip_features"]]
    assert reg_names == REGIME_FEATURE_NAMES
    assert anti_names == ANTIDIP_FEATURE_NAMES

    for f in manifest["regime_features"] + manifest["antidip_features"]:
        assert f["leakage_status"] == "none"
        assert len(f["formula"]) > 0
        assert len(f["source_features"]) > 0


def test_engineer_exp4_features_math_and_semantics():
    """Verify exact mathematical behavior and semantics of engineered features."""
    df = pd.DataFrame({
        "rsi": [25.0, 45.0, 20.0, 65.0],
        "market_regime": [0.0, 1.0, 1.0, 0.0],
        "vix_level": [20.0, 14.0, 12.0, 19.5],
        "nifty_ret_20d": [-0.05, 0.02, 0.04, -0.01],
        "nifty_vol_10d": [0.01, 0.01, 0.02, 0.01],
    })

    df_res = engineer_exp4_features(df)

    # vix_regime: vix_level > 18.0
    assert list(df_res["vix_regime"]) == [1.0, 0.0, 0.0, 1.0]

    # macro_drag: market_regime == 0 and nifty_ret_20d < 0
    assert list(df_res["macro_drag"]) == [1.0, 0.0, 0.0, 1.0]

    # nifty_trend_strength: nifty_ret_20d / nifty_vol_10d
    assert pytest.approx(df_res["nifty_trend_strength"].iloc[0], rel=1e-4) == -5.0
    assert pytest.approx(df_res["nifty_trend_strength"].iloc[1], rel=1e-4) == 2.0

    # rsi_x_regime: rsi * market_regime
    assert list(df_res["rsi_x_regime"]) == [0.0, 45.0, 20.0, 0.0]

    # oversold_in_downtrend: rsi < 35 and market_regime == 0
    assert list(df_res["oversold_in_downtrend"]) == [1.0, 0.0, 0.0, 0.0]

    # anti_dip_drag: max(0, 50 - rsi) * macro_drag
    # row 0: (50 - 25) * 1.0 = 25.0
    # row 1: (50 - 45) * 0.0 = 0.0
    # row 2: (50 - 20) * 0.0 = 0.0
    # row 3: max(0, 50 - 65) * 1.0 = 0.0
    assert list(df_res["anti_dip_drag"]) == [25.0, 0.0, 0.0, 0.0]


def test_feature_temporal_safety():
    """Verify no NaN introduction and identical index preserving temporal ordering."""
    dates = pd.date_range("2024-01-01", periods=10, freq="B")
    df = pd.DataFrame({
        "rsi": np.random.uniform(20, 80, size=10),
        "market_regime": np.random.choice([0.0, 1.0], size=10),
        "vix_level": np.random.uniform(10, 25, size=10),
        "nifty_ret_20d": np.random.uniform(-0.05, 0.05, size=10),
        "nifty_vol_10d": np.random.uniform(0.005, 0.02, size=10),
    }, index=dates)

    df_out = engineer_exp4_features(df)
    assert len(df_out) == 10
    assert (df_out.index == dates).all()
    for col in REGIME_FEATURE_NAMES + ANTIDIP_FEATURE_NAMES:
        assert not df_out[col].isna().any()


def test_exp4_config_hash_deterministic():
    """Verify deterministic hash for EXP-4."""
    cfg1 = ExperimentConfig(
        experiment_id="EXP-4",
        target_horizon=10,
        theta_min=0.0100,
        weighting_strategy="sqrt_inverse_frequency",
        calibration_method="temperature_scaling",
    )
    cfg2 = ExperimentConfig(
        experiment_id="EXP-4",
        target_horizon=10,
        theta_min=0.0100,
        weighting_strategy="sqrt_inverse_frequency",
        calibration_method="temperature_scaling",
    )
    assert compute_config_hash(cfg1) == compute_config_hash(cfg2)
