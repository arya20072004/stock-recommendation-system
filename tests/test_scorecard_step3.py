"""Tests for the step-3 candidate feature families and pooled models (offline)."""

import numpy as np
import pandas as pd
import pytest

from src.scorecard.extra_features import (
    delivery_features, earnings_features, price_volume_features,
)
from src.scorecard.metrics import feature_ic_table
from src.scorecard.models import PooledCrossSectional, market_wide_columns, pooled_model_factories
from src.scorecard.targets import relative_tercile

RNG = np.random.default_rng(11)
TICKERS = ["AAA.NS", "BBB.NS", "CCC.NS", "DDD.NS"]


def _ohlcv(n=320):
    sessions = pd.bdate_range("2023-01-02", periods=n)
    close = pd.DataFrame(100 * np.exp(np.cumsum(RNG.normal(0, 0.015, (n, len(TICKERS))), axis=0)),
                         index=sessions, columns=TICKERS)
    high = close * 1.01
    volume = pd.DataFrame(RNG.integers(1e5, 1e6, (n, len(TICKERS))), index=sessions, columns=TICKERS).astype(float)
    nifty = pd.Series(10000 * np.exp(np.cumsum(RNG.normal(0, 0.01, n))), index=sessions)
    return {"open": close, "high": high, "low": close * 0.99, "close": close, "volume": volume}, nifty


# ---------------------------------------------------------------- no look-ahead

def test_price_volume_features_use_only_past_data():
    ohlcv, nifty = _ohlcv()
    sectors = {t: "S1" if i < 2 else "S2" for i, t in enumerate(TICKERS)}
    base = price_volume_features(ohlcv, nifty, sectors)
    k = 290
    shocked = {key: frame.copy() for key, frame in ohlcv.items()}
    shocked["close"].iloc[k:] *= 1.5
    shocked["high"].iloc[k:] *= 1.5
    shocked["volume"].iloc[k:] *= 7
    nifty_shocked = nifty.copy()
    nifty_shocked.iloc[k:] *= 0.8
    after = price_volume_features(shocked, nifty_shocked, sectors)
    for name in base:
        # rows up to and including k use data through k-1 only -> unchanged
        pd.testing.assert_frame_equal(base[name].iloc[: k + 1], after[name].iloc[: k + 1], check_names=False)
        assert not base[name].iloc[k + 1:].equals(after[name].iloc[k + 1:]) or name == "pv_dist_52w_high"


def test_delivery_features_use_only_past_data():
    ohlcv, _ = _ohlcv(120)
    sessions = ohlcv["close"].index
    rows = []
    for d in sessions:
        for t in TICKERS:
            rows.append({"date": d, "symbol": t.replace(".NS", ""), "deliv_qty": 1e5, "deliv_per": 50.0,
                         "traded_qty": 2e5})
    delivery = pd.DataFrame(rows)
    base = delivery_features(delivery, TICKERS, sessions, ohlcv["close"])
    k = 100
    delivery.loc[delivery["date"] >= sessions[k], ["deliv_qty", "deliv_per"]] = [9e5, 90.0]
    after = delivery_features(delivery, TICKERS, sessions, ohlcv["close"])
    for name in base:
        pd.testing.assert_frame_equal(base[name].iloc[: k + 1], after[name].iloc[: k + 1], check_names=False)
    assert after["dlv_pct_5d"].iloc[k + 1].gt(base["dlv_pct_5d"].iloc[k + 1]).all()


def test_earnings_known_only_after_announcement_session():
    sessions = pd.bdate_range("2024-01-01", periods=40)
    events = pd.DataFrame({
        "ticker": ["AAA.NS", "AAA.NS"],
        "announce_date": [sessions[10], sessions[30] + pd.Timedelta(days=60)],  # second is a future, unreported date
        "surprise_pct": [12.0, np.nan],
        "reported_eps": [5.0, np.nan],
    })
    feats = earnings_features(events, sessions, ["AAA.NS", "BBB.NS"])
    surprise = feats["earn_last_surprise"]["AAA.NS"]
    since = feats["earn_sessions_since"]["AAA.NS"]
    # announced on session 10 -> known at close of session 11 -> usable on row 12
    assert surprise.iloc[:12].isna().all()
    assert surprise.iloc[12] == 12.0 and since.iloc[12] == 0
    assert since.iloc[20] == 8
    assert feats["earn_last_surprise"]["BBB.NS"].isna().all()


# ---------------------------------------------------------------- pooled model

def _pooled_panel(n_dates=120, n_tickers=30, strength=2.0):
    dates = pd.bdate_range("2023-01-02", periods=n_dates)
    tickers = [f"T{i:02d}.NS" for i in range(n_tickers)]
    idx = pd.MultiIndex.from_product([dates, tickers], names=["date", "ticker"])
    signal = RNG.normal(size=len(idx))
    market = np.repeat(RNG.normal(size=n_dates), n_tickers)
    return pd.DataFrame({
        "stock_sig": signal * 1000 + np.repeat(np.arange(n_dates), n_tickers),  # drifting level, ranks matter
        "noise": RNG.normal(size=len(idx)),
        "vix_level": market,
        "nifty_ret_20d": market,
        "rel_fwd_ret": strength * 0.01 * signal + RNG.normal(scale=0.02, size=len(idx)),
        "excluded": False,
    }, index=idx)


def test_market_wide_detection():
    panel = _pooled_panel()
    assert set(market_wide_columns(panel, ["stock_sig", "noise", "vix_level"])) == {"vix_level"}


def test_pooled_models_learn_cross_sectional_signal():
    panel = _pooled_panel()
    y = relative_tercile(panel).dropna().astype(int)
    frame = panel.loc[y.index]
    dates = frame.index.get_level_values("date").unique()
    train = frame[frame.index.get_level_values("date") < dates[80]]
    test = frame[frame.index.get_level_values("date") >= dates[80]]
    for estimator in ("xgb", "logit"):
        model = PooledCrossSectional(["stock_sig", "noise", "vix_level"], estimator,
                                     context_features=("nifty_ret_20d",), params=None)
        model.fit(train, y.loc[train.index])
        assert "vix_level" not in model.stock_features_
        proba = model.predict_proba(test)
        np.testing.assert_allclose(proba.sum(axis=1), 1.0, atol=1e-6)
        score = pd.Series(model.score(test, proba), index=test.index)
        ic = pd.DataFrame({"s": score, "r": test["rel_fwd_ret"]}).groupby(level="date").apply(
            lambda g: g["s"].rank().corr(g["r"].rank())).mean()
        assert ic > 0.3, estimator


def test_pooled_factories_cover_ablation_ladder():
    factories = pooled_model_factories(["rsi"], {"pv": ["pv_rel_ret_5d"], "oi": ["oi_total_chg_5d"], "dlv": []})
    assert {"pooled_logit_v1", "pooled_xgb_v1", "pooled_xgb_v1+pv", "pooled_xgb_v1+oi",
            "pooled_xgb_new_only", "pooled_xgb_all", "pooled_logit_all"} <= set(factories)
    assert "pooled_xgb_v1+dlv" not in factories
    assert factories["pooled_xgb_v1+pv"]().candidate_features == ["rsi", "pv_rel_ret_5d"]


def test_feature_ic_table_flags_stable_signal():
    panel = _pooled_panel(n_dates=200, strength=2.0)
    table = feature_ic_table(panel, ["stock_sig", "noise"], horizon=10,
                             split_date=panel.index.get_level_values("date")[0] + pd.Timedelta(days=140),
                             min_names=20)
    top = table.iloc[0]
    assert top["feature"] == "stock_sig" and top["ic_mean"] > 0.3 and top["sign_stable"]
