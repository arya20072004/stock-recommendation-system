"""Unit tests for src/scorecard (no network / database access)."""

import numpy as np
import pandas as pd
import pytest

from src.scorecard.live import _nth_session_after
from src.scorecard.metrics import classification_metrics, daily_long_short, daily_rank_ic, ranking_metrics
from src.scorecard.models import CrossSectionalRule, LegacyPerTickerXGB, TickerPrior
from src.scorecard.panel import detect_corporate_action_jumps, exclusion_matrix, forward_returns
from src.scorecard.runner import ScorecardConfig, run_scorecard
from src.scorecard.splits import fold_frames, walk_forward_folds
from src.scorecard.targets import legacy_absolute, relative_tercile

RNG = np.random.default_rng(7)


def _synthetic_panel(n_dates=700, n_tickers=25, signal_strength=0.0):
    dates = pd.bdate_range("2020-01-01", periods=n_dates)
    tickers = [f"T{i:02d}.NS" for i in range(n_tickers)]
    idx = pd.MultiIndex.from_product([dates, tickers], names=["date", "ticker"])
    signal = RNG.normal(size=len(idx))
    rel = signal_strength * signal * 0.02 + RNG.normal(scale=0.03, size=len(idx))
    market = np.repeat(RNG.normal(scale=0.02, size=n_dates), n_tickers)
    panel = pd.DataFrame({
        "mom_20d": signal, "rev_5d": -signal, "mom_12_1": RNG.normal(size=len(idx)),
        "f1": signal + RNG.normal(scale=0.5, size=len(idx)), "f2": RNG.normal(size=len(idx)),
        "atr_pct": 0.015, "rel_fwd_ret": rel, "nifty_fwd_ret": market, "fwd_ret": rel + market,
        "excluded": False,
    }, index=idx)
    return panel


# ---------------------------------------------------------------- splits

def test_walk_forward_folds_purge_and_cover():
    dates = pd.bdate_range("2020-01-01", periods=800)
    folds = walk_forward_folds(dates, horizon=10, min_train_sessions=500, test_sessions=63)
    assert len(folds) == 5
    for fold in folds:
        test_start_pos = dates.get_loc(fold.test_start)
        train_end_pos = dates.get_loc(fold.train_end)
        # last training label window (t .. t+10) ends before the first test session
        assert train_end_pos + 10 < test_start_pos
        assert fold.n_train_sessions >= 500
    for a, b in zip(folds, folds[1:]):
        assert a.test_end < b.test_start
    assert folds[-1].test_end == dates[-1]


def test_walk_forward_folds_requires_enough_history():
    with pytest.raises(ValueError):
        walk_forward_folds(pd.bdate_range("2020-01-01", periods=100), horizon=10, min_train_sessions=500)


def test_fold_frames_split_by_date():
    panel = _synthetic_panel(n_dates=600, n_tickers=3)
    fold = walk_forward_folds(panel.index.get_level_values("date"), 10, 500, 63)[0]
    train, test = fold_frames(panel, fold)
    assert train.index.get_level_values("date").max() == fold.train_end
    assert test.index.get_level_values("date").min() == fold.test_start


# ---------------------------------------------------------------- targets

def test_relative_tercile_is_balanced_and_market_neutral():
    panel = _synthetic_panel(n_dates=50, n_tickers=30)
    labels = relative_tercile(panel)
    shares = labels.value_counts(normalize=True)
    assert all(abs(shares[c] - 1 / 3) < 0.02 for c in (0.0, 1.0, 2.0))
    shifted = panel.copy()
    shifted["rel_fwd_ret"] += 0.05  # a market-wide move must not change the labels
    pd.testing.assert_series_equal(labels, relative_tercile(shifted))


def test_relative_tercile_needs_enough_names():
    panel = _synthetic_panel(n_dates=5, n_tickers=10)
    assert relative_tercile(panel, min_names=20).isna().all()


def test_legacy_absolute_matches_production_threshold():
    idx = pd.MultiIndex.from_product([[pd.Timestamp("2024-01-02")], ["NTPC.NS", "TCS.NS"]], names=["date", "ticker"])
    panel = pd.DataFrame({"atr_pct": [0.02, 0.02], "fwd_ret": [0.015, 0.015]}, index=idx)
    labels = legacy_absolute(panel)
    # NTPC uses a 0.70 ATR scale -> hurdle 1.4% -> BUY; TCS hurdle 2% -> HOLD
    assert labels.tolist() == [2.0, 1.0]


# ---------------------------------------------------------------- metrics

def test_rank_ic_detects_signal_and_its_absence():
    strong = _synthetic_panel(n_dates=200, n_tickers=30, signal_strength=2.0)
    strong["score"] = strong["mom_20d"]
    assert daily_rank_ic(strong, 20).mean() > 0.3
    assert daily_long_short(strong, 20).mean() > 0

    noise = _synthetic_panel(n_dates=200, n_tickers=30, signal_strength=0.0)
    noise["score"] = noise["mom_20d"]
    metrics = ranking_metrics(noise, horizon=10, min_names=20)
    assert abs(metrics["rank_ic_mean"]) < 0.05
    assert metrics["n_independent_windows"] == 20


def test_classification_metrics_majority_and_confidence():
    y = np.array([0, 1, 2, 1, 1, 0, 2, 1, 1])
    proba = np.eye(3)[y] * 0.7 + 0.1  # always right, confident
    dates = pd.bdate_range("2024-01-01", periods=len(y))
    m = classification_metrics(y, proba, np.ones_like(y), dates)
    assert m["accuracy"] == 1.0
    assert m["majority_baseline_accuracy"] == pytest.approx(5 / 9, abs=1e-4)
    assert m["accuracy_lift_vs_majority"] == pytest.approx(4 / 9, abs=1e-4)


# ---------------------------------------------------------------- models

def test_models_fit_predict_shapes_and_probabilities():
    panel = _synthetic_panel(n_dates=300, n_tickers=20, signal_strength=2.0)
    y = relative_tercile(panel).dropna().astype(int)
    frame = panel.loc[y.index]
    train, test = frame.iloc[: len(frame) // 2], frame.iloc[len(frame) // 2:]
    for model in (TickerPrior(), CrossSectionalRule("mom_20d"), LegacyPerTickerXGB(["f1", "f2"])):
        model.fit(train, y.loc[train.index])
        proba = model.predict_proba(test)
        assert proba.shape == (len(test), 3)
        np.testing.assert_allclose(proba.sum(axis=1), 1.0, atol=1e-6)
        assert np.isfinite(model.score(test, proba)).all()


def test_cross_sectional_rule_learns_direction():
    panel = _synthetic_panel(n_dates=300, n_tickers=30, signal_strength=3.0)
    y = relative_tercile(panel).dropna().astype(int)
    frame = panel.loc[y.index]
    rule = CrossSectionalRule("mom_20d")
    rule.fit(frame, y)
    assert rule.table_[2][2] > rule.table_[0][2]  # top tercile -> more BUY labels


def test_run_scorecard_end_to_end_on_synthetic_panel():
    panel = _synthetic_panel(n_dates=650, n_tickers=25, signal_strength=2.0)
    cfg = ScorecardConfig(horizon=10, min_train_sessions=500, test_sessions=63, min_names_per_date=20)
    results, preds = run_scorecard(
        panel,
        {"baseline_ticker_prior": TickerPrior, "rule_momentum_20d": lambda: CrossSectionalRule("mom_20d")},
        ["relative_tercile"], cfg,
    )
    models = results["targets"]["relative_tercile"]
    assert models["rule_momentum_20d"]["ranking"]["rank_ic_mean"] > 0.3
    assert models["rule_momentum_20d"]["classification"]["accuracy_lift_vs_majority"] > 0.1
    # 650 sessions: tests start at 510, 573, 636 -> the last fold is a partial 14-session block
    assert [f["n_test_sessions"] for f in results["folds"]] == [63, 63, 14]
    assert set(preds) == {"relative_tercile/baseline_ticker_prior", "relative_tercile/rule_momentum_20d"}


# ---------------------------------------------------------------- data hygiene

def test_corporate_action_detection_and_exclusion():
    dates = pd.bdate_range("2025-12-01", periods=60)
    close = pd.DataFrame({"TRENT.NS": 4200.0, "ADANI.NS": 2700.0}, index=dates)
    close.loc[dates[30]:, "TRENT.NS"] = 2800.0           # 1.5x split, unadjusted
    close.loc[dates[30]:, "ADANI.NS"] = 1950.0           # -27.8% genuine crash (ratio 1.385)
    jumps = detect_corporate_action_jumps(close)
    assert [j["ticker"] for j in jumps] == ["TRENT.NS"]
    excluded = exclusion_matrix(dates, close.columns, jumps, horizon=10)
    assert excluded["TRENT.NS"].iloc[20:60].all() and not excluded["TRENT.NS"].iloc[:20].any()
    assert not excluded["ADANI.NS"].any()


def test_market_wide_crash_is_not_a_corporate_action():
    # ADANIPORTS on 2024-06-04: -21.1% (ratio 0.7885 ~ 1/1.268, near the 1.25 factor)
    # while the Nifty fell 5.9% the same day -> net move is not a split factor.
    dates = pd.bdate_range("2024-05-20", periods=20)
    close = pd.DataFrame({"ADANIPORTS.NS": 1562.6}, index=dates)
    close.loc[dates[11]:, "ADANIPORTS.NS"] = 1562.6 * 0.7885
    nifty = pd.Series(23263.9, index=dates)
    nifty.loc[dates[11]:] = 23263.9 * 0.941
    assert detect_corporate_action_jumps(close) != []          # raw check alone is fooled
    assert detect_corporate_action_jumps(close, benchmark=nifty) == []


def test_forward_returns_on_session_index():
    close = pd.Series([100.0, 110.0, 121.0, np.nan, 133.1], index=pd.bdate_range("2024-01-01", periods=5))
    fwd = forward_returns(close, 2)
    assert fwd.iloc[0] == pytest.approx(0.21)
    assert np.isnan(fwd.iloc[1])  # lands on a gap


def test_live_nth_session_matches_settlement_rule():
    # ticker-own sessions: outcome is the h-th later session the ticker has data for
    series = pd.Series([100.0, 101.0, np.nan, 103.0, 104.0], index=pd.bdate_range("2024-01-01", periods=5))
    base, out = _nth_session_after(series, pd.Series([pd.Timestamp("2024-01-01")]), pd.Series([2]))
    assert base[0] == 100.0 and out[0] == 103.0
    base, out = _nth_session_after(series, pd.Series([pd.Timestamp("2024-01-03")]), pd.Series([1]))
    assert np.isnan(base[0])  # no close on the market date -> unsettled
