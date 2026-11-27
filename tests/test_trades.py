"""Hand-checked cases for the trade-outcome (triple barrier) engine."""

import numpy as np
import pandas as pd
import pytest

from src.scorecard.trades import (
    STOP_FIRST, TARGET_FIRST, TIMEOUT, TradeStyle, atr_pct, long_cost_per_side, simulate,
)

STYLE = TradeStyle("t", holding_sessions=3, stop_atr_mult=1.0, reward_ratio=2.0)
IDX = pd.bdate_range("2024-01-01", periods=6)


def _frames(rows):
    o, h, l, c = (pd.DataFrame({"X": [r[i] for r in rows]}, index=IDX[: len(rows)]) for i in range(4))
    return o, h, l, c


def _run(rows, side="long", stop=0.05, cost=0.0):
    o, h, l, c = _frames(rows)
    stop_pct = pd.DataFrame({"X": stop}, index=o.index)
    return simulate(o, h, l, c, stop_pct, STYLE, side, cost)


def test_target_hit_first():
    # entry 100, stop 95, target 110
    res = _run([(100, 104, 99, 103), (103, 111, 102, 110), (110, 112, 108, 111), (111, 111, 111, 111)])
    assert res["outcome"]["X"].iloc[0] == TARGET_FIRST
    assert res["net_return"]["X"].iloc[0] == pytest.approx(0.10)
    assert res["r_multiple"]["X"].iloc[0] == pytest.approx(2.0)


def test_stop_wins_same_bar_ambiguity_and_gap_fills_at_open():
    # bar 0 touches both 95 and 110 -> stop assumed first
    res = _run([(100, 111, 94, 100), (100, 101, 99, 100), (100, 101, 99, 100), (100, 100, 100, 100)])
    assert res["outcome"]["X"].iloc[0] == STOP_FIRST
    assert res["net_return"]["X"].iloc[0] == pytest.approx(-0.05)
    # gap down through the stop on day 2 -> exit at the open (90), worse than the stop
    res = _run([(100, 101, 99, 100), (90, 91, 88, 89), (89, 90, 88, 89), (89, 89, 89, 89)])
    assert res["outcome"]["X"].iloc[0] == STOP_FIRST
    assert res["net_return"]["X"].iloc[0] == pytest.approx(-0.10)
    assert res["r_multiple"]["X"].iloc[0] == pytest.approx(-2.0)


def test_timeout_exits_at_last_close_and_costs_apply():
    res = _run([(100, 102, 98, 101), (101, 103, 99, 102), (102, 104, 100, 103), (103, 103, 103, 103)],
               cost=0.002)
    assert res["outcome"]["X"].iloc[0] == TIMEOUT
    assert res["net_return"]["X"].iloc[0] == pytest.approx(0.03 - 0.004)
    # the last rows cannot complete a 3-session window -> unsettled
    assert np.isnan(res["outcome"]["X"].iloc[-1])


def test_short_side_mirrors_long():
    # short at 100: stop 105, target 90
    res = _run([(100, 101, 95, 96), (96, 97, 89, 90), (90, 91, 89, 90), (90, 90, 90, 90)], side="short")
    assert res["outcome"]["X"].iloc[0] == TARGET_FIRST
    assert res["net_return"]["X"].iloc[0] == pytest.approx(0.10)       # (100 - 90) / 100
    # a short stopped out after a gap up to 120 loses 20% of notional, not 1 - 100/120
    res = _run([(100, 101, 99, 100), (120, 121, 119, 120), (120, 120, 120, 120), (120, 120, 120, 120)],
               side="short")
    assert res["outcome"]["X"].iloc[0] == STOP_FIRST
    assert res["net_return"]["X"].iloc[0] == pytest.approx(-0.20)


def test_trade_runner_rewards_a_planted_signal():
    from src.scorecard.models import PooledCrossSectional
    from src.scorecard.trade_runner import TradeEvalConfig, evaluate_side

    rng = np.random.default_rng(5)
    dates = pd.bdate_range("2019-01-01", periods=700)
    tickers = [f"T{i:02d}" for i in range(40)]
    idx = pd.MultiIndex.from_product([dates, tickers], names=["date", "ticker"])
    signal = rng.normal(size=len(idx))
    p_target = 1 / (1 + np.exp(-(signal - 0.5)))           # strong signal -> target more likely
    outcome = np.where(rng.random(len(idx)) < p_target, 2, np.where(rng.random(len(idx)) < 0.7, 0, 1))
    r = np.select([outcome == 2, outcome == 0], [2.0, -1.0], default=0.1)
    panel = pd.DataFrame({"sig": signal, "noise": rng.normal(size=len(idx)), "excluded": False,
                          "tb_swing_long_outcome": outcome.astype(float), "tb_swing_long_r": r,
                          "tb_swing_long_net": r * 0.03, "stop_pct_swing": 0.03, "liq_rank": 50.0}, index=idx)
    factories = {"logit": lambda: PooledCrossSectional(["sig", "noise"], "logit", context_features=(),
                                                       train_date_stride=3)}
    res = evaluate_side(panel, "swing", "long", factories, TradeEvalConfig(min_train_sessions=300, test_sessions=126))
    base = res["baseline_take_every_trade"]["mean_r"]
    top = res["models"]["logit"]["top_decile_each_session"]
    assert top["mean_r"] > base + 0.5 and top["target_rate"] > res["baseline_take_every_trade"]["target_rate"]
    quint = res["models"]["logit"]["exp_r_vs_realised_by_quintile"]
    assert quint[-1]["mean_realised_r"] > quint[0]["mean_realised_r"]


def test_futures_carry_is_paid_by_longs_and_earned_by_shorts():
    rows = [(100, 101, 99, 100), (100, 101, 99, 100), (100, 101, 99, 100), (100, 100, 100, 100)]
    o, h, l, c = _frames(rows)
    stop = pd.DataFrame({"X": 0.05}, index=o.index)
    long_res = simulate(o, h, l, c, stop, STYLE, "long", 0.0, carry_per_session=0.001)
    short_res = simulate(o, h, l, c, stop, STYLE, "short", 0.0, carry_per_session=0.001)
    assert long_res["net_return"]["X"].iloc[0] == pytest.approx(-0.003)   # 3 sessions held, flat price
    assert short_res["net_return"]["X"].iloc[0] == pytest.approx(0.003)


def test_trailing_stop_locks_in_gains_without_lookahead():
    from src.scorecard.trades import simulate_exit_rule

    style = TradeStyle("t", holding_sessions=5, stop_atr_mult=1.0, reward_ratio=10.0)
    # entry 100, stop distance 5 -> stop 95; rally to a 112 high, then a drop to 104.
    rows = [(100, 101, 99, 100), (101, 112, 100, 111), (111, 111, 104, 105), (105, 106, 104, 105),
            (105, 106, 104, 105), (105, 105, 105, 105)]
    o, h, l, c = _frames(rows)
    stop = pd.DataFrame({"X": 0.05}, index=o.index)
    trail = simulate_exit_rule(o, h, l, c, stop, style, "trailing", 0.0)
    # trailing stop after the 112 high = 107; bar 2 opens 111 and trades down to 104 -> exit 107
    assert trail["net_return"]["X"].iloc[0] == pytest.approx(0.07)
    assert trail["exit_offset"]["X"].iloc[0] == 2
    fixed = simulate_exit_rule(o, h, l, c, stop, style, "fixed", 0.0)
    assert fixed["net_return"]["X"].iloc[0] == pytest.approx(0.05)        # never stopped: time exit at 105
    timed = simulate_exit_rule(o, h, l, c, stop, style, "time_only", 0.0)
    assert timed["net_return"]["X"].iloc[0] == pytest.approx(0.05)
    be = simulate_exit_rule(o, h, l, c, stop, style, "breakeven", 0.0)
    assert be["net_return"]["X"].iloc[0] == pytest.approx(0.05)           # 104 lows stay above the entry stop


def test_atr_is_lagged_and_costs_tiered():
    idx = pd.bdate_range("2024-01-01", periods=40)
    close = pd.DataFrame({"X": 100.0}, index=idx)
    high, low = close * 1.02, close * 0.98
    atr = atr_pct(high, low, close, window=14)
    assert atr["X"].iloc[-1] == pytest.approx(0.04, rel=1e-6)
    shocked_high = high.copy(); shocked_high.iloc[-1] = 150
    assert atr_pct(shocked_high, low, close)["X"].iloc[-1] == pytest.approx(atr["X"].iloc[-1])
    ranks = pd.DataFrame({"A": [5], "B": [180], "C": [400]})
    assert long_cost_per_side(ranks).iloc[0].tolist() == [0.0015, 0.0025, 0.0040]
