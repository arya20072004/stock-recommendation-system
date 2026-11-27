"""Call engine, position advisor and call store (synthetic data only)."""

from dataclasses import replace
from datetime import datetime

import numpy as np
import pandas as pd
import pytest

from src.calls.advisor import AdvisorError, PriceHistory, evaluate_position
from src.calls.engine import (IST, expected_last_session, score_calls, session_offset, settle_frame,
                              train_model)
from src.calls.spec import INVESTOR_V1, describe_feature
from src.calls.store import CallStore
from src.data.session_calendar import next_session, sessions_between
from src.scorecard.trades import STOP_FIRST, TARGET_FIRST, TIMEOUT

SPEC = replace(INVESTOR_V1, families=("pv",), train_date_stride=1)


# ---------------------------------------------------------------- spec / calendar

def test_spec_hash_is_stable_and_sensitive():
    assert INVESTOR_V1.spec_hash() == replace(INVESTOR_V1).spec_hash()
    assert INVESTOR_V1.spec_hash() != replace(INVESTOR_V1, buy_top_pct=0.2).spec_hash()


def test_describe_feature_direction():
    assert describe_feature("pv_rel_ret_20d", 0.3) == "Beat the Nifty over the last month"
    assert describe_feature("pv_rel_ret_20d", -0.3) == "Lagged the Nifty over the last month"


def test_expected_last_session_uses_evening_cutoff():
    mon_evening = datetime(2026, 11, 23, 20, 0, tzinfo=IST)
    mon_morning = datetime(2026, 11, 23, 10, 0, tzinfo=IST)
    sunday = datetime(2026, 11, 22, 21, 0, tzinfo=IST)
    holiday = datetime(2026, 11, 24, 21, 0, tzinfo=IST)  # Guru Nanak Jayanti: NSE closed
    assert expected_last_session(mon_evening) == pd.Timestamp("2026-11-23")
    assert expected_last_session(mon_morning) == pd.Timestamp("2026-11-20")
    assert expected_last_session(sunday) == pd.Timestamp("2026-11-20")
    assert expected_last_session(holiday) == pd.Timestamp("2026-11-23")


def test_session_offset():
    start = pd.Timestamp("2026-11-20")  # Friday
    assert session_offset(start, 0) == start
    assert session_offset(start, 1) == pd.Timestamp(next_session(start))


# ---------------------------------------------------------------- advisor

def _bars(start="2026-01-01", end="2026-08-31", price=100.0):
    days = sessions_between(pd.Timestamp(start), pd.Timestamp(end))
    bars = pd.DataFrame({"open": price, "high": price * 1.02, "low": price * 0.98, "close": price}, index=days)
    return bars


def _buy_day(bars, k=40):
    return bars.index[k]


def test_advisor_hold_when_nothing_hit():
    bars = _bars(end="2026-04-30")
    buy = _buy_day(bars, len(bars) - 20)
    a = evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1)
    assert a["action"] == "HOLD"
    # ATR of a flat 98-102 range = 4% -> stop 3 x 4% = 12%, target 24%.
    assert a["stop"] == pytest.approx(88.0, rel=1e-3)
    assert a["target"] == pytest.approx(124.0, rel=1e-3)
    assert a["sessions_used"] == 20
    assert a["sessions_left"] == 40


def test_advisor_exit_when_stop_hit_with_gap_fill():
    bars = _bars(end="2026-04-30")
    buy = _buy_day(bars, 40)
    gap_day = bars.index[45]
    bars.loc[gap_day, ["open", "low"]] = [85.0, 84.0]
    a = evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1)
    assert a["action"] == "EXIT"
    assert a["level_hit"]["date"] == str(gap_day.date())
    assert a["level_hit"]["price"] == pytest.approx(85.0)  # gapped through the stop: filled at the open


def test_advisor_book_profit_and_stop_first_on_same_bar():
    bars = _bars(end="2026-04-30")
    buy = _buy_day(bars, 40)
    bars.loc[bars.index[50], "high"] = 130.0
    assert evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1)["action"] == "BOOK PROFIT"
    bars.loc[bars.index[50], "low"] = 80.0
    assert evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1)["action"] == "EXIT"


def test_advisor_review_after_holding_period_depends_on_model():
    bars = _bars(end="2026-08-31")
    buy = _buy_day(bars, 40)
    call = {"call": "BUY", "call_date": "2026-09-01", "rank": 3, "universe_size": 500, "p_target": 0.33}
    a = evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1, current_call=call)
    assert a["action"] == "HOLD (RENEW PLAN)"
    assert a["sessions_left"] == 0
    a = evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1, current_call={**call, "call": "HOLD"})
    assert a["action"] == "SELL (TIME'S UP)"


def test_advisor_consider_selling_on_sell_call_and_patient_ignores_levels():
    bars = _bars(end="2026-04-30")
    buy = _buy_day(bars, len(bars) - 10)
    call = {"call": "SELL", "call_date": "2026-05-04", "rank": 490, "universe_size": 500, "p_target": 0.2}
    assert evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1,
                             current_call=call)["action"] == "CONSIDER SELLING"
    bars.loc[bars.index[-3], "low"] = 70.0
    assert evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1, profile="patient")["action"] == "HOLD"
    assert evaluate_position(PriceHistory(bars, []), 100.0, buy, INVESTOR_V1, profile="protect")["action"] == "EXIT"


def test_advisor_adjusts_buy_price_for_later_split():
    bars = _bars(end="2026-04-30", price=50.0)  # today's basis after a 1:2 split
    buy = _buy_day(bars, 40)
    split = {"symbol": "X", "date": str(bars.index[60].date()), "applied_ratio": 0.5}
    a = evaluate_position(PriceHistory(bars, [split]), 100.0, buy, INVESTOR_V1)
    assert a["entry_adjusted"] == pytest.approx(50.0)
    assert any("Split/bonus" in w for w in a["warnings"])


def test_advisor_rejects_bad_input():
    bars = _bars(end="2026-04-30")
    with pytest.raises(AdvisorError):
        evaluate_position(PriceHistory(bars, []), -5, bars.index[40], INVESTOR_V1)
    with pytest.raises(AdvisorError):
        evaluate_position(PriceHistory(bars, []), 100, pd.Timestamp("2099-01-01"), INVESTOR_V1)
    with pytest.raises(AdvisorError):
        evaluate_position(PriceHistory(bars, []), 100, bars.index[40], INVESTOR_V1, profile="yolo")


# ---------------------------------------------------------------- engine

def _synthetic_panel(n_dates=260, n_stocks=60, seed=0):
    rng = np.random.default_rng(seed)
    days = sessions_between(pd.Timestamp("2024-01-01"), pd.Timestamp("2026-06-30"))[:n_dates]
    tickers = [f"S{i:02d}" for i in range(n_stocks)]
    idx = pd.MultiIndex.from_product([days, tickers], names=["date", "ticker"])
    n = len(idx)
    signal = rng.normal(size=n)
    noise = rng.normal(size=n)
    score = signal + noise
    outcome = np.where(score > 0.6, TARGET_FIRST, np.where(score < -0.6, STOP_FIRST, TIMEOUT)).astype(float)
    panel = pd.DataFrame({
        "pv_rel_ret_20d": signal,
        "pv_vol_20d": rng.normal(size=n),
        "stop_pct_positional": 0.10,
        "prev_close": 100.0,
        "close": 100.0,
        "liq_rank": np.tile(np.arange(1, n_stocks + 1), len(days)).astype(float),
        "fo_eligible": 1.0,
        "sector": "Tech",
        "excluded": False,
        "tb_positional_long_outcome": outcome,
        "tb_positional_long_net": np.select([outcome == 2, outcome == 0], [0.19, -0.11], 0.01),
        "tb_positional_long_r": np.select([outcome == 2, outcome == 0], [1.9, -1.1], 0.1),
    }, index=idx)
    last = days[-1]
    panel.loc[last, ["tb_positional_long_outcome", "tb_positional_long_net", "tb_positional_long_r", "close"]] = np.nan
    meta = {"extra_feature_columns": {"pv": ["pv_rel_ret_20d", "pv_vol_20d"]}, "last_data_session": str(days[-2].date()),
            "corporate_actions": []}
    return panel, meta, last


def test_train_and_score_calls_rank_the_signal():
    panel, meta, last = _synthetic_panel()
    model, class_gross_r, info = train_model(panel, meta, SPEC, before=last)
    days = panel.index.get_level_values("date").unique()
    # Only trades whose whole 60-session window ended before the call (as in the walk-forward test).
    assert info["train_through"] == str(days[len(days) - 1 - 60].date())
    assert class_gross_r[TARGET_FIRST] > class_gross_r[TIMEOUT] > class_gross_r[STOP_FIRST]
    calls = score_calls(panel, meta, SPEC, model, class_gross_r)
    assert len(calls) == 60
    assert calls["call_date"].iat[0] == str(last.date())
    assert (calls["call"] == "BUY").sum() == 6 and (calls["call"] == "SELL").sum() == 6
    signal = panel.xs(last, level="date")["pv_rel_ret_20d"]
    buys = calls.loc[calls["call"] == "BUY", "symbol"]
    sells = calls.loc[calls["call"] == "SELL", "symbol"]
    assert signal[buys].mean() > signal[sells].mean()
    assert calls["rank"].tolist() == list(range(1, 61))
    top = calls.iloc[0]
    assert top["stop_price"] == pytest.approx(90.0) and top["target_price"] == pytest.approx(120.0)
    assert top["review_date"] == str(session_offset(last, 59).date())
    assert "Beat the Nifty over the last month" in top["reasons_for"]
    assert "Lagged the Nifty over the last month" in calls.iloc[-1]["reasons_against"]


def test_store_is_append_only_and_settles(tmp_path):
    panel, meta, last = _synthetic_panel()
    model, cgr, info = train_model(panel, meta, SPEC, before=last)
    calls = score_calls(panel, meta, SPEC, model, cgr)
    store = CallStore(tmp_path / "calls.db")
    assert store.save_calls(SPEC, calls, info) == 60
    altered = calls.assign(call="BUY")
    assert store.save_calls(SPEC, altered, info) == 0
    assert (store.calls(SPEC)["call"] == calls["call"].to_numpy()).all()
    assert store.has_calls(SPEC, str(last.date()))
    assert store.latest_call_date(SPEC) == str(last.date())
    assert len(store.open_calls(SPEC)) == 60

    # Settle calls made on an early date of the panel (full 60-session window available).
    early = panel.index.get_level_values("date").unique()[10]
    early_calls = calls.assign(call_date=str(early.date()))
    store.save_calls(SPEC, early_calls, info)
    out = settle_frame(panel, SPEC, store.open_calls(SPEC))
    assert set(out["call_date"]) == {str(early.date())}
    assert out["ret_60"].abs().max() < 1e-9  # flat synthetic prices
    assert set(out["plan_outcome"]) <= {"STOP", "TIMEOUT", "TARGET"}
    assert store.save_outcomes(SPEC, out) == 60
    assert store.save_outcomes(SPEC, out) == 0
    rec = store.track_record(SPEC)
    assert len(rec) == 60 and len(store.open_calls(SPEC)) == 60
