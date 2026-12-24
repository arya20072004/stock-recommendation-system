"""Live view of open calls: the per-trade replay must match the tested trade engine."""

from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from src.calls.advisor import PriceHistory
from src.calls.live import DONE, NO_DATA, OPEN, STOP, TARGET, WAITING, entries, open_calls_view, replay_plan
from src.calls.spec import INVESTOR_V2
from src.calls.store import CALL_COLUMNS, CallStore
from src.data.session_calendar import sessions_between
from src.scorecard.trades import STOP_FIRST, STYLES, TARGET_FIRST, TIMEOUT, simulate

STYLE = STYLES["positional"]


def _random_bars(n=160, seed=0, vol=0.025):
    rng = np.random.default_rng(seed)
    days = sessions_between(pd.Timestamp("2025-01-01"), pd.Timestamp("2026-06-30"))[:n]
    close = 100 * np.exp(np.cumsum(rng.normal(0.0005, vol, n)))
    open_ = close * np.exp(rng.normal(0, vol / 2, n))
    high = np.maximum(open_, close) * np.exp(np.abs(rng.normal(0, vol / 2, n)))
    low = np.minimum(open_, close) * np.exp(-np.abs(rng.normal(0, vol / 2, n)))
    return pd.DataFrame({"open": open_, "high": high, "low": low, "close": close}, index=pd.DatetimeIndex(days))


@pytest.mark.parametrize("seed", range(6))
def test_replay_matches_the_tested_trade_engine(seed):
    bars = _random_bars(seed=seed)
    stop_pct = 0.06 + 0.02 * (seed % 3)
    one = lambda col: bars[[col]].set_axis(["X"], axis=1)  # noqa: E731
    sim = simulate(one("open"), one("high"), one("low"), one("close"),
                   pd.DataFrame(stop_pct, index=bars.index, columns=["X"]), STYLE, "long", 0.0)
    expected = {STOP_FIRST: STOP, TARGET_FIRST: TARGET, TIMEOUT: DONE}
    checked = 0
    for i in range(0, len(bars) - STYLE.holding_sessions, 7):
        state = replay_plan(bars, bars.index[i], stop_pct, STYLE.holding_sessions, STYLE.reward_ratio)
        outcome = sim["outcome"]["X"].iat[i]
        assert state["status"] == expected[int(outcome)], i
        assert state["return"] == pytest.approx(sim["net_return"]["X"].iat[i], abs=1e-12)
        assert state["sessions_used"] == int(sim["exit_offset"]["X"].iat[i]) + 1
        checked += 1
    assert checked > 5


def test_replay_open_waiting_and_gap_fill():
    bars = _random_bars(n=80, seed=3, vol=0.0)  # flat 100: nothing is hit
    bars[["open", "high", "low", "close"]] = [[100, 101, 99, 100]] * len(bars)
    day = bars.index[50]
    open_ = replay_plan(bars, day, 0.10, 60, 2.0)
    assert open_["status"] == OPEN and open_["sessions_used"] == len(bars) - 50
    assert open_["to_target"] == pytest.approx(0.20) and open_["to_stop"] == pytest.approx(-0.10)
    assert replay_plan(bars, bars.index[-1] + pd.Timedelta(days=3), 0.10, 60, 2.0)["status"] == WAITING
    assert replay_plan(bars.drop(day), day, 0.10, 60, 2.0)["status"] == NO_DATA

    gap = bars.copy()
    gap.loc[bars.index[55], ["open", "low"]] = [85.0, 84.0]  # gaps through the 90 stop
    state = replay_plan(gap, day, 0.10, 60, 2.0)
    assert state["status"] == STOP and state["exit_price"] == 85.0 and state["return"] == pytest.approx(-0.15)
    assert state["exit_date"] == str(bars.index[55].date()) and state["to_stop"] is None


def _store_with_entries(tmp_path, bars):
    """Three sheets: A enters day 0 and stays BUY; B enters day 1; C is BUY on day 2 only (prev day HOLD)."""
    store = CallStore(tmp_path / "calls.db")
    days = [str(d.date()) for d in bars.index[40:43]]
    sheet = {days[0]: {"A": "BUY", "B": "HOLD", "C": "HOLD"},
             days[1]: {"A": "BUY", "B": "BUY", "C": "HOLD"},
             days[2]: {"A": "BUY", "B": "HOLD", "C": "BUY"}}
    for k, day in enumerate(days):
        rows = []
        for rank, (sym, call) in enumerate(sheet[day].items(), start=1):
            prev = sheet[days[k - 1]][sym] if k else None
            since = days[k - 1] if prev == call and k else day
            if sym == "A" and call == "BUY":
                since = days[0]
            rows.append({c: None for c in CALL_COLUMNS} | {
                "call_date": day, "data_through": day, "symbol": sym, "rank": rank, "sector": "Tech",
                "in_nifty500": True, "call": call, "call_since": since, "exp_r": 0.1, "rank_pct": 0.9,
                "p_stop": 0.4, "p_timeout": 0.3, "p_target": 0.3, "ref_price": 100.0, "stop_pct": 0.05,
                "target_pct": 0.10, "review_date": day, "fo_eligible": False, "universe_size": 3})
        store.save_calls(INVESTOR_V2, pd.DataFrame(rows), {})
    return store, days


def test_entries_are_first_days_on_the_list(tmp_path):
    bars = _random_bars(n=120)
    store, days = _store_with_entries(tmp_path, bars)
    got = entries(INVESTOR_V2, store)
    assert sorted(zip(got["symbol"], got["call_date"])) == [("A", days[0]), ("B", days[1]), ("C", days[2])]
    # Once a window is over (latest sheet 60+ sessions later) the entry leaves the live view.
    late = str(bars.index[110].date())
    assert entries(INVESTOR_V2, store, latest_call_date=late).empty


def test_open_calls_view_with_benchmark_and_current_call(tmp_path):
    bars = _random_bars(n=60, seed=1)
    store, days = _store_with_entries(tmp_path, bars)
    index = bars[["open", "close"]] * 1.0
    view = open_calls_view(replace(INVESTOR_V2), store,
                           price_loader=lambda sym, start: PriceHistory(bars=bars, events=[]),
                           index_loader=lambda start: index)
    rows = {r["symbol"]: r for r in view["entries"]}
    assert set(rows) == {"A", "B", "C"}
    assert rows["A"]["call_now"] == "BUY" and rows["B"]["call_now"] == "HOLD"
    for r in rows.values():
        assert r["entry_price"] == pytest.approx(bars.at[pd.Timestamp(r["call_date"]), "open"])
        end = pd.Timestamp(r["exit_date"] or r["last_date"])  # index: entry-day open -> close on the exit/last day
        assert r["benchmark_return"] == pytest.approx(bars.at[end, "close"] / r["entry_price"] - 1)
        if r["status"] == OPEN:
            assert r["benchmark_return"] == pytest.approx(r["return"])
    s = view["summary"]
    assert s["entries"] == 3 and s["entry_days"] == 3 and s["waiting"] == 0
    assert s["mean_excess"] == pytest.approx(np.mean([r["return"] - r["benchmark_return"] for r in rows.values()]))
    assert view["as_of"] == str(bars.index[-1].date())
    assert [r["call_date"] for r in view["entries"]] == sorted((r["call_date"] for r in view["entries"]), reverse=True)


def test_open_calls_view_empty_store(tmp_path):
    view = open_calls_view(INVESTOR_V2, CallStore(tmp_path / "empty.db"))
    assert view["entries"] == [] and view["summary"]["entries"] == 0
