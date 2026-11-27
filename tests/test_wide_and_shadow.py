"""Offline tests for the wide research universe and the shadow tracker."""

import dataclasses

import numpy as np
import pandas as pd
import pytest

from src.scorecard.wide_universe import (
    apply_adjustments, detect_corporate_actions, event_exclusion, liquidity_universe,
)
from src.shadow.candidates import CANDIDATES, CandidateSpec
from src.shadow.runner import generate, score_candidate, settle
from src.shadow.store import ShadowStore, ShadowStoreError

RNG = np.random.default_rng(3)


# ---------------------------------------------------------------- wide universe

def test_liquidity_universe_is_point_in_time_and_sized():
    sessions = pd.bdate_range("2020-01-01", periods=320)
    symbols = [f"S{i}" for i in range(10)]
    turnover = pd.DataFrame(np.tile(np.arange(10, 0, -1, dtype=float), (320, 1)), index=sessions, columns=symbols)
    close = pd.DataFrame(100.0, index=sessions, columns=symbols)
    members = liquidity_universe(turnover, close, top_n=3, lookback=20, min_history=50)
    assert not members.iloc[:45].any().any()            # not enough history yet
    assert (members.iloc[100:].sum(axis=1) == 3).all()
    assert members.iloc[150][["S0", "S1", "S2"]].all()

    # A turnover surge on day k only affects membership from day k+1 (uses t-1 data).
    k = 200
    surged = turnover.copy()
    surged.loc[sessions[k]:, "S9"] = 1e6
    after = liquidity_universe(surged, close, top_n=3, lookback=1, min_history=50)
    assert not after.iloc[k]["S9"] and after.iloc[k + 1]["S9"]


def test_corporate_action_detection_ignores_crashes_and_circuits():
    sessions = pd.bdate_range("2024-05-27", periods=10)
    symbols = [f"S{i}" for i in range(30)]
    close = pd.DataFrame(100.0, index=sessions, columns=symbols)
    crash_day = sessions[5]
    close.loc[crash_day:, :] = 94.0                     # market-wide -6%
    close.loc[crash_day:, "S0"] = 100.0 * 0.79          # -21% crash
    close.loc[sessions[7]:, "S1"] = 94.0 * 0.5          # genuine 1:1 bonus two days later
    close.loc[sessions[3]:, "S2"] = 80.0                # 20% lower circuit (PAYTM-style, opens at 0.800)
    close.loc[sessions[8]:, "S3"] = 94.0 * 0.5          # -50% crash that opened near the previous close
    open_ = close.copy()
    open_.loc[sessions[8], "S3"] = 93.0
    events = detect_corporate_actions(close, open_)
    assert [(e["symbol"], e["date"], e["applied_ratio"]) for e in events] == [("S1", str(sessions[7].date()), 0.5)]


def test_split_detected_from_open_even_when_close_drifts():
    sessions = pd.bdate_range("2022-07-25", periods=6)
    close = pd.DataFrame({"TATASTEEL": [959.4] * 3 + [100.35, 101.0, 102.0], "NYKAA": [1060.3] * 6},
                         index=sessions)
    open_ = close.copy()
    open_.iloc[3, 0] = 98.1                                 # opens at 0.1023 of prev close, closes at 0.1046
    close.loc[sessions[4]:, "NYKAA"] = 188.25               # 5:1 bonus -> 1/6, opened at 0.1575 then rallied
    open_.iloc[4, 1] = 167.0
    events = {e["symbol"]: e for e in detect_corporate_actions(close, open_)}
    assert events["TATASTEEL"]["applied_ratio"] == pytest.approx(0.1)
    # The true factor is 1/6; the open was ~5% below it, so the adjustment is close
    # but not exact -- what matters is that the fake -82% "return" disappears.
    assert events["NYKAA"]["applied_ratio"] == pytest.approx(1 / 6, rel=0.07)


def test_apply_adjustments_scales_prices_and_quantities():
    sessions = pd.bdate_range("2024-10-21", periods=6)
    close = pd.DataFrame({"X": [2600, 2650, 2655.7, 1334.35, 1340, 1350.0]}, index=sessions)
    volume = pd.DataFrame({"X": [1e6, 1e6, 1e6, 2e6, 2e6, 2e6]}, index=sessions)
    events = [{"symbol": "X", "date": str(sessions[3].date()), "applied_ratio": 0.5}]
    adj = apply_adjustments({"close": close, "volume": volume}, events)
    returns = adj["close"]["X"].pct_change().dropna()
    assert returns.abs().max() < 0.02
    assert (adj["volume"]["X"] == 2e6).all()
    excluded = event_exclusion(sessions, ["X"], events, horizon=2)
    assert excluded["X"].tolist() == [False, True, True, True, True, True]


def test_stale_holiday_file_is_rejected():
    from src.scorecard.nse_archive import StaleArchiveFile, _parse_sec_full

    header = ("SYMBOL, SERIES, DATE1, PREV_CLOSE, OPEN_PRICE, HIGH_PRICE, LOW_PRICE, LAST_PRICE, CLOSE_PRICE, "
              "AVG_PRICE, TTL_TRD_QNTY, TURNOVER_LACS, NO_OF_TRADES, DELIV_QTY, DELIV_PER\n")
    row = "RELIANCE, EQ, 19-Nov-2024, 1260.75, 1261, 1270, 1240, 1241, 1241.65, 1250, 100, 12.5, 10, 50, 50.0\n"
    content = (header + row).encode()
    assert len(_parse_sec_full(content, pd.Timestamp("2024-11-19"))) == 1
    with pytest.raises(StaleArchiveFile):
        _parse_sec_full(content, pd.Timestamp("2024-11-20"))   # holiday placeholder file


def test_calendar_knows_verified_closures_and_special_session():
    from src.data.session_calendar import is_session, next_session
    import datetime as dt

    assert not is_session(dt.date(2024, 1, 22)) and is_session(dt.date(2024, 1, 20))
    assert not is_session(dt.date(2024, 11, 20))
    assert next_session(dt.date(2026, 1, 14)) == dt.date(2026, 1, 16)


# ---------------------------------------------------------------- shadow store

def _row(**kw):
    base = dict(candidate_id="c1", spec_hash="h", as_of_date="2026-11-20", ticker="A", horizon=5, score=0.1,
                p_sell=0.3, p_hold=0.3, p_buy=0.4, predicted_class="BUY", panel_end_date="2026-11-20",
                git_commit="abc", created_at="now")
    base.update(kw)
    return base


def test_store_is_append_only(tmp_path):
    store = ShadowStore(tmp_path / "shadow.db")
    assert store.insert_predictions(pd.DataFrame([_row()])) == 1
    assert store.insert_predictions(pd.DataFrame([_row(score=99.0)])) == 0   # immutable
    assert store.predictions("c1")["score"].iloc[0] == pytest.approx(0.1)
    with pytest.raises(ShadowStoreError):
        ShadowStore(tmp_path / "prediction_history.db")


def _shadow_panel(n_dates=140, n_tickers=25, horizon=5):
    dates = pd.bdate_range("2025-01-01", periods=n_dates)
    tickers = [f"T{i:02d}" for i in range(n_tickers)]
    idx = pd.MultiIndex.from_product([dates, tickers], names=["date", "ticker"])
    signal = RNG.normal(size=len(idx))
    rel = 0.02 * signal + RNG.normal(scale=0.02, size=len(idx))
    panel = pd.DataFrame({"rev_5d": signal, "rel_fwd_ret": rel, "fwd_ret": rel, "excluded": False}, index=idx)
    last = dates[-horizon:]
    panel.loc[panel.index.get_level_values("date").isin(last), ["rel_fwd_ret", "fwd_ret"]] = np.nan
    return panel


def test_generate_then_settle_cycle(tmp_path):
    store = ShadowStore(tmp_path / "shadow.db")
    spec = dataclasses.replace(CANDIDATES["nifty51_reversal5_h5"], candidate_id="test_rev")
    panel = _shadow_panel()
    meta = {"feature_columns": [], "extra_feature_columns": {}}

    out = generate(spec, panel, meta, store, "abc")
    assert out["status"] == "OK" and out["inserted"] == 25
    assert out["as_of_date"] == str(panel.index.get_level_values("date").max().date())
    assert generate(spec, panel, meta, store, "abc")["status"] == "ALREADY_PREDICTED"
    assert settle(spec, panel, store) == 0              # horizon not elapsed in this panel

    # Later panel: the prediction date now has realised outcomes.
    later = panel.copy()
    as_of = panel.index.get_level_values("date").max()
    mask = later.index.get_level_values("date") == as_of
    later.loc[mask, "rel_fwd_ret"] = later.loc[mask, "rev_5d"] * 0.02
    later.loc[mask, "fwd_ret"] = later.loc[mask, "rel_fwd_ret"]
    assert settle(spec, later, store) == 25
    scored = score_candidate(spec, store)
    assert scored["settled_dates"] == 1 and scored["ranking"]["rank_ic_mean"] > 0.9


def test_spec_change_is_refused(tmp_path):
    store = ShadowStore(tmp_path / "shadow.db")
    spec = dataclasses.replace(CANDIDATES["nifty51_reversal5_h5"], candidate_id="test_rev")
    panel = _shadow_panel()
    meta = {"feature_columns": [], "extra_feature_columns": {}}
    generate(spec, panel, meta, store, "abc")
    edited = dataclasses.replace(spec, horizon=10)
    with pytest.raises(RuntimeError, match="new candidate_id"):
        generate(edited, panel, meta, store, "abc")


def test_registered_candidates_have_stable_hashes():
    hashes = {cid: spec.spec_hash() for cid, spec in CANDIDATES.items()}
    assert len(set(hashes.values())) == len(hashes)
    spec = CANDIDATES["nifty51_reversal5_h5"]
    assert dataclasses.replace(spec, rationale="edited text").spec_hash() == spec.spec_hash()
    assert isinstance(spec, CandidateSpec)
