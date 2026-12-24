"""
Regression tests for the Nov-2026 audit fixes:
  B1 calendar flags computed from the NSE calendar (train/inference parity)
  B2 per-ticker prediction horizon recorded and validated
  B3 no fake HOLD labels on rows without a forward window
  B4 market_regime warm-up instead of a silent bear regime
  B7 NSE expiry moved from last Thursday to last Tuesday (Sept 2025)
"""

from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import mongomock
import numpy as np
import pandas as pd
import pytest

from src.data.session_calendar import is_session, sessions_between
import src.features.v1.engineering as eng
from src.ml.history import DEFAULT_PREDICTION_HORIZON, get_prediction_horizon
from src.ml.trainer import assign_targets
from src.pipeline.daily import DailyPipeline

T = pd.Timestamp
CAL_COLS = ["is_month_end", "is_month_start", "quarter_end", "is_expiry_week"]


def _calendar_frame(start, end):
    return eng.add_calendar_features(pd.DataFrame(index=sessions_between(T(start), T(end))))


# ---------------------------------------------------------------- B1 / B7

def test_sessions_between_matches_is_session():
    sessions = sessions_between(T("2024-10-01"), T("2024-11-30"))
    for day in pd.date_range("2024-10-01", "2024-11-30"):
        assert (day in sessions) == is_session(day)
    assert T("2024-11-01") in sessions  # Muhurat override


def test_partial_month_matches_full_month():
    full = _calendar_frame("2026-08-01", "2026-10-31")
    for cutoff in ["2026-09-01", "2026-09-11", "2026-09-24", "2026-09-30"]:
        partial = _calendar_frame("2026-08-01", cutoff)
        pd.testing.assert_frame_equal(partial[CAL_COLS], full.loc[partial.index, CAL_COLS])


def test_mid_month_inference_row_is_not_month_end():
    partial = _calendar_frame("2026-08-01", "2026-09-11")
    assert partial.loc["2026-09-11", "is_month_end"] == 0
    assert partial.loc["2026-09-11", "quarter_end"] == 0


def test_month_and_quarter_end_windows():
    df = _calendar_frame("2026-09-01", "2026-09-30")
    assert list(df.index[df.is_month_end == 1].strftime("%m-%d")) == ["09-28", "09-29", "09-30"]
    assert df.quarter_end.sum() == 5
    assert list(df.index[df.is_month_start == 1].strftime("%m-%d")) == ["09-01", "09-02", "09-03"]


def test_expiry_week_thursday_before_tuesday_after_switch():
    july_2025 = _calendar_frame("2025-07-01", "2025-07-31")
    flagged = july_2025.index[july_2025.is_expiry_week == 1]
    assert flagged[-1] == T("2025-07-31") and flagged[-1].day_name() == "Thursday"
    assert len(flagged) == eng.EXPIRY_WEEK_SESSIONS

    oct_2026 = _calendar_frame("2026-10-01", "2026-10-31")
    flagged = oct_2026.index[oct_2026.is_expiry_week == 1]
    assert flagged[-1] == T("2026-10-27") and flagged[-1].day_name() == "Tuesday"


def test_expiry_rolls_back_when_last_tuesday_is_holiday():
    # 2026-03-31 (last Tuesday) is an NSE holiday -> expiry on Monday 2026-03-30.
    march = _calendar_frame("2026-03-01", "2026-03-31")
    flagged = march.index[march.is_expiry_week == 1]
    assert flagged[-1] == T("2026-03-30")


# ---------------------------------------------------------------- B2

def test_prediction_horizon_follows_training_override():
    module = SimpleNamespace(TICKER_HORIZON_OVERRIDE={"SBIN.NS": 5})
    assert get_prediction_horizon("SBIN.NS", module) == 5
    assert get_prediction_horizon("RELIANCE.NS", module) == DEFAULT_PREDICTION_HORIZON
    assert get_prediction_horizon("RELIANCE.NS", MagicMock()) == DEFAULT_PREDICTION_HORIZON
    for ticker, horizon in eng.TICKER_HORIZON_OVERRIDE.items():
        assert get_prediction_horizon(ticker, eng) == horizon


@patch("src.pipeline.daily.MongoClient")
@patch("src.ml.model_utils.get_model_version", return_value="v1")
def test_batch_validation_accepts_non_default_horizon(_mock_version, mock_mongo):
    mongomock.ignore_feature("session")
    client = mongomock.MongoClient()
    db = client["stock_market_db"]
    mock_mongo.return_value = client
    db.prediction_history.insert_many([
        {"symbol": ticker, "market_date": "2026-08-11", "prediction_horizon": horizon,
         "status": "UNVALIDATED", "model_version": "v1", "confidence": 60,
         "price_at_prediction": 100, "recommendation": "HOLD"}
        for ticker, horizon in [("RELIANCE.NS", 10), ("SBIN.NS", 5)]
    ])
    pipeline = DailyPipeline(mongo_uri="mock_uri")
    pipeline.db = db
    pipeline.prediction_target_date = date(2026, 8, 11)
    with patch("src.data.nifty50.TICKERS", ["RELIANCE.NS", "SBIN.NS"]):
        pipeline.validate_prediction_batch()
    assert {r["status"] for r in db.prediction_history.find()} == {"PENDING"}


# ---------------------------------------------------------------- B3

def test_rows_without_forward_window_are_unlabelled():
    idx = pd.bdate_range("2026-01-01", periods=30)
    close = pd.Series(100 * (1.01 ** np.arange(30)), index=idx)
    df = pd.DataFrame({"close": close, "atr_pct": 0.02}, index=idx)
    out, _ = assign_targets(df, "RELIANCE.NS", horizon=10)
    assert out["target"].iloc[-10:].isna().all()
    assert out["target"].iloc[:-10].notna().all()
    # +10.5% over 10 sessions vs a 2% threshold -> BUY everywhere it is defined
    assert (out["target"].iloc[:-10] == 2).all()


def test_missing_threshold_input_is_unlabelled():
    idx = pd.bdate_range("2026-01-01", periods=15)
    df = pd.DataFrame({"close": 100.0, "atr_pct": 0.02}, index=idx)
    df.loc[idx[2], "atr_pct"] = np.nan
    out, _ = assign_targets(df, "RELIANCE.NS", horizon=5)
    assert np.isnan(out.loc[idx[2], "target"])
    assert out.loc[idx[0], "target"] == 1  # flat price -> genuine HOLD


# ---------------------------------------------------------------- B4

def test_market_regime_is_warmed_up_and_never_silently_bearish(monkeypatch):
    all_days = pd.bdate_range("2020-01-01", "2026-06-30")
    closes = pd.DataFrame({"Close": np.linspace(100, 200, len(all_days))}, index=all_days)
    requested = {}

    def fake_fetch(ticker, start, end, **_):
        requested["start"] = pd.Timestamp(start)
        return closes.loc[pd.Timestamp(start):pd.Timestamp(end)].copy()

    monkeypatch.setattr(eng, "_fetch_cached_macro", fake_fetch)

    out = eng._prepare_nifty_data(T("2023-01-02"), T("2023-12-29"))
    assert requested["start"] < T("2023-01-02")
    window = out.loc["2023-01-02":"2023-12-29", "market_regime"]
    assert window.notna().all() and (window == 1).all()  # rising series -> bull

    # Not enough history to warm up: undefined, not a fake bear (0).
    short = closes.loc["2022-01-03":"2023-03-31"]
    monkeypatch.setattr(eng, "_fetch_cached_macro", lambda *a, **k: short.copy())
    out = eng._prepare_nifty_data(T("2022-01-03"), T("2023-03-31"))
    early = out["market_regime"].iloc[:200]
    assert early.isna().all()
    assert (out["market_regime"].dropna() == 1).all()
