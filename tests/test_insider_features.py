"""Insider / shareholding research features: point-in-time entry and the pre-registered definitions."""

import numpy as np
import pandas as pd
import pytest

from src.data.session_calendar import sessions_between
from src.scorecard import insider_features as F
from src.scorecard.insider_data import usable_from

SESSIONS = pd.DatetimeIndex(sessions_between(pd.Timestamp("2024-01-01"), pd.Timestamp("2024-12-31")))


def test_usable_from_is_the_next_session_or_one_later_after_21h():
    fri = pd.Timestamp("2024-03-15")  # Friday (not 1 Mar: NSE traded on Saturday 2 Mar 2024)
    s = pd.Series([fri + pd.Timedelta(hours=18), fri + pd.Timedelta(hours=21, minutes=5), pd.NaT])
    out = usable_from(s)
    assert out.iloc[0] == pd.Timestamp("2024-03-18")  # Monday
    assert out.iloc[1] == pd.Timestamp("2024-03-19")  # broadcast after the nightly run: one session later
    assert pd.isna(out.iloc[2])


def _pit(rows):
    base = {"sec_type": "Equity Shares", "mode": "Market Purchase", "side": "Buy", "value": 1e6,
            "person_category": "Promoters", "person": "A", "symbol": "X"}
    return pd.DataFrame([base | r for r in rows])


def test_promoter_net_counts_only_open_market_equity_from_usable_from():
    d = SESSIONS
    pit = _pit([
        {"usable_from": d[10]},                                                   # +1e6 promoter buy
        {"usable_from": d[12], "side": "Sell", "mode": "Market Sale", "value": 4e5},
        {"usable_from": d[12], "mode": "ESOP"},                                   # excluded: not a market trade
        {"usable_from": d[12], "sec_type": "Warrants"},                           # excluded: not equity
        {"usable_from": d[14], "person_category": "Director", "person": "B", "value": 2e5},
    ])
    turnover = pd.DataFrame(1e5, index=d, columns=["X", "Y"])
    out = F.insider_features(pit, d, ["X", "Y"], turnover)
    prom = out["ins_promoter_net_90d"]["X"]
    assert prom.iloc[9] == 0 and prom.iloc[10] == pytest.approx(np.log1p(10.0))  # 1e6 / 1e5
    assert prom.iloc[12] == pytest.approx(np.log1p(6.0))                         # 1e6 - 4e5
    assert prom.iloc[10 + F.WINDOW] == pytest.approx(-np.log1p(4.0))             # the buy has left the window
    assert out["ins_mgmt_net_90d"]["X"].iloc[14] == pytest.approx(np.log1p(2.0))
    assert (out["ins_promoter_net_90d"]["Y"] == 0).all()                         # no activity -> 0, not NaN


def test_breadth_counts_people_not_rupees():
    d = SESSIONS
    pit = _pit([
        {"usable_from": d[5], "person": "A", "value": 9e9},
        {"usable_from": d[6], "person": "B", "side": "Sell", "mode": "Market Sale", "value": 1e3},
        {"usable_from": d[7], "person": "C", "side": "Sell", "mode": "Market Sale", "value": 1e3},
        {"usable_from": d[8], "person": "A", "side": "Sell", "mode": "Market Sale", "value": 1e9},  # A still net buyer
    ])
    b = F.breadth(F.market_trades(pit), d, ["X"])["X"]
    assert b.iloc[4] == 0 and b.iloc[5] == 1 and b.iloc[6] == 0 and b.iloc[8] == -1
    assert b.iloc[5 + F.WINDOW + 5] == 0


def test_pledge_net_counts_promoter_pledges_minus_releases():
    d = SESSIONS
    pit = _pit([
        {"usable_from": d[3], "side": "Pledge", "mode": "Pledge Creation"},
        {"usable_from": d[4], "side": "Pledge", "mode": "Pledge Creation"},
        {"usable_from": d[5], "side": "Pledge Revoke", "mode": "Revokation of Pledge"},
        {"usable_from": d[5], "side": "Pledge", "person_category": "Other"},       # not a promoter
    ])
    out = F.insider_features(pit, d, ["X"], pd.DataFrame(1e5, index=d, columns=["X"]))
    assert out["ins_pledge_net_90d"]["X"].iloc[[2, 3, 4, 5]].tolist() == [0, 1, 2, 1]


def test_shareholding_changes_are_point_in_time_consecutive_and_expire():
    d = SESSIONS
    shp = pd.DataFrame({
        "symbol": "X",
        "quarter_end": pd.to_datetime(["2023-03-31", "2023-06-30", "2023-09-30", "2023-12-31", "2024-03-31",
                                       "2024-09-30"]),
        "promoter_pct": [50.0, 51.0, 52.0, 53.0, 55.0, 60.0],
        "usable_from": [pd.Timestamp("2023-04-20"), pd.Timestamp("2023-07-20"), pd.Timestamp("2023-10-20"),
                        d[15], d[60], d[190]],
    })
    out = F.shareholding_features(shp, d, ["X"])
    q1, q4 = out["shp_promoter_chg_1q"]["X"], out["shp_promoter_chg_4q"]["X"]
    assert q1.iloc[0] == pytest.approx(1.0)       # Sep-23 vs Jun-23, published before the first session
    assert q1.iloc[15] == pytest.approx(1.0) and q1.iloc[59] == pytest.approx(1.0)
    assert q1.iloc[60] == pytest.approx(2.0)      # Mar-24 enters on its usable_from session, not before
    assert q4.iloc[60] == pytest.approx(5.0)      # Mar-24 vs Mar-23
    assert np.isnan(q1.iloc[190])                 # Sep-24 follows a missing Jun-24: not a 1-quarter change
    assert np.isnan(q4.iloc[190])


def test_shareholding_value_expires_without_newer_filings():
    d = pd.DatetimeIndex(sessions_between(pd.Timestamp("2024-01-01"), pd.Timestamp("2025-12-31")))
    shp = pd.DataFrame({"symbol": "X", "quarter_end": pd.to_datetime(["2023-09-30", "2023-12-31"]),
                        "promoter_pct": [50.0, 52.5], "usable_from": [pd.Timestamp("2023-10-20"), d[10]]})
    q1 = F.shareholding_features(shp, d, ["X"])["shp_promoter_chg_1q"]["X"]
    assert np.isnan(q1.iloc[9]) and q1.iloc[10] == pytest.approx(2.5)
    assert q1.iloc[10 + F.STALE_SESSIONS] == pytest.approx(2.5)
    assert np.isnan(q1.iloc[11 + F.STALE_SESSIONS])
