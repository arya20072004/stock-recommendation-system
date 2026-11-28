"""Pre-registered forward review: metrics, verdicts and the freeze guard (synthetic data only)."""

from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from src.calls import review as rv
from src.calls.spec import INVESTOR_V2


def _frame():
    # Day 1: 2 BUY (target +0.2, stop -0.1), 1 SELL (stop -0.1), 1 HOLD (timeout 0.0).
    # Day 2: 1 BUY (timeout +0.05, new=False), 1 HOLD unsettled.
    return pd.DataFrame({
        "call_date": ["d1"] * 4 + ["d2"] * 2,
        "call": ["BUY", "BUY", "SELL", "HOLD", "BUY", "HOLD"],
        "net": [0.2, -0.1, -0.1, 0.0, 0.05, np.nan],
        "outcome": [2, 0, 0, 1, 1, np.nan],
        "p_target": [0.4, 0.3, 0.2, 0.3, 0.35, 0.3],
        "is_new": [True, False, False, False, False, False],
    })


def test_daily_metrics():
    d = rv.daily_metrics(_frame())
    one = d.loc["d1"]
    assert one["buy_net"] == pytest.approx(0.05)
    assert one["all_net"] == pytest.approx(0.0)
    assert one["buy_excess"] == pytest.approx(0.05)
    assert one["buy_minus_sell"] == pytest.approx(0.15)
    assert one["buy_target"] == 0.5 and one["buy_stop"] == 0.5
    assert one["calib_gap"] == pytest.approx(0.5 - 0.35)
    assert one["new_buy_share"] == 0.5
    two = d.loc["d2"]
    assert two["n_calls"] == 2 and two["n_settled"] == 1  # the unsettled HOLD counts as a call only
    assert two["buy_excess"] == pytest.approx(0.0)
    assert np.isnan(two["sell_net"])


def test_bands_and_windows():
    daily = pd.DataFrame({"buy_excess": np.arange(10, dtype=float)}, index=[f"d{i}" for i in range(10)])
    w = rv.window_means(daily, 3)
    assert w["buy_excess"].tolist() == [1, 2, 3, 4, 5, 6, 7, 8]
    b = rv.bands(daily, windows=(3,))
    assert b["by_window"]["3"]["buy_excess"]["windows"] == 8
    assert b["by_window"]["3"]["buy_excess"]["percentiles"]["50"] == pytest.approx(4.5)
    assert b["full_period_mean"]["buy_excess"] == pytest.approx(4.5)


def test_judge_and_percentile_of():
    table = {str(p): float(p) for p in rv.PERCENTILES}  # value == percentile, for readability
    assert rv.judge(50, table, "low") == "PASS"
    assert rv.judge(5, table, "low") == "WATCH"
    assert rv.judge(2, table, "low") == "FAIL"
    assert rv.judge(99, table, "two") == "FLAG" and rv.judge(1, table, "two") == "FLAG"
    assert rv.judge(50, table, "two") == "PASS"
    assert rv.judge(None, table, "low") == "N/A"
    assert rv.percentile_of(0.5, table) == "below p1"
    assert rv.percentile_of(12, table) == "p10-p25"
    assert rv.percentile_of(100, table) == "above p99"


def test_review_uses_the_largest_covered_window():
    table = {str(p): float(p) / 100 for p in rv.PERCENTILES}
    criteria = {"bands": {"by_window": {k: {m: {"percentiles": table} for m in rv.ALL_METRICS} for k in ("2", "5")}}}
    daily = pd.DataFrame({m: [0.6, 0.6, 0.6] for m in rv.ALL_METRICS} | {"n_settled": [10, 10, 0]},
                         index=["a", "b", "c"])
    out = rv.review(criteria, daily)
    assert out["settled_call_days"] == 2
    m = out["metrics"]["buy_excess"]
    assert m["window"] == 2 and m["verdict"] == "PASS" and m["days"] == 2
    assert out["metrics"]["new_buy_share"]["days"] == 3  # list stability needs no outcomes
    too_few = rv.review(criteria, daily.iloc[:1])
    assert too_few["metrics"]["buy_excess"]["verdict"].startswith("N/A")


def test_criteria_are_frozen(tmp_path, monkeypatch):
    monkeypatch.setattr(rv, "CRITERIA_DIR", tmp_path)
    spec = replace(INVESTOR_V2)
    rv.write_criteria(spec, {"spec_hash": spec.spec_hash(), "bands": {}})
    with pytest.raises(FileExistsError):
        rv.write_criteria(spec, {"spec_hash": spec.spec_hash(), "bands": {}})
    assert rv.load_criteria(spec)["spec_hash"] == spec.spec_hash()
    other = replace(INVESTOR_V2, buy_keep_pct=0.7)
    rv.write_criteria(other, {"spec_hash": "not-this-one"}, overwrite=True)
    with pytest.raises(ValueError):
        rv.load_criteria(other)


def test_frozen_v2_criteria_match_the_spec():
    # The committed file must belong to the published spec and carry every review and metric.
    c = rv.load_criteria(INVESTOR_V2)
    assert [r["id"] for r in c["reviews"]] == ["R1", "R2", "R3", "R4"]
    assert set(c["bands"]["by_window"]["60"]) == set(rv.ALL_METRICS)
    assert c["bands"]["full_period_mean"]["buy_excess"] > 0
