"""
src.calls.review
Pre-registered forward review of a call spec: the bands its live results are judged
against, frozen before the results exist, and the verdict at each review date.

The bands come from the walk-forward (out-of-sample) scores of the spec's research
run, replayed with the live call rule (src.calls.engine.assign_calls). For every run
of K consecutive call days in 2019-2026 we compute the same metrics the live track
record will produce, so the percentiles say what a model that works as tested looks
like over K call days, bad stretches included. Overlapping 60-session windows and
market regimes are inside these distributions; no independence is assumed.

Metrics (each call day is weighted equally; a day's value is the mean over its calls):
  buy_excess      BUY plan result after costs minus the average stock's plan result
                  that day: the primary measure of edge over "buy anything"
  buy_net         BUY plan result after costs
  buy_minus_sell  BUY minus SELL / AVOID plan result
  buy_target      share of BUY plans that reached the target first
  buy_stop        share of BUY plans that hit the stop first
  calib_gap       BUY target-first rate minus the model's mean predicted chance
  new_buy_share   share of the day's BUY list that is new (list stability; no outcomes needed)
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd

from src.calls.engine import assign_calls
from src.calls.spec import CallSpec

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RUN_DIR = PROJECT_ROOT / "artifacts" / "scorecard" / "trade_runs"
PANEL = PROJECT_ROOT / "artifacts" / "scorecard" / "panels" / "wide500_trades.parquet"
CRITERIA_DIR = PROJECT_ROOT / "docs" / "calls"

OUTCOME_METRICS = ("buy_excess", "buy_net", "buy_minus_sell", "buy_target", "buy_stop", "calib_gap")
ALL_METRICS = OUTCOME_METRICS + ("new_buy_share",)
PERCENTILES = (1, 2.5, 5, 10, 25, 50, 75, 90, 95, 97.5, 99)
TARGET, STOP = 2, 0  # trade-engine outcome codes (STOP_FIRST, TIMEOUT=1, TARGET_FIRST)


# ---------------------------------------------------------------- walk-forward replay

def load_walk_forward(run: str, model: str) -> tuple[dict, pd.DatetimeIndex, pd.Index]:
    """(date x ticker) arrays of the OOS scores and outcomes of a trade-scorecard run."""
    oos = pd.read_parquet(RUN_DIR / run / f"oos_positional_long_{model}.parquet")
    oos["pct"] = oos.groupby(level="date")["exp_r"].rank(pct=True)
    wide = {c: oos[c].unstack("ticker") for c in ("pct", "exp_r", "net", "y", "p_target")}
    dates, tickers = wide["pct"].index, wide["pct"].columns
    data = {k: v.to_numpy() for k, v in wide.items()}
    if PANEL.exists():
        hold = pd.read_parquet(PANEL, columns=["tbx_positional_time_only_net"])["tbx_positional_time_only_net"]
        data["hold_net"] = hold.unstack("ticker").reindex(index=dates, columns=tickers).to_numpy()
    return data, dates, tickers


def replay_calls(spec: CallSpec, data: dict) -> np.ndarray:
    """The spec's call for every (day, stock), applying the rule day by day as the live engine does."""
    pct, er = data["pct"], data["exp_r"]
    calls = np.empty(pct.shape, dtype=object)
    prev = None
    for i in range(len(pct)):
        calls[i] = assign_calls(pct[i], er[i], spec, prev)
        calls[i][~np.isfinite(pct[i])] = None
        prev = calls[i]
    return calls


# ---------------------------------------------------------------- daily metrics

def daily_metrics(frame: pd.DataFrame) -> pd.DataFrame:
    """
    One row per call day from a long frame with columns
    call_date, call, net (plan result after costs), outcome (0 stop / 1 timeout / 2 target),
    p_target, is_new (BUY that was not BUY on the previous sheet). Rows without a settled
    result keep their place in new_buy_share but not in the outcome metrics.
    """
    f = frame.copy()
    f["is_buy"], f["is_sell"] = f["call"] == "BUY", f["call"] == "SELL"
    settled = f["net"].notna()
    g = f.groupby("call_date")
    out = pd.DataFrame({"n_calls": g.size(), "n_buy": g["is_buy"].sum()})
    out["new_buy_share"] = f[f["is_buy"]].groupby("call_date")["is_new"].mean()
    s = f[settled]
    gs = s.groupby("call_date")
    buys, sells = s[s["is_buy"]].groupby("call_date"), s[s["is_sell"]].groupby("call_date")
    out["n_settled"] = gs.size()
    out["all_net"] = gs["net"].mean()
    out["buy_net"] = buys["net"].mean()
    out["sell_net"] = sells["net"].mean()
    out["buy_target"] = buys["outcome"].apply(lambda o: float((o == TARGET).mean()))
    out["buy_stop"] = buys["outcome"].apply(lambda o: float((o == STOP).mean()))
    out["buy_p_target"] = buys["p_target"].mean()
    out["buy_excess"] = out["buy_net"] - out["all_net"]
    out["buy_minus_sell"] = out["buy_net"] - out["sell_net"]
    out["calib_gap"] = out["buy_target"] - out["buy_p_target"]
    return out.sort_index()


def backtest_daily(spec: CallSpec, data: dict, dates: pd.DatetimeIndex) -> pd.DataFrame:
    calls = replay_calls(spec, data)
    prev = np.vstack([np.full((1, calls.shape[1]), None, dtype=object), calls[:-1]])
    rows = np.argwhere(np.isfinite(data["pct"]))
    i, j = rows[:, 0], rows[:, 1]
    frame = pd.DataFrame({
        "call_date": dates[i], "call": calls[i, j], "net": data["net"][i, j], "outcome": data["y"][i, j],
        "p_target": data["p_target"][i, j], "is_new": (calls[i, j] == "BUY") & (prev[i, j] != "BUY"),
    })
    return daily_metrics(frame)


def window_means(daily: pd.DataFrame, k: int, metrics=ALL_METRICS) -> pd.DataFrame:
    """Mean of each metric over every run of k consecutive call days (one row per window start)."""
    cols = [m for m in metrics if m in daily]
    return daily[cols].rolling(k, min_periods=k).mean().dropna(how="all").reset_index(drop=True)


def bands(daily: pd.DataFrame, windows=(5, 20, 60, 120, 250)) -> dict:
    out = {}
    for k in windows:
        w = window_means(daily, k)
        out[str(k)] = {m: {"windows": int(w[m].notna().sum()),
                           "percentiles": {str(p): round(float(np.nanpercentile(w[m], p)), 5) for p in PERCENTILES},
                           "share_above_zero": round(float((w[m] > 0).mean()), 3)}
                       for m in w.columns}
    full = daily[[m for m in ALL_METRICS if m in daily]].mean()
    return {"by_window": out, "full_period_mean": {k: round(float(v), 5) for k, v in full.items()}}


# ---------------------------------------------------------------- live metrics

def live_daily(spec: CallSpec, store) -> pd.DataFrame:
    """The same daily metrics from the stored calls and their settled outcomes."""
    calls = store.calls(spec)
    if calls.empty:
        return pd.DataFrame()
    with store._connect() as conn:
        outcomes = pd.read_sql_query("SELECT call_date, symbol, plan_outcome, plan_net FROM outcomes WHERE spec_hash=?",
                                     conn, params=[spec.spec_hash()])
    f = calls.merge(outcomes, on=["call_date", "symbol"], how="left")
    since = f["call_since"].fillna(f["call_date"])
    f["is_new"] = (f["call"] == "BUY") & (since == f["call_date"])
    f["net"] = f["plan_net"]
    f["outcome"] = f["plan_outcome"].map({"STOP": STOP, "TIMEOUT": 1, "TARGET": TARGET})
    daily = daily_metrics(f[["call_date", "call", "net", "outcome", "p_target", "is_new"]])
    # The first stored sheet has no previous sheet: every BUY is "new" by construction.
    if len(daily):
        daily.iloc[0, daily.columns.get_loc("new_buy_share")] = np.nan
    return daily


# ---------------------------------------------------------------- verdicts

def percentile_of(value: float, pct_table: dict) -> str:
    """Where a value sits against a frozen percentile table, as a readable band."""
    pts = sorted((float(p), v) for p, v in pct_table.items())
    below = [p for p, v in pts if value >= v]
    if not below:
        return f"below p{pts[0][0]:g}"
    if below[-1] == pts[-1][0]:
        return f"above p{pts[-1][0]:g}"
    nxt = next(p for p, _ in pts if p > below[-1])
    return f"p{below[-1]:g}-p{nxt:g}"


def judge(value: float | None, pct_table: dict, rule: str) -> str:
    """
    rule 'low'  : PASS >= p10, WATCH p2.5-p10, FAIL < p2.5 (only too-low values are a problem)
    rule 'two'  : PASS inside p2.5-p97.5, else FLAG (both tails are a problem)
    """
    if value is None or not np.isfinite(value):
        return "N/A"
    p = {float(k): v for k, v in pct_table.items()}
    if rule == "low":
        return "PASS" if value >= p[10] else ("WATCH" if value >= p[2.5] else "FAIL")
    return "PASS" if p[2.5] <= value <= p[97.5] else "FLAG"


RULES = {"buy_excess": "low", "buy_net": "low", "buy_minus_sell": "low", "buy_target": "two", "buy_stop": "two",
         "calib_gap": "two", "new_buy_share": "two"}


def nearest_window(criteria: dict, n_days: int) -> str | None:
    """The largest frozen window length that the live sample covers."""
    sizes = sorted(int(k) for k in criteria["bands"]["by_window"])
    usable = [k for k in sizes if k <= n_days]
    return str(usable[-1]) if usable else None


def review(criteria: dict, daily: pd.DataFrame) -> dict:
    """Live metrics vs the frozen bands. Outcome metrics use settled call days only."""
    settled = daily[daily["n_settled"].fillna(0) > 0] if "n_settled" in daily else daily.iloc[:0]
    stab = daily["new_buy_share"].dropna() if "new_buy_share" in daily else pd.Series(dtype=float)
    out = {"call_days": int(len(daily)), "settled_call_days": int(len(settled)), "metrics": {}}
    for metric in ALL_METRICS:
        sample = stab if metric == "new_buy_share" else (settled[metric].dropna() if metric in settled else [])
        n = len(sample)
        k = nearest_window(criteria, n)
        if not n or k is None:
            out["metrics"][metric] = {"days": n, "value": None, "verdict": "N/A (too few call days)"}
            continue
        table = criteria["bands"]["by_window"][k][metric]["percentiles"]
        value = float(np.mean(sample))
        out["metrics"][metric] = {"days": n, "value": value, "window": int(k), "band": percentile_of(value, table),
                                  "verdict": judge(value, table, RULES[metric])}
    return out


def criteria_path(spec: CallSpec) -> Path:
    return CRITERIA_DIR / f"forward_criteria_{spec.name}.json"


def load_criteria(spec: CallSpec) -> dict:
    path = criteria_path(spec)
    if not path.exists():
        raise FileNotFoundError(f"No frozen criteria for {spec.name}: run scripts/run_forward_review.py freeze")
    criteria = json.loads(path.read_text(encoding="utf-8"))
    if criteria["spec_hash"] != spec.spec_hash():
        raise ValueError(f"{path.name} was frozen for spec {criteria['spec_hash']}, not {spec.spec_hash()}")
    return criteria


def write_criteria(spec: CallSpec, payload: dict, overwrite: bool = False) -> Path:
    path = criteria_path(spec)
    if path.exists() and not overwrite:
        raise FileExistsError(f"{path} is frozen; criteria are never re-derived after the fact")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    os.replace(tmp, path)
    return path
