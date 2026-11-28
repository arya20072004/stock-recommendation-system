"""
Replay a call spec's BUY/HOLD/SELL rule over the walk-forward (out-of-sample) scores of
the trade scorecard, with the live engine's own rule function (src.calls.engine.assign_calls).

    python scripts/run_call_buffer_replay.py                       # investor_v1 vs investor_v2
    python scripts/run_call_buffer_replay.py --specs investor_v2   # one spec

Per call type it reports how stable the list is (size, new names per day, average run
length, share of entries that re-enter within 20 sessions of dropping off) and what the
calls historically meant (the EVIDENCE numbers in src/calls/spec.py): target-first and
stop-first rates, mean plan result after costs, profit factor, and the mean result of
holding the full 60 sessions after costs. Every day's call counts as one call.
"""

import argparse
import json
import os
import sys
import warnings

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)
warnings.filterwarnings("ignore", category=FutureWarning)

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from src.calls.engine import assign_calls  # noqa: E402
from src.calls.spec import SPECS  # noqa: E402

RUN_DIR = os.path.join(PROJECT_ROOT, "artifacts", "scorecard", "trade_runs")
PANEL = os.path.join(PROJECT_ROOT, "artifacts", "scorecard", "panels", "wide500_trades.parquet")


def load(run: str, model: str):
    oos = pd.read_parquet(os.path.join(RUN_DIR, run, f"oos_positional_long_{model}.parquet"))
    oos["pct"] = oos.groupby(level="date")["exp_r"].rank(pct=True)
    wide = {c: oos[c].unstack("ticker") for c in ("pct", "exp_r", "net", "y")}
    hold = pd.read_parquet(PANEL, columns=["tbx_positional_time_only_net"])["tbx_positional_time_only_net"]
    wide["hold_net"] = hold.unstack("ticker").reindex(index=wide["pct"].index, columns=wide["pct"].columns)
    return {k: v.to_numpy() for k, v in wide.items()}, wide["pct"].index


def replay(spec, data) -> np.ndarray:
    pct, er = data["pct"], data["exp_r"]
    calls = np.empty(pct.shape, dtype=object)
    prev = None
    for i in range(len(pct)):
        calls[i] = assign_calls(pct[i], er[i], spec, prev)
        calls[i][~np.isfinite(pct[i])] = None  # not in the universe that day
        prev = calls[i]
    return calls


def stability(mask: np.ndarray) -> dict:
    prev = np.vstack([np.zeros((1, mask.shape[1]), bool), mask[:-1]])
    new, left = mask & ~prev, prev & ~mask
    entries = int(new.sum())
    reentries = 0
    for j in range(mask.shape[1]):
        lefts, news = np.flatnonzero(left[:, j]), np.flatnonzero(new[:, j])
        if len(lefts) and len(news):
            k = np.searchsorted(lefts, news) - 1
            reentries += int(((k >= 0) & (news - lefts[np.clip(k, 0, None)] <= 20)).sum())
    per_day = mask.sum(1)
    return {"per_day": round(float(per_day.mean()), 1), "new_per_day": round(float(new.sum(1).mean()), 2),
            "daily_turnover": round(float(np.nanmean(new.sum(1) / np.where(per_day > 0, per_day, np.nan))), 3),
            "avg_sessions_listed": round(float(mask.sum() / max(entries, 1)), 1),
            "reentry_within_20": round(reentries / max(entries, 1), 3)}


def evidence(mask: np.ndarray, data) -> dict:
    net, y, hold = data["net"][mask], data["y"][mask], data["hold_net"][mask]
    net, hold = net[np.isfinite(net)], hold[np.isfinite(hold)]
    return {"calls": int(mask.sum()), "target_rate": round(float((y == 2).mean()), 3),
            "stop_rate": round(float((y == 0).mean()), 3), "mean_net": round(float(net.mean()), 4),
            "profit_factor": round(float(net[net > 0].sum() / -net[net < 0].sum()), 2),
            "mean_60d": round(float(hold.mean()), 4), "down_share_60d": round(float((hold < 0).mean()), 3)}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--specs", nargs="+", default=["investor_v1", "investor_v2"], choices=sorted(SPECS))
    p.add_argument("--run", default=None, help="trade scorecard run (default: the spec's research_run)")
    p.add_argument("--json", help="also write the results to this file")
    args = p.parse_args()

    specs = [SPECS[name] for name in args.specs]
    run = args.run or specs[0].research_run
    data, dates = load(run, specs[0].model)
    print(f"walk-forward scores: run {run}, {specs[0].model}, {dates.min():%d %b %Y} - {dates.max():%d %b %Y}, "
          f"{len(dates)} sessions\n")
    everything = np.isfinite(data["pct"])
    results = {"run": run, "ALL": evidence(everything, data)}
    rows = []
    for spec in specs:
        calls = replay(spec, data)
        results[spec.name] = {}
        for kind in ("BUY", "SELL"):
            mask = calls == kind
            res = {**stability(mask), **evidence(mask, data)}
            results[spec.name][kind] = res
            rows.append({"spec": spec.name, "call": kind, **res})
    pd.set_option("display.width", 250)
    print(pd.DataFrame(rows).to_string(index=False))
    a = results["ALL"]
    print(f"\nevery stock: target {a['target_rate']:.1%}, plan {a['mean_net']:+.2%}, PF {a['profit_factor']}, "
          f"60-session hold {a['mean_60d']:+.2%}")
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump(results, fh, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
