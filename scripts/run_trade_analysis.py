"""
Follow-up analyses on a finished trade-call scorecard run (no retraining):

  Test 2  market-trend filter: do BUY calls only when the Nifty is above its
          200-session average (known at the time of the call) help?
  Test 3  exit rules for the position advisor: fixed stop/target vs trailing
          stop vs trailing+target vs move-stop-to-breakeven vs time-only, on the
          same entries.

    python scripts/run_trade_analysis.py                 # latest trade run
    python scripts/run_trade_analysis.py --run 20261123_192919

Writes analysis.md / analysis.json into the run directory.
"""

import argparse
import json
import math
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from src.scorecard.panel import load_panel  # noqa: E402
from src.scorecard.trades import EXIT_RULES, STYLES  # noqa: E402

RUNS_DIR = os.path.join(PROJECT_ROOT, "artifacts", "scorecard", "trade_runs")


def stats(net: pd.Series, r: pd.Series, holding: int, days: pd.Series | None = None) -> dict:
    ok = net.notna() & r.notna()
    net, r = net[ok], r[ok]
    if net.empty:
        return {"n": 0}
    per_date = r.groupby(level="date").mean().sort_index().iloc[::holding]
    t = per_date.mean() / (per_date.std(ddof=1) / math.sqrt(len(per_date))) if len(per_date) > 2 else float("nan")
    gains, losses = net[net > 0].sum(), -net[net < 0].sum()
    out = {"n": int(len(net)), "mean_net": float(net.mean()), "mean_r": float(r.mean()), "r_tstat": float(t),
           "win_rate": float((net > 0).mean()), "profit_factor": float(gains / losses) if losses > 0 else None}
    if days is not None:
        out["avg_sessions_held"] = float(days[ok].mean())
    return out


def fmt_row(label, s):
    if not s.get("n"):
        return f"| {label} | 0 | — | — | — | — |"
    pf = "—" if s["profit_factor"] is None else f"{s['profit_factor']:.2f}"
    held = f" | {s['avg_sessions_held']:.1f}" if "avg_sessions_held" in s else ""
    return (f"| {label} | {s['n']:,} | {s['mean_net']*100:+.2f}% | {s['mean_r']:+.3f} ({s['r_tstat']:.2f}) | "
            f"{s['win_rate']*100:.1f}% | {pf}{held} |")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run", help="trade run folder name (default: latest)")
    p.add_argument("--top-n", type=int, default=500)
    p.add_argument("--model", default="pooled_logit_all")
    args = p.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    run = args.run or sorted(d for d in os.listdir(RUNS_DIR) if os.path.isdir(os.path.join(RUNS_DIR, d)))[-1]
    run_dir = os.path.join(RUNS_DIR, run)
    panel, _ = load_panel(name=f"wide{args.top_n}_trades")
    lines = [f"# Trade follow-up analysis — run {run}", "",
             f"Model used for selections: `{args.model}` (top 10% expected R each session).", ""]
    payload = {"run": run, "model": args.model, "trend_filter": {}, "exit_rules": {}}

    # ---------------------------------------------------------------- Test 2
    lines += ["## Test 2 — market-trend filter (Nifty above its 200-session average at the call)", "",
              "| Selection | Trades | Mean net / trade | Mean R (t) | Win rate | Profit factor |",
              "|---|---|---|---|---|---|"]
    for style_name in STYLES:
        hold = STYLES[style_name].holding_sessions
        for side in ("long", "longfut"):
            path = os.path.join(run_dir, f"oos_{style_name}_{side}_{args.model}.parquet")
            if not os.path.exists(path):
                continue
            oos = pd.read_parquet(path)
            trend = panel["nifty_above_200dma"].reindex(oos.index)
            top = oos["exp_r"].groupby(level="date").rank(pct=True) > 0.9
            lines.append(f"| **{style_name} · {side}** | | | | | |")
            block = {}
            for label, mask in [("every trade", pd.Series(True, index=oos.index)), ("model top 10%", top)]:
                for regime, rmask in [("all markets", pd.Series(True, index=oos.index)),
                                      ("Nifty above 200-day", trend == 1), ("Nifty below 200-day", trend == 0)]:
                    s = stats(oos.loc[mask & rmask, "net"], oos.loc[mask & rmask, "r"], hold)
                    block[f"{label} | {regime}"] = s
                    lines.append(fmt_row(f"{label} — {regime}", s))
            # By calendar year: unfiltered vs filtered model calls.
            years = {}
            for year, g in oos[top].groupby(oos[top].index.get_level_values("date").year):
                t = trend.reindex(g.index)
                years[int(year)] = {"all": float(g["net"].mean()), "filtered": float(g.loc[t == 1, "net"].mean())
                                    if (t == 1).any() else None, "share_filtered_out": float((t != 1).mean())}
            block["by_year_model_top10"] = years
            payload["trend_filter"][f"{style_name}_{side}"] = block
    lines.append("")
    lines += ["Model top-10% calls by year (mean net per trade, all vs trend-filtered, share removed by filter):", ""]
    def pct(x):
        return "—" if x is None or (isinstance(x, float) and math.isnan(x)) else f"{x * 100:+.1f}%"

    for key, block in payload["trend_filter"].items():
        yr = " · ".join(f"{y}: {pct(v['all'])} → {pct(v['filtered'])} ({v['share_filtered_out'] * 100:.0f}% out)"
                        for y, v in block["by_year_model_top10"].items())
        lines += [f"- **{key}**: {yr}"]
    lines.append("")

    # ---------------------------------------------------------------- Test 3
    lines += ["## Test 3 — exit rules on the same entries (delivery longs)", "",
              "| Entries · exit rule | Trades | Mean net / trade | Mean R (t) | Win rate | Profit factor | Avg sessions held |",
              "|---|---|---|---|---|---|---|"]
    for style_name, style in STYLES.items():
        path = os.path.join(run_dir, f"oos_{style_name}_long_{args.model}.parquet")
        if not os.path.exists(path):
            continue
        oos = pd.read_parquet(path)
        top = oos["exp_r"].groupby(level="date").rank(pct=True) > 0.9
        block = {}
        for label, mask in [("every trade", pd.Series(True, index=oos.index)), ("model top 10%", top)]:
            lines.append(f"| **{style_name} · {label}** | | | | | | |")
            idx = oos.index[mask]
            for rule in EXIT_RULES:
                cols = [f"tbx_{style_name}_{rule}_{k}" for k in ("net", "r", "days")]
                sub = panel[cols].reindex(idx)
                s = stats(sub[cols[0]], sub[cols[1]], style.holding_sessions, sub[cols[2]])
                block[f"{label} | {rule}"] = s
                lines.append(fmt_row(rule, s))
        payload["exit_rules"][style_name] = block
    lines.append("")

    report = "\n".join(lines)
    with open(os.path.join(run_dir, "analysis.md"), "w", encoding="utf-8") as fh:
        fh.write(report)
    with open(os.path.join(run_dir, "analysis.json"), "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, default=str)
    print(report)


if __name__ == "__main__":
    main()
