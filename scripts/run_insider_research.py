"""
The pre-registered insider / promoter shareholding test
(docs/research/insider-shareholding-preregistration.md). Run once; the verdict is mechanical.

    python scripts/update_insider_data.py      # first: the raw NSE disclosures
    python scripts/run_insider_research.py     # tests A (univariate) and B (walk-forward model)
    python scripts/run_insider_research.py --univariate-only

Outputs artifacts/scorecard/insider_runs/<timestamp>/{results.json, report.md} and the OOS frames.
"""

import argparse
import gc
import json
import logging
import math
import os
import sys
from datetime import datetime

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from src.scorecard import insider_data as D  # noqa: E402
from src.scorecard import insider_features as F  # noqa: E402

RUNS_DIR = os.path.join(PROJECT_ROOT, "artifacts", "scorecard", "insider_runs")
EVAL_END = pd.Timestamp("2026-04-30")
ERA_SPLIT = pd.Timestamp("2021-07-01")
HOLD = 60
EXPECTED_SIGN = {"ins_promoter_net_90d": 1, "ins_mgmt_net_90d": 1, "ins_breadth_90d": 1, "ins_pledge_net_90d": -1,
                 "shp_promoter_chg_1q": 1, "shp_promoter_chg_4q": 1}
NEW = list(EXPECTED_SIGN)
LABEL, OUTCOME, NET = "tb_positional_long_r", "tb_positional_long_outcome", "tb_positional_long_net"
MIN_NAMES = 100
BASE_FAMILIES = ("pv", "oi", "dlv", "earn")


def tstat(series: pd.Series):
    sample = series.dropna().sort_index().iloc[::HOLD]
    if len(sample) < 3 or sample.std(ddof=1) == 0:
        return None, len(sample)
    return float(sample.mean() / (sample.std(ddof=1) / math.sqrt(len(sample)))), len(sample)


def daily_ic(score: pd.Series, target: pd.Series) -> pd.Series:
    f = pd.DataFrame({"s": score, "t": target}).dropna()
    f = f[f.groupby(level="date")["s"].transform("count") >= MIN_NAMES]
    r = f.groupby(level="date").rank()
    out = r.groupby(level="date").apply(lambda g: g["s"].corr(g["t"]) if g["s"].nunique() > 1 else np.nan)
    return out.dropna()


def add_features(panel: pd.DataFrame, log) -> pd.DataFrame:
    sessions = pd.DatetimeIndex(sorted(panel.index.get_level_values("date").unique()))
    tickers = sorted(panel.index.get_level_values("ticker").unique())
    turnover = np.exp(panel["pv_log_turnover_20d"]).unstack("ticker")
    pit, shp = D.load_pit(), pd.read_parquet(D.SHP_PATH)
    log.info("PIT rows %d (%s..%s), shareholding rows %d / %d symbols", len(pit), pit["broadcast"].min(),
             pit["broadcast"].max(), len(shp), shp["symbol"].nunique())
    feats = {**F.insider_features(pit, sessions, tickers, turnover), **F.shareholding_features(shp, sessions, tickers)}
    del turnover, pit, shp
    for col in list(feats):
        frame = feats.pop(col)
        panel[col] = frame.stack(future_stack=True).reindex(panel.index).astype(float)
        panel.loc[panel["close"].isna(), col] = np.nan
        del frame
    return panel


def univariate(panel: pd.DataFrame) -> dict:
    usable = panel[~panel["excluded"] & panel[LABEL].notna()]
    dates = usable.index.get_level_values("date")
    out = {}
    for col in NEW:
        ic = daily_ic(usable[col], usable[LABEL])
        t_all, n = tstat(ic)
        t_early, _ = tstat(ic[ic.index < ERA_SPLIT])
        t_late, _ = tstat(ic[ic.index >= ERA_SPLIT])
        early, late = ic[ic.index < ERA_SPLIT].mean(), ic[ic.index >= ERA_SPLIT].mean()
        sign = EXPECTED_SIGN[col]
        passed = bool(t_all is not None and abs(t_all) >= 2.0 and np.sign(ic.mean()) == sign
                      and np.sign(early) == sign and np.sign(late) == sign)
        nonzero = (usable[col].fillna(0) != 0).mean()
        out[col] = {"ic_mean": float(ic.mean()), "t": t_all, "windows": n, "ic_early": float(early),
                    "t_early": t_early, "ic_late": float(late), "t_late": t_late, "expected_sign": sign,
                    "coverage_nonzero": float(nonzero), "coverage_notna": float(usable[col].notna().mean()),
                    "passed": passed}
    del dates
    return out


def model_test(panel: pd.DataFrame, meta: dict, run_dir: str, log) -> dict:
    from src.scorecard.models import PooledCrossSectional
    from src.scorecard.trade_runner import TradeEvalConfig, evaluate_side

    base_cols = [c for f in BASE_FAMILIES for c in meta["extra_feature_columns"].get(f, [])]
    factories = {
        "baseline": lambda: PooledCrossSectional(base_cols, "logit", name="baseline",
                                                 description="published model families", train_date_stride=5),
        "candidate": lambda: PooledCrossSectional(base_cols + NEW, "logit", name="candidate",
                                                  description="+ insider / shareholding", train_date_stride=5),
    }
    res = evaluate_side(panel, "positional", "long", factories, TradeEvalConfig(test_sessions=252), save_dir=run_dir)
    out = {"first_test": res["first_test"], "folds": res["folds"], "models": {}}
    for name in factories:
        frame = pd.read_parquet(os.path.join(run_dir, f"oos_positional_long_{name}.parquet"))
        top = frame[frame["exp_r"].groupby(level="date").rank(pct=True) > 0.9]
        d = top.index.get_level_values("date")
        ic = daily_ic(frame["exp_r"], frame["r"])
        out["models"][name] = {
            "top_decile_mean_r": float(top["r"].mean()),
            "top_decile_mean_r_early": float(top.loc[d < ERA_SPLIT, "r"].mean()),
            "top_decile_mean_r_late": float(top.loc[d >= ERA_SPLIT, "r"].mean()),
            "top_decile_mean_net": float(top["net"].mean()),
            "top_decile_t": tstat(top["r"].groupby(level="date").mean())[0],
            "rank_ic_mean": float(ic.mean()), "rank_ic_t": tstat(ic)[0],
            "scorecard": res["models"][name]["top_decile_each_session"],
        }
    b, c = out["models"]["baseline"], out["models"]["candidate"]
    out["uplift"] = {"top_decile_r": c["top_decile_mean_r"] - b["top_decile_mean_r"],
                     "top_decile_r_early": c["top_decile_mean_r_early"] - b["top_decile_mean_r_early"],
                     "top_decile_r_late": c["top_decile_mean_r_late"] - b["top_decile_mean_r_late"],
                     "rank_ic": c["rank_ic_mean"] - b["rank_ic_mean"]}
    u = out["uplift"]
    out["adopt_rules"] = {"top_decile_uplift_ge_0.03R": u["top_decile_r"] >= 0.03,
                          "uplift_positive_both_eras": u["top_decile_r_early"] > 0 and u["top_decile_r_late"] > 0,
                          "rank_ic_uplift_ge_0.005": u["rank_ic"] >= 0.005}
    return out


def render(results: dict) -> str:
    lines = [f"# Insider / shareholding test · run {results['run']}", "",
             f"Evaluation through {results['eval_end']} · era split {results['era_split']} · pre-registration "
             "docs/research/insider-shareholding-preregistration.md", "", "## A. Univariate (rank IC vs plan R, 60-session steps)", "",
             "| Feature | Expected | IC | t | IC early (t) | IC late (t) | Non-zero | Pass |", "|---|---|---|---|---|---|---|---|"]
    for col, r in results["univariate"].items():
        fmt = lambda v: "—" if v is None else f"{v:+.2f}"  # noqa: E731
        lines.append(f"| {col} | {'+' if r['expected_sign'] > 0 else '−'} | {r['ic_mean']:+.4f} | {fmt(r['t'])} | "
                     f"{r['ic_early']:+.4f} ({fmt(r['t_early'])}) | {r['ic_late']:+.4f} ({fmt(r['t_late'])}) | "
                     f"{r['coverage_nonzero']:.1%} | {'PASS' if r['passed'] else 'no'} |")
    m = results.get("model")
    if m:
        lines += ["", f"## B. Walk-forward model (positional long, {m['folds']} folds from {m['first_test']})", "",
                  "| Model | Top-decile mean R | early | late | net/trade | t | Rank IC |", "|---|---|---|---|---|---|---|"]
        for name, r in m["models"].items():
            lines.append(f"| {name} | {r['top_decile_mean_r']:+.3f} | {r['top_decile_mean_r_early']:+.3f} | "
                         f"{r['top_decile_mean_r_late']:+.3f} | {r['top_decile_mean_net']:+.2%} | "
                         f"{r['top_decile_t'] if r['top_decile_t'] is None else round(r['top_decile_t'], 2)} | "
                         f"{r['rank_ic_mean']:+.4f} |")
        u = m["uplift"]
        lines += ["", f"Uplift: top decile {u['top_decile_r']:+.3f}R (early {u['top_decile_r_early']:+.3f}, late "
                  f"{u['top_decile_r_late']:+.3f}), rank IC {u['rank_ic']:+.4f}.",
                  "Rules: " + ", ".join(f"{k} {'yes' if v else 'NO'}" for k, v in m["adopt_rules"].items())]
    lines += ["", f"## Verdict: **{results['verdict']}**", "", results["verdict_reason"]]
    return "\n".join(lines)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--univariate-only", action="store_true")
    args = p.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    log = logging.getLogger("insider_research")
    from src.scorecard.panel import load_panel

    panel, meta = load_panel(name="wide500_trades")
    # Memory: keep only what the two tests read (the other ~50 columns are swing, short, futures and
    # exit-rule variants). Values and rows are untouched, so the results are the same as on the full panel.
    from src.scorecard.models import DEFAULT_CONTEXT_FEATURES

    base_cols = [c for f in BASE_FAMILIES for c in meta["extra_feature_columns"].get(f, [])]
    keep = list(dict.fromkeys(base_cols + list(DEFAULT_CONTEXT_FEATURES) + [
        "excluded", "close", "liq_rank", "stop_pct_positional", LABEL, OUTCOME, NET, "pv_log_turnover_20d"]))
    panel = panel.loc[panel.index.get_level_values("date") <= EVAL_END, [c for c in keep if c in panel.columns]].copy()
    gc.collect()
    log.info("panel trimmed to %d rows x %d columns (%.2f GB)", len(panel), panel.shape[1],
             panel.memory_usage(deep=True).sum() / 1e9)
    panel = add_features(panel, log)
    gc.collect()
    run = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_dir = os.path.join(RUNS_DIR, run)
    os.makedirs(run_dir, exist_ok=True)
    results = {"run": run, "eval_end": str(EVAL_END.date()), "era_split": str(ERA_SPLIT.date()),
               "univariate": univariate(panel)}
    log.info("univariate: %s", {k: (round(v["ic_mean"], 4), v["t"], v["passed"]) for k, v in results["univariate"].items()})
    any_pass = any(v["passed"] for v in results["univariate"].values())
    if not args.univariate_only:
        results["model"] = model_test(panel, meta, run_dir, log)
        adopt = any_pass and all(results["model"]["adopt_rules"].values())
    else:
        adopt = False
    if not any_pass:
        verdict, reason = "NOT ADOPTED", "No feature passed the univariate test (A); by the pre-registered rule the family is not adopted."
    elif args.univariate_only:
        verdict, reason = "PENDING", "Univariate test only; the model test (B) decides adoption."
    elif adopt:
        verdict, reason = "ADOPT AS A NEW SPEC CANDIDATE", ("Test A has at least one passing feature and all model rules hold. "
                                                              "Next: a new spec with its own frozen forward criteria; live use needs "
                                                              "the corporates-pit-gg XBRL reader.")
    else:
        verdict, reason = "NOT ADOPTED", "At least one pre-registered model rule (B) failed."
    results["verdict"], results["verdict_reason"] = verdict, reason
    with open(os.path.join(run_dir, "results.json"), "w", encoding="utf-8") as fh:
        json.dump(results, fh, indent=2, default=str)
    report = render(results)
    with open(os.path.join(run_dir, "report.md"), "w", encoding="utf-8") as fh:
        fh.write(report)
    print(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
