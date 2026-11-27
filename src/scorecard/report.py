"""
src.scorecard.report
Renders scorecard results as Markdown and persists a run directory.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from src.scorecard.panel import PROJECT_ROOT

DEFAULT_RUNS_DIR = PROJECT_ROOT / "artifacts" / "scorecard" / "runs"


def _fmt(value, pct=False, digits=3):
    if value is None:
        return "—"
    if pct:
        return f"{value * 100:.{max(digits - 2, 1)}f}%"
    return f"{value:.{digits}f}"


def _bps(value):
    return "—" if value is None else f"{value * 10000:+.0f} bps"


def render_markdown(results: dict, panel_meta: dict, live: dict | None) -> str:
    cfg = results["config"]
    lines = [
        "# Model Scorecard",
        "",
        f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} · "
        f"panel {panel_meta['date_start']} → {panel_meta['date_end']} · "
        f"{len(panel_meta['tickers_built'])} tickers · horizon {cfg['horizon']} sessions",
        "",
        f"Purged expanding walk-forward: {len(results['folds'])} folds of {cfg['test_sessions']} sessions, "
        f"first test {results['folds'][0]['test'].split('..')[0]}, min train {cfg['min_train_sessions']} sessions, "
        f"{cfg['horizon']}-session purge.",
        "",
        "**How to read it.** *Accuracy lift* compares against each ticker's most common training-period class. "
        "*Rank IC* is the daily cross-sectional Spearman correlation between the model's score (P(BUY) − P(SELL)) "
        "and the stock's forward return **relative to the Nifty**. *Long-short* is the daily mean relative return "
        "of the top-scored third minus the bottom third, per horizon. t-stats use non-overlapping windows only; "
        "|t| ≥ 2 is the bar for \"probably real\".",
        "",
    ]
    for target, models in results["targets"].items():
        lines += [
            f"## Target: `{target}`",
            "",
            "| Model | Accuracy | Majority | Lift | Macro-F1 | Log-loss | ECE | Rank IC | IC t | Long-short / horizon | LS t | BUY−SELL rel. return |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|",
        ]
        for name, r in models.items():
            c, k, cr = r["classification"], r["ranking"], r["class_returns"]
            lines.append(
                f"| `{name}` | {_fmt(c['accuracy'], True)} | {_fmt(c['majority_baseline_accuracy'], True)} | "
                f"{_fmt(c['accuracy_lift_vs_majority'], True)} | {_fmt(c['macro_f1'])} | {_fmt(c['log_loss'])} | "
                f"{_fmt(c['ece'])} | {_fmt(k['rank_ic_mean'], digits=4)} | {_fmt(k['rank_ic_tstat'], digits=2)} | "
                f"{_bps(k['long_short_mean_rel_return'])} | {_fmt(k['long_short_tstat'], digits=2)} | "
                f"{_bps(cr['buy_minus_sell_rel_return'])} |"
            )
        lines += [
            "",
            "**Tradable view (long-only):** hold the top-scored third, rebalance every horizon, vs the "
            "equal-weight universe. Net figures subtract turnover × 2 sides × cost.",
            "",
            "| Model | Windows | Gross excess / horizon (t) | Hit rate | Turnover | Net @15 bps/side | Net @30 bps/side |",
            "|---|---|---|---|---|---|---|",
        ]
        for name, r in models.items():
            lo = r.get("long_only") or {}
            if not lo:
                continue
            lines.append(
                f"| `{name}` | {lo['windows']} | {_bps(lo['gross_excess'])} ({_fmt(lo['gross_tstat'], digits=2)}) | "
                f"{_fmt(lo['hit_rate'], True)} | {_fmt(lo['turnover_per_rebalance'], True)} | "
                f"{_bps(lo['net_excess_15bps'])} | {_bps(lo['net_excess_30bps'])} |"
            )
        lines += ["", "<details><summary>Per-fold stability and descriptions</summary>", ""]
        for name, r in models.items():
            folds = r["per_fold"]
            lines.append(f"**`{name}`** — {r.get('description', '')} ({r.get('runtime_seconds', 0)}s)")
            lines.append("")
            if r.get("top_feature_importance"):
                top = ", ".join(f"`{k}` {v:.3f}" for k, v in list(r["top_feature_importance"].items())[:10])
                lines += [f"Top features (mean gain share): {top}", ""]
            lines.append("| Fold | Accuracy | Majority | Rank IC | Long-short |")
            lines.append("|---|---|---|---|---|")
            for f in folds:
                lines.append(
                    f"| {f['fold']} | {_fmt(f['accuracy'], True)} | {_fmt(f['majority_accuracy'], True)} | "
                    f"{_fmt(f['rank_ic_mean'], digits=4)} | {_bps(f['long_short_mean_rel_return'])} |"
                )
            lines.append("")
        lines += ["</details>", ""]

    if results.get("feature_ic"):
        split = results.get("feature_ic_split_date")
        lines += [
            "## Univariate feature signal",
            "",
            f"Daily rank IC of each feature on its own vs the 10-day return relative to the Nifty. "
            f"*Early* = before {split} (the first training era), *late* = the walk-forward test era. "
            "A feature with a real, stable signal keeps its sign in both eras; with ~90 features, a few "
            "|t| > 2 values are expected by chance alone.",
            "",
            "| Feature | Coverage | IC | t | IC early (t) | IC late (t) | Stable sign |",
            "|---|---|---|---|---|---|---|",
        ]
        for r in results["feature_ic"]:
            lines.append(
                f"| `{r['feature']}` | {_fmt(r['coverage'], True)} | {_fmt(r['ic_mean'], digits=4)} | "
                f"{_fmt(r['ic_tstat'], digits=2)} | {_fmt(r['ic_early'], digits=4)} ({_fmt(r['ic_early_tstat'], digits=2)}) | "
                f"{_fmt(r['ic_late'], digits=4)} ({_fmt(r['ic_late_tstat'], digits=2)}) | {'yes' if r['sign_stable'] else 'no'} |"
            )
        lines.append("")

    if live and live.get("status") == "OK":
        c, k, cr = live["classification"], live["ranking"], live["class_returns"]
        lines += [
            "## Live production predictions",
            "",
            f"{live['n_settled']} settled of {live['n_predictions_total']} stored · market dates "
            f"{live['market_date_range'][0]} → {live['market_date_range'][1]}",
            "",
            "| Metric | Value |",
            "|---|---|",
            f"| Raw-prediction accuracy | {_fmt(c['raw_prediction_accuracy'], True)} |",
            f"| Always-HOLD accuracy | {_fmt(c['always_hold_accuracy'], True)} |",
            f"| Most-common-class accuracy (hindsight) | {_fmt(c['hindsight_most_common_class_accuracy'], True)} |",
            f"| Rank IC (t) | {_fmt(k['rank_ic_mean'], digits=4)} ({_fmt(k['rank_ic_tstat'], digits=2)}) |",
            f"| Long-short / horizon (t) | {_bps(k['long_short_mean_rel_return'])} ({_fmt(k['long_short_tstat'], digits=2)}) |",
            f"| BUY − SELL relative return | {_bps(cr['buy_minus_sell_rel_return'])} |",
            f"| ECE | {_fmt(c['ece'])} |",
            "",
            "| Confidence tier | n | Accuracy |",
            "|---|---|---|",
        ] + [
            f"| {tier} | {v['n']} | {_fmt(v['accuracy'], True)} |"
            for tier, v in sorted(live["accuracy_by_confidence_tier"].items())
        ] + [""]

    jumps = panel_meta.get("corporate_action_jumps", [])
    lines += ["## Data notes", ""]
    if panel_meta.get("panel_kind") == "wide":
        lines += [
            f"- Universe: point-in-time top {panel_meta['top_n']} NSE EQ stocks by trailing 60-session median "
            f"traded value ({panel_meta['symbols_ever_member']} distinct stocks over the period, incl. later delisted).",
            f"- Splits/bonuses detected and adjusted: {panel_meta['corporate_actions_applied']}.",
        ]
    lines += [
        f"- Rows excluded around suspected unadjusted corporate actions: {panel_meta.get('excluded_rows', 0)}"
        + (": " + ", ".join(f"{j['ticker']} {j['date']} (×{j['ratio']})" for j in jumps) if jumps else ""),
        f"- Tickers that failed to build: {panel_meta['failures'] or 'none'}",
        f"- Feature code sha256: `{panel_meta['engineering_source_sha256'][:16]}…` · git `{(panel_meta.get('git_commit') or '')[:10]}`",
        "",
    ]
    return "\n".join(lines)


def save_run(results: dict, panel_meta: dict, live: dict | None, predictions: dict, runs_dir: Path = DEFAULT_RUNS_DIR) -> Path:
    run_dir = Path(runs_dir) / datetime.now().strftime("%Y%m%d_%H%M%S")
    run_dir.mkdir(parents=True, exist_ok=True)
    payload = {"results": results, "live": live, "panel_metadata": panel_meta}
    (run_dir / "results.json").write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    (run_dir / "report.md").write_text(render_markdown(results, panel_meta, live), encoding="utf-8")
    for key, frame in predictions.items():
        frame.to_parquet(run_dir / f"oos_{key.replace('/', '__')}.parquet", engine="pyarrow")
    return run_dir
