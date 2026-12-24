"""
src.scorecard.trade_runner
Walk-forward evaluation of trade calls (BUY / SHORT) on simulated trade
outcomes (src.scorecard.trades), in the units traders use.

For each style (swing / positional) and side (long / short):
  1. a pooled model predicts P(stop first), P(timeout), P(target first);
  2. expected R = sum_c P(c) * mean R of class c in the TRAINING fold;
  3. a call is made when expected R >= threshold (several thresholds reported,
     none tuned on the test data);
  4. calls are graded on the realised trade: hit rate, average R, net return,
     profit factor -- against the unconditional "take every trade" baseline.

Purging uses the style's holding period, so no training trade overlaps a test trade.
"""

from __future__ import annotations

import logging
import math
import time
from dataclasses import asdict, dataclass

import numpy as np
import pandas as pd

from src.ml.training.metrics import compute_expected_calibration_error
from src.scorecard.splits import fold_frames, walk_forward_folds
from src.scorecard.trades import STYLES, STOP_FIRST, TARGET_FIRST, TIMEOUT, trade_columns

logger = logging.getLogger(__name__)


@dataclass
class TradeEvalConfig:
    min_train_sessions: int = 500
    test_sessions: int = 252
    thresholds: tuple = (0.0, 0.1, 0.2, 0.3)


def _tstat(per_date: pd.Series, step: int):
    sample = per_date.dropna().sort_index().iloc[::max(step, 1)]
    if len(sample) < 3 or sample.std(ddof=1) == 0:
        return None, len(sample)
    return float(sample.mean() / (sample.std(ddof=1) / math.sqrt(len(sample)))), len(sample)


def _r(x, d=3):
    return None if x is None or (isinstance(x, float) and not math.isfinite(x)) else round(float(x), d)


def row_cost_per_side(frame: pd.DataFrame, side: str) -> pd.Series:
    """Per-row cost per side, matching the simulation's cost model."""
    from src.scorecard.trades import FUTURES_COST_PER_SIDE, LONG_COST_TIERS

    if side in ("short", "longfut"):
        return pd.Series(FUTURES_COST_PER_SIDE, index=frame.index)
    rank = frame["liq_rank"]
    cost = pd.Series(LONG_COST_TIERS[-1][1], index=frame.index)
    lower = 0
    for upper, c in LONG_COST_TIERS:
        cost[(rank > lower) & (rank <= upper)] = c
        lower = upper
    return cost


def trade_stats(trades: pd.DataFrame, holding: int, n_dates_total: int) -> dict:
    """trades: rows with columns y (outcome class), r, net; index (date, ticker)."""
    if trades.empty:
        return {"n_trades": 0}
    per_date_r = trades["r"].groupby(level="date").mean()
    t, windows = _tstat(per_date_r, holding)
    gains, losses = trades.loc[trades["net"] > 0, "net"].sum(), -trades.loc[trades["net"] < 0, "net"].sum()
    return {
        "n_trades": int(len(trades)),
        "calls_per_session": _r(len(trades) / max(n_dates_total, 1), 2),
        "target_rate": _r((trades["y"] == TARGET_FIRST).mean()),
        "stop_rate": _r((trades["y"] == STOP_FIRST).mean()),
        "timeout_rate": _r((trades["y"] == TIMEOUT).mean()),
        "mean_r": _r(trades["r"].mean()),
        "mean_net_return": _r(trades["net"].mean(), 5),
        "win_rate": _r((trades["net"] > 0).mean()),
        "profit_factor": _r(gains / losses) if losses > 0 else None,
        "mean_r_tstat": _r(t, 2),
        "independent_windows": windows,
    }


def evaluate_side(panel: pd.DataFrame, style_name: str, side: str, factories: dict, cfg: TradeEvalConfig,
                  save_dir=None) -> dict:
    style = STYLES[style_name]
    hold = style.holding_sessions
    oc, net_col, r_col = trade_columns(style_name, side)
    labels = panel[oc]
    usable = panel[~panel["excluded"] & labels.notna()]
    folds = walk_forward_folds(usable.index.get_level_values("date"), hold, cfg.min_train_sessions, cfg.test_sessions)
    test_dates = usable.index.get_level_values("date")
    in_test = test_dates >= folds[0].test_start
    test_rows = usable[in_test]
    n_test_dates = test_rows.index.get_level_values("date").nunique()
    base = pd.DataFrame({"y": test_rows[oc], "r": test_rows[r_col], "net": test_rows[net_col]})

    out = {
        "style": asdict(style),
        "side": side,
        "folds": len(folds),
        "first_test": str(folds[0].test_start.date()),
        "baseline_take_every_trade": trade_stats(base, hold, n_test_dates),
        "models": {},
    }
    stop_col = f"stop_pct_{style_name}"
    cost = row_cost_per_side(usable, side)
    # Cost-free R (gross / stop distance): comparable across stocks with different stops.
    gross_r = (usable[net_col] + 2 * cost) / usable[stop_col]
    cost_in_r = 2 * cost / usable[stop_col]
    for name, factory in factories.items():
        started = time.time()
        parts = []
        for fold in folds:
            train, test = fold_frames(usable, fold)
            if train.empty or test.empty:
                continue
            y_train = labels.loc[train.index].astype(int)
            class_gross_r = gross_r.loc[train.index].groupby(y_train).mean().reindex([0, 1, 2]).fillna(0.0).to_numpy()
            model = factory()
            model.fit(train, y_train)
            proba = model.predict_proba(test)
            # Expected NET R for this specific trade: class-weighted gross R minus its own cost in R units.
            exp_r = proba @ class_gross_r - cost_in_r.loc[test.index].to_numpy()
            parts.append(pd.DataFrame({
                "y": labels.loc[test.index].astype(int).to_numpy(),
                "r": test[r_col].to_numpy(),
                "net": test[net_col].to_numpy(),
                "p_stop": proba[:, 0], "p_target": proba[:, 2],
                "exp_r": exp_r,
            }, index=test.index))
        oos = pd.concat(parts)
        if save_dir is not None:
            from pathlib import Path

            Path(save_dir).mkdir(parents=True, exist_ok=True)
            oos.to_parquet(Path(save_dir) / f"oos_{style_name}_{side}_{name}.parquet", engine="pyarrow")
        target_event = (oos["y"] == TARGET_FIRST).astype(int).to_numpy()
        p_bin = np.column_stack([1 - oos["p_target"], oos["p_target"]])
        result = {
            "description": getattr(factory(), "description", ""),
            "calibration_ece_target": _r(compute_expected_calibration_error(target_event, p_bin), 4),
            "predicted_target_rate": _r(oos["p_target"].mean()),
            "actual_target_rate": _r(target_event.mean()),
            "exp_r_vs_realised_by_quintile": [],
            "thresholds": {},
        }
        # Does a higher expected R really deliver a higher realised R?
        q = pd.qcut(oos["exp_r"].rank(method="first"), 5, labels=False)
        for k in range(5):
            part = oos[q.to_numpy() == k]
            result["exp_r_vs_realised_by_quintile"].append(
                {"quintile": k + 1, "mean_expected_r": _r(part["exp_r"].mean()), "mean_realised_r": _r(part["r"].mean()),
                 "target_rate": _r((part["y"] == TARGET_FIRST).mean()),
                 "mean_net_return": _r(part["net"].mean(), 5)})
        for thr in cfg.thresholds:
            result["thresholds"][str(thr)] = trade_stats(oos[oos["exp_r"] >= thr], hold, n_test_dates)
        # Fixed-size selection: the 10% highest expected R each session.
        pct = oos["exp_r"].groupby(level="date").rank(pct=True)
        result["top_decile_each_session"] = trade_stats(oos[pct > 0.9], hold, n_test_dates)
        result["runtime_seconds"] = round(time.time() - started, 1)
        out["models"][name] = result
        logger.info("trades %s/%s %s: top-decile mean R %s (t %s), base mean R %s [%.0fs]",
                    style_name, side, name, result["top_decile_each_session"].get("mean_r"),
                    result["top_decile_each_session"].get("mean_r_tstat"),
                    out["baseline_take_every_trade"].get("mean_r"), result["runtime_seconds"])
        del oos, parts
    return out


def run_trade_scorecard(panel, styles, sides, factories, cfg: TradeEvalConfig, save_dir=None) -> dict:
    results = {"config": asdict(cfg), "evaluations": []}
    for style in styles:
        for side in sides:
            logger.info("trades: evaluating %s / %s ...", style, side)
            results["evaluations"].append(evaluate_side(panel, style, side, factories, cfg, save_dir=save_dir))
    return results


def render_trade_markdown(results: dict, meta: dict) -> str:
    fmt = lambda v, pct=False, d=3: "—" if v is None else (f"{v*100:.1f}%" if pct else f"{v:.{d}f}")
    lines = [
        "# Trade-call scorecard",
        "",
        f"Universe: point-in-time top {meta.get('top_n')} NSE stocks by liquidity "
        f"({meta.get('symbols_ever_member')} distinct stocks), {meta.get('date_start')} → {meta.get('date_end')}. "
        "Entry at the next open; stops/targets from ATR; conservative same-bar rule; costs included "
        "(long 15/25/40 bps per side by liquidity tier, short via futures 8 bps). Shorts only on F&O stocks.",
        "",
        "*Mean R* = average result per trade in units of the risk taken (stop distance). +0.10R on a 4% stop "
        "≈ +0.4% per trade after costs. *t* uses per-session averages on non-overlapping windows.",
        "",
    ]
    for ev in results["evaluations"]:
        st = ev["style"]
        lines += [
            f"## {st['name'].title()} · {ev['side']}  (hold ≤ {st['holding_sessions']} sessions, stop "
            f"{st['stop_atr_mult']}×ATR, target {st['reward_ratio']}× stop; {ev['folds']} folds from {ev['first_test']})",
            "",
            "| Selection | Trades | Calls/session | Target hit | Stopped | Timed out | Win rate | Mean R (t) | Mean net / trade | Profit factor |",
            "|---|---|---|---|---|---|---|---|---|---|",
        ]

        def row(label, s):
            if not s or not s.get("n_trades"):
                return f"| {label} | 0 | — | — | — | — | — | — | — | — |"
            return (f"| {label} | {s['n_trades']:,} | {fmt(s['calls_per_session'], d=1)} | {fmt(s['target_rate'], True)} | "
                    f"{fmt(s['stop_rate'], True)} | {fmt(s['timeout_rate'], True)} | {fmt(s['win_rate'], True)} | "
                    f"{fmt(s['mean_r'])} ({fmt(s['mean_r_tstat'], d=2)}) | {fmt(s['mean_net_return'], True)} | "
                    f"{fmt(s['profit_factor'], d=2)} |")

        lines.append(row("Take every trade (baseline)", ev["baseline_take_every_trade"]))
        for name, m in ev["models"].items():
            lines.append(row(f"`{name}` top 10% each session", m["top_decile_each_session"]))
            for thr, s in m["thresholds"].items():
                lines.append(row(f"`{name}` expected R ≥ {thr}", s))
        lines.append("")
        for name, m in ev["models"].items():
            quint = " · ".join(f"Q{q['quintile']}: exp {fmt(q['mean_expected_r'])} → real {fmt(q['mean_realised_r'])}"
                               for q in m["exp_r_vs_realised_by_quintile"])
            lines += [
                f"`{name}` calibration: predicted target rate {fmt(m['predicted_target_rate'], True)} vs actual "
                f"{fmt(m['actual_target_rate'], True)}, ECE {fmt(m['calibration_ece_target'], d=4)}. "
                f"Expected vs realised R by quintile: {quint}",
                "",
            ]
    return "\n".join(lines)
