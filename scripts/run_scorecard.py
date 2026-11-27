"""
Model scorecard: honest walk-forward evaluation of candidate models against
trivial baselines, plus scoring of the live production predictions.

Usage (from the repo root):
    python scripts/run_scorecard.py --rebuild-panel                 # first run (features + candidate families)
    python scripts/run_scorecard.py                                 # legacy suite on the cached panel
    python scripts/run_scorecard.py --suite pooled --feature-ic     # pooled model ablation + feature IC table
    python scripts/run_scorecard.py --models baseline_ticker_prior rule_reversal_5d --targets relative_tercile
    python scripts/run_scorecard.py --live-only

Candidate feature families (src/scorecard/extra_features.py): pv (price/volume),
oi (stock options open interest), dlv (NSE delivery, downloaded and cached),
earn (earnings surprise, yfinance, cached). Select with --families.

Outputs land in artifacts/scorecard/runs/<timestamp>/ (report.md, results.json,
out-of-sample prediction parquet files).
"""

import argparse
import logging
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from dotenv import load_dotenv  # noqa: E402
from pymongo import MongoClient  # noqa: E402

from src.scorecard.live import score_live  # noqa: E402
from src.scorecard.models import (  # noqa: E402
    default_model_factories, pooled_model_factories, wide_model_factories,
)
from src.scorecard.panel import (  # noqa: E402
    DEFAULT_EXTRA_FAMILIES, REFERENCE_SIGNALS, build_panel, load_panel, panel_is_stale, save_panel,
)
from src.scorecard.report import render_markdown, save_run  # noqa: E402
from src.scorecard.runner import ScorecardConfig, run_scorecard  # noqa: E402
from src.scorecard.targets import TARGETS  # noqa: E402

SUITES = {
    # Baselines + replica of the current production recipe.
    "legacy": {
        "models": ["baseline_ticker_prior", "rule_momentum_20d", "rule_reversal_5d", "rule_momentum_12_1",
                   "legacy_per_ticker_xgb", "legacy_xgb_no_time_proxies"],
        "targets": ["legacy_abs", "relative_tercile"],
    },
    # Pooled cross-sectional model ablation ladder on the relative target.
    "pooled": {
        "models": ["baseline_ticker_prior", "rule_reversal_5d", "pooled_logit_v1", "pooled_xgb_v1",
                   "pooled_xgb_v1+pv", "pooled_xgb_v1+oi", "pooled_xgb_v1+dlv", "pooled_xgb_v1+earn",
                   "pooled_xgb_new_only", "pooled_xgb_all", "pooled_logit_all"],
        "targets": ["relative_tercile"],
    },
    # Wide point-in-time universe (use with --universe wide).
    "wide": {
        "models": ["baseline_ticker_prior", "rule_reversal_5d", "rule_momentum_20d", "rule_momentum_12_1",
                   "pooled_logit_pv", "pooled_xgb_pv", "pooled_xgb_pv+oi", "pooled_xgb_pv+dlv",
                   "pooled_xgb_pv+earn", "pooled_xgb_all", "pooled_logit_all"],
        "targets": ["relative_tercile"],
    },
}


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rebuild-panel", action="store_true", help="Rebuild the feature panel from MongoDB/yfinance")
    p.add_argument("--tickers", nargs="*", help="Subset of tickers (default: full universe)")
    p.add_argument("--suite", choices=list(SUITES), default="legacy", help="Preset model/target set")
    p.add_argument("--models", nargs="*", help="Explicit model list (overrides --suite)")
    p.add_argument("--targets", nargs="*", choices=list(TARGETS), help="Explicit targets (overrides --suite)")
    p.add_argument("--families", nargs="*", default=list(DEFAULT_EXTRA_FAMILIES),
                   help="Candidate feature families to build into the panel")
    p.add_argument("--no-download", action="store_true", help="Use cached delivery/earnings data only")
    p.add_argument("--feature-ic", action="store_true", help="Add the univariate feature-IC table")
    p.add_argument("--horizon", type=int, default=10)
    p.add_argument("--min-train-sessions", type=int, default=500)
    p.add_argument("--test-sessions", type=int, default=63)
    p.add_argument("--universe", choices=["nifty51", "wide"], default="nifty51",
                   help="nifty51: production tickers with v1 features; wide: point-in-time top-N "
                        "liquidity universe from NSE archives (no v1 features)")
    p.add_argument("--top-n", type=int, default=200, help="Wide universe size")
    p.add_argument("--start", default="2016-01-01", help="Wide universe start date")
    p.add_argument("--no-live", action="store_true", help="Skip scoring live production predictions")
    p.add_argument("--live-only", action="store_true", help="Only score live production predictions")
    return p.parse_args()


def main():
    args = parse_args()
    # Windows consoles default to cp1252, which cannot print the report's arrows/dashes.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    # The production feature code logs every step per ticker; keep the scorecard readable.
    for noisy in ("src.ml.trainer", "src.features.v1.engineering", "yfinance"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    load_dotenv(os.path.join(PROJECT_ROOT, ".env"))
    client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"))
    db = client["stock_market_db"]
    log = logging.getLogger("scorecard")

    try:
        live = None if args.no_live else score_live(db, horizon=args.horizon)
        if args.live_only:
            print(live)
            return

        wide = args.universe == "wide"
        panel_name = f"wide{args.top_n}_h{args.horizon}" if wide else f"panel_h{args.horizon}"
        if args.rebuild_panel:
            if wide:
                from src.scorecard.wide_universe import build_wide_panel
                panel, meta = build_wide_panel(
                    top_n=args.top_n, start=args.start, horizon=args.horizon,
                    families=args.families, download_earnings=not args.no_download,
                )
            else:
                from src.data.nifty50 import TICKERS
                panel, meta = build_panel(
                    args.tickers or TICKERS, client, horizon=args.horizon,
                    extra_families=args.families, download=not args.no_download,
                )
            data_path, _ = save_panel(panel, meta, name=panel_name)
            log.info("panel saved: %s (%d rows)", data_path, len(panel))
        else:
            panel, meta = load_panel(name=panel_name)
            if not wide and panel_is_stale(meta):
                log.warning("Feature code changed since this panel was built - rerun with --rebuild-panel")
            if meta["horizon"] != args.horizon:
                raise SystemExit(f"Cached panel horizon {meta['horizon']} != --horizon {args.horizon}; rebuild it")
            if args.tickers:
                panel = panel[panel.index.get_level_values("ticker").isin(args.tickers)]

        extra_columns = meta.get("extra_feature_columns", {})
        factories = default_model_factories(meta["feature_columns"])
        if wide:
            factories.update(wide_model_factories(extra_columns))
        else:
            factories.update(pooled_model_factories(meta["feature_columns"], extra_columns))
        models = args.models or SUITES[args.suite]["models"]
        targets = args.targets or SUITES[args.suite]["targets"]
        unknown = set(models) - set(factories)
        if unknown:
            raise SystemExit(f"Unknown models: {sorted(unknown)}; available: {sorted(factories)}")
        cfg = ScorecardConfig(
            horizon=args.horizon,
            min_train_sessions=args.min_train_sessions,
            test_sessions=args.test_sessions,
        )
        ic_columns = None
        if args.feature_ic:
            ic_columns = (list(meta["feature_columns"]) + list(REFERENCE_SIGNALS)
                          + [c for cols in extra_columns.values() for c in cols])
        results, predictions = run_scorecard(
            panel, {m: factories[m] for m in models}, targets, cfg, feature_ic_columns=ic_columns
        )
        run_dir = save_run(results, meta, live, predictions)
        print(render_markdown(results, meta, live))
        log.info("scorecard run saved to %s", run_dir)
    finally:
        client.close()


if __name__ == "__main__":
    main()
