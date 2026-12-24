"""
Trade-call scorecard: would BUY / SHORT calls with ATR stops and targets have
made money, after costs, in walk-forward testing?

    python scripts/run_trade_scorecard.py --rebuild-panel          # first run (~Nifty-500-size universe)
    python scripts/run_trade_scorecard.py                          # reuse the cached panel
    python scripts/run_trade_scorecard.py --styles swing --sides long

Outputs: artifacts/scorecard/trade_runs/<timestamp>/{report.md, results.json}
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from src.scorecard.models import wide_model_factories  # noqa: E402
from src.scorecard.panel import load_panel, save_panel  # noqa: E402
from src.scorecard.trade_runner import TradeEvalConfig, render_trade_markdown, run_trade_scorecard  # noqa: E402
from src.scorecard.trades import STYLES  # noqa: E402
from src.scorecard.wide_universe import build_wide_panel  # noqa: E402

RUNS_DIR = os.path.join(PROJECT_ROOT, "artifacts", "scorecard", "trade_runs")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rebuild-panel", action="store_true")
    p.add_argument("--no-download", action="store_true", help="Use cached earnings only")
    p.add_argument("--top-n", type=int, default=500)
    p.add_argument("--start", default="2016-01-01")
    p.add_argument("--styles", nargs="*", default=list(STYLES), choices=list(STYLES))
    p.add_argument("--sides", nargs="*", default=["long", "short", "longfut"], choices=["long", "short", "longfut"])
    p.add_argument("--models", nargs="*", default=["pooled_logit_all", "pooled_xgb_all"])
    p.add_argument("--test-sessions", type=int, default=252)
    p.add_argument("--train-date-stride", type=int, default=5)
    args = p.parse_args()

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    for noisy in ("yfinance", "src.data.pcr_builder", "src.data.nse_index_fallback", "src.features.v1.engineering"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    log = logging.getLogger("trade_scorecard")

    name = f"wide{args.top_n}_trades"
    if args.rebuild_panel:
        panel, meta = build_wide_panel(top_n=args.top_n, start=args.start, horizon=10,
                                       download_earnings=not args.no_download, trade_styles=tuple(STYLES))
        save_panel(panel, meta, name=name)
        log.info("panel saved (%d rows)", len(panel))
    else:
        panel, meta = load_panel(name=name)

    factories = wide_model_factories(meta["extra_feature_columns"], train_date_stride=args.train_date_stride)
    unknown = set(args.models) - set(factories)
    if unknown:
        raise SystemExit(f"Unknown models {sorted(unknown)}; available {sorted(factories)}")
    run_dir = os.path.join(RUNS_DIR, datetime.now().strftime("%Y%m%d_%H%M%S"))
    os.makedirs(run_dir, exist_ok=True)
    results = run_trade_scorecard(panel, args.styles, args.sides, {m: factories[m] for m in args.models},
                                  TradeEvalConfig(test_sessions=args.test_sessions), save_dir=run_dir)
    report = render_trade_markdown(results, meta)
    with open(os.path.join(run_dir, "report.md"), "w", encoding="utf-8") as fh:
        fh.write(report)
    with open(os.path.join(run_dir, "results.json"), "w", encoding="utf-8") as fh:
        json.dump({"results": results, "panel_metadata": {k: v for k, v in meta.items() if k != "tickers_built"}},
                  fh, indent=2, default=str)
    print(report)
    log.info("trade scorecard saved to %s", run_dir)


if __name__ == "__main__":
    main()
