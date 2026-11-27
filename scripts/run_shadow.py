"""
Daily shadow tracking of research candidates (see src/shadow).

Run once per trading day AFTER the production pipeline (python src/pipeline/daily.py)
has stored the day's prices, from the repo root:

    python scripts/run_shadow.py                 # refresh data, settle, predict, report
    python scripts/run_shadow.py --report-only   # just print the forward scorecard
    python scripts/run_shadow.py --candidates nifty51_reversal5_h5

Predictions go to saved_experiments/shadow/shadow_predictions.db (append-only,
isolated from production). Nothing here changes production models or the UI.
"""

import argparse
import json
import logging
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from dotenv import load_dotenv  # noqa: E402
from pymongo import MongoClient  # noqa: E402

from src.shadow.candidates import CANDIDATES  # noqa: E402
from src.shadow.runner import run_cycle, score_candidate  # noqa: E402
from src.shadow.store import ShadowStore  # noqa: E402


def _fmt(value, digits=4):
    return "—" if value is None else f"{value:.{digits}f}"


def print_report(store: ShadowStore, candidate_ids):
    print("\nShadow forward scorecard (settled predictions only)")
    print(f"{'candidate':34} {'h':>3} {'dates':>6} {'settled':>8} {'rank IC':>8} {'IC t':>6} "
          f"{'LS/horizon':>11} {'LS t':>6} {'BUY-SELL rel':>13}")
    for cid in candidate_ids:
        s = score_candidate(CANDIDATES[cid], store)
        r, c = s.get("ranking", {}), s.get("class_returns", {})
        print(f"{cid:34} {s['horizon']:>3} {s['prediction_dates']:>6} {s['settled_dates']:>8} "
              f"{_fmt(r.get('rank_ic_mean')):>8} {_fmt(r.get('rank_ic_tstat'), 2):>6} "
              f"{_fmt(r.get('long_short_mean_rel_return'), 5):>11} {_fmt(r.get('long_short_tstat'), 2):>6} "
              f"{_fmt(c.get('buy_minus_sell_rel_return'), 5):>13}")
    print("\nt-stats use non-overlapping windows; expect them to mean little until ~30+ windows have settled.")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--candidates", nargs="*", default=sorted(CANDIDATES))
    p.add_argument("--skip-refresh", action="store_true", help="Do not download new archive/delivery/earnings data")
    p.add_argument("--report-only", action="store_true")
    args = p.parse_args()

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    for noisy in ("src.ml.trainer", "src.features.v1.engineering", "yfinance", "src.data.pcr_builder"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    unknown = set(args.candidates) - set(CANDIDATES)
    if unknown:
        raise SystemExit(f"Unknown candidates {sorted(unknown)}; registered: {sorted(CANDIDATES)}")

    store = ShadowStore()
    if not args.report_only:
        load_dotenv(os.path.join(PROJECT_ROOT, ".env"))
        client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"))
        try:
            results = run_cycle([CANDIDATES[c] for c in args.candidates], client, store,
                                refresh=not args.skip_refresh)
        finally:
            client.close()
        print(json.dumps(results, indent=2, default=str))
        if any(r.get("status") in ("FAILED", "PANEL_FAILED") for r in results):
            print_report(store, args.candidates)
            sys.exit(1)
    print_report(store, args.candidates)


if __name__ == "__main__":
    main()
