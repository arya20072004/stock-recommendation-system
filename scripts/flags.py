"""
Red-flag checks shown beside the calls (src/flags/). They never change a call or calls.db.

    python scripts/flags.py run               # nightly, after market.py: check the latest call sheet and record it
    python scripts/flags.py run --preview     # compute without storing
    python scripts/flags.py stock TCS         # every check for one stock, from today's data (not stored)

Exit codes (run): 0 reviewed / already reviewed, 4 no call sheet stored, 5 some stocks could not be checked
(they are stored as unknown), 1 error (nothing stored; the calls are not affected).
"""

import argparse
import json
import logging
import os
import sys
from datetime import date

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    p.add_argument("--preview", action="store_true", help="compute without storing")
    p = sub.add_parser("stock")
    p.add_argument("symbol")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    from src.flags.review import review_sheet, review_stock

    if args.cmd == "stock":
        from src.market.pledges import load_pledges

        fetched_at = (load_pledges().get("meta") or {}).get("fetched_at")
        for f in review_stock(args.symbol.upper(), date.today(), fetched_at):
            print(f"{f['state']:<15} {f['title']:<20} {f['text']}")
        return 0

    out = review_sheet(save=not args.preview)
    results = out.pop("results", [])
    print(json.dumps(out, indent=1))
    for r in results:
        if r["call"] == "BUY" and r["status"] == "caution":
            print(f"{r['symbol']:<12}", "; ".join(f["text"] for f in r["findings"] if f["state"] == "flag"))
    if out["state"] == "no_calls":
        return 4
    return 5 if out.get("failed") else 0


if __name__ == "__main__":
    sys.exit(main())
