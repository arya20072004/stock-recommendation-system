"""
Red-flag checks shown beside the calls (src/flags/). They never change a call or calls.db.

    python scripts/flags.py run               # nightly, after market.py: check the latest call sheet and record it
    python scripts/flags.py run --preview     # number checks only, without storing
    python scripts/flags.py run --no-news     # number checks only
    python scripts/flags.py news [--symbols TCS INFY]   # news review only (default: the latest sheet's BUYs)
    python scripts/flags.py stock TCS         # every check for one stock, from today's data (not stored)

The news review sends stored headlines and summaries to Groq (GROQ_API_KEY in .env) and stays inside its free daily
limits; articles already reviewed are not sent again. Whatever is not read stays "Not reviewed".

Exit codes: 0 fine, 4 no call sheet stored, 5 some numbers could not be checked or the news review stopped early,
1 error. The calls are never affected.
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
    p.add_argument("--no-news", action="store_true")
    p = sub.add_parser("news")
    p.add_argument("--symbols", nargs="*")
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

    if args.cmd == "news":
        return run_news([s.upper() for s in args.symbols] if args.symbols else None)

    out = review_sheet(save=not args.preview)
    results = out.pop("results", [])
    print(json.dumps(out, indent=1))
    for r in results:
        if r["call"] == "BUY" and r["status"] == "caution":
            print(f"{r['symbol']:<12}", "; ".join(f["text"] for f in r["findings"] if f["state"] == "flag"))
    if out["state"] == "no_calls":
        return 4
    news_rc = 0 if args.preview or args.no_news else run_news()
    return 5 if out.get("failed") else news_rc


def run_news(symbols=None) -> int:
    """The number checks are already stored, so a failure here is reported and nothing more."""
    from src.flags.review import review_sheet_news

    try:
        out = review_sheet_news(symbols=symbols)
    except Exception:  # noqa: BLE001 - e.g. the news database is down; affected stocks stay "Not reviewed"
        logging.getLogger("flags").exception("news review failed")
        return 5
    print(json.dumps(out, indent=1))
    if out["state"] == "no_calls":
        return 4
    return 5 if out["stopped"] or out["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
