"""
Site-wide market data for the web app (Nifty 500 + every stock with an Investor call).

    python scripts/market.py nightly              # everything below, in order (run by the 21:30 task)
    python scripts/market.py intraday             # news (+ FinBERT, story groups) and, every 3 h, the results
                                                  # calendar; run every 30 min on weekdays by the daytime task
    python scripts/market.py prices               # per-stock price files from the NSE archive (~1 min)
    python scripts/market.py indices [--start 2017-01-01]   # NSE index closes
    python scripts/market.py fundamentals [--budget 120 | --all] [--symbols TCS INFY]
    python scripts/market.py snapshot             # the market snapshot the site loads
    python scripts/market.py news [--no-sentiment] [--retag]   # publisher RSS -> market_news (+ FinBERT, story groups)
    python scripts/market.py calendar             # NSE board-meeting calendar (results dates) + price reactions
    python scripts/market.py pledges              # promoter pledge disclosures (SAST Reg 31), last 400 days
    python scripts/market.py positions            # review the user's holdings (My Positions) against today's prices
    python scripts/market.py status

Exit codes (nightly): 0 fine, 1 prices or snapshot failed (the site shows yesterday's data),
5 an optional step failed (indices, calendar, pledges, fundamentals, positions review or news; the site still updates).
Exit codes (intraday): 0 fine, 5 news or calendar failed (the site keeps what it had).
"""

import argparse
import json
import logging
import os
import sys
import time

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

logger = logging.getLogger("market")


def _symbols():
    from src.market.universe import site_universe

    return [s for s in site_universe()["symbol"] if not s.startswith("DUMMY")]


def step(name, fn, results):
    t0 = time.time()
    try:
        out = fn()
        results[name] = {"ok": True, "seconds": round(time.time() - t0, 1), "result": out}
        logger.info("%s done in %.0fs: %s", name, time.time() - t0, out if not isinstance(out, dict) or len(str(out)) < 300 else "...")
        return out
    except Exception as ex:
        results[name] = {"ok": False, "seconds": round(time.time() - t0, 1), "error": f"{type(ex).__name__}: {ex}"}
        logger.exception("%s failed", name)
        return None


def nightly(args) -> int:
    from src.market.events_calendar import refresh_calendar
    from src.market.fundamentals import refresh_fundamentals
    from src.market.indices import update_indices
    from src.market.news_feeds import collect_news, score_sentiment
    from src.market.pledges import refresh_pledges
    from src.market.prices import build_price_store
    from src.market.snapshot import build_snapshot
    from src.market.universe import refresh_nifty500

    results = {}
    step("nifty500_list", lambda: len(refresh_nifty500()), results)
    symbols = _symbols()
    frames = step("prices", lambda: build_price_store(symbols), results)
    if results["prices"]["ok"]:
        results["prices"]["result"] = f"{len(frames)} stocks"
    step("indices", lambda: update_indices(start=_recent_start()), results)
    step("calendar", refresh_calendar, results)   # after prices + indices: it stores each results reaction
    step("pledges", refresh_pledges, results)     # promoter pledge disclosures (stock-page warning)
    if not args.no_fundamentals:
        step("fundamentals", lambda: refresh_fundamentals(symbols, budget=args.fund_budget), results)
    step("snapshot", lambda: _snapshot_summary(build_snapshot(frames)), results)
    step("positions_review", _review_positions, results)
    if not args.no_news:
        step("news", collect_news, results)
        if not args.no_sentiment:
            step("news_sentiment", score_sentiment, results)

    print(json.dumps(results, indent=1, default=str))
    if not results["prices"]["ok"] or not results["snapshot"]["ok"]:
        return 1
    return 0 if all(r["ok"] for r in results.values()) else 5


CALENDAR_REFRESH_HOURS = 3


def intraday(args) -> int:
    """Daytime refresh: publisher news every run; NSE's board-meeting calendar when it is over 3 hours old."""
    from datetime import datetime, timedelta

    from src.market.events_calendar import load_calendar, refresh_calendar
    from src.market.news_feeds import collect_news, score_sentiment

    results = {}
    step("news", collect_news, results)
    if not args.no_sentiment:
        step("news_sentiment", score_sentiment, results)
    fetched = (load_calendar().get("meta") or {}).get("fetched_at")
    age = datetime.now().astimezone() - datetime.fromisoformat(fetched) if fetched else None
    if args.calendar or age is None or age > timedelta(hours=CALENDAR_REFRESH_HOURS):
        step("calendar", refresh_calendar, results)
    print(json.dumps(results, indent=1, default=str))
    return 0 if all(r["ok"] for r in results.values()) else 5


def _recent_start():
    import pandas as pd

    return pd.Timestamp.now().normalize() - pd.Timedelta(days=45)


def _review_positions():
    from src.positions.review import review_open_positions

    return review_open_positions()


def _snapshot_summary(snap):
    return {"stocks": len(snap["stocks"]), "data_through": snap["meta"]["data_through"],
            "breadth": snap["market"]["breadth"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("nightly")
    p.add_argument("--fund-budget", type=int, default=120, help="stocks to refresh from Yahoo per night")
    p.add_argument("--no-fundamentals", action="store_true")
    p.add_argument("--no-news", action="store_true")
    p.add_argument("--no-sentiment", action="store_true")
    p = sub.add_parser("intraday")
    p.add_argument("--no-sentiment", action="store_true")
    p.add_argument("--calendar", action="store_true", help="refresh the results calendar even if it is recent")
    sub.add_parser("prices")
    p = sub.add_parser("indices")
    p.add_argument("--start", default=None)
    p = sub.add_parser("fundamentals")
    p.add_argument("--budget", type=int, default=120)
    p.add_argument("--all", action="store_true", help="refresh every stale stock (about 30 min for all)")
    p.add_argument("--symbols", nargs="*")
    sub.add_parser("snapshot")
    p = sub.add_parser("news")
    p.add_argument("--no-sentiment", action="store_true")
    p.add_argument("--retag", action="store_true", help="re-tag every stored article (after the tag rules change)")
    sub.add_parser("calendar")
    sub.add_parser("pledges")
    sub.add_parser("positions")
    sub.add_parser("status")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for noisy in ("yfinance", "urllib3", "peewee", "transformers"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    if args.cmd == "nightly":
        return nightly(args)
    if args.cmd == "intraday":
        return intraday(args)
    if args.cmd == "prices":
        from src.market.prices import build_price_store

        print(f"{len(build_price_store(_symbols()))} stocks")
    elif args.cmd == "indices":
        from src.market.indices import update_indices

        print(update_indices(start=args.start))
    elif args.cmd == "fundamentals":
        from src.market.fundamentals import refresh_fundamentals

        symbols = [s.upper() for s in args.symbols] if args.symbols else _symbols()
        max_age = 0 if args.symbols else 7
        print(refresh_fundamentals(symbols, budget=None if (args.all or args.symbols) else args.budget, max_age_days=max_age))
    elif args.cmd == "snapshot":
        from src.market.snapshot import build_snapshot

        print(json.dumps(_snapshot_summary(build_snapshot()), indent=1))
    elif args.cmd == "news":
        from src.market.news_feeds import collect_news, retag_events, score_sentiment

        if args.retag:
            print("retagged", retag_events())
        print(collect_news())
        if not args.no_sentiment:
            print("scored", score_sentiment())
    elif args.cmd == "calendar":
        from src.market.events_calendar import refresh_calendar

        print(json.dumps(refresh_calendar(), indent=1))
    elif args.cmd == "pledges":
        from src.market.pledges import refresh_pledges

        print(json.dumps(refresh_pledges(), indent=1))
    elif args.cmd == "positions":
        print(json.dumps(_review_positions(), indent=1))
    elif args.cmd == "status":
        from src.market import fundamentals, prices, snapshot
        from src.market.indices import available_indices

        snap = snapshot.read_snapshot() or {}
        fund = list(fundamentals.FUND_DIR.glob("*.json")) if fundamentals.FUND_DIR.exists() else []
        print(json.dumps({"snapshot": snap.get("meta"), "prices": prices.manifest(),
                          "fundamentals_cached": len(fund), "indices": len(available_indices())}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
