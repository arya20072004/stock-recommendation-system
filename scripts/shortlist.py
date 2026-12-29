"""
The nightly shortlist: up to five BUYs without red flags, one per sector (src/shortlist/).

    python scripts/shortlist.py run             # nightly, after flags.py: record the latest sheet's list
    python scripts/shortlist.py run --preview   # show it without storing

A list can only be recorded before the market opens on its call date, so it is always a forward record.
Exit codes: 0 fine, 4 no calls or no red-flag results for the latest sheet, 5 too late to record it, 1 error.
"""

import argparse
import json
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    p.add_argument("--preview", action="store_true", help="show without storing")
    args = parser.parse_args(argv)
    from src.shortlist.store import make_shortlist

    out = make_shortlist(save=not args.preview)
    verdicts = out.pop("verdicts", [])
    print(json.dumps(out, indent=1))
    for v in verdicts:
        if v["result"] == "picked" or args.preview:
            print(f"{v['rank']:>4} {v['symbol']:<12} {v['sector'] or '-':<36} {v['result']}")
    return {"no_calls": 4, "no_flag_checks": 4, "too_late": 5}.get(out["state"], 0)


if __name__ == "__main__":
    sys.exit(main())
