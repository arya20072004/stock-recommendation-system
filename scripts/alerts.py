"""
Telegram alerts for people who turned them on (src/alerts/).

    python scripts/alerts.py run                  # nightly, last step: new alerts, and Friday's weekly summary
    python scripts/alerts.py preview [--weekly]   # print each account's message; sends and stores nothing

`preview` shows other people's holdings on this screen. `run` prints counts only, because its output is logged.
Exit codes: 0 fine (also when Telegram is not set up and nobody uses it), 5 something was not sent or read, 1 error.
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
    sub.add_parser("run")
    p = sub.add_parser("preview")
    p.add_argument("--weekly", action="store_true", help="the Friday summary instead of the nightly alert")
    args = parser.parse_args(argv)
    from src.accounts.store import AccountStore
    from src.alerts.run import preview, run
    from src.alerts.store import AlertStore
    from src.alerts.telegram import NotSetUp, Telegram

    if args.cmd == "preview":
        sys.stdout.reconfigure(encoding="utf-8")
        for username, text in preview(args.weekly).items():
            print(f"==== {username} ====\n{text or '(nothing to send)'}\n")
        return 0
    try:
        bot = Telegram()
    except NotSetUp:
        store = AlertStore()
        waiting = sum(1 for u in AccountStore().users() if store.get(u["id"]))
        print(json.dumps({"state": "not_set_up", "connected": waiting}))
        return 5 if waiting else 0
    out = run(bot)
    print(json.dumps(out, indent=1))
    return 0 if out["messages_read"] and not out["failed"] else 5


if __name__ == "__main__":
    sys.exit(main())
