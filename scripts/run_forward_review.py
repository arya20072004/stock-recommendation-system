"""
Pre-registered forward review of the published calls (see docs/calls/forward-review-plan.md).

    python scripts/run_forward_review.py freeze     # once: derive and freeze the bands (refuses to overwrite)
    python scripts/run_forward_review.py review     # any time: live results vs the frozen bands
    python scripts/run_forward_review.py review --spec investor_v1

The frozen file is docs/calls/forward_criteria_<spec>.json. It is committed, so the
bands, rules and review dates are fixed in git history before the results exist.
"""

import argparse
import json
import os
import subprocess
import sys
import warnings
from datetime import date

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)
warnings.filterwarnings("ignore", category=FutureWarning)

import pandas as pd  # noqa: E402

from src.calls import review as rv  # noqa: E402
from src.calls.spec import PUBLISHED, SPECS  # noqa: E402
from src.calls.store import CallStore  # noqa: E402

# Review dates, fixed in advance. Each covers the call days whose 60-session window has ended.
REVIEWS = [
    {"id": "R1", "date": "2027-02-26", "covers": "first ~5 settled call days (made 30 Nov - 4 Dec 2026)",
     "purpose": "integrity: calls stored every session, settled results match the live replay, list stability; "
                "outcome metrics are reported but only a FAIL at the 5-day band counts"},
    {"id": "R2", "date": "2027-05-21", "covers": "~60 settled call days (made 30 Nov 2026 - 22 Feb 2027)",
     "purpose": "first performance check against the 60-day bands"},
    {"id": "R3", "date": "2027-08-20", "covers": "~120 settled call days (made to ~24 May 2027)",
     "purpose": "second performance check against the 120-day bands"},
    {"id": "R4", "date": "2027-11-26", "covers": "~180 settled call days (made to ~23 Aug 2027)",
     "purpose": "decision review: continue, change or stop the published calls"},
]
DECISION_RULES = [
    "Primary metric: buy_excess (BUY plan result after costs minus the average stock's, per call day).",
    "PASS if it is at or above the 10th percentile of the frozen band for the largest window the live sample "
    "covers; WATCH between the 2.5th and 10th; FAIL below the 2.5th.",
    "FAIL at any review, or WATCH at two reviews in a row: stop presenting BUY calls as calls (label them "
    "research), investigate, and only resume under a new spec with its own frozen criteria.",
    "buy_target, buy_stop, calib_gap and new_buy_share outside the 2.5th-97.5th band are FLAGs: they point to a "
    "data or implementation problem (or a broken calibration) and are investigated, but do not stop the calls "
    "on their own.",
    "A PASS means 'consistent with testing', not 'proven edge'. Even in testing, 60-day windows had a negative "
    "buy_excess a sizeable share of the time (see share_above_zero); proof needs years of calls.",
    "Integrity at every review: a stored sheet for every NSE session since the first call (at most 2 misses, "
    "each explained), and settled plan outcomes agree with the live replay for at least 99% of BUY entries.",
    "Nothing in this file or the spec may be changed to improve a result. Changes go into a new spec.",
]


def _git_head() -> str | None:
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=PROJECT_ROOT, capture_output=True,
                              text=True, check=True).stdout.strip()
    except Exception:  # noqa: BLE001
        return None


def freeze(spec, overwrite: bool) -> int:
    data, dates, _ = rv.load_walk_forward(spec.research_run, spec.model)
    daily = rv.backtest_daily(spec, data, dates)
    payload = {
        "spec": spec.name, "spec_hash": spec.spec_hash(), "frozen_on": str(date.today()), "frozen_at_commit": _git_head(),
        "source": {"research_run": spec.research_run, "model": spec.model,
                   "call_days": int(len(daily)), "from": str(dates.min().date()), "to": str(dates.max().date())},
        "reviews": REVIEWS, "decision_rules": DECISION_RULES, "rules_by_metric": rv.RULES,
        "bands": rv.bands(daily),
    }
    path = rv.write_criteria(spec, payload, overwrite=overwrite)
    print(f"froze {path}")
    for k, block in payload["bands"]["by_window"].items():
        b = block["buy_excess"]["percentiles"]
        print(f"  {k:>3} call days: buy_excess p2.5 {b['2.5']:+.2%}  p10 {b['10']:+.2%}  p50 {b['50']:+.2%}  "
              f"p90 {b['90']:+.2%}  share>0 {block['buy_excess']['share_above_zero']:.0%}")
    return 0


def integrity(spec, store) -> dict:
    from src.calls.live import replay_plan
    from src.data.session_calendar import sessions_between
    from src.scorecard.trades import STYLES

    runs = store.runs(spec)
    if runs.empty:
        return {"call_days": 0}
    first, last = runs["call_date"].min(), runs["call_date"].max()
    sessions = [str(pd.Timestamp(d).date()) for d in sessions_between(pd.Timestamp(first), pd.Timestamp(last))]
    stored = set(runs["call_date"])
    missing = [d for d in sessions if d not in stored]
    # Settled BUY entries: the live replay's outcome must equal the stored plan outcome.
    record = store.track_record(spec)
    calls = store.calls(spec)
    since = calls["call_since"].fillna(calls["call_date"])
    entries = calls[(calls["call"] == "BUY") & (since == calls["call_date"])][["call_date", "symbol", "stop_pct"]]
    settled = entries.merge(record[["call_date", "symbol", "plan_outcome"]], on=["call_date", "symbol"])
    agree, checked = 0, 0
    if len(settled):
        from src.calls.advisor import load_price_history

        style = STYLES[spec.style]
        names = {"STOP": "STOP", "TARGET": "TARGET", "TIMEOUT": "DONE"}
        for sym, group in settled.groupby("symbol"):
            try:
                bars = load_price_history(sym, pd.Timestamp(group["call_date"].min()) - pd.Timedelta(days=10)).bars
            except Exception:  # noqa: BLE001
                continue
            for row in group.itertuples():
                state = replay_plan(bars, row.call_date, float(row.stop_pct), style.holding_sessions, style.reward_ratio)
                checked += 1
                agree += int(state["status"] == names.get(row.plan_outcome))
    return {"first_call_day": first, "last_call_day": last, "sessions": len(sessions), "missing_sessions": missing,
            "settled_entries_checked": checked, "replay_agreement": (agree / checked) if checked else None}


def do_review(spec, as_json: bool) -> int:
    criteria = rv.load_criteria(spec)
    store = CallStore()
    daily = rv.live_daily(spec, store)
    result = rv.review(criteria, daily) if len(daily) else {"call_days": 0, "metrics": {}}
    result["integrity"] = integrity(spec, store)
    today = str(date.today())
    due = [r for r in criteria["reviews"] if r["date"] <= today]
    result["latest_review_due"] = due[-1]["id"] if due else None
    if as_json:
        print(json.dumps(result, indent=2, default=str))
        return 0
    print(f"# Forward review · {spec.name} ({spec.spec_hash()}) · {today}")
    print(f"Criteria frozen {criteria['frozen_on']} at commit {criteria['frozen_at_commit']}. "
          f"Latest review due: {result['latest_review_due'] or 'none yet (first is ' + criteria['reviews'][0]['date'] + ')'}.")
    print(f"{result['call_days']} call days stored, {result.get('settled_call_days', 0)} settled.\n")
    print("| Metric | Call days | Live | Band (frozen) | Verdict |\n|---|---|---|---|---|")
    for m, r in result["metrics"].items():
        val = "—" if r["value"] is None else (f"{r['value']:+.2%}" if m != "new_buy_share" else f"{r['value']:.1%}")
        band = f"{r.get('band', '—')} of {r['window']}-day" if r.get("window") else "—"
        print(f"| {m} | {r['days']} | {val} | {band} | {r['verdict']} |")
    i = result["integrity"]
    if i.get("call_days") == 0:
        print("\nNo calls stored yet.")
        return 0
    print(f"\nIntegrity: {i['sessions']} NSE sessions {i['first_call_day']}..{i['last_call_day']}, "
          f"{len(i['missing_sessions'])} without a stored sheet {i['missing_sessions'] or ''}; "
          f"settled BUY entries checked against the live replay: {i['settled_entries_checked']}"
          + (f", agreement {i['replay_agreement']:.1%}" if i["replay_agreement"] is not None else ""))
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--spec", default=PUBLISHED.name, choices=sorted(SPECS))
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("freeze")
    f.add_argument("--overwrite", action="store_true", help="only for a spec with no stored calls yet")
    r = sub.add_parser("review")
    r.add_argument("--json", action="store_true")
    args = p.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    spec = SPECS[args.spec]
    if args.cmd == "freeze":
        if args.overwrite and not CallStore().runs(spec).empty:
            raise SystemExit(f"{spec.name} already has stored calls; its criteria cannot be re-frozen.")
        return freeze(spec, args.overwrite)
    return do_review(spec, args.json)


if __name__ == "__main__":
    sys.exit(main())
