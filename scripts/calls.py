"""
Investor-mode trade calls (Nifty-500-size universe, ~3-month horizon).

    python scripts/calls.py run                      # nightly: refresh data, make + store tomorrow's calls, settle old ones
                                                     # (the published spec plus its companions, e.g. investor_v1)
    python scripts/calls.py run --preview            # compute without storing (works on stale data too)
    python scripts/calls.py show                     # latest call sheet (top BUYs and SELLs)
    python scripts/calls.py show --all               # every stock
    python scripts/calls.py stock TATAMOTORS         # one stock: call, plan, reasons
    python scripts/calls.py advise TATAMOTORS --price 950 --date 2026-09-12 [--profile patient]
    python scripts/calls.py record                   # forward track record of stored calls
    python scripts/calls.py open                     # how the BUY entries still inside their window are doing

The nightly run also writes artifacts/calls/<call date>/calls.csv and call_sheet.md.
"""

import argparse
import json
import logging
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

import pandas as pd  # noqa: E402

from src.calls.spec import CALL_TEXT, COMPANIONS, EVIDENCE, PUBLISHED, SPECS  # noqa: E402
from src.calls.store import CallStore  # noqa: E402

SHEET_DIR = os.path.join(PROJECT_ROOT, "artifacts", "calls")
MODEL_DIR = os.path.join(PROJECT_ROOT, "artifacts", "calls", "models")


def _cell(text):
    """Reasons are stored ' | '-separated; pipes would break markdown table cells."""
    return (text or "—").replace(" | ", "; ")


def _pct(x, signed=True):
    return "—" if x is None or pd.isna(x) else (f"{x:+.1%}" if signed else f"{x:.0%}")


def render_sheet(calls: pd.DataFrame, spec, n: int = 15, show_all: bool = False) -> str:
    ev = EVIDENCE[spec.name]
    d = calls["call_date"].iat[0]
    counts = calls["call"].value_counts()
    new = calls["call_since"] == d if "call_since" in calls else pd.Series(True, index=calls.index)
    n_new = {k: int(((calls["call"] == k) & new).sum()) for k in ("BUY", "SELL")}
    lines = [
        f"# {spec.label} calls for {pd.Timestamp(d):%a %d %b %Y}",
        "",
        f"Based on closing prices of {pd.Timestamp(calls['data_through'].iat[0]):%d %b %Y}. "
        f"{len(calls)} stocks covered: {counts.get('BUY', 0)} BUY, {counts.get('HOLD', 0)} HOLD, "
        f"{counts.get('SELL', 0)} SELL / AVOID ({n_new['BUY']} BUY and {n_new['SELL']} SELL new today, marked *new*).",
        "",
        f"Rules: BUY {spec.buy_rule_text().lower()}. SELL / AVOID {spec.sell_rule_text().lower()}.",
        "",
        "How to read a BUY: buy near the reference price; the stop-loss and target are set from the stock's normal "
        "daily range (3× and 6× ATR). Sell at whichever is hit first, or on the review date (60 sessions). "
        "If the stock opens far from the reference price, use the position advisor with your actual price.",
        "",
        f"What these calls have meant historically ({ev['period']}): BUY calls hit the target first "
        f"{ev['BUY']['target_rate']:.0%} of the time and the stop first {ev['BUY']['stop_rate']:.0%}; on average "
        f"{ev['BUY']['mean_net']:+.1%} per trade after costs (profit factor {ev['BUY']['profit_factor']}), against "
        f"{ev['ALL']['mean_net']:+.1%} for buying every stock. SELL / AVOID stocks returned {ev['SELL']['mean_60d']:+.1%} "
        f"over the next 60 sessions vs {ev['ALL']['mean_60d']:+.1%} for the average stock, and fell "
        f"{ev['SELL']['down_share_60d']:.0%} of the time. Expect many individual calls to fail; the edge is "
        "an average.",
        "",
    ]
    for kind in ("BUY", "SELL") if not show_all else ("BUY", "HOLD", "SELL"):
        part = calls[calls["call"] == kind]
        if kind == "SELL":
            part = part.sort_values("exp_r")
        if not show_all:
            part = part.head(n)
        text = CALL_TEXT[kind]
        lines += [f"## {text['headline']} ({(calls['call'] == kind).sum()} stocks"
                  + ("" if show_all or len(part) == (calls['call'] == kind).sum() else f", top {len(part)} shown") + ")",
                  "", f"Holders: {text['holder']}  Not holding: {text['new']}  F&O: {text['fno']}", ""]
        if kind == "BUY":
            lines += ["| # | Stock | Sector | Ref price | Stop-loss | Target | Review by | Target-first chance | Why |",
                      "|---|---|---|---|---|---|---|---|---|"]
            for r in part.itertuples():
                lines.append(f"| {r.rank} | **{r.symbol}**{_since(r, d)} | {r.sector} | {r.ref_price:,.2f} | {r.stop_price:,.2f} "
                             f"({-r.stop_pct:.1%}) | {r.target_price:,.2f} ({r.target_pct:+.1%}) | {r.review_date} | "
                             f"{r.p_target:.0%} | {_cell(r.reasons_for)} |")
        else:
            lines += ["| # | Stock | Sector | Price | Why | Against the call |", "|---|---|---|---|---|---|"]
            why_col = "reasons_against" if kind == "SELL" else "reasons_for"
            other = "reasons_for" if kind == "SELL" else "reasons_against"
            for r in part.itertuples():
                lines.append(f"| {r.rank} | **{r.symbol}**{_since(r, d) if kind == 'SELL' else ''} | {r.sector} | "
                             f"{r.ref_price:,.2f} | "
                             f"{_cell(getattr(r, why_col))} | {_cell(getattr(r, other))} |")
        lines.append("")
    return "\n".join(lines)


def _since(row, call_date) -> str:
    since = getattr(row, "call_since", None)
    if not isinstance(since, str) or not since:
        return ""
    return " *new*" if since == call_date else f" (since {pd.Timestamp(since):%d %b})"


def render_stock(row: dict, spec) -> str:
    text = CALL_TEXT[row["call"]]
    lines = [
        f"{row['symbol']}  ({row['sector']})  ·  {spec.label} call for {row['call_date']}",
        f"  CALL: {text['headline']}   rank {int(row['rank'])} of {int(row['universe_size'])}  "
        f"(expected R {row['exp_r']:+.2f})"
        + (f"   {text['headline']} since {row['call_since']}" if row.get("call_since") else ""),
        f"  Holders: {text['holder']}",
        f"  Not holding: {text['new']}",
        f"  F&O: {text['fno']}",
        f"  Reference price {row['ref_price']:,.2f} (close {row['data_through']})",
        f"  Plan if bought: stop-loss {row['stop_price']:,.2f} ({-row['stop_pct']:.1%}), target {row['target_price']:,.2f} "
        f"({row['target_pct']:+.1%}), review by {row['review_date']}",
        f"  Chances (model): target first {row['p_target']:.0%} · stop first {row['p_stop']:.0%} · "
        f"neither within 60 sessions {row['p_timeout']:.0%}",
    ]
    if row.get("reasons_for"):
        lines.append("  In favour: " + row["reasons_for"].replace(" | ", "; "))
    if row.get("reasons_against"):
        lines.append("  Against:   " + row["reasons_against"].replace(" | ", "; "))
    if row.get("notes"):
        lines.append("  Note: " + row["notes"])
    return "\n".join(lines)


def render_advice(a: dict) -> str:
    lines = [
        f"{a['symbol']}  ·  bought {a['buy_date']} at {a['buy_price']:,.2f}  ·  profile: {a['profile_label']}",
        f"  Now {a['last_price']:,.2f} on {a['last_date']}  ({a['pnl']:+.1%}, {a['r_progress']:+.2f}R)  ·  "
        + (f"{a['sessions_used']} of 60 sessions used" if a["sessions_left"] else
           f"60-session holding period ended {a['review_date']}"),
    ]
    if a["profile"] == "protect":
        lines.append(f"  Plan: stop-loss {a['stop']:,.2f} ({-a['stop_pct']:.1%}) · target {a['target']:,.2f} "
                     f"({a['target_pct']:+.1%}) · review by {a['review_date']}")
    else:
        lines.append(f"  Plan: no stop-loss or target · review by {a['review_date']} "
                     f"(for reference, the Protect plan's stop would be {a['stop']:,.2f})")
    lines += ["", f"  ACTION: {a['action']}", f"  {a['why']}", "", f"  Model today: {a['model_view']}",
              f"  {a['profile_evidence']}"]
    for w in a["warnings"]:
        lines.append(f"  ! {w}")
    return "\n".join(lines)


def render_record(record: pd.DataFrame) -> str:
    if record.empty:
        return ("No settled calls yet. A call settles 60 sessions (~3 months) after it is made; "
                "the first results will appear about 3 months after the first stored calls.")
    lines = ["| Call | Settled calls | Days | Target hit | Stopped | Avg plan result (after costs) | Avg R | "
             "Avg 60-session return | vs average stock |", "|---|---|---|---|---|---|---|---|---|"]
    for kind in ("BUY", "HOLD", "SELL"):
        g = record[record["call"] == kind]
        if g.empty:
            continue
        lines.append(f"| {kind} | {len(g):,} | {g['call_date'].nunique()} | {(g['plan_outcome'] == 'TARGET').mean():.0%} | "
                     f"{(g['plan_outcome'] == 'STOP').mean():.0%} | {_pct(g['plan_net'].mean())} | "
                     f"{g['plan_r'].mean():+.2f} | {_pct(g['ret_60'].mean())} | {_pct(g['ret_60_excess'].mean())} |")
    return "\n".join(lines)


STATUS_TEXT = {"WAITING": "enters next open", "OPEN": "open", "TARGET": "TARGET HIT", "STOP": "STOPPED",
               "DONE": "window over", "NO_DATA": "no price on entry day"}


def render_open(view: dict, spec) -> str:
    rows, s = view["entries"], view["summary"]
    if not rows:
        return f"No open BUY entries for {spec.name}."
    lines = [
        f"# Open BUY calls · {spec.label} ({spec.name}) · prices through {view['as_of'] or '—'}",
        "",
        f"{s['entries']} entries over {s['entry_days']} call day(s): {s['open']} open, {s['target_hit']} target hit, "
        f"{s['stop_hit']} stopped, {s['waiting']} enter at the next open.",
    ]
    if s["mean_return"] is not None:
        lines.append(f"Average {_pct(s['mean_return'])} (median {_pct(s['median_return'])}, {s['share_up']:.0%} up, "
                     f"{s['mean_r']:+.2f}R) vs {view['benchmark']} {_pct(s['mean_benchmark'])} over the same dates "
                     f"-> {_pct(s['mean_excess'])}. Before costs; levels anchored on the entry open, as tested.")
    lines += ["", "| Entered | Stock | Status | Entry | Now / exit | Result | R | vs index | To target | To stop | "
              "Call now |", "|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        if r.get("entry_price") is None:
            lines.append(f"| {r['call_date']} | **{r['symbol']}** | {STATUS_TEXT[r['status']]} | — | — | — | — | — | — "
                         f"| — | {r['call_now'] or '—'} |")
            continue
        now = r["exit_price"] if r.get("exit_price") is not None else r["last_close"]
        excess = None if r.get("benchmark_return") is None else r["return"] - r["benchmark_return"]
        lines.append(f"| {r['call_date']} | **{r['symbol']}** | {STATUS_TEXT[r['status']]} | {r['entry_price']:,.2f} | "
                     f"{now:,.2f} | {_pct(r['return'])} | {r['r']:+.2f} | {_pct(excess)} | {_pct(r.get('to_target'))} | "
                     f"{_pct(r.get('to_stop'))} | {r['call_now'] or '—'} |")
    return "\n".join(lines)


def write_sheet(calls: pd.DataFrame, spec) -> str:
    folder = os.path.join(SHEET_DIR, calls["call_date"].iat[0])
    os.makedirs(folder, exist_ok=True)
    calls.to_csv(os.path.join(folder, "calls.csv"), index=False, encoding="utf-8")
    with open(os.path.join(folder, "call_sheet.md"), "w", encoding="utf-8") as fh:
        fh.write(render_sheet(calls, spec, n=25))
    return folder


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--spec", default=PUBLISHED.name, choices=sorted(SPECS))
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--no-refresh", action="store_true", help="skip downloading new archive/earnings data")
    r.add_argument("--no-download", action="store_true", help="use cached earnings only")
    r.add_argument("--preview", action="store_true", help="compute calls without storing them")
    s = sub.add_parser("show")
    s.add_argument("--n", type=int, default=15)
    s.add_argument("--all", action="store_true")
    s.add_argument("--date")
    st = sub.add_parser("stock")
    st.add_argument("symbol")
    a = sub.add_parser("advise")
    a.add_argument("symbol")
    a.add_argument("--price", type=float, required=True)
    a.add_argument("--date", required=True, help="buy date, YYYY-MM-DD")
    a.add_argument("--profile", default="protect", choices=["protect", "patient"])
    sub.add_parser("record")
    sub.add_parser("open")
    args = p.parse_args()

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    for noisy in ("yfinance", "src.data.pcr_builder", "src.features.v1.engineering"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    spec, store = SPECS[args.spec], CallStore()

    if args.cmd == "run":
        from src.calls.engine import run_nightly

        companions = tuple(c for c in COMPANIONS if c is not spec) if spec is PUBLISHED else ()
        res = run_nightly(spec, store, refresh=not args.no_refresh, download_earnings=not args.no_download,
                          allow_stale=args.preview, save_model_dir=MODEL_DIR, companions=companions)
        calls = res.pop("calls", None)
        if calls is not None:
            if res["status"] == "CALLED":
                res["sheet"] = write_sheet(calls, spec)
            print(render_sheet(calls, spec, n=10))
        print(json.dumps(res, indent=2, default=str))
        return 0 if res["status"] in ("CALLED", "ALREADY_CALLED", "PREVIEW") else 4

    if args.cmd == "record":
        print(render_record(store.track_record(spec)))
        runs = store.runs(spec)
        print(f"\n{len(runs)} call days stored for {spec.name} ({spec.spec_hash()}).")
        return 0

    if args.cmd == "open":
        from src.calls.live import open_calls_view

        print(render_open(open_calls_view(spec, store), spec))
        return 0

    latest = getattr(args, "date", None) or store.latest_call_date(spec)
    if args.cmd == "show":
        if not latest:
            raise SystemExit("No calls stored yet. Run: python scripts/calls.py run")
        print(render_sheet(store.calls(spec, call_date=latest), spec, n=args.n, show_all=args.all))
    elif args.cmd == "stock":
        sym = args.symbol.upper().replace(".NS", "")
        rows = store.calls(spec, call_date=latest, symbol=sym) if latest else pd.DataFrame()
        if rows.empty:
            raise SystemExit(f"{sym}: no call on {latest} (not in the top-500 universe that day, or no calls yet).")
        print(render_stock(rows.iloc[0].to_dict(), spec))
    elif args.cmd == "advise":
        from src.calls.advisor import AdvisorError, advise

        try:
            print(render_advice(advise(args.symbol, args.price, args.date, spec, store, args.profile)))
        except AdvisorError as ex:
            raise SystemExit(f"Can't advise: {ex}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
