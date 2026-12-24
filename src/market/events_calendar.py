"""
Results calendar: board meetings that companies have announced to NSE (results, dividends,
fund raising, buybacks...), for the stocks on the site.

Source: NSE's public event calendar (https://www.nseindia.com/companies-listing/corporate-filings-event-calendar),
the same list the exchange's website shows. Companies announce a meeting one to three weeks ahead,
so between results seasons the list of upcoming results is short. For those weeks each stock also
gets an estimate: its next results are likely about one quarter after its last ones, and SEBI's
listing rules (LODR reg. 33) set the deadline: 45 days after a quarter ends, 60 after the March quarter.

Past results carry the stock's price reaction: close of the session before the meeting date to the
close of the session after it (results come during market hours or after the close, and this window
covers both), next to the Nifty 500 over the same sessions.

    refresh_calendar()   # nightly, after the price store is built
    load_calendar()      # what the API serves
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta

import pandas as pd

from src.market import MARKET_DIR

logger = logging.getLogger(__name__)

CALENDAR_PATH = MARKET_DIR / "event_calendar.json"
NSE_HOME = "https://www.nseindia.com/companies-listing/corporate-filings-event-calendar"
NSE_API = "https://www.nseindia.com/api/event-calendar?index=equities&from_date={start:%d-%m-%Y}&to_date={end:%d-%m-%Y}"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": NSE_HOME,
}
PAST_DAYS = 200        # two results seasons back: enough to know every stock's last results date
AHEAD_DAYS = 120
KEEP_DAYS = 400        # events older than this are dropped from the file

# Meeting purposes as NSE writes them ("Financial Results/Dividend") -> our kinds.
KIND_RULES = [
    ("results", re.compile(r"financial results|results", re.I)),
    ("dividend", re.compile(r"dividend", re.I)),
    ("fundraise", re.compile(r"fund ?raising|rights|preferential|qip|warrant|debenture|ncd", re.I)),
    ("buyback", re.compile(r"buy ?back", re.I)),
    ("bonus", re.compile(r"bonus", re.I)),
    ("split", re.compile(r"split|sub-division", re.I)),
    ("merger", re.compile(r"amalgamation|merger|demerger|scheme of arrangement", re.I)),
]
KIND_LABELS = {"results": "Results", "dividend": "Dividend", "fundraise": "Fund raising", "buyback": "Buyback",
               "bonus": "Bonus", "split": "Stock split", "merger": "Merger / scheme", "other": "Board meeting"}


def event_kinds(purpose: str, desc: str = "") -> list:
    kinds = [name for name, rx in KIND_RULES if rx.search(purpose or "")]
    # "Other business matters" meetings sometimes approve results; the description says so.
    if "results" not in kinds and re.search(r"(approve|consider).{0,60}financial results", desc or "", re.I):
        kinds.insert(0, "results")
    return kinds or ["other"]


# --------------------------------------------------------------- dates and estimates

def quarter_end_before(day: date) -> date:
    """The last calendar-quarter end strictly before `day` (the quarter a results meeting reports)."""
    for month in (12, 9, 6, 3):
        qe = date(day.year, month, 31 if month in (3, 12) else 30)
        if qe < day:
            return qe
    return date(day.year - 1, 12, 31)


def next_quarter_end(qe: date) -> date:
    month, year = qe.month + 3, qe.year
    if month > 12:
        month, year = month - 12, year + 1
    return date(year, month, 31 if month in (3, 12) else 30)


def results_deadline(qe: date) -> date:
    """SEBI LODR reg. 33: 45 days after a quarter ends, 60 days for the March quarter (annual results)."""
    return qe + timedelta(days=60 if qe.month == 3 else 45)


def estimate_next(last_results: date) -> dict:
    """Next results: about a quarter after the last ones, never later than the deadline."""
    reported = quarter_end_before(last_results)
    upcoming = next_quarter_end(reported)
    deadline = results_deadline(upcoming)
    return {"quarter_end": upcoming.isoformat(), "deadline": deadline.isoformat(),
            "estimate": min(last_results + timedelta(days=91), deadline).isoformat()}


def quarter_label(qe: date) -> str:
    """India's fiscal quarters: the quarter ending 31 Dec 2026 is Q3 FY27."""
    fy = qe.year + 1 if qe.month > 3 else qe.year
    q = {6: 1, 9: 2, 12: 3, 3: 4}[qe.month]
    return f"Q{q} FY{fy % 100:02d}"


# --------------------------------------------------------------- NSE

def _session():
    import requests

    session = requests.Session()
    session.headers.update(HEADERS)
    session.get(NSE_HOME, timeout=20)   # NSE's API needs the cookies its web page sets
    return session


def fetch_events(start: date, end: date, session=None, chunk_days: int = 31) -> list:
    """Raw NSE rows ({symbol, company, purpose, bm_desc, date}) between two dates, fetched month by month."""
    session = session or _session()
    rows, cursor = [], start
    while cursor <= end:
        stop = min(cursor + timedelta(days=chunk_days - 1), end)
        url = NSE_API.format(start=cursor, end=stop)
        for attempt in range(3):
            res = session.get(url, timeout=30)
            if res.status_code == 200:
                rows.extend(res.json() or [])
                break
            if res.status_code in (401, 403):
                session = _session()
            time.sleep(1.5 * (attempt + 1))
        else:
            raise RuntimeError(f"NSE event calendar {cursor}..{stop}: HTTP {res.status_code}")
        cursor = stop + timedelta(days=1)
        time.sleep(0.4)
    return rows


_RESCHEDULED = re.compile(r"board meeting (?:to be |which was to be )?held on (\w+ \d{1,2},? \d{4}|\d{1,2}-\w{3}-\d{4})"
                          r".{0,40}?(?:has been )?(?:re-?scheduled|postponed|deferred)", re.IGNORECASE)


def _parse_day(text: str) -> date | None:
    for fmt in ("%B %d, %Y", "%B %d %Y", "%d-%b-%Y"):
        try:
            return datetime.strptime(text.strip(), fmt).date()
        except ValueError:
            continue
    return None


def normalise(rows, symbols: set) -> list:
    """One event per stock per day (NSE lists a meeting once per purpose), without meetings that were moved.

    When a meeting is re-scheduled NSE keeps the old date as its own row and adds the new one with a
    note ("a Board meeting to be held on October 27, 2026 has been re-scheduled"): the old row is dropped."""
    merged: dict = {}
    moved: set = set()
    for row in rows:
        sym = (row.get("symbol") or "").strip().upper()
        if sym not in symbols:
            continue
        try:
            day = datetime.strptime(row["date"].strip(), "%d-%b-%Y").date()
        except (KeyError, ValueError, AttributeError):
            continue
        purpose = (row.get("purpose") or "").strip()
        desc = re.sub(r"\s+", " ", row.get("bm_desc") or "").strip()
        hit = _RESCHEDULED.search(desc)
        if hit:
            old = _parse_day(hit.group(1))
            if old and old != day:
                moved.add((sym, old.isoformat()))
        key = (sym, day.isoformat())
        kinds = event_kinds(purpose, desc)
        if key in merged:
            ev = merged[key]
            ev["kinds"] = list(dict.fromkeys(ev["kinds"] + kinds))
            parts = f"{ev['purpose']}/{purpose}".split("/")
            ev["purpose"] = "/".join(dict.fromkeys(p.strip() for p in parts if p.strip()))
            if len(desc) > len(ev["desc"]):
                ev["desc"] = desc[:500]
            if len(ev["kinds"]) > 1 and "other" in ev["kinds"]:
                ev["kinds"].remove("other")
        else:
            merged[key] = {"symbol": sym, "date": day.isoformat(), "purpose": purpose, "kinds": kinds, "desc": desc[:500]}
    return [ev for key, ev in merged.items() if key not in moved]


# --------------------------------------------------------------- price reaction

def _index_closes(name: str = "Nifty 500") -> pd.Series:
    from src.market.indices import load_indices

    frame = load_indices([name])
    if frame.empty:
        return pd.Series(dtype=float)
    return frame.set_index("date")["close"].sort_index()


def reaction(closes: pd.Series, day: date, index: pd.Series | None = None) -> dict | None:
    """Move from the close before `day` to the close of the session after it (or the latest close)."""
    if closes is None or closes.empty:
        return None
    ts = pd.Timestamp(day)
    before = closes[closes.index < ts]
    after = closes[closes.index > ts]
    if before.empty:
        return None
    base_day, base = before.index[-1], float(before.iloc[-1])
    if after.empty:
        on_day = closes[closes.index == ts]
        if on_day.empty:
            return None
        end_day, end, complete = on_day.index[-1], float(on_day.iloc[-1]), False
    else:
        end_day, end, complete = after.index[0], float(after.iloc[0]), True
    out = {"from": base_day.strftime("%Y-%m-%d"), "to": end_day.strftime("%Y-%m-%d"),
           "move": round(end / base - 1, 4), "complete": complete}
    if index is not None and not index.empty and base_day in index.index and end_day in index.index:
        out["market"] = round(float(index[end_day]) / float(index[base_day]) - 1, 4)
        out["excess"] = round(out["move"] - out["market"], 4)
    return out


def add_reactions(events: list, today: date) -> None:
    from src.market import prices

    index = _index_closes()
    by_symbol: dict = {}
    for ev in events:
        if "results" in ev["kinds"] and date.fromisoformat(ev["date"]) <= today:
            if ev.get("reaction", {}).get("complete"):
                continue
            by_symbol.setdefault(ev["symbol"], []).append(ev)
    for sym, evs in by_symbol.items():
        first = min(date.fromisoformat(e["date"]) for e in evs) - timedelta(days=10)
        closes = prices.load_prices(sym, start=first)["close"] if prices.has_symbol(sym) else pd.Series(dtype=float)
        for ev in evs:
            result = reaction(closes, date.fromisoformat(ev["date"]), index)
            if result:
                ev["reaction"] = result


# --------------------------------------------------------------- store

def load_calendar() -> dict:
    if not CALENDAR_PATH.exists():
        return {"meta": None, "events": []}
    return json.loads(CALENDAR_PATH.read_text(encoding="utf-8"))


def _save(payload: dict) -> None:
    tmp = CALENDAR_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, CALENDAR_PATH)


def refresh_calendar(today: date | None = None, past_days: int = PAST_DAYS, ahead_days: int = AHEAD_DAYS,
                     rows: list | None = None) -> dict:
    """Fetches the NSE calendar around today, keeps older events already stored, adds price reactions."""
    from src.market.universe import site_universe

    today = today or date.today()
    symbols = {s for s in site_universe()["symbol"] if not s.startswith("DUMMY")}
    start, end = today - timedelta(days=past_days), today + timedelta(days=ahead_days)
    fresh = normalise(rows if rows is not None else fetch_events(start, end), symbols)

    stored = load_calendar().get("events", [])
    old_reactions = {(e["symbol"], e["date"]): e.get("reaction") for e in stored if e.get("reaction")}
    keep_from = (today - timedelta(days=KEEP_DAYS)).isoformat()
    # Inside the fetched window NSE's list is the truth (meetings get re-scheduled); outside it, keep what we had.
    kept = [e for e in stored if keep_from <= e["date"] < start.isoformat() and e["symbol"] in symbols]
    for ev in fresh:
        prior = old_reactions.get((ev["symbol"], ev["date"]))
        if prior:
            ev["reaction"] = prior
    events = sorted(kept + fresh, key=lambda e: (e["date"], e["symbol"]))
    add_reactions(events, today)
    meta = {"fetched_at": datetime.now().astimezone().isoformat(timespec="seconds"), "source": "NSE event calendar",
            "window": [start.isoformat(), end.isoformat()], "events": len(events),
            "results": sum("results" in e["kinds"] for e in events)}
    _save({"meta": meta, "events": events})
    return meta


def next_results(events: list, today: date) -> dict:
    """Per symbol: the announced next results meeting, or an estimate from the last one."""
    out: dict = {}
    for ev in events:
        if "results" not in ev["kinds"]:
            continue
        day = date.fromisoformat(ev["date"])
        entry = out.setdefault(ev["symbol"], {"symbol": ev["symbol"]})
        if day >= today:
            if "date" not in entry or ev["date"] < entry["date"]:
                entry.update(date=ev["date"], confirmed=True, purpose=ev["purpose"])
        elif ev["date"] > entry.get("last", ""):
            entry["last"] = ev["date"]
            entry["last_reaction"] = ev.get("reaction")
    for entry in out.values():
        if entry.get("last"):
            anchor = date.fromisoformat(entry["last"])
            est = estimate_next(anchor)
            # A quarter whose deadline has passed with no meeting on file (reported under another purpose,
            # or before our window): step forward a quarter so the estimate is never in the past.
            while date.fromisoformat(est["deadline"]) < today and "date" not in entry:
                anchor += timedelta(days=91)
                est = estimate_next(anchor)
                entry["gap"] = True
            entry.update(quarter=quarter_label(date.fromisoformat(est["quarter_end"])), quarter_end=est["quarter_end"],
                         deadline=est["deadline"])
            if "date" not in entry:
                entry.update(date=est["estimate"], confirmed=False)
        elif entry.get("date"):
            reported = quarter_end_before(date.fromisoformat(entry["date"]))
            entry.update(quarter=quarter_label(reported), quarter_end=reported.isoformat(),
                         deadline=results_deadline(reported).isoformat())
    return out
