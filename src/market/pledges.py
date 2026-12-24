"""
src.market.pledges
Promoter pledge disclosures (SEBI SAST Regulation 31: creation, release or invocation of an
encumbrance on promoter shares), from NSE's /api/corporate-pledgedata-sast3132.

Shown on the stock page as a fact, not used by the calls. Research basis
(docs/research/insider-shareholding-results.md): over 2016-2026, stocks where promoters
pledged more than they released over the previous 90 sessions did slightly worse over the
following 60 sessions (rank IC -0.022, t -3.1, in both halves of the period). That test used
the insider-trading feed's pledge events; this feed is the regulation's own disclosure of
the same events and is the one NSE still publishes in structured form.

Only encumbrances of type "Pledge" count (not non-disposal undertakings or "Others").
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import date, datetime, timedelta

import pandas as pd

from src.market import MARKET_DIR

logger = logging.getLogger(__name__)

PLEDGES_PATH = MARKET_DIR / "pledges.json"
NSE_HOME = "https://www.nseindia.com/companies-listing/corporate-filings-pledged-data"
NSE_API = ("https://www.nseindia.com/api/corporate-pledgedata-sast3132?index=equities"
           "&from_date={a:%d-%m-%Y}&to_date={b:%d-%m-%Y}")
KEEP_DAYS = 400
REFETCH_DAYS = 45          # late filings and same-day broadcasts are picked up by re-reading recent weeks
WINDOW_SESSIONS = 90
EVENT_TYPES = {"creation": "Creation", "release": "Release", "invocation": "Invocation"}


def _session():
    from src.market.events_calendar import _session as nse_session

    s = nse_session()
    s.headers["Referer"] = NSE_HOME
    return s


def _parse(row: dict) -> dict | None:
    def ts(value, fmt):
        try:
            return datetime.strptime(value.strip(), fmt)
        except (AttributeError, ValueError):
            return None

    broadcast = ts(row.get("broadcastdate"), "%d-%b-%Y %H:%M:%S")
    kind = (row.get("eventDetailsType") or "").strip().lower()
    if broadcast is None or not row.get("symbol") or kind not in EVENT_TYPES:
        return None
    event_from = ts(row.get("eventDetailsFromDate"), "%d-%b-%Y")
    shares = pd.to_numeric(row.get("eventDetailsHolding"), errors="coerce")
    return {
        "id": str(row.get("seqId") or f"{row.get('symbol')}|{row.get('broadcastdate')}|{row.get('promoterName')}"),
        "symbol": row["symbol"].strip().upper(),
        "company": (row.get("companyName") or "").strip(),
        "promoter": (row.get("promoterName") or "").strip(),
        "event": EVENT_TYPES[kind],
        "encumbrance": (row.get("eventDetailsTypeEncumb") or "").strip(),
        "event_date": event_from.strftime("%Y-%m-%d") if event_from else None,
        "broadcast": broadcast.strftime("%Y-%m-%d %H:%M:%S"),
        "shares": None if pd.isna(shares) else int(shares),
        "counterparty": (row.get("eventDetailsEntity") or "").strip() or None,
        "attachment": row.get("attachment") or None,
    }


def fetch_pledges(start: date, end: date, session=None, chunk_days: int = 31, throttle: float = 1.2) -> list:
    session = session or _session()
    out, a = [], start
    while a <= end:
        b = min(a + timedelta(days=chunk_days - 1), end)
        for attempt in range(3):
            try:
                r = session.get(NSE_API.format(a=a, b=b), timeout=60)
                r.raise_for_status()
                out.extend(p for p in (_parse(x) for x in r.json().get("data", [])) if p)
                break
            except Exception as ex:  # noqa: BLE001
                logger.warning("pledges %s..%s attempt %d: %s", a, b, attempt + 1, ex)
                time.sleep(4 * (attempt + 1))
                session = _session()
        else:
            raise RuntimeError(f"pledge fetch failed for {a}..{b}")
        time.sleep(throttle)
        a = b + timedelta(days=1)
    return out


def load_pledges() -> dict:
    if not PLEDGES_PATH.exists():
        return {"events": [], "meta": {}}
    return json.loads(PLEDGES_PATH.read_text(encoding="utf-8"))


def refresh_pledges(today: date | None = None) -> dict:
    """Re-read the last REFETCH_DAYS (or everything since the newest stored day, or KEEP_DAYS on first run)."""
    today = today or date.today()
    have = load_pledges()
    events = {e["id"]: e for e in have.get("events", [])}
    newest = max((e["broadcast"][:10] for e in events.values()), default=None)
    start = today - timedelta(days=KEEP_DAYS)
    if newest:
        start = max(start, min(date.fromisoformat(newest), today - timedelta(days=REFETCH_DAYS)))
    fresh = fetch_pledges(start, today)
    for e in fresh:
        events[e["id"]] = e
    cutoff = (today - timedelta(days=KEEP_DAYS)).isoformat()
    kept = sorted((e for e in events.values() if e["broadcast"][:10] >= cutoff), key=lambda e: e["broadcast"])
    payload = {"events": kept, "meta": {"fetched_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                                        "from": start.isoformat(), "to": today.isoformat(), "source": "NSE SAST Reg 31"}}
    tmp = PLEDGES_PATH.with_suffix(".tmp")
    PLEDGES_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    os.replace(tmp, PLEDGES_PATH)
    _BY_SYMBOL.clear()
    return {"events": len(kept), "fetched": len(fresh), "symbols": len({e["symbol"] for e in kept})}


_BY_SYMBOL: dict = {}


def _events_for(symbol: str) -> list:
    stamp = PLEDGES_PATH.stat().st_mtime_ns if PLEDGES_PATH.exists() else None
    if _BY_SYMBOL.get("_stamp") != stamp:
        _BY_SYMBOL.clear()
        _BY_SYMBOL["_stamp"] = stamp
        for e in load_pledges().get("events", []):
            _BY_SYMBOL.setdefault(e["symbol"], []).append(e)
    return _BY_SYMBOL.get(symbol, [])


def _distinct_names(names) -> list:
    """Promoter names as filed vary in spacing, case and 'Ltd'/'Limited': one entry per person or company."""
    import re

    seen = {}
    for name in names:
        clean = re.sub(r"\s+", " ", (name or "").strip())
        if not clean:
            continue
        key = re.sub(r"\[[^\]]*\]|\([^)]*\)", "", clean.lower())  # "X Ltd [X]" and "X Ltd" are one name
        key = re.sub(r"\b(ltd|limited|pvt|private)\b\.?", "", key).replace(".", "").strip()
        key = re.sub(r"\s+", " ", key)
        seen.setdefault(key, clean)
    return sorted(seen.values())


def pledge_summary(symbol: str, as_of: date | None = None, events: list | None = None) -> dict | None:
    """
    Promoter pledge activity broadcast in the last WINDOW_SESSIONS sessions up to as_of, or None if there
    was none. status: 'warning' (more pledges than releases, or a lender invoked a pledge), 'released'
    (more releases than pledges) or 'mixed' (equal numbers).
    """
    from src.data.session_calendar import sessions_between

    as_of = pd.Timestamp(as_of or date.today()).normalize()
    sessions = sessions_between(as_of - pd.Timedelta(days=WINDOW_SESSIONS * 2 + 30), as_of)
    if len(sessions) == 0:
        return None
    start = pd.Timestamp(sessions[-WINDOW_SESSIONS] if len(sessions) >= WINDOW_SESSIONS else sessions[0])
    rows = [e for e in (events if events is not None else _events_for(symbol.upper()))
            if e["encumbrance"].lower() == "pledge"
            and start <= pd.Timestamp(e["broadcast"][:10]) <= as_of]
    if not rows:
        return None
    rows.sort(key=lambda e: e["broadcast"], reverse=True)
    n = {k: sum(1 for e in rows if e["event"] == k) for k in ("Creation", "Release", "Invocation")}
    net = n["Creation"] - n["Release"]
    status = "warning" if net > 0 or n["Invocation"] else ("released" if net < 0 else "mixed")
    return {
        "status": status, "window_sessions": WINDOW_SESSIONS, "since": str(start.date()),
        "created": n["Creation"], "released": n["Release"], "invoked": n["Invocation"], "net": net,
        "promoters": _distinct_names(e["promoter"] for e in rows),
        "latest": rows[:5],
    }
