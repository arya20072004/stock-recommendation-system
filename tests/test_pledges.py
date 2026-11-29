"""Promoter pledge disclosures: parsing, the 90-session window and the warning rule (no network)."""

from datetime import date

import pandas as pd

from src.data.session_calendar import sessions_between
from src.market import pledges as P


def _event(day, kind="Creation", enc="Pledge", promoter="Promoter Co Ltd", sym="ABC"):
    return {"id": f"{sym}{day}{kind}{promoter}", "symbol": sym, "promoter": promoter, "event": kind,
            "encumbrance": enc, "broadcast": f"{day} 18:00:00"}


def test_parse_keeps_known_event_types_only():
    row = {"symbol": " abc ", "broadcastdate": "26-Nov-2026 11:59:53", "eventDetailsType": "Creation",
           "eventDetailsTypeEncumb": "Pledge", "eventDetailsFromDate": "06-Nov-2026", "eventDetailsHolding": "6635000",
           "promoterName": "Mrs. X", "seqId": "43807", "attachment": "https://example/x.zip"}
    e = P._parse(row)
    assert e["symbol"] == "ABC" and e["event"] == "Creation" and e["shares"] == 6635000
    assert e["event_date"] == "2026-11-06" and e["broadcast"] == "2026-11-26 11:59:53" and e["id"] == "43807"
    assert P._parse({**row, "eventDetailsType": "Something else"}) is None
    assert P._parse({**row, "broadcastdate": "garbage"}) is None


def test_summary_window_and_status():
    as_of = date(2026, 11, 27)
    sessions = sessions_between(pd.Timestamp("2026-01-01"), pd.Timestamp(as_of))
    inside, outside = str(sessions[-10].date()), str(sessions[-P.WINDOW_SESSIONS - 1].date())
    assert P.pledge_summary("ABC", as_of, events=[]) is None
    assert P.pledge_summary("ABC", as_of, events=[_event(outside)]) is None  # older than the window
    s = P.pledge_summary("ABC", as_of, events=[_event(inside), _event(inside), _event(inside, "Release"),
                                               _event(inside, "Creation", enc="Non disposal undertaking")])
    assert (s["created"], s["released"], s["invoked"], s["net"], s["status"]) == (2, 1, 0, 1, "warning")
    assert P.pledge_summary("ABC", as_of, events=[_event(inside, "Release")])["status"] == "released"
    mixed = P.pledge_summary("ABC", as_of, events=[_event(inside), _event(inside, "Release")])
    assert mixed["status"] == "mixed"
    invoked = P.pledge_summary("ABC", as_of, events=[_event(inside, "Release"), _event(inside, "Invocation")])
    assert invoked["status"] == "warning"  # a lender invoking a pledge is always a warning


def test_promoter_names_are_deduplicated():
    assert P._distinct_names(["Swan  Engitech Works Private Limited", "Swan Engitech Works Pvt. Ltd.",
                              "Lloyds Enterprises Ltd", "Lloyds Enterprises Limited", "", None]) == \
        ["Lloyds Enterprises Ltd", "Swan Engitech Works Private Limited"]


def test_bracketed_aliases_are_the_same_promoter():
    assert P._distinct_names(["Smiti Holding Private Limited", "Smiti Holding Private Limited [Smiti Holding]"]) == \
        ["Smiti Holding Private Limited"]
