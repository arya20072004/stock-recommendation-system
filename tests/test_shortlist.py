"""Shortlist rules and record, and position sizing (temporary databases, no network)."""

from datetime import datetime, timezone

import pandas as pd
import pytest
from flask import Flask

import src.shortlist.api as shortlist_api
import src.sizing.api as sizing_api
from src.accounts.store import AccountStore
from src.shortlist import rules
from src.shortlist.store import ShortlistStore, make_shortlist
from src.sizing.calc import SizingError, check_settings, size

DAY = "2026-12-29"
BEFORE = datetime(2026, 12, 29, 3, 44, tzinfo=timezone.utc)    # 09:14 IST
OPEN = datetime(2026, 12, 29, 3, 45, tzinfo=timezone.utc)      # 09:15 IST


def _buys(*sectors):
    return [{"symbol": f"S{i}", "rank": i, "sector": s} for i, s in enumerate(sectors, 1)]


def _picked(verdicts):
    return [v["symbol"] for v in verdicts if v["result"] == "picked"]


def test_rules_are_frozen():
    # A changed rule is a new rule set with its own record; do not update this hash to make a change pass.
    assert rules.RULES_NAME == "shortlist_v1" and rules.rules_hash() == "58b538e9cc88a313"


def test_best_rank_wins_each_sector():
    buys = _buys("Health", "Health", "Auto", "Unknown", None, "IT", "Banks", "Power", "Metals")
    out = rules.choose(buys[::-1], {b["symbol"]: "no_flags" for b in buys})
    assert _picked(out) == ["S1", "S3", "S6", "S7", "S8"]
    assert [v["result"] for v in out if v["result"] != "picked"] == ["sector_taken", "no_sector", "no_sector", "list_full"]


def test_only_stocks_with_a_clear_result_get_in():
    buys = _buys("Health", "Health", "Auto", "IT", "Banks")
    out = rules.choose(buys, {"S1": "caution", "S2": "no_flags", "S3": "not_reviewed", "S5": "something new"})
    assert _picked(out) == ["S2"]                        # fewer than five is fine; a flagged stock never fills a gap
    assert [v["result"] for v in out] == ["caution", "picked", "not_reviewed", "not_reviewed", "not_reviewed"]
    assert rules.choose([], {}) == []


class Calls:
    def __init__(self, rows, date=DAY):
        self.rows, self.date = rows, date

    def latest_call_date(self, spec):
        return self.date

    def calls(self, spec, call_date=None):
        return pd.DataFrame(self.rows)


class Flags:
    def __init__(self, statuses):
        self.statuses = statuses

    def sheet(self, spec_hash, call_date):
        return [{"symbol": s, "status": v} for s, v in self.statuses.items()]


ROWS = [{"symbol": "AAA", "rank": 1, "sector": "Health", "call": "BUY", "ref_price": 100.0, "stop_price": 90.0,
         "stop_pct": 0.1, "target_pct": 0.2},
        {"symbol": "BBB", "rank": 2, "sector": "Auto", "call": "BUY", "ref_price": 5000.0, "stop_price": 4900.0,
         "stop_pct": 0.02, "target_pct": 0.04},
        {"symbol": "CCC", "rank": 3, "sector": "IT", "call": "HOLD", "ref_price": 10.0, "stop_price": 9.0,
         "stop_pct": 0.1, "target_pct": 0.2}]


def test_record_is_made_before_the_open_and_never_after(tmp_path):
    store, clear = ShortlistStore(tmp_path / "s.db"), Flags({"AAA": "no_flags", "BBB": "no_flags"})
    run = lambda flags, now: make_shortlist(calls=Calls(ROWS), flags=flags, store=store, now=now)
    assert run(clear, OPEN)["state"] == "too_late"
    assert run(clear, BEFORE)["state"] == "saved" and run(clear, OPEN)["state"] == "unchanged"
    changed = Flags({"AAA": "caution", "BBB": "no_flags"})
    assert run(changed, OPEN)["state"] == "kept"
    spec_hash = shortlist_api.SPEC.spec_hash()
    assert _picked(store.get(spec_hash)["verdicts"]) == ["AAA", "BBB"]
    assert run(changed, BEFORE)["state"] == "saved"      # a flag found the same night still counts
    assert _picked(store.get(spec_hash, DAY)["verdicts"]) == ["BBB"]
    with store._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM shortlists").fetchone()[0] == 2


def test_nothing_is_recorded_without_calls_or_checks(tmp_path):
    store = ShortlistStore(tmp_path / "s.db")
    assert make_shortlist(calls=Calls([], None), flags=Flags({}), store=store)["state"] == "no_calls"
    assert make_shortlist(calls=Calls(ROWS), flags=Flags({}), store=store, now=BEFORE)["state"] == "no_flag_checks"
    assert store.get(shortlist_api.SPEC.spec_hash()) is None


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("SHORTLIST_DB", str(tmp_path / "s.db"))
    monkeypatch.setenv("ACCOUNTS_DB", str(tmp_path / "a.db"))
    monkeypatch.setattr(sizing_api, "CallStore", lambda: Calls(ROWS))
    app = Flask(__name__)
    app.register_blueprint(shortlist_api.bp)
    app.register_blueprint(sizing_api.bp)
    return app.test_client()


def test_shortlist_api(client, monkeypatch):
    monkeypatch.setattr(shortlist_api, "CallStore", lambda: Calls(ROWS))
    monkeypatch.setattr(shortlist_api, "FlagStore", lambda: Flags({"AAA": "caution"}))   # flagged after the list was made
    assert client.get("/api/shortlist").get_json()["meta"]["available"] is False
    make_shortlist(calls=Calls(ROWS), flags=Flags({"AAA": "no_flags", "BBB": "caution"}), now=BEFORE)
    body = client.get("/api/shortlist").get_json()
    assert body["data"] == [{"symbol": "AAA", "rank": 1, "sector": "Health", "ref_price": 100.0, "stop_pct": 0.1,
                             "target_pct": 0.2, "status_now": "caution"}] and body["meta"]["buys"] == 2
    assert [(x["reason"], x["count"]) for x in body["meta"]["left_out"]] == [("caution", 1)]
    assert client.get("/api/shortlist?date=2020-01-01").get_json()["data"] == []


# ------------------------------------------------------------ sizing


def test_size_keeps_the_loss_within_the_limit():
    s = size(100_000, 1, 100, 90)
    assert (s["shares"], s["amount"], s["loss_at_stop"], s["limited_by"]) == (100, 10_000, 1_000, "risk")
    s = size(100_000, 1, 100, 97)                        # a close stop would allow 333 shares: the 20% cap applies
    assert (s["shares"], s["amount_pct"], s["limited_by"]) == (200, 20.0, "max_stock")
    assert size(10_000, 1, 23_380, 21_361)["shares"] == 0
    assert size(1_000, 0.3, 1.3, 1.0)["shares"] == 10    # float division gives 9.999...


@pytest.mark.parametrize("capital", [1_000, 54_321, 7_654_321.5])
@pytest.mark.parametrize("risk", [0.1, 1, 5])
@pytest.mark.parametrize("price, stop", [(198.6, 123.15), (23380, 21361.76), (161.05, 140.8), (412.15, 383.2)])
def test_size_never_breaks_either_limit(capital, risk, price, stop):
    s = size(capital, risk, price, stop)
    assert s["loss_at_stop"] <= capital * risk / 100 + 0.01 and s["amount"] <= capital * 0.2 + 0.01
    more = s["shares"] + 1
    assert more * (price - stop) > capital * risk / 100 or more * price > capital * 0.2


def test_bad_inputs_are_refused():
    for capital, risk in ((0, 1), (-5, 1), ("abc", 1), (float("nan"), 1), (float("inf"), 1), (True, 1), (1e5, 0), (1e5, 6), (1e5, None)):
        with pytest.raises(SizingError):
            check_settings(capital, risk)
    for stop in (100, 110, -1):
        with pytest.raises(SizingError):
            size(1e5, 1, 100, stop)


def test_sizing_api_is_per_account(client, monkeypatch):
    empty = client.get("/api/sizing")
    assert empty.get_json()["data"] == {} and empty.get_json()["meta"]["settings"] is None
    assert empty.headers["Cache-Control"] == "no-store"
    assert client.put("/api/sizing", json={"capital": 5}).status_code == 400
    assert client.put("/api/sizing", json={}).status_code == 400
    body = client.put("/api/sizing", json={"capital": "100000", "risk_pct": 1}).get_json()
    assert body["data"]["AAA"]["shares"] == 100 and set(body["data"]) == {"AAA", "BBB"}
    monkeypatch.setattr("src.accounts.api.session_user", lambda: {"id": 2})
    assert client.get("/api/sizing").get_json()["data"] == {}
    assert AccountStore().sizing(1) == {"capital": 100_000, "risk_pct": 1}
    monkeypatch.setattr("src.accounts.api.session_user", lambda: {"id": 1})
    assert client.put("/api/sizing", json={"capital": None}).get_json()["meta"]["settings"] is None
