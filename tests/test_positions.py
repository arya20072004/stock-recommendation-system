"""My Positions: store, nightly review and API (temporary database, synthetic prices, no network)."""

import pandas as pd
import pytest
from flask import Flask

import src.positions.api as api
import src.positions.review as review
from src.calls.advisor import AdvisorError, PriceHistory
from src.positions.store import PositionStore
from tests.test_calls import _bars

BARS = _bars(start="2026-01-01", end="2026-08-31")
BUY_DAY = str(BARS.index[-20].date())   # plan still open: 19 sessions used


def _fake_history(symbol, start, end=None):
    if symbol == "NOPE":
        raise AdvisorError("No NSE price data for NOPE")
    bars = BARS.copy()
    if symbol == "DROP":   # falls through the stop-loss on the last session
        bars.iloc[-1] = [100.0, 100.0, 80.0, 82.0]
    return PriceHistory(bars[bars.index >= pd.Timestamp(start)], [])


@pytest.fixture()
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(review, "load_price_history", _fake_history)
    monkeypatch.setattr(api, "latest_calls", lambda: {})
    db = tmp_path / "positions.db"
    monkeypatch.setattr(api, "PositionStore", lambda user_id: PositionStore(db, user_id))
    return PositionStore(db, user_id=1)


@pytest.fixture()
def client(store):
    app = Flask(__name__)
    app.register_blueprint(api.bp)
    return app.test_client()


def test_store_round_trip(store):
    p = store.add("ABC", 100.0, "2026-03-02", qty=10)
    assert p["status"] == "OPEN" and p["profile"] == "protect"
    store.save_review(p["id"], "2026-08-28", "HOLD", {})
    assert store.previous_action(p["id"], "2026-08-31") == {"as_of": "2026-08-28", "action": "HOLD"}
    store.update(p["id"], note="core holding")
    assert store.review_history(p["id"])            # a note does not change the plan
    store.update(p["id"], buy_price=99.0)
    assert store.review_history(p["id"]) == []      # a new price does: old reviews are dropped
    closed = store.close(p["id"], 120.0, "2026-08-31")
    assert closed["status"] == "CLOSED" and closed["sell_price"] == 120.0
    assert store.reopen(p["id"])["sell_price"] is None
    assert store.delete(p["id"]) and store.get(p["id"]) is None


def test_add_validates_input(client):
    assert client.post("/api/positions", json={"symbol": "ABC", "buy_price": "x", "buy_date": BUY_DAY}).status_code == 400
    assert client.post("/api/positions", json={"symbol": "ABC", "buy_price": 100, "buy_date": "2999-01-01"}).status_code == 400
    assert client.post("/api/positions", json={"symbol": "ABC", "buy_price": 100, "buy_date": BUY_DAY,
                                               "profile": "yolo"}).status_code == 400
    r = client.post("/api/positions", json={"symbol": "NOPE", "buy_price": 100, "buy_date": BUY_DAY})
    assert r.status_code == 400 and "NOPE" in r.get_json()["error"]
    assert client.get("/api/positions").get_json()["data"] == []     # nothing saved


def test_add_list_and_totals(client):
    r = client.post("/api/positions", json={"symbol": "abc.ns", "buy_price": 100, "buy_date": BUY_DAY, "qty": 10})
    assert r.status_code == 201
    item = r.get_json()["data"]
    assert item["symbol"] == "ABC" and item["advice"]["action"] == "HOLD"
    assert item["advice"]["invested"] == 1000 and item["advice"]["value"] == 1000
    client.post("/api/positions", json={"symbol": "DROP", "buy_price": 100, "buy_date": BUY_DAY})
    body = client.get("/api/positions").get_json()
    meta = body["meta"]
    assert meta["open"] == 2 and meta["attention"] == 1 and meta["actions"] == {"HOLD": 1, "EXIT": 1}
    assert meta["valued_positions"] == 1 and meta["invested"] == 1000
    drop = next(i for i in body["data"] if i["symbol"] == "DROP")
    assert drop["advice"]["attention"] and drop["advice"]["level_hit"]["kind"] == "STOP"


def test_home_counts_stocks_not_lots(client, store):
    for symbol in ("DROP", "DROP", "ABC"):
        client.post("/api/positions", json={"symbol": symbol, "buy_price": 100, "buy_date": BUY_DAY})
    store.add("NOPE", 100.0, BUY_DAY)       # its price data has gone: it must not count as on plan
    meta = client.get("/api/positions").get_json()["meta"]
    assert (meta["open"], meta["stocks"], meta["attention_stocks"], meta["unchecked_stocks"]) == (4, 3, 1, 1)


def test_nightly_review_flags_changed_actions(client, store):
    pid = client.post("/api/positions", json={"symbol": "DROP", "buy_price": 100, "buy_date": BUY_DAY}).get_json()["data"]["id"]
    store.save_review(pid, "2026-08-27", "HOLD", {})
    summary = review.review_open_positions(store, call_store=_NoCalls())
    assert summary["reviewed"] == 1 and summary["attention"] == 1 and summary["changed"] == ["DROP: HOLD -> EXIT"]
    item = client.get("/api/positions").get_json()["data"][0]
    assert item["changed"] and item["previous_action"]["action"] == "HOLD"


def test_edit_close_reopen_delete(client):
    pid = client.post("/api/positions", json={"symbol": "ABC", "buy_price": 100, "buy_date": BUY_DAY, "qty": 5}).get_json()["data"]["id"]
    r = client.patch(f"/api/positions/{pid}", json={"qty": 8, "note": "added more"})
    assert r.get_json()["data"]["qty"] == 8 and r.get_json()["data"]["note"] == "added more"
    assert client.patch(f"/api/positions/{pid}", json={"symbol": "NOPE"}).status_code == 400
    assert client.post(f"/api/positions/{pid}/close", json={"sell_price": 110, "sell_date": "2020-01-01"}).status_code == 400
    closed = client.post(f"/api/positions/{pid}/close", json={"sell_price": 110, "sell_date": "2026-08-31"}).get_json()["data"]
    assert closed["status"] == "CLOSED" and closed["advice"] is None
    assert closed["result"]["pnl"] == pytest.approx(0.10) and closed["result"]["pnl_abs"] == 80
    assert client.get("/api/positions").get_json()["meta"]["realised_abs"] == 80
    assert client.post(f"/api/positions/{pid}/reopen").get_json()["data"]["status"] == "OPEN"
    assert client.delete(f"/api/positions/{pid}").status_code == 200
    assert client.delete(f"/api/positions/{pid}").status_code == 404


class _NoCalls:
    def latest_call_date(self, spec):
        return None
