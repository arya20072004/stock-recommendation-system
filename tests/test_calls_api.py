"""Flask endpoints for Investor calls and the position advisor (temporary store, no network)."""

from dataclasses import replace

import pandas as pd
import pytest
from flask import Flask

import src.calls.api as api
from src.calls.engine import score_calls, train_model
from src.calls.spec import INVESTOR_V1
from src.calls.store import CallStore
from tests.test_calls import _bars, _synthetic_panel

SPEC = replace(INVESTOR_V1, families=("pv",), train_date_stride=1)


@pytest.fixture()
def client(tmp_path, monkeypatch):
    db = tmp_path / "calls.db"
    monkeypatch.setattr(api, "SPEC", SPEC)
    monkeypatch.setattr(api, "CallStore", lambda: CallStore(db))
    app = Flask(__name__)
    app.register_blueprint(api.bp)
    return app.test_client(), CallStore(db)


def _store_calls(store):
    panel, meta, last = _synthetic_panel()
    model, cgr, info = train_model(panel, meta, SPEC, before=last)
    calls = score_calls(panel, meta, SPEC, model, cgr)
    store.save_calls(SPEC, calls, info)
    return calls


def test_empty_store_reports_no_calls(client):
    c, _ = client
    body = c.get("/api/calls").get_json()
    assert body["data"] == [] and body["meta"]["available"] is False
    assert c.get("/api/calls/stock/S01").status_code == 404


def test_call_sheet_and_stock_endpoints(client):
    c, store = client
    calls = _store_calls(store)
    body = c.get("/api/calls").get_json()
    meta = body["meta"]
    assert meta["available"] and meta["call_date"] == calls["call_date"].iat[0]
    assert meta["counts"] == {"BUY": 6, "HOLD": 48, "SELL": 6}
    assert meta["train_through"] and meta["spec"]["holding_sessions"] == 60
    first = body["data"][0]
    assert first["rank"] == 1 and isinstance(first["reasons_for"], list)
    sym = first["symbol"]
    one = c.get(f"/api/calls/stock/{sym}.NS").get_json()
    assert one["data"]["symbol"] == sym and one["data"]["call"] == first["call"]
    assert c.get("/api/calls?date=1999-01-01").status_code == 404


def test_stock_call_history(client):
    c, store = client
    calls = _store_calls(store)
    sym = calls["symbol"].iat[0]
    body = c.get(f"/api/calls/stock/{sym}.NS/history").get_json()
    assert body["meta"]["calls"] == 1 and body["data"][0]["call_date"] == calls["call_date"].iat[0]
    assert {"stop_price", "target_price", "ref_price"} <= set(body["data"][0])
    assert c.get("/api/calls/stock/NOPE/history").get_json()["data"] == []


def test_track_record_before_settlement(client):
    c, store = client
    _store_calls(store)
    body = c.get("/api/calls/track-record").get_json()
    assert body["data"] == [] and body["meta"]["call_days_stored"] == 1
    assert body["meta"]["first_results_expected"] > body["meta"]["first_call_date"]


def test_advise_validation_and_success(client, monkeypatch):
    c, _ = client
    assert c.post("/api/calls/advise", json={"symbol": "X", "buy_price": "abc", "buy_date": "2026-03-02"}).status_code == 400
    assert c.post("/api/calls/advise", json={"symbol": "", "buy_price": 10, "buy_date": "2026-03-02"}).status_code == 400

    from src.calls import advisor

    bars = _bars(end="2026-04-30")
    monkeypatch.setattr(advisor, "load_price_history", lambda symbol, start, end=None: advisor.PriceHistory(bars, []))
    buy = str(bars.index[40].date())
    res = c.post("/api/calls/advise", json={"symbol": "x.ns", "buy_price": 100, "buy_date": buy, "profile": "protect"})
    assert res.status_code == 200
    data = res.get_json()["data"]
    assert data["symbol"] == "X" and data["action"] == "HOLD"
    assert data["stop"] == pytest.approx(88.0, rel=1e-3)
    bad = c.post("/api/calls/advise", json={"symbol": "X", "buy_price": 100, "buy_date": buy, "profile": "yolo"})
    assert bad.status_code == 400


def test_call_changes_between_sheets(client):
    c, store = client
    assert c.get("/api/calls/changes").get_json()["meta"]["available"] is False
    calls = _store_calls(store)
    assert c.get("/api/calls/changes").get_json()["meta"]["available"] is False   # only one sheet
    later = calls.copy()
    later["call_date"] = "2099-01-02"
    buy, hold = later.index[later["call"] == "BUY"][0], later.index[later["call"] == "HOLD"][0]
    later.loc[buy, "call"], later.loc[hold, "call"] = "HOLD", "BUY"
    store.save_calls(SPEC, later, {})
    body = c.get("/api/calls/changes").get_json()
    assert body["meta"]["prev_date"] == calls["call_date"].iat[0]
    assert body["meta"]["counts"] == {"new_buy": 1, "dropped_buy": 1}
    kinds = {r["symbol"]: (r["kind"], r["prev_call"], r["call"]) for r in body["data"]}
    assert kinds[later.loc[hold, "symbol"]] == ("new_buy", "HOLD", "BUY")
    assert kinds[later.loc[buy, "symbol"]] == ("dropped_buy", "BUY", "HOLD")


def test_open_calls_endpoint(client, monkeypatch):
    c, store = client
    calls = _store_calls(store)
    import src.calls.live as live
    from src.calls.advisor import PriceHistory

    real_view = live.open_calls_view

    def fake_view(spec, st):
        return real_view(spec, st, price_loader=lambda sym, start: PriceHistory(bars=_bars(), events=[]),
                                    index_loader=lambda start: pd.DataFrame())
    monkeypatch.setattr(live, "open_calls_view", fake_view)
    import src.calls.spec as spec_mod
    monkeypatch.setitem(spec_mod.SPECS, SPEC.name, SPEC)
    api._OPEN_CACHE.clear()
    body = c.get(f"/api/calls/open?spec={SPEC.name}").get_json()
    n_buy = int((calls["call"] == "BUY").sum())
    assert body["meta"]["summary"]["entries"] == n_buy == len(body["data"])
    assert {row["call_now"] for row in body["data"]} == {"BUY"}
    assert c.get("/api/calls/open?spec=nope").status_code == 400
