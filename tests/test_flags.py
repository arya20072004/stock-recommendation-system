"""Red-flag checks: rule boundaries, missing data, sector exemptions, the append-only store and the API."""

import hashlib
import json
from dataclasses import replace
from datetime import date

import pytest
from flask import Flask

import src.flags.api as flags_api
import src.flags.review as review
from src.calls.engine import score_calls, train_model
from src.calls.spec import INVESTOR_V1, INVESTOR_V2
from src.calls.store import CallStore
from src.flags import rules
from src.flags.store import FlagStore
from tests.test_calls import _synthetic_panel

AS_OF = date(2026, 12, 28)
FETCHED = "2026-12-28T21:40:00+05:30"
SPEC = replace(INVESTOR_V1, families=("pv",), train_date_stride=1)


def _fund(net=(100, 100), margin=(20, 20), revenue=(100, 100), ebit=300, interest=100, net_debt=400, ebitda=100,
          ocf=50, sector="Industrials", quarters=("2025-09-30", "2026-09-30"), year="2026-03-31"):
    return {"profile": {"sector": sector},
            "quarterly": {"periods": list(quarters), "rows": {"net_income": list(net), "operating_income": list(margin),
                                                              "revenue": list(revenue)}},
            "annual": {"periods": [year], "rows": {"operating_income": [ebit], "interest_expense": [interest],
                                                   "ebitda": [ebitda]}},
            "balance": {"periods": [year], "rows": {"net_debt": [net_debt], "total_debt": [500], "cash": [100]}},
            "cashflow": {"periods": [year], "rows": {"operating_cf": [ocf]}}}


def _run(fund, symbol="ABC", pledges=None, fetched=FETCHED, as_of=AS_OF):
    return {f["check"]: f for f in rules.check_numbers(symbol, fund, pledges, fetched, as_of)}


def _state(check, **kw):
    return _run(_fund(**kw))[check]["state"]


def test_rules_are_frozen():
    # A changed rule is a new rule set with its own record; do not update this hash to make a change pass.
    assert rules.RULES_NAME == "flags_v1"
    assert rules.rules_hash() == "bbf8218382f10227"
    assert INVESTOR_V2.spec_hash() == "8ee833e444ba2966"


@pytest.mark.parametrize("check, at_limit, beyond", [
    ("loss", {"net": (100, 0)}, {"net": (100, -1)}),
    ("profit_fall", {"net": (100, 71)}, {"net": (100, 69)}),
    ("margin_fall", {"margin": (20, 16)}, {"margin": (20, 14)}),
    ("interest_cover", {"ebit": 150}, {"ebit": 149}),
    ("heavy_debt", {"net_debt": 400}, {"net_debt": 401}),
    ("cash_burn", {"ocf": 0}, {"ocf": -1}),
])
def test_each_rule_at_its_threshold(check, at_limit, beyond):
    assert _state(check, **at_limit) == "ok"
    assert _state(check, **beyond) == "flag"


@pytest.mark.parametrize("check, kw", [
    ("loss", {"net": (100, None)}), ("profit_fall", {"net": (None, 100)}), ("margin_fall", {"margin": (None, 20)}),
    ("margin_fall", {"revenue": (100, 0)}), ("interest_cover", {"interest": None}), ("heavy_debt", {"ebitda": None}),
    ("cash_burn", {"ocf": None}),
    ("loss", {"quarters": ("2025-03-31", "2026-03-31")}),      # latest quarter too old
    ("profit_fall", {"quarters": ("2026-06-30", "2026-09-30")}),  # no year-ago quarter: never compare neighbours
    ("cash_burn", {"year": "2025-03-31"}),
])
def test_missing_or_old_data_is_unknown(check, kw):
    assert _state(check, **kw) == "unknown"


def test_no_statements_or_sector_is_unknown():
    assert {f["state"] for k, f in _run(None).items() if k != "pledge"} == {"unknown"}
    found = _run(_fund(sector=None, ocf=-1))
    assert found["loss"]["state"] == "ok" and found["cash_burn"]["state"] == "unknown"


def test_year_ago_loss_has_no_percentage():
    assert _state("profit_fall", net=(-50, 10)) == "ok"
    assert _state("profit_fall", net=(-50, -10)) == "not_applicable"
    assert "turned into a loss" in _run(_fund(net=(100, -5)))["profit_fall"]["text"]


def test_debt_edge_cases():
    fund = _fund(net_debt=None)
    fund["balance"]["rows"]["cash"] = [900]
    assert "More cash than debt" in _run(fund)["heavy_debt"]["text"]
    assert _state("heavy_debt", ebitda=-10) == "flag"
    assert _state("interest_cover", interest=0, ebit=-5) == "ok"


def test_financial_companies_skip_balance_checks_but_not_losses():
    found = _run(_fund(sector="Financial Services", net=(100, -1), ocf=-1, net_debt=9999, ebit=1, margin=(90, 1)))
    assert found["loss"]["state"] == "flag"
    for check in ("margin_fall", "interest_cover", "heavy_debt", "cash_burn"):
        assert found[check]["state"] == "not_applicable" and "Asset quality" in found[check]["text"]


def test_exception_list():
    tvs = _run(_fund(ebit=1, net_debt=9999, ocf=-1, margin=(20, 1)), symbol="TVSMOTOR")
    assert [c for c, f in tvs.items() if f["state"] == "not_applicable"] == ["interest_cover", "heavy_debt", "cash_burn"]
    assert tvs["margin_fall"]["state"] == "flag"
    indigo = _run(_fund(net_debt=9999, ocf=-1), symbol="INDIGO")
    assert indigo["heavy_debt"]["state"] == "not_applicable" and indigo["cash_burn"]["state"] == "flag"


def test_pledge_check():
    def p(**kw):
        return {"status": "warning", "created": 2, "released": 0, "invoked": 0, "net": 2, **kw}

    assert _run(_fund(), pledges=p())["pledge"]["state"] == "flag"
    assert "invoked" in _run(_fund(), pledges=p(invoked=1))["pledge"]["text"]
    assert _run(_fund(), pledges=p(status="released", created=0, released=2, net=-2))["pledge"]["state"] == "ok"
    assert _run(_fund())["pledge"]["state"] == "ok"
    assert _run(_fund(), fetched=None)["pledge"]["state"] == "unknown"
    assert _run(_fund(), fetched="2026-12-10T21:00:00+05:30", pledges=p())["pledge"]["state"] == "unknown"


def test_number_checks_alone_never_give_a_clear_status():
    clean = rules.check_numbers("ABC", _fund(), None, FETCHED, AS_OF)
    assert all(f["state"] == "ok" for f in clean) and rules.overall_status(clean) == "not_reviewed"
    assert rules.overall_status(rules.check_numbers("ABC", _fund(ocf=-1), None, FETCHED, AS_OF)) == "caution"


# ------------------------------------------------------------ store, runner and API


@pytest.fixture()
def world(tmp_path, monkeypatch):
    calls = CallStore(tmp_path / "calls.db")
    panel, meta, last = _synthetic_panel()
    model, cgr, info = train_model(panel, meta, SPEC, before=last)
    calls.save_calls(SPEC, score_calls(panel, meta, SPEC, model, cgr), info)
    funds = {}
    monkeypatch.setattr(review, "load_fundamentals", lambda s: funds.get(s, _fund()))
    monkeypatch.setattr(review, "load_pledges", lambda: {"meta": {"fetched_at": FETCHED}})
    monkeypatch.setattr(review, "pledge_summary", lambda s, as_of: None)
    return calls, FlagStore(tmp_path / "flags.db"), funds


def _digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_review_records_the_sheet_once_and_never_writes_calls_db(world):
    calls, store, funds = world
    funds["S01"] = _fund(ocf=-1)
    before = _digest(calls.db_path)
    out = review.review_sheet(SPEC, calls, store, AS_OF)
    assert out["state"] == "reviewed" and out["saved"] == {"stocks": 60, "new_reviews": 60, "unchanged": 0}
    funds["S01"] = _fund()   # later data must not rewrite what stood beside the call
    assert review.review_sheet(SPEC, calls, store, AS_OF)["state"] == "already_reviewed"
    row = store.sheet(SPEC.spec_hash(), out["call_date"], "S01")[0]
    assert row["status"] == "caution" and row["news_reviewed"] is False
    assert _digest(calls.db_path) == before


def test_new_review_only_when_the_result_changes(world):
    _, store, _ = world
    def result(fetched, **kw):
        findings = rules.check_numbers("ABC", _fund(**kw), None, fetched, AS_OF)
        return [{"symbol": "ABC", "call": "BUY", "findings": findings, "news_reviewed": False,
                 "status": rules.overall_status(findings)}]

    assert store.save_sheet("h", "2026-12-28", result("2026-12-27T21:00:00+05:30"))["new_reviews"] == 1
    assert store.save_sheet("h", "2026-12-29", result(FETCHED))["new_reviews"] == 0   # only the download date moved
    assert store.save_sheet("h", "2026-12-30", result(FETCHED, ocf=-1))["new_reviews"] == 1
    pledge = [store.sheet("h", d)[0]["findings"][-1]["data_date"] for d in ("2026-12-28", "2026-12-29")]
    assert pledge == ["2026-12-27", "2026-12-28"]
    assert store.latest_date("h") == "2026-12-30" and store.latest_date("other") is None


def test_one_broken_stock_is_unknown_and_reported(world, monkeypatch):
    calls, store, _ = world

    def load(symbol):
        if symbol == "S02":
            raise ValueError("bad file")
        return _fund()

    monkeypatch.setattr(review, "load_fundamentals", load)
    out = review.review_sheet(SPEC, calls, store, AS_OF)
    assert out["failed"] == ["S02"]
    row = store.sheet(SPEC.spec_hash(), out["call_date"], "S02")[0]
    assert row["status"] == "not_reviewed" and {f["state"] for f in row["findings"]} == {"unknown"}


def test_preview_and_empty_store_save_nothing(world, tmp_path):
    calls, store, _ = world
    assert review.review_sheet(SPEC, calls, store, AS_OF, save=False)["state"] == "preview"
    assert store.latest_date(SPEC.spec_hash()) is None
    assert review.review_sheet(SPEC, CallStore(tmp_path / "none.db"), store, AS_OF) == {"state": "no_calls"}


def test_api(world, monkeypatch):
    calls, store, funds = world
    monkeypatch.setattr(flags_api, "SPEC", SPEC)
    monkeypatch.setattr(flags_api, "FlagStore", lambda: store)
    app = Flask(__name__)
    app.register_blueprint(flags_api.bp)
    client = app.test_client()
    assert client.get("/api/flags").get_json()["meta"]["available"] is False
    assert client.get("/api/flags/S01").status_code == 404
    funds["S01"] = _fund(ocf=-1)
    review.review_sheet(SPEC, calls, store, AS_OF)
    body = client.get("/api/flags").get_json()
    assert len(body["data"]) == 60 and body["data"]["S01"]["flags"] == ["Cash burn"]
    assert body["data"]["S02"]["status"] == "not_reviewed"
    one = client.get("/api/flags/s01.NS").get_json()["data"]
    burn = next(f for f in one["findings"] if f["check"] == "cash_burn")
    assert burn["data_date"] == "2026-03-31" and burn["source"] == "Yahoo Finance"
    assert client.get("/api/flags/S01?date=1999-01-01").status_code == 404
    assert "clean" not in json.dumps(body).lower()
