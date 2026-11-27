"""Site-wide market data: price store, snapshot, fundamentals parsing, news matching, API (no network)."""

import gzip
import json
import re
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest
from flask import Flask

from src.market import fundamentals, indices, prices, snapshot, universe
from src.market.news_feeds import CompanyMatcher, Feed, article_id, clean_text, name_aliases, parse_feed, tag_events


# ------------------------------------------------------------------ fixtures

def _archive_rows(symbol, days, start_price=100.0, split_on=None, ratio=0.5, seed=0):
    rng = np.random.default_rng(seed)
    close = start_price * np.cumprod(1 + rng.normal(0.0005, 0.01, len(days)))
    rows = []
    for i, d in enumerate(days):
        c = close[i] * (ratio if split_on is not None and d >= split_on else 1.0)
        vol = 1_000_000 / (ratio if split_on is not None and d >= split_on else 1.0)
        rows.append({"date": d, "symbol": symbol, "open": c * 0.998, "high": c * 1.01, "low": c * 0.99, "close": c,
                     "prev_close": np.nan, "volume": vol, "turnover_lacs": c * vol / 1e5, "deliv_qty": vol * 0.4,
                     "deliv_per": 40.0})
    return rows


@pytest.fixture()
def market_dirs(tmp_path, monkeypatch):
    """Point every market path at a temp dir and serve a synthetic NSE archive."""
    monkeypatch.setattr(prices, "PRICE_DIR", tmp_path / "prices")
    monkeypatch.setattr(prices, "EVENTS_PATH", tmp_path / "corporate_actions.json")
    monkeypatch.setattr(prices, "MANIFEST_PATH", tmp_path / "prices_manifest.json")
    monkeypatch.setattr(snapshot, "SNAPSHOT_PATH", tmp_path / "snapshot.json")
    monkeypatch.setattr(snapshot, "SNAPSHOT_GZ_PATH", tmp_path / "snapshot.json.gz")
    monkeypatch.setattr(fundamentals, "FUND_DIR", tmp_path / "fundamentals")
    monkeypatch.setattr(indices, "COMBINED_PATH", tmp_path / "indices.parquet")
    monkeypatch.setattr(universe, "NIFTY500_PATH", tmp_path / "nifty500.csv")
    monkeypatch.setattr(universe, "NAMES_PATH", tmp_path / "names.json")
    monkeypatch.setattr(universe, "latest_call_symbols", lambda: {"EXTRA": "Chemicals"})

    pd.DataFrame({"Company Name": ["Alpha Industries Ltd.", "Beta Bank Ltd."], "Industry": ["Chemicals", "Banks"],
                  "Symbol": ["ALPHA", "BETA"], "Series": ["EQ", "EQ"], "ISIN Code": ["X1", "X2"]}).to_csv(
        tmp_path / "nifty500.csv", index=False)

    days = pd.bdate_range("2024-01-01", "2025-06-30")
    split_day = days[200]
    eq = pd.DataFrame(_archive_rows("ALPHA", days, split_on=split_day, seed=1)
                      + _archive_rows("BETA", days, start_price=50, seed=2)
                      + _archive_rows("EXTRA", days[:-30], start_price=20, seed=3))
    fo = pd.DataFrame({"date": days, "symbol": "BETA", "call_oi": 5.0, "put_oi": 4.0, "fut_oi": 9.0,
                       "fut_close_near": 50.0})

    def fake_load_archive(kind, start=None, end=None, symbols=None):
        frame = eq if kind == "equity" else fo
        return frame[frame["symbol"].isin(symbols)].copy() if symbols is not None else frame.copy()

    import src.scorecard.nse_archive as nse_archive

    monkeypatch.setattr(nse_archive, "load_archive", fake_load_archive)
    return {"days": days, "split_day": split_day, "tmp": tmp_path}


# ------------------------------------------------------------------ universe / names

def test_clean_company_name():
    assert universe.clean_company_name("Tata Chemicals Ltd.") == "Tata Chemicals"
    assert universe.clean_company_name("ABB India Limited") == "ABB India"
    assert universe.clean_company_name("ITC Ltd.") == "ITC"


def test_site_universe_adds_call_only_stocks(market_dirs):
    u = universe.site_universe()
    assert list(u["symbol"]) == ["ALPHA", "BETA", "EXTRA"]
    assert u.set_index("symbol").loc["EXTRA", "in_nifty500"] == False  # noqa: E712
    assert u.set_index("symbol").loc["ALPHA", "name"] == "Alpha Industries"


# ------------------------------------------------------------------ prices

def test_price_store_adjusts_splits_and_reads_back(market_dirs):
    frames = prices.build_price_store(["ALPHA", "BETA", "EXTRA"], start="2024-01-01")
    assert set(frames) == {"ALPHA", "BETA", "EXTRA"}
    events = prices.load_events("ALPHA")
    assert len(events) == 1 and events[0]["applied_ratio"] == pytest.approx(0.5)
    alpha = prices.load_prices("ALPHA")
    split = market_dirs["split_day"]
    before, after = alpha.loc[:split].iloc[-2], alpha.loc[split:].iloc[0]
    assert after["close"] / before["close"] == pytest.approx(1.0, abs=0.06)  # no 50% cliff after adjustment
    assert alpha["volume"].iloc[0] == pytest.approx(2_000_000)                 # quantities scaled the other way
    assert prices.load_prices("BETA")["fut_oi"].notna().all()
    assert prices.load_prices("NOPE").empty
    assert prices.manifest()["symbols"] == 3


def test_advisor_uses_store_when_current(market_dirs, monkeypatch):
    from src.calls import advisor

    prices.build_price_store(["ALPHA"], start="2024-01-01")
    monkeypatch.setattr(prices, "store_is_current", lambda: True)
    hist = advisor.load_price_history("ALPHA", start="2024-06-01")
    assert hist.bars.index[0] >= pd.Timestamp("2024-06-01")
    assert list(hist.bars.columns) == ["open", "high", "low", "close"]


# ------------------------------------------------------------------ snapshot

def test_stock_row_fields():
    days = pd.bdate_range("2024-01-01", periods=300)
    close = pd.Series(np.linspace(100, 160, 300), index=days)
    bars = pd.DataFrame({"open": close, "high": close * 1.01, "low": close * 0.99, "close": close,
                         "volume": 1000.0, "deliv_per": 50.0, "turnover_lacs": 10.0, "fut_oi": np.nan})
    row = snapshot.stock_row(bars, days[-1], days[-30:])
    assert row["close"] == 160 and row["r1w"] > 0 and row["above200"] is True
    assert row["hi52"] == 160 and row["from_hi52"] == 0
    assert row["rsi14"] == 100.0 and row["deliv"] == 0.5 and row["fo"] is False
    assert len(row["spark"]) == snapshot.SPARK_POINTS and row["stale"] is False


def test_build_snapshot_end_to_end(market_dirs):
    frames = prices.build_price_store(["ALPHA", "BETA", "EXTRA"], start="2024-01-01")
    snap = snapshot.build_snapshot(frames)
    by = {r["symbol"]: r for r in snap["stocks"]}
    assert snap["meta"]["stocks"] == 3 and snap["meta"]["nifty500"] == 2
    assert by["EXTRA"]["stale"] is True and by["BETA"]["fo"] is True
    assert snap["market"]["breadth"]["stocks"] == 2          # stale / non-Nifty-500 stocks excluded
    raw = json.loads(gzip.decompress(snapshot.SNAPSHOT_GZ_PATH.read_bytes()))
    assert raw["meta"]["data_through"] == snap["meta"]["data_through"]


# ------------------------------------------------------------------ fundamentals

def test_statement_and_stats_units():
    frame = pd.DataFrame({pd.Timestamp("2025-03-31"): [100.0, 10.0, None], pd.Timestamp("2026-03-31"): [120.0, 12.0, None],
                          pd.Timestamp("2024-03-31"): [None, None, None]},
                         index=["Total Revenue", "Net Income", "Other"])
    out = fundamentals._statement(frame, {"revenue": ["Total Revenue"], "net_income": ["Net Income"]}, 5)
    assert out["periods"] == ["2025-03-31", "2026-03-31"]       # oldest first, empty period dropped
    assert out["rows"]["revenue"] == [100.0, 120.0]
    stats = fundamentals.normalise_stats({"dividendYield": 1.69, "debtToEquity": 33.8, "returnOnEquity": 0.15,
                                          "trailingPE": float("nan")})
    assert stats["dividend_yield"] == pytest.approx(0.0169) and stats["debt_to_equity"] == pytest.approx(0.338)
    assert fundamentals.normalise_stats({"dividendYield": 0.11})["dividend_yield"] == pytest.approx(0.0011)
    assert stats["pe"] is None and stats["roe"] == 0.15


# ------------------------------------------------------------------ indices

def test_parse_index_file():
    csv = (b"Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,Closing Index Value,"
           b"Points Change,Change(%),Volume,Turnover (Rs. Cr.),P/E,P/B,Div Yield\n"
           b"Nifty 50,23-11-2026,25929.15,25992.6,25343.85,25349.65,-450.95,-1.75,1,2,21.5,3.4,1.2\n"
           b"India VIX,23-11-2026,12,13,11,12.5,0.5,4.1,-,-,-,-,-\n")
    frame = indices.parse_index_file(csv, pd.Timestamp("2026-11-23"))
    assert list(frame["index"]) == ["Nifty 50", "India VIX"]
    assert frame.loc[0, "close"] == pytest.approx(25349.65) and pd.isna(frame.loc[1, "pe"])


# ------------------------------------------------------------------ news

UNIVERSE = [
    {"symbol": "SBIN", "name": "State Bank of India"}, {"symbol": "SBILIFE", "name": "SBI Life Insurance Company"},
    {"symbol": "LT", "name": "Larsen & Toubro"}, {"symbol": "M&M", "name": "Mahindra & Mahindra"},
    {"symbol": "INDIANB", "name": "Indian Bank"}, {"symbol": "BANKINDIA", "name": "Bank of India"},
    {"symbol": "TITAN", "name": "Titan Company"}, {"symbol": "BSE", "name": "BSE"},
]


def test_name_aliases_skip_dangling_connectors():
    assert "Bank of" not in name_aliases("Bank of India")
    assert "Titan" in name_aliases("Titan Company")
    assert "SBI Life" in name_aliases("SBI Life Insurance Company")


def test_company_matcher():
    m = CompanyMatcher(UNIVERSE)
    assert m.match("M&M and L&T gain; SBI Life slips") == ["M&M", "LT", "SBILIFE"]
    assert m.match("South Indian Bank rallies") == []                     # decoy
    assert m.match("Indian Bank Q2 profit") == ["INDIANB"]
    assert m.match("SBIN hits record", "State Bank of India in focus") == ["SBIN"]
    assert m.match("BSE Sensex falls 400 points") == []                    # stoplisted symbol
    assert m.match("titan company") == []                                  # case-sensitive


def test_text_helpers():
    assert clean_text("<p>Market fails to hold on to day#39;s gains &amp; ends lower</p>") == \
        "Market fails to hold on to day's gains & ends lower"
    assert article_id("https://x.com/a/b/?utm_source=rss&id=3") == article_id("https://X.com/a/b?id=3")
    assert "results" in tag_events("Tata Steel Q2 results: net profit jumps 40%")
    assert "orders" in tag_events("L&T bags order worth 5,000 crore")
    assert tag_events("Markets end flat") == []


def _rss(items):
    body = "".join(f"<item><title>{t}</title><link>{u}</link><description>{d}</description>"
                   f"<pubDate>{p}</pubDate></item>" for t, u, d, p in items)
    return f'<?xml version="1.0"?><rss version="2.0"><channel><title>x</title>{body}</channel></rss>'.encode()


def test_parse_feed_filters():
    now = datetime(2026, 11, 24, 12, tzinfo=timezone.utc)
    fresh = "Mon, 23 Nov 2026 10:00:00 +0530"
    old = "Mon, 02 Nov 2025 10:00:00 +0530"
    content = _rss([
        ("L&amp;T bags big order", "https://a.com/1", "&lt;b&gt;Order&lt;/b&gt; worth 500 cr", fresh),
        ("Sensex ends higher", "https://a.com/2", "Sensex ends higher", fresh),
        ("TCS Share Price Highlights: TCS Stock Price History", "https://a.com/3", "", fresh),
        ("Titan Company Q2 results", "https://a.com/4", "", old),
    ])
    m = CompanyMatcher(UNIVERSE)
    market = parse_feed(content, Feed("f", "Src", "u", True), m, now)
    assert [a["url"] for a in market] == ["https://a.com/1", "https://a.com/2"]
    assert market[0]["symbols"] == ["LT"] and market[0]["summary"] == "Order worth 500 cr"
    assert market[1]["scope"] == "market" and market[1]["summary"] == ""   # summary equal to title dropped
    companies = parse_feed(content, Feed("f", "Src", "u", False), m, now)
    assert [a["url"] for a in companies] == ["https://a.com/1"]


# ------------------------------------------------------------------ API

class _FakeCursor(list):
    def sort(self, key, direction):
        return _FakeCursor(sorted(self, key=lambda d: d[key], reverse=direction < 0))

    def skip(self, n):
        return _FakeCursor(self[n:])

    def limit(self, n):
        return _FakeCursor(self[:n])


class _FakeNews:
    def __init__(self, docs):
        self.docs = docs

    def _match(self, query):
        out = []
        for d in self.docs:
            ok = True
            for k, v in query.items():
                if isinstance(v, dict) and "$in" in v:
                    have = d.get(k, [])
                    ok &= bool(set(have if isinstance(have, list) else [have]) & set(v["$in"]))
                elif isinstance(v, dict) and "$regex" in v:
                    ok &= re.search(v["$regex"], d.get(k, ""), re.IGNORECASE) is not None
                elif isinstance(v, dict) and "$gte" in v:
                    ok &= d[k] >= v["$gte"]
                elif isinstance(d.get(k), list):
                    ok &= v in d[k]
                else:
                    ok &= d.get(k) == v
            if ok:
                out.append(d)
        return out

    def count_documents(self, query):
        return len(self._match(query))

    def find(self, query, projection=None):
        return _FakeCursor(self._match(query))

    def find_one(self, query):
        found = self._match(query)
        return found[0] if found else None


@pytest.fixture()
def api_client(market_dirs, monkeypatch):
    import src.market.api as api

    frames = prices.build_price_store(["ALPHA", "BETA", "EXTRA"], start="2024-01-01")
    snapshot.build_snapshot(frames)
    api._snapshot_cache.clear()
    now = datetime.now(timezone.utc).replace(tzinfo=None)   # stored as naive UTC, like the collector
    docs =[{"_id": f"id{i}", "title": f"t{i}", "url": f"u{i}", "source": "S", "published_at": now - timedelta(hours=i),
             "symbols": ["ALPHA"] if i % 2 else [], "scope": "stock" if i % 2 else "market",
             "events": ["results"] if i == 1 else [], "label": "positive" if i < 3 else "negative", "score": 0.9}
            for i in range(6)]
    monkeypatch.setitem(api._news_coll, "coll", _FakeNews(docs))
    app = Flask(__name__)
    app.register_blueprint(api.bp)
    return app.test_client()


def test_snapshot_endpoint_gzip_and_etag(api_client):
    res = api_client.get("/api/market/snapshot", headers={"Accept-Encoding": "gzip"})
    assert res.status_code == 200 and res.headers["Content-Encoding"] == "gzip"
    body = json.loads(gzip.decompress(res.data))
    assert body["meta"]["stocks"] == 3
    again = api_client.get("/api/market/snapshot", headers={"If-None-Match": res.headers["ETag"]})
    assert again.status_code == 304
    plain = api_client.get("/api/market/snapshot")
    assert plain.get_json()["meta"]["stocks"] == 3


def test_stock_and_price_endpoints(api_client):
    one = api_client.get("/api/market/stock/alpha.ns").get_json()
    assert one["data"]["symbol"] == "ALPHA" and one["meta"]["has_prices"] and len(one["meta"]["corporate_actions"]) == 1
    assert one["meta"]["fo"] is None                                   # not an F&O stock
    fo = api_client.get("/api/market/stock/BETA").get_json()["meta"]["fo"]
    assert fo["fut_oi"] == 9 and fo["fut_oi_chg_5d"] == 0 and fo["pcr"] == pytest.approx(0.8)
    assert fo["reading_5d"] in ("Long build-up", "Short covering")
    assert api_client.get("/api/market/stock/NOPE").status_code == 404
    bars = api_client.get("/api/market/stock/ALPHA/prices?range=3M").get_json()
    assert len(bars["t"]) == len(bars["c"]) and 55 < len(bars["t"]) < 70 and bars["oi"] is None
    full = api_client.get("/api/market/stock/BETA/prices?range=MAX").get_json()
    assert len(full["t"]) == len(pd.bdate_range("2024-01-01", "2025-06-30")) and full["oi"]
    assert api_client.get("/api/market/stock/ALPHA/prices?range=2W").status_code == 400
    assert api_client.get("/api/market/stock/ALPHA/fundamentals").status_code == 404


def test_news_endpoint_filters(api_client):
    body = api_client.get("/api/market/news?limit=4").get_json()
    assert body["meta"]["total"] == 6 and len(body["data"]) == 4 and body["data"][0]["id"] == "id0"
    assert api_client.get("/api/market/news?symbol=alpha").get_json()["meta"]["total"] == 3
    assert api_client.get("/api/market/news?event=results").get_json()["data"][0]["id"] == "id1"
    assert api_client.get("/api/market/news?sentiment=negative").get_json()["meta"]["total"] == 3
    assert api_client.get("/api/market/news?event=gossip").status_code == 400
