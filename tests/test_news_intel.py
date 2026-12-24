"""News intelligence (UI phase 4): headline event tags, same-story grouping, the article reader,
the results calendar and their API endpoints. No network."""

import json
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from src.market import article_reader, events_calendar, prices
from src.market.news_feeds import group_stories, story_similarity, story_tokens, tag_events
from tests.test_market import _FakeNews, api_client, market_dirs  # noqa: F401  (pytest fixtures)


# ------------------------------------------------------------------ event tags

@pytest.mark.parametrize("title, expected", [
    ("Siemens Energy jumps 9% as Sept qtr PAT rises 81%; ₹12 dividend declared", {"results", "corporate_action"}),
    ("Broker’s Call: Anthem Biosciences (Buy)", {"ratings"}),
    ("Wipro secures over $500 million contract from energy major BP", {"orders"}),
    ("Carlyle pares 7.4% stake in Piramal Pharma for over Rs 2,211 crore", {"deals"}),
    ("Crystal Crop Protection lists at 3% premium after 17-times IPO subscription", {"ipo"}),
    ("Adani firms plan public bond sale to raise at least Rs 2,000 crore", {"fundraise"}),
    ("Hindalco reappoints Satish Pai as MD, names Hemant Sikka as deputy", {"management"}),
    ("SC refuses I-T Dept's bid to reopen decades-old tax case", {"regulatory"}),
    ("TVS Motor to invest ₹2,000 crore in Tamil Nadu", {"expansion"}),
    ("Tata Steel Q2 results: net profit jumps 40%", {"results"}),
    ("Sensex, Nifty gain at open as IT stocks outperform, NBFCs fall", set()),     # not a broker view
    ("Markets end flat; airbags maker in focus", set()),                         # 'bags' inside a word
])
def test_event_tags_from_headline(title, expected):
    assert set(tag_events(title)) == expected


def test_event_tags_ignore_summary():
    # A market wrap whose summary mentions "earnings" is not a results story.
    assert tag_events("Nifty surges 12% in November", "BSE, Eternal, Trent among top gainers on earnings hopes") == []


# ------------------------------------------------------------------ same-story grouping

def _art(i, title, hours, symbols=()):
    return {"_id": f"a{i}", "title": title, "published_at": datetime(2026, 11, 26) + timedelta(hours=hours),
            "symbols": list(symbols)}


def test_group_stories_merges_coverage_and_keeps_wraps_apart():
    docs = [
        _art(1, "Uber appoints former Zomato CEO Rakesh Ranjan as India, South Asia head", 0, ["ETERNAL"]),
        _art(2, "Who is Rakesh Ranjan? Uber appoints ex-Zomato food delivery CEO to lead India and South Asia", 1, ["ETERNAL"]),
        _art(3, "Uber appoints former Zomato food delivery CEO Rakesh Ranjan to lead India operations", 3, ["ETERNAL"]),
        _art(4, "Rupee falls 20 paise to 92.40 against US dollar in early trade", 2),
        _art(5, "Rupee jumps 23 paise to 92.62 against US dollar in early trade", 20),
        _art(6, "Uber appoints former Zomato CEO Rakesh Ranjan as India head", 60, ["ETERNAL"]),   # outside 36 h
        _art(7, "Sensex ends 390 points up; realty, IT shine", 4),
        _art(8, "Cipla gets USFDA nod for generic asthma inhaler", 5, ["CIPLA"]),
    ]
    stories = group_stories(docs)
    assert stories["a1"] == stories["a2"] == stories["a3"] == "a1"           # the first article names the story
    assert stories["a4"] != stories["a5"]                                  # different numbers, different wraps
    assert stories["a6"] == "a6" and stories["a7"] == "a7" and stories["a8"] == "a8"


def test_story_similarity_number_rule():
    a = story_tokens("Rupee falls 20 paise to 92.40 against US dollar")
    b = story_tokens("Rupee falls 20 paise to 92.40 against US dollar")
    c = story_tokens("Rupee falls 24 paise to 92.44 against US dollar")
    assert story_similarity(a, b, {}) == pytest.approx(1.0)
    assert story_similarity(a, c, {}) < story_similarity(a, b, {}) * 0.8
    assert "$TCS" in story_tokens("x", ["TCS"]) and "share" not in story_tokens("TCS shares rise")


# ------------------------------------------------------------------ article reader

def _page(body_html, ld=None):
    script = f'<script type="application/ld+json">{json.dumps(ld)}</script>' if ld else ""
    related = "Related headline that is long enough to count as a paragraph. " * 3
    return (f"<html><head>{script}</head><body><nav>Home Markets</nav>{body_html}"
            f"<div class='related-stories'><p>{related}</p></div></body></html>").encode()


PARA = ("The company reported a strong quarter with revenue rising on the back of new orders and better margins "
        "across its main businesses, the management said in a statement on Thursday. ")


def test_reader_uses_page_paragraphs_and_skips_boxes():
    body = "".join(f"<p>{PARA}Point {i}.</p>" for i in range(5))
    page = _page(f"<article>{body}<p>Also Read: something else entirely different here</p></article>")
    out = article_reader.extract_article(page, "https://www.livemint.com/x")
    assert out["status"] == "ok" and len(out["paragraphs"]) == 5 and out["headings"] == []
    assert not any("Related headline" in p or p.startswith("Also Read") for p in out["paragraphs"])


def test_reader_respects_paywall_and_splits_jsonld_body():
    ld = {"@type": "NewsArticle", "isAccessibleForFree": False, "articleBody": PARA * 6, "author": {"name": "A B"}}
    out = article_reader.extract_article(_page("<p>teaser</p>", ld), "https://www.thehindubusinessline.com/x")
    assert out["status"] == "paywalled" and out["paragraphs"] == [] and out["author"] == "A B"
    # Body built in JavaScript: only the JSON-LD copy has the text, paragraphs glued with &nbsp; or nothing.
    body = "".join(f"Paragraph {i} opens here. {PARA.strip()}" + ("&nbsp;" if i % 2 else "") for i in range(5))
    body += "Second paragraph starts here and runs on. " + PARA
    out = article_reader.extract_article(_page("<div id='app'></div>", {"@type": "NewsArticle", "articleBody": body}),
                                         "https://www.business-standard.com/x")
    assert out["status"] == "ok" and len(out["paragraphs"]) >= 4
    assert any(p.startswith("Second paragraph") for p in out["paragraphs"])


def test_reader_short_page_is_unavailable():
    out = article_reader.extract_article(_page("<p>Photo: the new car at the launch event in Delhi today.</p>"), "https://x/y")
    assert out["status"] == "unavailable"


def test_reader_slideshow_keeps_headings():
    slides = "".join(f"<section class='slides'><div class='head'><h2>Stock {i}</h2></div>"
                     f"<div class='s_des'><p>Slide {i}: {PARA}</p></div></section>" for i in range(4))
    out = article_reader.extract_article(_page(f"<section class='pkg'>{slides}</section>"), "https://x/y")
    assert out["status"] == "ok"
    assert [out["paragraphs"][i] for i in out["headings"]] == ["Stock 0", "Stock 1", "Stock 2", "Stock 3"]


def test_reader_guards(monkeypatch):
    assert article_reader.host_allowed("https://economictimes.indiatimes.com/a")
    assert not article_reader.host_allowed("https://evil.example.com/economictimes.indiatimes.com")
    assert not article_reader.host_allowed("file:///etc/passwd")
    art = {"id": "x1", "url": "https://www.livemint.com/a", "source": "Mint", "title": "T", "summary": "S"}
    monkeypatch.setenv("NEWS_READER", "summary")
    assert article_reader.read_article(art)["status"] == "summary_only"
    monkeypatch.setenv("NEWS_READER", "full")
    calls = []

    def fake_fetch(url):
        calls.append(url)
        raise ValueError("page too large")

    monkeypatch.setattr(article_reader, "fetch_page", fake_fetch)
    monkeypatch.setattr(article_reader, "_cache", article_reader.ReaderCache())
    out = article_reader.read_article(art)
    assert out["status"] == "unavailable" and out["summary"] == "S" and out["reason"] == "page too large"
    assert article_reader.read_article({**art, "url": "https://example.com/a"})["status"] == "unavailable"
    assert calls == ["https://www.livemint.com/a"]            # never fetched the other host


def test_reader_cache_expires():
    cache = article_reader.ReaderCache(size=2, seconds=60)
    cache.put("a", 1)
    cache.put("b", 2)
    cache.put("c", 3)
    assert cache.get("a") is None and cache.get("c") == 3
    cache.seconds = -1
    assert cache.get("c") is None


# ------------------------------------------------------------------ results calendar

def test_results_dates_and_estimates():
    assert events_calendar.quarter_end_before(date(2026, 11, 12)) == date(2026, 9, 30)
    assert events_calendar.quarter_end_before(date(2026, 1, 20)) == date(2025, 12, 31)
    assert events_calendar.results_deadline(date(2026, 12, 31)) == date(2027, 2, 14)
    assert events_calendar.results_deadline(date(2027, 3, 31)) == date(2027, 5, 30)    # annual results: 60 days
    assert events_calendar.quarter_label(date(2026, 12, 31)) == "Q3 FY27"
    assert events_calendar.quarter_label(date(2027, 3, 31)) == "Q4 FY27"
    est = events_calendar.estimate_next(date(2026, 11, 12))
    assert est == {"quarter_end": "2026-12-31", "deadline": "2027-02-14", "estimate": "2027-02-11"}
    assert events_calendar.estimate_next(date(2026, 11, 28))["estimate"] == "2027-02-14"   # capped at the deadline
    assert events_calendar.event_kinds("Financial Results/Dividend") == ["results", "dividend"]
    assert events_calendar.event_kinds("Other business matters", "To consider and approve the financial results") == ["results"]
    assert events_calendar.event_kinds("Other business matters") == ["other"]


def test_normalise_merges_same_day_and_drops_rescheduled():
    rows = [
        {"symbol": "T", "date": "27-Oct-2026", "purpose": "Financial Results", "bm_desc": "To consider results"},
        {"symbol": "T", "date": "07-Nov-2026", "purpose": "Financial Results",
         "bm_desc": "T : 07-Nov-2026 : The Company has informed the Exchange that a Board meeting to be held on "
                    "October 27, 2026 has been re-scheduled. Further, the meeting will consider results"},
        {"symbol": "E", "date": "30-Oct-2026", "purpose": "Financial Results/Dividend", "bm_desc": "results and dividend"},
        {"symbol": "E", "date": "30-Oct-2026", "purpose": "Financial Results", "bm_desc": "results"},
        {"symbol": "X", "date": "30-Oct-2026", "purpose": "Financial Results", "bm_desc": ""},          # not on the site
    ]
    out = events_calendar.normalise(rows, {"T", "E"})
    assert [(e["symbol"], e["date"]) for e in out] == [("T", "2026-11-07"), ("E", "2026-10-30")]
    assert out[1]["purpose"] == "Financial Results/Dividend" and out[1]["kinds"] == ["results", "dividend"]


def test_results_reaction_and_next():
    days = pd.bdate_range("2026-10-01", "2026-10-20")
    closes = pd.Series(np.linspace(100, 119, len(days)), index=days)
    index = pd.Series(np.full(len(days), 1000.0), index=days)
    r = events_calendar.reaction(closes, date(2026, 10, 10), index)     # a Saturday meeting
    assert r["from"] == "2026-10-09" and r["to"] == "2026-10-12" and r["complete"] and r["market"] == 0
    assert r["move"] == pytest.approx(closes["2026-10-12"] / closes["2026-10-09"] - 1, abs=1e-4)
    today_only = events_calendar.reaction(closes, date(2026, 10, 20))
    assert today_only["complete"] is False and today_only["to"] == "2026-10-20"
    events = [
        {"symbol": "A", "date": "2026-08-10", "kinds": ["results"], "purpose": "Financial Results"},
        {"symbol": "A", "date": "2026-11-10", "kinds": ["results"], "purpose": "Financial Results"},
        {"symbol": "B", "date": "2026-11-05", "kinds": ["results"], "purpose": "Financial Results"},
        {"symbol": "B", "date": "2027-01-20", "kinds": ["results", "dividend"], "purpose": "Financial Results/Dividend"},
        {"symbol": "C", "date": "2026-05-15", "kinds": ["results"], "purpose": "Financial Results"},   # missed a quarter
        {"symbol": "D", "date": "2026-12-01", "kinds": ["dividend"], "purpose": "Dividend"},
    ]
    nxt = events_calendar.next_results(events, date(2026, 11, 27))
    assert nxt["A"]["last"] == "2026-11-10" and nxt["A"]["confirmed"] is False and nxt["A"]["quarter"] == "Q3 FY27"
    assert nxt["B"]["date"] == "2027-01-20" and nxt["B"]["confirmed"] is True
    assert nxt["C"]["gap"] and nxt["C"]["date"] >= "2026-11-27"
    assert "D" not in nxt


def test_calendar_refresh_keeps_history(market_dirs, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.setattr(events_calendar, "CALENDAR_PATH", tmp_path / "event_calendar.json")
    monkeypatch.setattr(events_calendar, "_index_closes", lambda name="Nifty 500": pd.Series(dtype=float))
    prices.build_price_store(["ALPHA", "BETA"], start="2024-01-01")
    monkeypatch.setattr("src.market.universe.site_universe",
                        lambda: pd.DataFrame({"symbol": ["ALPHA", "BETA"], "name": ["A", "B"]}))
    rows = [{"symbol": "ALPHA", "date": "15-May-2025", "purpose": "Financial Results", "bm_desc": "Q4"},
            {"symbol": "ZZZ", "date": "16-May-2025", "purpose": "Financial Results", "bm_desc": ""},   # not on the site
            {"symbol": "BETA", "date": "20-Jun-2025", "purpose": "Dividend", "bm_desc": ""}]
    meta = events_calendar.refresh_calendar(today=date(2025, 6, 25), rows=rows)
    stored = events_calendar.load_calendar()["events"]
    assert meta["events"] == 2 and [e["symbol"] for e in stored] == ["ALPHA", "BETA"]
    assert stored[0]["reaction"]["complete"]
    # Months later NSE's window no longer covers May and June: the stored events stay.
    events_calendar.refresh_calendar(today=date(2025, 12, 20), rows=[], past_days=30)
    assert [e["date"] for e in events_calendar.load_calendar()["events"]] == ["2025-05-15", "2025-06-20"]


# ------------------------------------------------------------------ API

def test_story_news_endpoint(api_client, monkeypatch):  # noqa: F811
    import src.market.api as api

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    docs = [
        {"_id": "s1", "story": "s1", "title": "Uber appoints ex-Zomato CEO", "summary": "", "url": "u1", "source": "BS",
         "published_at": now - timedelta(hours=5), "symbols": ["ETERNAL"], "scope": "stock", "events": ["management"]},
        {"_id": "s2", "story": "s1", "title": "Who is Rakesh Ranjan?", "summary": "Profile", "url": "u2", "source": "Mint",
         "published_at": now - timedelta(hours=4), "symbols": [], "scope": "market", "events": []},
        {"_id": "s3", "story": "s3", "title": "L&T bags order", "summary": "x", "url": "u3", "source": "BS",
         "published_at": now - timedelta(hours=1), "symbols": ["LT"], "scope": "stock", "events": ["orders"]},
    ]
    monkeypatch.setitem(api._news_coll, "coll", _FakeNews(docs))
    body = api_client.get("/api/market/news?group=story").get_json()
    assert [s["id"] for s in body["data"]] == ["s3", "s2"]              # newest story first; lead has a summary
    uber = body["data"][1]
    assert uber["sources"] == ["BS", "Mint"] and [c["id"] for c in uber["coverage"]] == ["s1"]
    assert uber["symbols"] == ["ETERNAL"] and uber["events"] == ["management"]
    assert body["meta"]["facets"]["events"] == {"management": 1, "orders": 1}
    # Holdings filter: the story matches through one article and still shows all its coverage.
    held = api_client.get("/api/market/news?group=story&symbol=ETERNAL").get_json()
    assert held["meta"]["total"] == 1 and len(held["data"][0]["coverage"]) == 1
    assert api_client.get("/api/market/news?group=story&event=orders").get_json()["meta"]["total"] == 1
    assert api_client.get("/api/market/news?group=story&q=zomato").get_json()["meta"]["total"] == 1
    one = api_client.get("/api/market/news/s2").get_json()["data"]
    assert [c["id"] for c in one["coverage"]] == ["s1"]
    assert api_client.get("/api/market/news/nope").status_code == 404
    assert api_client.get("/api/market/news/nope/read").status_code == 404


def test_calendar_endpoint(api_client, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.setattr(events_calendar, "CALENDAR_PATH", tmp_path / "cal.json")
    today = date.today()
    soon, past = (today + timedelta(days=5)).isoformat(), (today - timedelta(days=10)).isoformat()
    events_calendar._save({"meta": {"source": "NSE"}, "events": [
        {"symbol": "ALPHA", "date": past, "kinds": ["results"], "purpose": "Financial Results", "desc": ""},
        {"symbol": "BETA", "date": soon, "kinds": ["results", "dividend"], "purpose": "Financial Results/Dividend", "desc": ""},
        {"symbol": "BETA", "date": soon, "kinds": ["fundraise"], "purpose": "Fund Raising", "desc": ""},
    ]})
    body = api_client.get("/api/market/calendar").get_json()
    assert len(body["data"]) == 3 and body["next"]["BETA"]["confirmed"] and not body["next"]["ALPHA"]["confirmed"]
    assert len(api_client.get("/api/market/calendar?kind=results").get_json()["data"]) == 2
    only = api_client.get("/api/market/calendar?symbols=alpha").get_json()
    assert {e["symbol"] for e in only["data"]} == {"ALPHA"} and list(only["next"]) == ["ALPHA"]
    assert api_client.get("/api/market/calendar?kind=party").status_code == 400
    assert api_client.get("/api/market/calendar?from=yesterday").status_code == 400
