"""
Read-only Flask endpoints for site-wide market data (blueprint, /api/market).

  GET /api/market/snapshot                     every stock + breadth/indices/sectors (gzipped, ETag)
  GET /api/market/stock/<symbol>               one stock's snapshot row, profile, corporate actions, F&O summary
  GET /api/market/stock/<symbol>/prices        daily bars, ?range=1M|3M|6M|1Y|3Y|5Y|MAX (columnar)
  GET /api/market/stock/<symbol>/fundamentals  cached Yahoo Finance fundamentals
  GET /api/market/indices                      index closes, ?names=Nifty 50,Nifty Bank&range=1Y
  GET /api/market/news                         market news, ?symbol=&scope=&event=&sentiment=&source=&q=&days=&page=&limit=
                                               &group=story groups coverage of one story and adds facet counts
  GET /api/market/news/<id>                    one article and the other coverage of its story
  GET /api/market/news/<id>/read               the article text, read live from the publisher (never stored)
  GET /api/market/calendar                     board meetings (results, dividends...) ?from=&to=&kind=&symbols=
  GET /api/market/status                       freshness of every dataset
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import math
import re
from datetime import date, datetime, timedelta

import pandas as pd
from flask import Blueprint, Response, jsonify, request

from src.http_utils import gzip_json
from src.market import fundamentals, indices, prices, snapshot

logger = logging.getLogger(__name__)
from src.market.news_feeds import COLLECTION as NEWS_COLLECTION, EVENT_LABELS

bp = Blueprint("market", __name__, url_prefix="/api/market")

RANGES = {"1M": 31, "3M": 92, "6M": 183, "1Y": 366, "3Y": 3 * 366, "5Y": 5 * 366, "MAX": None}
NEWS_EVENTS = set(EVENT_LABELS)
STORY_SCAN_LIMIT = 5000   # articles read per grouped request (the collection keeps 21 days, ~3,000 articles)
_snapshot_cache: dict = {}


def normalise_symbol(raw: str) -> str:
    sym = (raw or "").strip().upper()
    return sym[:-3] if sym.endswith(".NS") else sym


def _clean(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {k: _clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clean(v) for v in value]
    return value


bp.after_request(gzip_json)


def _load_snapshot_bytes() -> tuple[bytes, bytes, str] | None:
    """(raw json, gzipped json, etag), cached in memory until the files change."""
    if not snapshot.SNAPSHOT_PATH.exists():
        return None
    mtime = snapshot.SNAPSHOT_PATH.stat().st_mtime_ns
    if _snapshot_cache.get("mtime") != mtime:
        raw = snapshot.SNAPSHOT_PATH.read_bytes()
        gz = snapshot.SNAPSHOT_GZ_PATH.read_bytes() if snapshot.SNAPSHOT_GZ_PATH.exists() else gzip.compress(raw)
        _snapshot_cache.update(mtime=mtime, raw=raw, gz=gz, etag='"' + hashlib.sha1(raw).hexdigest()[:20] + '"',
                               parsed=None)
    return _snapshot_cache["raw"], _snapshot_cache["gz"], _snapshot_cache["etag"]


def _snapshot_dict() -> dict | None:
    loaded = _load_snapshot_bytes()
    if loaded is None:
        return None
    if _snapshot_cache.get("parsed") is None:
        parsed = json.loads(loaded[0])
        parsed["stocks"] = snapshot.from_columnar(parsed["stocks"])
        parsed["_by_symbol"] = {row["symbol"]: row for row in parsed["stocks"]}
        _snapshot_cache["parsed"] = parsed
    return _snapshot_cache["parsed"]


@bp.get("/snapshot")
def get_snapshot():
    loaded = _load_snapshot_bytes()
    if loaded is None:
        return jsonify({"error": "The market snapshot has not been built yet. Run: python scripts/market.py nightly"}), 503
    raw, gz, etag = loaded
    if request.headers.get("If-None-Match") == etag:
        resp = Response(status=304)
    elif "gzip" in request.headers.get("Accept-Encoding", "").lower():
        resp = Response(gz, mimetype="application/json")
        resp.headers["Content-Encoding"] = "gzip"
    else:
        resp = Response(raw, mimetype="application/json")
    resp.headers["ETag"] = etag
    resp.headers["Cache-Control"] = "no-cache"   # always revalidate; a 304 costs nothing
    resp.headers.add("Vary", "Accept-Encoding")
    return resp


@bp.get("/stock/<path:symbol>")
def get_stock(symbol):
    sym = normalise_symbol(symbol)
    snap = _snapshot_dict()
    row = (snap or {}).get("_by_symbol", {}).get(sym)
    if row is None and not prices.has_symbol(sym):
        return jsonify({"error": f"{sym} is not in the site's universe (Nifty 500 + stocks with calls)"}), 404
    fund = fundamentals.load_fundamentals(sym)
    return jsonify(_clean({
        "data": row or {"symbol": sym},
        "meta": {
            "has_prices": prices.has_symbol(sym),
            "has_fundamentals": fund is not None,
            "fundamentals_fetched_at": fund.get("fetched_at") if fund else None,
            "profile": (fund or {}).get("profile"),
            "corporate_actions": prices.load_events(sym),
            "fo": fo_summary(prices.load_prices(sym).iloc[-30:]),
            "pledges": _pledges(sym),
            "data_through": (snap or {}).get("meta", {}).get("data_through"),
        },
    }))


def _pledges(sym: str) -> dict | None:
    """Promoter pledge activity in the last 90 sessions (a fact shown on the stock page; not used by the calls)."""
    from src.market.pledges import pledge_summary

    try:
        return pledge_summary(sym)
    except Exception:  # noqa: BLE001 - an unreadable pledge file must not break the stock page
        logger.exception("pledge summary failed for %s", sym)
        return None


def fo_summary(bars: pd.DataFrame) -> dict | None:
    """Futures open interest (all expiries) and the options put-call ratio, latest and versus 5 sessions earlier."""
    if bars.empty or "fut_oi" not in bars or bars["fut_oi"].iloc[-5:].isna().all():
        return None
    fo = bars[["close", "fut_oi", "call_oi", "put_oi"]].dropna(subset=["fut_oi"])
    last = fo.iloc[-1]
    prev = fo.iloc[-6] if len(fo) > 5 else fo.iloc[0]

    def pcr(row):
        return float(row["put_oi"] / row["call_oi"]) if row["call_oi"] and pd.notna(row["put_oi"]) else None

    oi_chg = float(last["fut_oi"] / prev["fut_oi"] - 1) if prev["fut_oi"] else None
    px_chg = float(last["close"] / prev["close"] - 1) if prev["close"] else None
    # The classic price/OI reading over the last week (a description, not a call).
    build = None
    if oi_chg is not None and px_chg is not None:
        build = {(True, True): "Long build-up", (False, True): "Short build-up",
                 (True, False): "Short covering", (False, False): "Long unwinding"}[(px_chg >= 0, oi_chg >= 0)]
    return {"date": fo.index[-1].strftime("%Y-%m-%d"), "fut_oi": float(last["fut_oi"]), "fut_oi_chg_5d": oi_chg,
            "price_chg_5d": px_chg, "pcr": pcr(last), "pcr_5d_ago": pcr(prev), "reading_5d": build}


@bp.get("/stock/<path:symbol>/prices")
def get_prices(symbol):
    sym = normalise_symbol(symbol)
    rng = request.args.get("range", "1Y").upper()
    if rng not in RANGES:
        return jsonify({"error": f"range must be one of {', '.join(RANGES)}"}), 400
    bars = prices.load_prices(sym)
    if bars.empty:
        return jsonify({"error": f"No price history for {sym}"}), 404
    if RANGES[rng] is not None:
        bars = bars[bars.index >= bars.index[-1] - pd.Timedelta(days=RANGES[rng])]
    # Columnar arrays keep a 10-year series small: one key per field instead of per bar.
    def col(name, digits):
        if name not in bars:
            return None
        return [None if pd.isna(v) else round(float(v), digits) for v in bars[name].to_numpy()]

    events = [e for e in prices.load_events(sym) if pd.Timestamp(e["date"]) >= bars.index[0]]
    return jsonify({
        "symbol": sym, "range": rng, "adjusted": True,
        "t": [d.strftime("%Y-%m-%d") for d in bars.index],
        "o": col("open", 2), "h": col("high", 2), "l": col("low", 2), "c": col("close", 2),
        "v": col("volume", 0), "d": col("deliv_per", 2),
        "oi": col("fut_oi", 0) if bars["fut_oi"].notna().any() else None,
        "events": events,
    })


@bp.get("/stock/<path:symbol>/fundamentals")
def get_fundamentals(symbol):
    sym = normalise_symbol(symbol)
    data = fundamentals.load_fundamentals(sym)
    if data is None:
        return jsonify({"error": f"No fundamentals cached for {sym} yet"}), 404
    return jsonify(_clean(data))


@bp.get("/indices")
def get_indices():
    names = [n.strip() for n in request.args.get("names", "").split(",") if n.strip()] or indices.KEY_INDICES
    rng = request.args.get("range", "1Y").upper()
    if rng not in RANGES:
        return jsonify({"error": f"range must be one of {', '.join(RANGES)}"}), 400
    start = None if RANGES[rng] is None else pd.Timestamp.now().normalize() - pd.Timedelta(days=RANGES[rng])
    frame = indices.load_indices(names, start=start)
    out = []
    for name in names:
        g = frame[frame["index"] == name]
        if g.empty:
            continue
        out.append({"name": name, "t": [d.strftime("%Y-%m-%d") for d in g["date"]],
                    "c": [None if pd.isna(v) else round(float(v), 2) for v in g["close"]],
                    "pe": None if g["pe"].isna().all() else _clean(float(g["pe"].iloc[-1]))})
    return jsonify({"data": out, "available": indices.available_indices() if request.args.get("list") else None})


_news_coll = {}


def _news_collection():
    if "coll" not in _news_coll:
        from src.market.news_feeds import _collection

        _news_coll["coll"] = _collection()
    return _news_coll["coll"]


def _news_doc(doc) -> dict:
    published = doc.get("published_at")
    return {
        "id": str(doc["_id"]), "title": doc.get("title"), "summary": doc.get("summary") or "",
        "url": doc.get("url"), "source": doc.get("source"), "image": doc.get("image"),
        "published_at": published.isoformat() + "Z" if isinstance(published, datetime) else None,
        "symbols": doc.get("symbols", []), "scope": doc.get("scope"), "events": doc.get("events", []),
        "sentiment": (doc.get("label") or "unscored").upper(), "sentiment_score": doc.get("score"),
    }


def _news_query(args) -> tuple[dict, str | None]:
    """Mongo filter from the request (everything except the event tag, which is applied after facet counts)."""
    query: dict = {}
    if args.get("symbol"):
        query["symbols"] = {"$in": [normalise_symbol(s) for s in args["symbol"].split(",") if s.strip()]}
    if args.get("scope") in ("stock", "market"):
        query["scope"] = args["scope"]
    sentiment = args.get("sentiment", "").lower()
    if sentiment:
        if sentiment not in ("positive", "neutral", "negative"):
            return {}, "sentiment must be positive, neutral or negative"
        query["label"] = sentiment
    if args.get("source"):
        query["source"] = {"$in": [s.strip() for s in args["source"].split(",") if s.strip()]}
    if args.get("q", "").strip():
        query["title"] = {"$regex": re.escape(args["q"].strip()[:80]), "$options": "i"}
    days = args.get("days")
    if days:
        try:
            query["published_at"] = {"$gte": datetime.utcnow() - timedelta(days=int(days))}
        except ValueError:
            return {}, "days must be a number"
    return query, None


def _page_args(args) -> tuple[int, int]:
    return max(1, int(args.get("page", 1))), min(100, max(1, int(args.get("limit", 30))))


@bp.get("/news")
def get_news():
    try:
        page, limit = _page_args(request.args)
    except ValueError:
        return jsonify({"error": "page and limit must be numbers"}), 400
    query, problem = _news_query(request.args)
    if problem:
        return jsonify({"error": problem}), 400
    event = request.args.get("event")
    if event and event not in NEWS_EVENTS:
        return jsonify({"error": f"event must be one of {', '.join(sorted(NEWS_EVENTS))}"}), 400
    try:
        coll = _news_collection()
        if request.args.get("group") == "story":
            return jsonify(_story_page(coll, query, event, page, limit))
        if event:
            query["events"] = event
        total = coll.count_documents(query)
        docs = coll.find(query).sort("published_at", -1).skip((page - 1) * limit).limit(limit)
        data = [_news_doc(d) for d in docs]
    except Exception as ex:
        return jsonify({"error": f"News database unavailable: {type(ex).__name__}"}), 503
    return jsonify({"data": data, "meta": {"page": page, "limit": limit, "total": total,
                                           "total_pages": math.ceil(total / limit) if total else 0}})


_STORY_FIELDS = {"title": 1, "summary": 1, "url": 1, "source": 1, "image": 1, "published_at": 1, "symbols": 1,
                 "scope": 1, "events": 1, "label": 1, "score": 1, "story": 1}


def _story_page(coll, query: dict, event: str | None, page: int, limit: int) -> dict:
    """Stories (one entry per group of articles covering the same news), newest first, with facet counts."""
    matched = list(coll.find(query, _STORY_FIELDS).sort("published_at", -1).limit(STORY_SCAN_LIMIT))
    facets = {"events": {}, "sources": {}}
    for doc in matched:
        for ev in doc.get("events", []):
            facets["events"][ev] = facets["events"].get(ev, 0) + 1
        facets["sources"][doc.get("source")] = facets["sources"].get(doc.get("source"), 0) + 1
    if event:
        matched = [d for d in matched if event in d.get("events", [])]
    order, groups = [], {}
    for doc in matched:
        key = doc.get("story") or doc["_id"]
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(doc)
    total = len(order)
    page_keys = order[(page - 1) * limit: page * limit]
    # The rest of each story's coverage, even articles the filters left out (another source, no symbol match).
    siblings: dict = {}
    if page_keys:
        for doc in coll.find({"story": {"$in": page_keys}}, _STORY_FIELDS):
            siblings.setdefault(doc["story"], {})[doc["_id"]] = doc
    data = []
    for key in page_keys:
        docs = {d["_id"]: d for d in groups[key]}
        docs.update({k: v for k, v in siblings.get(key, {}).items() if k not in docs})
        data.append(_story(list(docs.values())))
    return {"data": data, "meta": {"page": page, "limit": limit, "total": total, "articles": len(matched),
                                   "total_pages": math.ceil(total / limit) if total else 0, "facets": facets,
                                   "event_labels": EVENT_LABELS}}


def _coverage(doc) -> dict:
    return {"id": str(doc["_id"]), "title": doc.get("title"), "source": doc.get("source"), "url": doc.get("url"),
            "published_at": _iso(doc.get("published_at"))}


def _story(docs: list) -> dict:
    """The lead article (the first to report it, preferring one with a summary) plus the other coverage."""
    docs = sorted(docs, key=lambda d: d.get("published_at") or datetime.min)
    lead = next((d for d in docs if d.get("summary")), docs[0])
    item = _news_doc(lead)
    item["symbols"] = list(dict.fromkeys(s for d in docs for s in d.get("symbols", [])))
    item["events"] = list(dict.fromkeys(e for d in docs for e in d.get("events", [])))
    item["updated_at"] = max(_iso(d.get("published_at")) or "" for d in docs) or None
    item["coverage"] = [_coverage(d) for d in docs if d is not lead]
    item["sources"] = list(dict.fromkeys(d.get("source") for d in docs))
    return item


def _iso(value):
    return value.isoformat() + "Z" if isinstance(value, datetime) else None


@bp.get("/news/<article_id>")
def get_news_article(article_id):
    try:
        coll = _news_collection()
        doc = coll.find_one({"_id": article_id})
        if doc is None:
            return jsonify({"error": "Article not found (articles are kept for 21 days)"}), 404
        story = list(coll.find({"story": doc["story"]})) if doc.get("story") else [doc]
    except Exception as ex:
        return jsonify({"error": f"News database unavailable: {type(ex).__name__}"}), 503
    item = _news_doc(doc)
    story.sort(key=lambda d: d.get("published_at") or datetime.min)
    item["coverage"] = [_coverage(d) for d in story if d["_id"] != doc["_id"]]
    return jsonify({"data": item})


@bp.get("/news/<article_id>/read")
def read_news_article(article_id):
    from src.market.article_reader import read_article

    try:
        doc = _news_collection().find_one({"_id": article_id})
    except Exception as ex:
        return jsonify({"error": f"News database unavailable: {type(ex).__name__}"}), 503
    if doc is None:
        return jsonify({"error": "Article not found (articles are kept for 21 days)"}), 404
    return jsonify({"data": read_article(_news_doc(doc))})


@bp.get("/calendar")
def get_calendar():
    from src.market.events_calendar import KIND_LABELS, load_calendar, next_results

    today = date.today()
    try:
        start = date.fromisoformat(request.args["from"]) if request.args.get("from") else today - timedelta(days=30)
        end = date.fromisoformat(request.args["to"]) if request.args.get("to") else today + timedelta(days=90)
    except ValueError:
        return jsonify({"error": "from and to must be dates (YYYY-MM-DD)"}), 400
    kind = request.args.get("kind")
    if kind and kind not in KIND_LABELS:
        return jsonify({"error": f"kind must be one of {', '.join(KIND_LABELS)}"}), 400
    symbols = {normalise_symbol(s) for s in request.args.get("symbols", "").split(",") if s.strip()}
    cal = load_calendar()
    events = cal.get("events", [])
    upcoming = next_results(events, today)
    picked = [e for e in events if start.isoformat() <= e["date"] <= end.isoformat()
              and (not kind or kind in e["kinds"]) and (not symbols or e["symbol"] in symbols)]
    if symbols:
        upcoming = {s: v for s, v in upcoming.items() if s in symbols}
    return jsonify({"data": picked, "next": upcoming,
                    "meta": {**(cal.get("meta") or {}), "today": today.isoformat(), "from": start.isoformat(),
                             "to": end.isoformat(), "kind_labels": KIND_LABELS}})


@bp.get("/status")
def get_status():
    snap = _snapshot_dict()
    fund_files = list(fundamentals.FUND_DIR.glob("*.json")) if fundamentals.FUND_DIR.exists() else []
    return jsonify(_clean({
        "snapshot": (snap or {}).get("meta"),
        "prices": prices.manifest(),
        "fundamentals": {"stocks": len(fund_files),
                         "oldest": min((f.stat().st_mtime for f in fund_files), default=None),
                         "newest": max((f.stat().st_mtime for f in fund_files), default=None)},
        "indices": {"available": len(indices.available_indices())},
    }))
