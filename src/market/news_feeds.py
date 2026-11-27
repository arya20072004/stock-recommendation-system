"""
Market-wide news for the site: publisher RSS feeds (ET, Business Standard, Mint,
BusinessLine, Business Today, NDTV Profit), each article matched to
the stocks it mentions by company name, tagged with an event type and scored with
FinBERT.

Articles go to their own MongoDB collection, `market_news`, so the production
Nifty 50 model's sentiment inputs (collection `news_articles`) are untouched.
Only the headline, the publisher's own RSS summary and a link are stored; the
full article is read from the publisher's page when the user opens it.
"""

from __future__ import annotations

import hashlib
import html
import logging
import re
import time
from calendar import timegm
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

logger = logging.getLogger(__name__)

COLLECTION = "market_news"
MAX_AGE_DAYS = 21
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) StockIntel-RSS/1.0"


@dataclass(frozen=True)
class Feed:
    name: str
    source: str
    url: str
    keep_unmatched: bool  # keep articles that name no listed company (market-level news)


FEEDS = [
    Feed("et-stocks", "Economic Times", "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms", True),
    Feed("et-markets", "Economic Times", "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms", True),
    Feed("bs-markets", "Business Standard", "https://www.business-standard.com/rss/markets-106.rss", True),
    Feed("bs-companies", "Business Standard", "https://www.business-standard.com/rss/companies-101.rss", False),
    Feed("mint-markets", "Mint", "https://www.livemint.com/rss/markets", True),
    Feed("mint-companies", "Mint", "https://www.livemint.com/rss/companies", False),
    Feed("bl-markets", "BusinessLine", "https://www.thehindubusinessline.com/markets/feeder/default.rss", True),
    Feed("bl-companies", "BusinessLine", "https://www.thehindubusinessline.com/companies/feeder/default.rss", False),
    # Moneycontrol's RSS feeds were tested on 2026-11-24 and only carry items years old; not used.
    Feed("bt-markets", "Business Today", "https://www.businesstoday.in/rssfeeds/?id=225346", False),
    Feed("ndtv-profit", "NDTV Profit", "https://feeds.feedburner.com/ndtvprofit-latest", False),
]

# Short names the press uses that the NSE company name does not contain.
EXTRA_ALIASES = {
    "RELIANCE": ["RIL"], "SBIN": ["SBI"], "LT": ["L&T", "Larsen"], "M&M": ["M&M", "Mahindra and Mahindra"],
    "BHARTIARTL": ["Airtel"], "MARUTI": ["Maruti"], "HINDUNILVR": ["HUL"],
    "KOTAKBANK": ["Kotak Bank", "Kotak Mahindra"], "SUNPHARMA": ["Sun Pharma"], "ULTRACEMCO": ["UltraTech"],
    "NESTLEIND": ["Nestle"], "ADANIPORTS": ["Adani Ports", "APSEZ"], "HCLTECH": ["HCL Tech", "HCLTech"],
    "DRREDDY": ["Dr Reddy's", "Dr Reddy", "Dr. Reddy's", "Dr Reddys"], "APOLLOHOSP": ["Apollo Hospitals", "Apollo Hospital"],
    "DIVISLAB": ["Divi's", "Divis Labs", "Divi's Labs"], "LICI": ["LIC"], "DMART": ["DMart", "D-Mart"],
    "ETERNAL": ["Zomato"], "PAYTM": ["Paytm"], "NYKAA": ["Nykaa"], "ICICIGI": ["ICICI Lombard"],
    "MOTHERSON": ["Motherson"], "HDFCAMC": ["HDFC AMC"], "TMPV": ["Tata Motors PV"], "INDIGO": ["IndiGo", "InterGlobe"],
    "POLICYBZR": ["PB Fintech", "Policybazaar"], "BAJAJHFL": ["Bajaj Housing"], "TATAMOTORS": ["Tata Motors"],
    "HINDALCO": ["Hindalco"], "GRASIM": ["Grasim"], "BRITANNIA": ["Britannia"], "PIDILITIND": ["Pidilite"],
    "ADANIENSOL": ["Adani Energy"], "ADANIENT": ["Adani Ent"], "IDEA": ["Vodafone Idea"],
    "NAUKRI": ["Info Edge", "Naukri"], "SUZLON": ["Suzlon"], "JIOFIN": ["Jio Financial", "Jio Fin"],
}
# Names that contain a listed company's alias but are a different (unlisted) entity: matched, then ignored.
DECOY_ALIASES = ["South Indian Bank", "SBI Mutual Fund", "HDFC Mutual Fund", "ICICI Prudential Mutual Fund",
                 "Kotak Mahindra Mutual Fund", "Tata Sons", "Reliance Jio", "Adani Airport", "Adani Group", "Tata Group",
                 "Bank of America", "Bank of Japan", "Bank of England", "Reserve Bank of India", "State Bank of Pakistan"]
# Symbols that are also common words/abbreviations in market news (never used as an alias on their own).
SYMBOL_STOPLIST = {"BSE", "MCX", "IDEA", "NAM", "PAGE", "ATUL", "GOLD", "IT", "SUN", "INDIA", "BANK", "LIC", "ICICI",
                   "HDFC", "ACE", "ELECON", "KEC", "CAMS", "GPIL", "TI", "NIACL", "GICRE", "MAN"}
# Name-derived aliases that are too generic to trust.
GENERIC_ALIASES = {"Life Insurance", "Coal", "Bharat", "Indian", "Power", "Bank", "Steel", "Oil", "Gas", "Eternal",
                   "Tata", "Adani", "Reliance", "Bajaj", "Mahindra", "Hindustan", "National", "General"}

_TRAILING = [r"\s+Company$", r"\s+Corporation of India$", r"\s+Corporation$", r"\s+Insurance Company$",
             r"\s+Insurance$", r"\s+India$", r"\s+Enterprises$", r"\s+International$"]

# Event tags come from the HEADLINE only. Tested on 2026-11-27: the RSS summary added 67 tags and nearly
# all were wrong ("CEO" in a contract story, "earnings" in a market wrap, "SEBI" in a disclaimer).
# (tag, label, pattern); the order is the order the site shows them in.
EVENT_TYPES = [
    ("results", "Results",
     r"Q[1-4]\s?(FY\s?\d{2,4}\s)?(results?|earnings|nos|numbers|net profit|profit|loss|PAT|revenue|show|review|preview|update)"
     r"|(quarterly|Q[1-4]|Sept?(ember)?[- ]qtr|(June|Sept?(ember)?|Dec(ember)?|March)[- ]quarter|qtr)\b.{0,40}\b(profit|PAT|loss|revenue|earnings|EBITDA|results?|margin)"
     r"|results (preview|review|beat|miss|today|date)|earnings (beat|miss|call|preview|season)"
     r"|(net profit|PAT|profit|revenue|EBITDA) (rises|falls|jumps|drops|surges|slumps|declines|grows|doubles|halves|up|down|soars|plunges|dips)"
     r"|(swings|returns|slips) (back )?(to|into) (profit|loss|the red|the black)|board meeting to (consider|approve) (the )?results"),
    ("orders", "Order win",
     r"orders? (worth|of|from|for|win|wins|book|inflow)|bags?\b|\bwins?\b.{0,40}\b(orders?|contracts?|projects?|tender)"
     r"|secures?\b.{0,40}\b(orders?|contracts?|deal)|contracts? (worth|from|for)|\bLoI\b|letter of (award|intent)|(L1|lowest) bidder"),
    ("ratings", "Broker view",
     r"target price|price target|(hikes?|raises?|cuts?|lowers?|ups) (its |the )?target|upgrades?|downgrades?|initiates? coverage"
     r"|\b(to|at|with|maintains?|retains?|reiterates?) '?(overweight|underweight|outperform|underperform)"
     r"|\b(buy|sell|hold|accumulate|reduce|neutral|add) (rating|call)"
     r"|broker'?s'? call|brokerages? (see|bullish|bearish|say|divided|recommend|turn|remain)|stocks? to buy|buy,? sell or hold"
     r"|sees? \d+(\.\d+)?% (upside|downside|returns?|rally)|\d+% upside|stock (picks|ideas|recommendations)|top picks?|trading guide"),
    ("deals", "Deal / stake",
     r"acquires?|acquisition|to acquire|(to )?buys? \d+(\.\d+)?%|stake (sale|buy|purchase)|(sells?|buys?|pares|offloads?|divests?|trims?|hikes?|raises?|acquires?|picks? up) (\S+ ){0,2}(\d+(\.\d+)?% )?stake"
     r"|merger|amalgamation|demerger|block deal|bulk deal|\bOFS\b|offer for sale|open offer|takeover|joint venture|\bJV\b|divest"),
    ("ipo", "IPO",
     r"\bIPO\b|listing (day|gains?)|\blists? at\b|market debut|grey market|\bGMP\b|subscribed \d|subscription status|anchor investors|DRHP"),
    ("fundraise", "Fund raising",
     r"\bQIP\b|rights issue|fund ?rais(e|ing)|raises? (up to |over |about )?(₹|Rs\.?|\$|INR|USD)|bond sale|\bNCDs?\b|preferential (issue|allotment)|warrants"),
    ("corporate_action", "Dividend / bonus / split",
     r"dividend|bonus (issue|shares?)|\d+:\d+ bonus|stock split|share split|split (ratio|record)|buy-?back|record date|ex-date|ex-dividend"),
    ("management", "Management",
     r"\b(CEO|CFO|COO|CTO|MD)\b|managing director|chairman|chairperson|chief executive|whole-time director|independent director"
     r"|resigns?|resignation|re-?appoint|appoints?|appointment|steps? down|\bquits\b|elevated (as|to)|succession|names? (new )?(CEO|CFO|head|chief)"),
    ("regulatory", "Regulatory / legal",
     r"\bSEBI\b|\bUS ?FDA\b|\bCCI\b|\bNCLAT?\b|\bDGCA\b|\bTRAI\b|\bIRDAI\b|RBI (imposes|penal|bars|curbs|restrict|approv|nod|action|fines|slaps|cancels|directs)"
     r"|penalt(y|ies)|\bfined\b|\bprobe\b|investigation|\braids?\b|tax demand|GST (notice|demand)|show[- ]cause|\bban(s|ned)?\b"
     r"|Supreme Court|High Court|\b(SC|HC) (asks|refuses|rejects|upholds|dismisses|stays|orders|allows|quashes|grants|setback)|tribunal"
     r"|warning letter|Form 483|\bEIR\b|forensic audit|insolvency"),
    ("expansion", "Expansion / capex",
     r"\bcapex\b|capacity (expansion|addition)|expands? capacity|new (plant|factory|facility|unit|manufacturing)|greenfield|brownfield"
     r"|commission(s|ed|ing) (of )?(its |the |a |new )?(plant|unit|facility|capacity)|begins? (construction|production|commercial production|operations)"
     r"|to invest (₹|Rs\.?|\$|up to|over|about)|(₹|Rs\.?|\$)\s?[\d,\.]+\s?(-| )?(crore|cr|lakh crore|billion|bn|million|mn) (investment|capex|expansion)"),
]
EVENT_LABELS = {name: label for name, label, _ in EVENT_TYPES}
EVENT_RULES = [(name, rx) for name, _, rx in EVENT_TYPES]
_EVENT_PATTERNS = [(name, re.compile(rf"(?<!\w)(?:{rx})", re.IGNORECASE)) for name, rx in EVENT_RULES]

# Auto-generated price pages (e.g. ET "X Share Price Highlights: X Stock Price History") carry no news.
_JUNK_TITLE = re.compile(r"share price (highlights|live updates|today live)|stock price history", re.IGNORECASE)
_CONNECTOR_END = re.compile(r"\s(of|and|&|the|for|in)$", re.IGNORECASE)

_TAGS = re.compile(r"<[^>]+>")
_SPACES = re.compile(r"\s+")


# --------------------------------------------------------------- text helpers

def clean_text(raw: str | None) -> str:
    """HTML-free, entity-decoded, single-spaced text (also fixes Moneycontrol's bare '#39;' entities)."""
    if not raw:
        return ""
    text = re.sub(r"(?<!&)#(\d{2,4});", r"&#\1;", raw)
    text = html.unescape(html.unescape(_TAGS.sub(" ", text)))
    return _SPACES.sub(" ", text).strip()


def canonical_url(url: str) -> str:
    parts = urlsplit(url.strip())
    query = [(k, v) for k, v in parse_qsl(parts.query) if not k.lower().startswith(("utm_", "from", "ref"))]
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path.rstrip("/"), urlencode(query), ""))


def article_id(url: str) -> str:
    return hashlib.sha1(canonical_url(url).encode("utf-8")).hexdigest()


def _plain_quotes(text: str) -> str:
    return text.replace("’", "'").replace("‘", "'").replace("“", '"').replace("”", '"')


def tag_events(title: str, summary: str = "") -> list:
    """Event types the headline describes. `summary` is accepted for compatibility and ignored (see EVENT_TYPES)."""
    text = _plain_quotes(title or "")
    return [name for name, rx in _EVENT_PATTERNS if rx.search(text)]


# --------------------------------------------------------------- same-story grouping

# Publishers run the same story within hours ("Uber appoints ex-Zomato CEO..." four times on 26 Nov 2026).
# Two articles are one story when their headlines share enough rare words (IDF-weighted) within STORY_HOURS.
# Tuned on 2026-11-27 against the stored corpus: >= 0.45 was the same story in every pair checked; daily
# price wraps ("Rupee falls 20 paise to 92.40" vs "Rupee jumps 23 paise to 92.62") are kept apart by the
# number rule: when both headlines carry numbers and share none, the score is damped.
STORY_HOURS = 36
STORY_THRESHOLD = 0.45
_STORY_STOP = set("""a an the and or of to in on for at by with from as is are was were be been it its this that these those into
over after before amid despite ahead about up down vs via than more most new says said say check details here why what how who
when where which will can could may should would full list key today todays live updates update share shares stock stocks price
prices market markets india indian crore cr rs inr lakh per cent percent top big sees see seen get gets got your you do does did
not no all among other others news report reports""".split())
_NUMBER = re.compile(r"^\d")


def story_tokens(title: str, symbols=()) -> frozenset:
    text = re.sub(r"'s\b", "", _plain_quotes(title or "").lower())
    out = set()
    for word in re.findall(r"[a-z][a-z0-9&\-]*|\d[\d,\.]*", text):
        word = word.replace(",", "").strip(".-")
        if not word or word in _STORY_STOP or (len(word) < 3 and not word[0].isdigit()):
            continue
        if len(word) > 4 and word.endswith("s") and not word.endswith("ss"):
            word = word[:-1]
        out.add(word)
    return frozenset(out | {"$" + s for s in symbols})


def story_similarity(a: frozenset, b: frozenset, idf: dict) -> float:
    shared = a & b
    if not shared:
        return 0.0
    w_shared = sum(idf.get(t, 1.0) for t in shared)
    w_a, w_b = sum(idf.get(t, 1.0) for t in a), sum(idf.get(t, 1.0) for t in b)
    score = 0.5 * w_shared / (w_a + w_b - w_shared) + 0.5 * w_shared / min(w_a, w_b)
    nums_a, nums_b = {t for t in a if _NUMBER.match(t)}, {t for t in b if _NUMBER.match(t)}
    if nums_a and nums_b and not nums_a & nums_b:
        score *= 0.75
    return score


def group_stories(articles: list) -> dict:
    """{article id: story id} where the story id is the id of the story's first article.

    `articles`: dicts with _id, title, published_at (datetime) and symbols."""
    import math
    from collections import Counter

    items = sorted(articles, key=lambda a: (a["published_at"], a["_id"]))
    tokens = [story_tokens(a.get("title", ""), a.get("symbols") or ()) for a in items]
    df = Counter(t for toks in tokens for t in toks)
    idf = {t: math.log((len(items) + 1) / (n + 0.5)) for t, n in df.items()}
    parent = list(range(len(items)))

    def root(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    window = timedelta(hours=STORY_HOURS)
    for i, a in enumerate(items):
        for j in range(i + 1, len(items)):
            if items[j]["published_at"] - a["published_at"] > window:
                break
            if story_similarity(tokens[i], tokens[j], idf) >= STORY_THRESHOLD:
                ri, rj = root(i), root(j)
                if ri != rj:
                    parent[max(ri, rj)] = min(ri, rj)   # the earlier article stays the root
    return {a["_id"]: items[root(i)]["_id"] for i, a in enumerate(items)}


def assign_stories(collection=None, days: int = MAX_AGE_DAYS) -> dict:
    """Recomputes the `story` field for recent articles; returns {articles, stories, changed}."""
    from pymongo import UpdateOne

    coll = collection if collection is not None else _collection()
    since = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=days)
    docs = list(coll.find({"published_at": {"$gte": since}}, {"title": 1, "published_at": 1, "symbols": 1, "story": 1}))
    stories = group_stories(docs)
    ops = [UpdateOne({"_id": d["_id"]}, {"$set": {"story": stories[d["_id"]]}})
           for d in docs if d.get("story") != stories[d["_id"]]]
    if ops:
        coll.bulk_write(ops, ordered=False)
    return {"articles": len(docs), "stories": len(set(stories.values())), "changed": len(ops)}


# --------------------------------------------------------------- company matcher

def name_aliases(name: str) -> set:
    aliases = {name}
    current = name
    for pattern in _TRAILING:
        shorter = re.sub(pattern, "", current).strip()
        if shorter != current:
            # Only keep a shortened name with two or more words, or one distinctive word of 5+ letters.
            words = shorter.split()
            if _CONNECTOR_END.search(shorter):
                current = shorter
                continue
            if len(words) >= 2 or (len(words) == 1 and len(shorter) >= 5):
                aliases.add(shorter)
            current = shorter
    return {a for a in aliases if a and a not in GENERIC_ALIASES}


class CompanyMatcher:
    """Finds listed companies in text: longest alias wins, case-sensitive, whole words only."""

    def __init__(self, universe):
        self.alias_to_symbol: dict[str, str] = {}
        for row in universe:
            symbol, name = row["symbol"], row["name"] or ""
            if symbol.startswith("DUMMY"):
                continue
            candidates = set(name_aliases(name)) if name and name != symbol else set()
            candidates.update(EXTRA_ALIASES.get(symbol, []))
            if symbol.isalpha() and len(symbol) >= 3 and symbol not in SYMBOL_STOPLIST:
                candidates.add(symbol)
            for alias in candidates:
                # An alias claimed by two companies is ambiguous: drop it for both.
                if alias in self.alias_to_symbol and self.alias_to_symbol[alias] != symbol:
                    self.alias_to_symbol[alias] = None
                else:
                    self.alias_to_symbol[alias] = symbol
        self.alias_to_symbol = {a: s for a, s in self.alias_to_symbol.items() if s}
        for decoy in DECOY_ALIASES:
            self.alias_to_symbol.setdefault(decoy, "")
        ordered = sorted(self.alias_to_symbol, key=len, reverse=True)
        body = "|".join(re.escape(a) for a in ordered)
        # (?<![\w&]) / (?![\w&]) so "M&M" and "L&T" match but "SBI" does not match inside "SBIN".
        self._rx = re.compile(rf"(?<![\w&])(?:{body})(?![\w&])") if ordered else None

    def match(self, *texts: str) -> list:
        if not self._rx:
            return []
        found = []
        for text in texts:
            for m in self._rx.finditer(text or ""):
                sym = self.alias_to_symbol[m.group(0)]
                if sym and sym not in found:
                    found.append(sym)
        return found


# --------------------------------------------------------------- feeds

def _entry_time(entry) -> datetime | None:
    for key in ("published_parsed", "updated_parsed"):
        value = entry.get(key)
        if value:
            return datetime.fromtimestamp(timegm(value), tz=timezone.utc)
    return None


def _entry_image(entry) -> str | None:
    for key in ("media_content", "media_thumbnail"):
        items = entry.get(key) or []
        for item in items:
            if item.get("url"):
                return item["url"]
    for link in entry.get("links", []):
        if link.get("rel") == "enclosure" and str(link.get("type", "")).startswith("image"):
            return link.get("href")
    return None


def parse_feed(content: bytes, feed: Feed, matcher: CompanyMatcher, now: datetime | None = None) -> list:
    import feedparser

    now = now or datetime.now(timezone.utc)
    parsed = feedparser.parse(content)
    out = []
    for entry in parsed.entries:
        url, title = entry.get("link"), clean_text(entry.get("title"))
        published = _entry_time(entry)
        if not url or not title or published is None or published < now - timedelta(days=MAX_AGE_DAYS):
            continue
        if _JUNK_TITLE.search(title):
            continue
        summary = clean_text(entry.get("summary") or entry.get("description"))
        if summary.lower() == title.lower():
            summary = ""
        symbols = matcher.match(title, summary)
        if not symbols and not feed.keep_unmatched:
            continue
        out.append({
            "_id": article_id(url),
            "title": title,
            "summary": summary[:1200],
            "url": url,
            "source": feed.source,
            "feed": feed.name,
            "published_at": published.replace(tzinfo=None),   # stored as naive UTC, like news_articles
            "image": _entry_image(entry),
            "symbols": symbols,
            "scope": "stock" if symbols else "market",
            "events": tag_events(title, summary),
        })
    return out


def fetch_feed(feed: Feed, timeout: int = 20) -> bytes | None:
    import requests

    try:
        res = requests.get(feed.url, timeout=timeout, headers={"User-Agent": USER_AGENT})
        if res.status_code == 200 and res.content:
            return res.content
        logger.warning("feed %s: HTTP %s", feed.name, res.status_code)
    except Exception as ex:
        logger.warning("feed %s failed: %s", feed.name, ex)
    return None


def _collection():
    import os

    from dotenv import load_dotenv
    from pymongo import MongoClient

    from src.market import PROJECT_ROOT

    load_dotenv(PROJECT_ROOT / ".env")
    client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"), serverSelectionTimeoutMS=10000)
    coll = client["stock_market_db"][COLLECTION]
    coll.create_index("published_at")
    coll.create_index("symbols")
    coll.create_index("events")
    coll.create_index("story")
    return coll


def collect_news(feeds=FEEDS, collection=None) -> dict:
    """Fetches every feed and upserts new articles (existing ones keep their sentiment)."""
    from pymongo import UpdateOne

    from src.market.universe import site_universe

    universe = site_universe().to_dict("records")
    matcher = CompanyMatcher(universe)
    coll = collection if collection is not None else _collection()
    stats = {"feeds_ok": 0, "feeds_failed": [], "articles": 0, "inserted": 0, "stock_articles": 0}
    now = datetime.now(timezone.utc)
    seen = {}
    for feed in feeds:
        content = fetch_feed(feed)
        if content is None:
            stats["feeds_failed"].append(feed.name)
            continue
        stats["feeds_ok"] += 1
        for art in parse_feed(content, feed, matcher, now):
            seen.setdefault(art["_id"], art)
        time.sleep(0.3)
    ops = []
    for art in seen.values():
        doc = dict(art)
        doc_id = doc.pop("_id")
        ops.append(UpdateOne({"_id": doc_id},
                             {"$set": {k: doc[k] for k in ("symbols", "scope", "events", "summary", "image")},
                              "$setOnInsert": {**{k: v for k, v in doc.items()
                                                  if k not in ("symbols", "scope", "events", "summary", "image")},
                                               "collected_at": now.replace(tzinfo=None)}},
                             upsert=True))
    if ops:
        res = coll.bulk_write(ops, ordered=False)
        stats["inserted"] = res.upserted_count
    stats["articles"] = len(seen)
    stats["stock_articles"] = sum(1 for a in seen.values() if a["symbols"])
    stats["stories"] = assign_stories(coll)
    return stats


def score_sentiment(collection=None, limit: int = 2000) -> int:
    """FinBERT label/score for articles that have none yet."""
    coll = collection if collection is not None else _collection()
    pending = list(coll.find({"label": {"$exists": False}}, {"title": 1, "summary": 1}).limit(limit))
    if not pending:
        return 0
    from transformers import pipeline

    finbert = pipeline("sentiment-analysis", model="ProsusAI/finbert", tokenizer="ProsusAI/finbert")
    texts = [f"{d['title']}. {(d.get('summary') or '')[:400]}".strip() for d in pending]
    done = 0
    for start in range(0, len(texts), 32):
        results = finbert(texts[start:start + 32], truncation=True)
        for doc, res in zip(pending[start:start + 32], results):
            label, score = res["label"].lower(), float(res["score"])
            compound = score if label == "positive" else -score if label == "negative" else 0.0
            coll.update_one({"_id": doc["_id"]}, {"$set": {
                "label": label, "score": score, "compound": compound, "sentiment_model": "ProsusAI/finbert",
                "sentiment_processed_at": datetime.utcnow()}})
            done += 1
    return done


def retag_events(collection=None) -> int:
    """Recomputes event tags for every stored article (run after the tagging rules change)."""
    from pymongo import UpdateOne

    coll = collection if collection is not None else _collection()
    ops = [UpdateOne({"_id": d["_id"]}, {"$set": {"events": tag_events(d.get("title", ""), d.get("summary") or "")}})
           for d in coll.find({}, {"title": 1, "summary": 1})]
    if ops:
        coll.bulk_write(ops, ordered=False)
    return len(ops)
