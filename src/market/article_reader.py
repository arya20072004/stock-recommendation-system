"""
Reads a news article's text from the publisher's own page when the user opens it.

Nothing is written to disk or to the database: the text is fetched live, kept in a
small in-memory cache for a few minutes (so reopening an article is instant) and
always shown with the publisher's name and a link to the original.

Paywalled articles are not worked around. When the page marks itself as not free
(schema.org `isAccessibleForFree: false`) or lives under a subscriber path, the
reader shows the publisher's RSS summary and the link instead. The same happens
when a page cannot be fetched or parsed.

Set NEWS_READER=summary (for a public deployment) to never fetch publisher pages.
"""

from __future__ import annotations

import html
import json
import logging
import os
import re
import threading
import time
from collections import OrderedDict
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/124.0 Safari/537.36")
# Only the publishers in news_feeds.FEEDS. The URL always comes from our own database, never from the request.
ALLOWED_HOSTS = ("economictimes.indiatimes.com", "business-standard.com", "livemint.com",
                 "thehindubusinessline.com", "businesstoday.in", "ndtvprofit.com")
PAYWALL_PATHS = ("/prime/", "/premium/", "/subscriber/")
MAX_BYTES = 4 * 1024 * 1024
MIN_TEXT = 600              # characters; less than this is a teaser or a photo caption, not an article
MAX_PARAGRAPHS = 80
CACHE_SECONDS = 15 * 60
CACHE_SIZE = 64

# Boilerplate paragraphs publishers put inside the article body.
_BOILERPLATE = re.compile(
    r"^(also read|read more|read also|catch all the|download the|you can now subscribe|disclaimer|"
    r"(for|get) (all|the latest)|follow us|subscribe to|click here|watch:|recommended stories|"
    r"(first published|published on|updated on)\b|elevate your knowledge|stay informed|"
    r"\(?this (story|article) has not been edited)", re.IGNORECASE)
# "crore.According to" -> a paragraph break the JSON-LD text lost.
_GLUED = re.compile(r"(?<=[a-z0-9%)\"'’”][.?!])(?=[A-Z“\"‘'])")


class ReaderCache:
    def __init__(self, size=CACHE_SIZE, seconds=CACHE_SECONDS):
        self._items: OrderedDict = OrderedDict()
        self._lock = threading.Lock()
        self.size, self.seconds = size, seconds

    def get(self, key):
        with self._lock:
            hit = self._items.get(key)
            if not hit or time.time() - hit[0] > self.seconds:
                return None
            self._items.move_to_end(key)
            return hit[1]

    def put(self, key, value):
        with self._lock:
            self._items[key] = (time.time(), value)
            self._items.move_to_end(key)
            while len(self._items) > self.size:
                self._items.popitem(last=False)


_cache = ReaderCache()


def reader_mode() -> str:
    return "summary" if os.getenv("NEWS_READER", "full").strip().lower() == "summary" else "full"


def host_allowed(url: str) -> bool:
    parts = urlsplit(url or "")
    host = (parts.hostname or "").lower()
    return parts.scheme in ("http", "https") and any(host == h or host.endswith("." + h) for h in ALLOWED_HOSTS)


def _text(raw) -> str:
    text = html.unescape(html.unescape(str(raw or ""))).replace("\u200b", "").replace("\ufeff", "")
    return re.sub(r"\s+", " ", text).strip()


def _ld_articles(soup) -> list:
    out = []
    for tag in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(tag.string or tag.get_text() or "")
        except (ValueError, TypeError):
            continue
        stack = data if isinstance(data, list) else [data]
        while stack:
            item = stack.pop(0)
            if not isinstance(item, dict):
                continue
            stack.extend(item.get("@graph", []) if isinstance(item.get("@graph"), list) else [])
            kind = item.get("@type")
            kinds = kind if isinstance(kind, list) else [kind]
            if any(k in ("NewsArticle", "Article", "ReportageNewsArticle", "AnalysisNewsArticle") for k in kinds) \
                    or item.get("articleBody"):
                out.append(item)
    return out


def _author(ld: dict) -> str | None:
    author = ld.get("author")
    items = author if isinstance(author, list) else [author]
    names = [_text(a.get("name")) if isinstance(a, dict) else _text(a) for a in items if a]
    names = [n for n in names if n and len(n) < 80]
    return ", ".join(dict.fromkeys(names)) or None


def _is_free(ld_items: list) -> bool:
    for ld in ld_items:
        value = ld.get("isAccessibleForFree")
        if value is False or str(value).strip().lower() == "false":
            return False
    return True


def _clean_paragraphs(paragraphs) -> list:
    out, seen = [], set()
    for para in paragraphs:
        text = _text(para)
        if len(text) < 25 or _BOILERPLATE.search(text) or text in seen:
            continue
        seen.add(text)
        out.append(text)
    return out[:MAX_PARAGRAPHS]


def _key(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", text.lower())


def _skip_block(tag) -> bool:
    """Inside a related-stories box, an author bio, comments, a newsletter box..."""
    for parent in tag.parents:
        if parent.name in ("body", "html", "[document]"):
            return False
        ident = parent.get("id") or ""
        hint = " ".join(parent.get("class") or []) + ("" if "/" in ident else " " + ident)   # ET uses URLs as ids
        if _NEGATIVE_HINT.search(hint):
            return True
    return False


_NEGATIVE_HINT = re.compile(r"comment|related|recommend|footer|sidebar|author-?(bio|info|desc)|newsletter|promo|"
                            r"also-?read|trending|share|social|breadcrumb|subscribe|widget|\bbio\b", re.IGNORECASE)
_BLOCKS = ["p", "h2", "h3", "li"]


def _candidate_blocks(soup) -> list:
    for junk in soup(["script", "style", "noscript", "aside", "nav", "footer", "header", "form", "figure",
                      "figcaption", "button", "iframe", "svg"]):
        junk.decompose()
    out = []
    for block in soup.find_all(_BLOCKS):
        if block.name != "p" and block.find_parent("p"):
            continue
        text = _text(block.get_text(" ", strip=True))
        # Headings may be short (a slideshow names each stock in an <h2>); paragraphs may not.
        if len(text) < (3 if block.name in ("h2", "h3") else 25) or len(text) > 4000:
            continue
        links = sum(len(a.get_text(strip=True)) for a in block.find_all("a"))
        if links > 0.5 * len(text) or _skip_block(block):
            continue
        out.append((block, text))
    return out


def _matched_paragraphs(blocks, body: str) -> list:
    """Page paragraphs that are part of the JSON-LD article body (keeps the publisher's paragraph breaks)."""
    whole = _key(_text(body))
    texts = [text for _, text in blocks if len(_key(text)) >= 20 and _key(text) in whole]
    keys = [_key(t) for t in texts]
    # A pull quote repeats a sentence of a longer paragraph: keep the paragraph only.
    texts = [t for t, k in zip(texts, keys) if not any(k != other and k in other for other in keys)]
    matched = [_restore_dropcap(t, body) for t in _clean_paragraphs(texts)]
    if not matched:
        return matched
    # Some pages print the opening paragraph only in the JSON-LD (BusinessLine): put it back.
    first = _key(matched[0])
    lead = []
    for piece in _split_body(body):
        if _key(piece) in first or first in _key(piece) or any(_key(piece) in _key(m) for m in matched):
            break
        lead.append(piece)
    return lead[:3] + matched


def _restore_dropcap(text: str, body: str) -> str:
    """Mint prints a paragraph's first letter as a separate drop cap ("n addition"): take it back from the JSON-LD."""
    if not text or not text[0].islower():
        return text
    whole = _text(body)
    at = whole.find(text[:40])
    if at > 0 and whole[at - 1].isalpha() and (at == 1 or not whole[at - 2].isalpha()):
        return whole[at - 1] + text
    return text


def _scored_paragraphs(blocks) -> list:
    """Readability-style: each paragraph scores its parent fully and further ancestors less; best container wins."""
    scores: dict = {}
    for block, text in blocks:
        if block.name != "p" or len(text) < 60:
            continue
        for depth, ancestor in enumerate(block.parents):
            if depth > 3 or ancestor.name in ("body", "html", "[document]"):
                break
            scores[id(ancestor)] = (ancestor, scores.get(id(ancestor), (None, 0))[1] + len(text) / (depth + 1))
    if not scores:
        return [], []
    best = max(scores.values(), key=lambda pair: pair[1])[0]
    lengths = {id(block): len(text) for block, text in blocks}

    def text_in(element):
        return sum(lengths.get(id(b), 0) for b in element.find_all(_BLOCKS))

    # Slideshow pages (ET) split the story into one box per slide: take the box of boxes when it holds
    # much more article text than the single best slide.
    current, current_len = best, text_in(best)
    for depth, ancestor in enumerate(best.parents):
        if depth > 2 or ancestor.name in ("body", "html", "[document]"):
            break
        ancestor_len = text_in(ancestor)
        if ancestor_len >= 1.8 * current_len:
            current, current_len = ancestor, ancestor_len
    inside = {id(b) for b in current.find_all(_BLOCKS)}
    out, headings, seen = [], [], set()
    for block, text in blocks:
        if id(block) not in inside or text in seen or _BOILERPLATE.search(text):
            continue
        is_heading = block.name in ("h2", "h3") and len(text) <= 150
        if not is_heading and len(text) < 25:
            continue
        seen.add(text)
        if is_heading:
            if out and len(out) - 1 in headings:      # two headings in a row: keep the later one
                out.pop()
                headings.pop()
            headings.append(len(out))
        out.append(text)
    if out and len(out) - 1 in headings:
        out.pop()
        headings.pop()
    return out[:MAX_PARAGRAPHS], [i for i in headings if i < MAX_PARAGRAPHS]


def _split_body(body: str) -> list:
    raw = html.unescape(html.unescape(str(body)))
    # Business Standard separates paragraphs with &nbsp;; others glue them ("crore.According").
    pieces = re.split(r"\n+|(?<=[.?!\"'’”:])\s*\xa0+\s*", raw)
    return _clean_paragraphs(part for piece in pieces for part in _GLUED.split(_text(piece)))


def extract_article(content: bytes, url: str = "") -> dict:
    """{status: ok|paywalled|unavailable, paragraphs, headings, author, words} from a publisher page."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(content, "lxml")
    ld_items = _ld_articles(soup)
    ld = next((i for i in ld_items if i.get("articleBody")), ld_items[0] if ld_items else {})
    author = _author(ld) if ld else None
    if not _is_free(ld_items) or any(p in urlsplit(url).path.lower() for p in PAYWALL_PATHS):
        return {"status": "paywalled", "paragraphs": [], "author": author}

    blocks = _candidate_blocks(soup)
    body_text = ld.get("articleBody") or ""
    paragraphs, headings = [], []
    if len(_text(body_text)) >= MIN_TEXT:
        # The page's own paragraphs keep the publisher's breaks; when the page builds its body in
        # JavaScript (Business Standard) only the JSON-LD copy has the text, split back into paragraphs.
        matched = _matched_paragraphs(blocks, body_text)
        if sum(map(len, matched)) >= 0.7 * len(_text(body_text)):
            paragraphs = matched
        else:
            paragraphs = _split_body(body_text)
    else:
        paragraphs, headings = _scored_paragraphs(blocks)
    if sum(len(p) for i, p in enumerate(paragraphs) if i not in headings) < MIN_TEXT:
        return {"status": "unavailable", "paragraphs": [], "author": author, "reason": "no article text on the page"}
    # `headings`: indices into `paragraphs` that are sub-headings (slideshow titles), shown as such.
    return {"status": "ok", "paragraphs": paragraphs, "headings": headings, "author": author,
            "words": sum(len(p.split()) for p in paragraphs)}


def fetch_page(url: str, timeout: int = 12) -> bytes:
    import requests

    with requests.get(url, timeout=timeout, stream=True, allow_redirects=True,
                      headers={"User-Agent": USER_AGENT, "Accept-Language": "en-IN,en;q=0.9",
                               "Accept": "text/html,application/xhtml+xml"}) as res:
        if not host_allowed(res.url):
            raise ValueError("redirected off the publisher's site")
        res.raise_for_status()
        chunks, size = [], 0
        for chunk in res.iter_content(65536):
            size += len(chunk)
            if size > MAX_BYTES:
                raise ValueError("page too large")
            chunks.append(chunk)
        return b"".join(chunks)


def read_article(article: dict) -> dict:
    """The reader view for one stored article (headline, summary, source and link always included)."""
    base = {"id": article["id"], "url": article.get("url"), "source": article.get("source"),
            "title": article.get("title"), "summary": article.get("summary") or "", "mode": reader_mode()}
    if base["mode"] == "summary":
        return {**base, "status": "summary_only", "paragraphs": []}
    url = article.get("url") or ""
    if not host_allowed(url):
        return {**base, "status": "unavailable", "paragraphs": [], "reason": "publisher not supported"}
    cached = _cache.get(article["id"])
    if cached is not None:
        return {**base, **cached, "cached": True}
    started = time.time()
    try:
        result = extract_article(fetch_page(url), url)
    except Exception as ex:   # network errors, HTTP 403/404, parse errors: fall back to the summary
        logger.info("reader: %s failed: %s", url, ex)
        result = {"status": "unavailable", "paragraphs": [], "reason": _reason(ex)}
    result["fetch_ms"] = int((time.time() - started) * 1000)
    if result["status"] != "unavailable" or "HTTP 4" in result.get("reason", ""):
        _cache.put(article["id"], result)
    return {**base, **result}


def _reason(ex: Exception) -> str:
    status = getattr(getattr(ex, "response", None), "status_code", None)
    if status:
        return f"the publisher refused the request (HTTP {status})"
    if type(ex).__name__ in ("Timeout", "ConnectTimeout", "ReadTimeout"):
        return "the publisher did not respond in time"
    return str(ex) if isinstance(ex, ValueError) else "the page could not be loaded"
