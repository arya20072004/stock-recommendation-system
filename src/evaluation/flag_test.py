"""
src.evaluation.flag_test
A blind test of the AI news review (news_v1) against people and against a keyword search. The plan is fixed in
docs/evaluation/flag-test-protocol.md and flag_test_v1.json before any test article is published.

    freeze      choose the stocks and fix every rule (once, before the window opens)
    read        nightly: let news_v1 read window articles of test stocks that the normal run did not read
    draw        after the window: draw the articles people will label, and keep the AI's answers aside
    labels      each reader's answers, stored once and never overwritten

A pair is one (article, stock). Files are in saved_experiments/flag_test/ (not committed: they hold article text).
"""

from __future__ import annotations

import hashlib
import json
import os
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.evaluation.baseline import BASELINE_NAME, baseline_hash, keyword_flags
from src.flags import news

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PLAN_PATH = PROJECT_ROOT / "docs" / "evaluation" / "flag_test_v1.json"
DEV_SET_PATH = PROJECT_ROOT / "docs" / "flags" / "news_dev_set.json"

NAME, SEED = "flag_test_v1", 20261229
# 30 Dec 2026 00:00 to 27 Jan 2027 00:00 IST, as the UTC times stored with the articles.
WINDOW_START, WINDOW_END = "2026-12-29T18:30:00Z", "2027-01-26T18:30:00Z"
NON_BUYS = 100
SAMPLE = {"flagged": 80, "keyword_only": 60, "neither": 100}   # at most this many of each
PILOT = {"flagged": 8, "keyword_only": 6, "neither": 10}
READ_REQUESTS, READ_AGE_DAYS = 12, 10   # per night; a stock's articles wait this long, so they go in one request
SLOTS = ("1", "2")
KINDS = tuple(news.CATEGORIES)


class TestError(RuntimeError):
    """The step cannot run now; the message says why."""

    __test__ = False


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(when: datetime) -> str:
    return when.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def folder(pilot: bool = False) -> Path:
    path = Path(os.getenv("FLAG_TEST_DIR") or PROJECT_ROOT / "saved_experiments" / "flag_test") / ("pilot" if pilot else "test")
    path.mkdir(parents=True, exist_ok=True)
    return path


def _write_once(path: Path, data) -> None:
    try:
        with open(path, "x", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=1)
    except FileExistsError:
        raise TestError(f"{path.name} already exists and is never overwritten.") from None


def _read(path: Path):
    if not path.exists():
        raise TestError(f"{path.name} does not exist yet.")
    return json.loads(path.read_text(encoding="utf-8"))


# ------------------------------------------------------------ the plan


def make_plan(sheet, now: datetime | None = None) -> dict:
    """sheet: rows with symbol and call. Every BUY, and NON_BUYS of the others picked at random."""
    now = now or _now()
    if _iso(now) >= WINDOW_START:
        raise TestError("The window has opened: the plan can no longer be fixed.")
    calls = {r["symbol"]: r["call"] for r in sheet}
    others = sorted(s for s, c in calls.items() if c != "BUY")
    return {"name": NAME, "frozen_at": _iso(now), "news_rules": news.NEWS_NAME, "news_hash": news.news_hash(),
            "baseline": BASELINE_NAME, "baseline_hash": baseline_hash(), "window_utc": [WINDOW_START, WINDOW_END],
            "seed": SEED, "sample": SAMPLE, "stocks": {
                "buy": sorted(s for s, c in calls.items() if c == "BUY"),
                "other": sorted(random.Random(SEED).sample(others, min(NON_BUYS, len(others))))}}


def load_plan(path: Path | None = None) -> dict:
    """The frozen plan; refuses to go on if what it froze has been changed."""
    plan = _read(path or PLAN_PATH)
    now = {"news_hash": news.news_hash(), "baseline_hash": baseline_hash(), "window_utc": [WINDOW_START, WINDOW_END],
           "seed": SEED, "sample": SAMPLE}
    changed = [k for k, v in now.items() if plan[k] != v]
    if changed:
        raise TestError(f"Changed since the plan was fixed: {', '.join(changed)}. This test cannot continue with it.")
    return plan


# ------------------------------------------------------------ articles and the AI's answers


def load_pairs(stocks: dict[str, list[str]], start: str, end: str, collection=None) -> list[dict]:
    """Every (article, stock) pair published from start up to end, oldest first."""
    if collection is None:
        from src.market.news_feeds import _collection

        collection = _collection()
    group = {s: g for g, names in stocks.items() for s in names}
    when = {k: datetime.fromisoformat(v.rstrip("Z")) for k, v in (("$gte", start), ("$lt", end))}
    pairs = []
    for doc in collection.find({"symbols": {"$in": sorted(group)}, "published_at": when}).sort("published_at", 1):
        for symbol in sorted(set(doc["symbols"]) & set(group)):
            pairs.append({"symbol": symbol, "group": group[symbol], "article_id": str(doc["_id"]), "title": doc.get("title") or "",
                          "summary": doc.get("summary") or "", "source": doc.get("source"),
                          "published_at": doc["published_at"].isoformat() + "Z"})
    return pairs


def add_answers(pairs: list[dict], store) -> list[dict]:
    """Adds what news_v1 said and what the keywords found. `ai` is None when the AI gave no verified answer."""
    answers = {s: store.article_reviews(s) for s in {p["symbol"] for p in pairs}}
    out = []
    for p in pairs:
        key = (p["article_id"], news.text_hash(p))
        latest, attempts = answers[p["symbol"]]
        result = latest.get(key)
        read = result is not None and result["outcome"] != "unverified"
        out.append({**p, "ai": result["findings"] if read else None,
                    "gave_up": not read and attempts.get(key, 0) >= news.MAX_ATTEMPTS,
                    "keywords": keyword_flags(p["title"], p["summary"])})
    return out


def _unread(pairs: list[dict]) -> list[dict]:
    return [p for p in pairs if p["ai"] is None and not p["gave_up"]]


def read_window(store, names: dict, now: datetime | None = None, collection=None, client=None) -> dict:
    """One night's reading. Uses the frozen prompt and the shared daily budget, after the BUYs have had theirs."""
    plan, now = load_plan(), now or _now()
    start, end = plan["window_utc"]
    if _iso(now) < start:
        return {"state": "not_open", "opens": start}
    unread = _unread(add_answers(load_pairs(plan["stocks"], start, end, collection), store))
    old = _iso(now - timedelta(days=READ_AGE_DAYS))
    oldest: dict[str, str] = {}
    for p in unread:
        oldest.setdefault(p["symbol"], p["published_at"])
    due = sorted((s for s, first in oldest.items() if first <= old or _iso(now) >= end), key=lambda s: (oldest[s], s))
    if not due:
        return {"state": "reading" if _iso(now) < end else "finished", "unread": len(unread), "requests": 0}
    out = news.review_news([{"symbol": s, "name": names.get(s) or s} for s in due], store, client=client,
                           collection=collection, now=now.astimezone(timezone.utc).replace(tzinfo=None), since=start,
                           max_requests=READ_REQUESTS)
    out.pop("news")
    return {"state": "read", "unread_before": len(unread), "stocks_due": len(due), **out}


# ------------------------------------------------------------ drawing the sample


def stratum(pair: dict) -> str:
    return "flagged" if pair["ai"] else "keyword_only" if pair["keywords"] else "neither"


def draw(pairs: list[dict], sizes: dict[str, int], seed: int = SEED) -> dict:
    """
    A random draw from each of three groups: flagged by the AI, found only by keywords, and neither. Rare trouble would
    hardly appear in a plain random draw. `weight` is how many articles each drawn one stands for.
    """
    rng = random.Random(seed)
    read = [p for p in pairs if p["ai"] is not None]
    groups = {name: sorted((p for p in read if stratum(p) == name), key=lambda p: (p["article_id"], p["symbol"]))
              for name in sizes}
    items = []
    for name, found in groups.items():
        chosen = rng.sample(found, min(sizes[name], len(found)))
        items += [{**p, "stratum": name, "weight": len(found) / len(chosen)} for p in chosen]
    rng.shuffle(items)   # numbered after shuffling, so a number says nothing about its group
    for i, item in enumerate(items, 1):
        item["id"] = f"a{i:03}"
        item.pop("gave_up", None)
    return {"drawn_at": _iso(_now()), "seed": seed, "pairs": len(pairs), "read_by_ai": len(read),
            "population": {name: len(found) for name, found in groups.items()},
            "drawn": dict(Counter(i["stratum"] for i in items)), "items": items}


def draw_test(store, now: datetime | None = None, collection=None) -> dict:
    plan, now = load_plan(), now or _now()
    start, end = plan["window_utc"]
    if _iso(now) < end:
        raise TestError(f"The window is open until {end}. Drawing earlier would let results steer the test.")
    pairs = add_answers(load_pairs(plan["stocks"], start, end, collection), store)
    oldest = _iso(now - timedelta(days=news.WINDOW_DAYS))   # news_v1 reads no further back; older ones stay unread
    left = sum(p["published_at"] >= oldest for p in _unread(pairs))
    if left:
        raise TestError(f"The AI has not read {left} of {len(pairs)} articles yet. Run `read` first.")
    sample = {"test": NAME, "plan_frozen_at": plan["frozen_at"], **draw(pairs, plan["sample"])}
    _write_once(folder() / "sample.json", sample)
    return sample


def draw_pilot(store, stocks: dict[str, list[str]], now: datetime | None = None, collection=None) -> dict:
    """Practice articles from before the window, without the ones the prompt was tuned on. Never part of the result."""
    now = now or _now()
    dev = json.loads(DEV_SET_PATH.read_text(encoding="utf-8"))["articles"]
    tuned = tuple(prefix for found in dev.values() for prefix in found)
    pairs = [p for p in load_pairs(stocks, _iso(now - timedelta(days=news.WINDOW_DAYS)), min(_iso(now), WINDOW_START), collection)
             if not p["article_id"].startswith(tuned)]
    sample = {"test": f"{NAME}_pilot", **draw(add_answers(pairs, store), PILOT)}
    _write_once(folder(pilot=True) / "sample.json", sample)
    return sample


# ------------------------------------------------------------ readers' answers


def sample_id(sample: dict) -> str:
    return hashlib.sha256(json.dumps(sample["items"], sort_keys=True).encode()).hexdigest()[:12]


def flag_items(sample: dict) -> list[dict]:
    """One item per AI flag, for the second task: is the citation right?"""
    return [{**{k: i[k] for k in ("symbol", "group", "title", "summary", "source", "published_at")},
             "id": f"{i['id']}-{f['category']}-{n}", "kind": f["category"], "quote": f["quote"], "sentence": f["text"]}
            for i in sample["items"] for n, f in enumerate(i["ai"] or [], 1)]


def check_answers(data, stage: str, slot: str, sample: dict) -> dict:
    """The answers of a page's file, or an error that says what is wrong with it."""
    if not isinstance(data, dict) or (data.get("test"), data.get("sample"), data.get("stage")) != (sample["test"], sample_id(sample), stage):
        raise TestError(f"This file is not the {stage} answers for this test.")
    if data.get("slot") != slot:
        raise TestError(f"This file belongs to reader {data.get('slot')}, not {slot}.")
    wanted = {i["id"] for i in (flag_items(sample) if stage == "citations" else sample["items"])}
    if stage == "final":
        wanted = {i["id"] for i in disagreements(sample, stored_labels(sample))}
    answers = data.get("answers")
    if not isinstance(answers, dict) or set(answers) != wanted:
        raise TestError(f"Answers are missing or extra: {len(set(answers or {}) & wanted)} of {len(wanted)} match.")
    for key, a in answers.items():
        if stage == "citations":
            good = isinstance(a, dict) and isinstance(a.get("quote_ok"), bool) and isinstance(a.get("sentence_ok"), bool)
        else:
            good = (isinstance(a, dict) and isinstance(a.get("about"), bool) and isinstance(a.get("kinds"), list)
                    and set(a["kinds"]) <= set(KINDS) and (a["about"] or not a["kinds"]))
        if not good:
            raise TestError(f"The answer for {key} is incomplete.")
    return answers


def _answers_path(sample: dict, stage: str, slot: str) -> Path:
    return folder(pilot=sample["test"].endswith("_pilot")) / f"{stage}_{slot}.json"


def store_answers(path: Path, stage: str, slot: str, sample: dict) -> int:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise TestError("That file could not be read.") from None
    answers = check_answers(data, stage, slot, sample)
    _write_once(_answers_path(sample, stage, slot), answers)
    return len(answers)


def stored_labels(sample: dict, stage: str = "labels") -> list[dict]:
    return [_read(_answers_path(sample, stage, slot)) for slot in SLOTS]


def _view(answer: dict) -> tuple:
    return answer["about"], tuple(sorted(answer["kinds"]))


def disagreements(sample: dict, labels: list[dict]) -> list[dict]:
    """Articles the two readers answered differently, with both answers, for them to settle together."""
    first, second = labels
    return [{**i, "answers": [first[i["id"]], second[i["id"]]]} for i in sample["items"]
            if _view(first[i["id"]]) != _view(second[i["id"]])]


def final_labels(sample: dict) -> dict:
    """The agreed answer for every article. Needs the settled answers wherever the readers differed."""
    labels = stored_labels(sample)
    open_items = {i["id"] for i in disagreements(sample, labels)}
    settled = _read(_answers_path(sample, "final", "both")) if open_items else {}
    return {i["id"]: settled[i["id"]] if i["id"] in open_items else labels[0][i["id"]] for i in sample["items"]}
