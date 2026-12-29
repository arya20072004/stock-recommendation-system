"""The blind test of the news review: frozen plan, fair draw, blind pages, locked answers and the arithmetic."""

import json
import re
from datetime import datetime, timedelta, timezone

import mongomock
import pytest

from scripts import flag_test as script
from src.evaluation import flag_test as t
from src.evaluation import metrics
from src.evaluation.baseline import baseline_hash, keyword_flags
from src.evaluation.page import HELP, build
from src.flags import news
from src.flags.store import FlagStore

BEFORE = datetime(2026, 12, 29, 5, tzinfo=timezone.utc)
DURING = datetime(2027, 1, 15, 17, tzinfo=timezone.utc)
AFTER = datetime(2027, 1, 27, 17, tzinfo=timezone.utc)
SHEET = [{"symbol": f"S{i}", "call": "BUY" if i < 3 else "HOLD"} for i in range(150)]


@pytest.fixture()
def world(tmp_path, monkeypatch):
    monkeypatch.setenv("FLAG_TEST_DIR", str(tmp_path / "eval"))
    monkeypatch.setattr(t, "PLAN_PATH", tmp_path / "plan.json")
    t._write_once(t.PLAN_PATH, t.make_plan(SHEET, BEFORE))
    return FlagStore(tmp_path / "flags.db")


def article(n, symbols, title, when):
    return {"_id": f"id{n:03}", "symbols": symbols, "title": title, "summary": "Details.", "source": "Mint",
            "published_at": when}


def collection(*docs):
    coll = mongomock.MongoClient().db.news
    # The review refuses a feed with nothing recent, so there is always news about a stock outside the test.
    coll.insert_many([*docs, article(999, ["ELSEWHERE"], "Fresh", datetime(2027, 1, 27))])
    return coll


class Model:
    """Answers like the language model: flags every article whose headline has the word raided."""

    def __init__(self):
        self.asked = []

    def ask(self, system, user, schema, max_tokens=3000):
        items = json.loads(user.split("Articles:\n")[1])
        self.asked.append([i["headline"] for i in items])
        return {"prompt_tokens": 10, "completion_tokens": 5, "data": {"articles": [
            {"id": i["id"], "about_company": True, "flags": [{"category": "legal", "quote": i["headline"], "reason": "The office was raided."}]
             if "raided" in i["headline"] else []} for i in items]}}


# ------------------------------------------------------------ the plan

def test_what_was_frozen_stays_frozen():
    assert news.news_hash() == "a0722795ba60e347"
    assert baseline_hash() == "8d4d6c6e78f21f3c"
    if t.PLAN_PATH.exists():
        plan = t.load_plan()
        assert plan["frozen_at"] < t.WINDOW_START and len(plan["stocks"]["other"]) == t.NON_BUYS


def test_plan(world):
    plan = t.load_plan()
    assert plan["stocks"]["buy"] == ["S0", "S1", "S2"] and len(set(plan["stocks"]["other"])) == 100
    assert plan["stocks"] == t.make_plan(SHEET[::-1], BEFORE)["stocks"]     # the seed decides, not the order
    with pytest.raises(t.TestError, match="window has opened"):
        t.make_plan(SHEET, DURING)
    with pytest.raises(t.TestError, match="never overwritten"):
        t._write_once(t.PLAN_PATH, plan)


def test_a_changed_rule_stops_the_test(world, monkeypatch):
    monkeypatch.setattr(t, "baseline_hash", lambda: "other")
    with pytest.raises(t.TestError, match="baseline_hash"):
        t.load_plan()


@pytest.mark.parametrize("text, kinds", [
    ("ED raids promoter's office", ["legal"]), ("Auditor resigns", ["accounts"]), ("CFO resigns with immediate effect", ["leadership"]),
    ("Fire at Gujarat plant", ["shock"]), ("Lender moves NCLT over dues", ["default"]), ("Profit rises 12%", []),
    ("A challenge: can he arrest the slide?", []), ("Mahindra recalls his mentor's advice", [])])
def test_keywords(text, kinds):
    assert keyword_flags(text, "") == kinds


# ------------------------------------------------------------ the AI's reading

def test_reading_covers_only_the_window_and_waits_to_batch(world):
    model = Model()
    coll = collection(article(1, ["S0"], "Before the window", datetime(2026, 12, 29, 18, 0)),
                      article(2, ["S0"], "First day", datetime(2026, 12, 30, 5)),
                      article(3, ["S0", "OUTSIDE"], "Second", datetime(2027, 1, 10)),
                      article(4, ["S1"], "Too new to read yet", datetime(2027, 1, 14)))
    read = lambda now: t.read_window(world, {}, now, coll, model)
    assert read(BEFORE)["state"] == "not_open"
    assert read(datetime(2027, 1, 2, tzinfo=timezone.utc))["requests"] == 0
    assert read(DURING)["requests"] == 1 and model.asked == [["Second", "First day"]]
    assert read(AFTER)["requests"] == 1 and model.asked[-1] == ["Too new to read yet"]
    assert read(AFTER)["state"] == "finished"


def test_reading_leaves_budget_for_the_buys(world, monkeypatch):
    monkeypatch.setattr(t, "READ_REQUESTS", 2)
    coll = collection(*[article(i, [f"S{i}"], "News", datetime(2027, 1, 1)) for i in range(3)])
    out = t.read_window(world, {}, DURING, coll, Model())
    assert out["requests"] == 2 and out["stopped"] == "request limit for this run"


# ------------------------------------------------------------ drawing

def pairs(flagged=3, keyword=4, neither=50):
    made = [("flagged", i) for i in range(flagged)] + [("keyword_only", i) for i in range(keyword)] + [("neither", i) for i in range(neither)]
    return [{"symbol": f"S{n % 7}", "group": "buy" if n % 2 else "other", "article_id": f"{kind}{i}", "title": f"Title {n}", "summary": "</script>",
             "source": "Mint", "published_at": "2027-01-02T00:00:00Z", "gave_up": False, "keywords": ["legal"] if kind == "keyword_only" else [],
             "ai": [{"category": "legal", "quote": f"Title {n}", "text": "SECRET sentence."}] if kind == "flagged" else []}
            for n, (kind, i) in enumerate(made)]


def test_draw_keeps_every_flag_and_weights_the_rest():
    skipped = {**pairs()[0], "ai": None, "article_id": "unread"}
    sample = t.draw(pairs() + [skipped], {"flagged": 80, "keyword_only": 2, "neither": 10})
    assert sample["population"] == {"flagged": 3, "keyword_only": 4, "neither": 50}
    assert sample["drawn"] == {"flagged": 3, "keyword_only": 2, "neither": 10}
    assert sum(i["weight"] for i in sample["items"]) == pytest.approx(57)
    assert "unread" not in {i["article_id"] for i in sample["items"]}
    assert sample["items"] == t.draw((pairs() + [skipped])[::-1], {"flagged": 80, "keyword_only": 2, "neither": 10})["items"]


def test_the_test_cannot_be_drawn_early_or_half_read(world):
    coll = collection(article(1, ["S0"], "Office raided", datetime(2027, 1, 20)))
    with pytest.raises(t.TestError, match="window is open"):
        t.draw_test(world, DURING, coll)
    with pytest.raises(t.TestError, match="not read 1 of 1"):
        t.draw_test(world, AFTER, coll)
    t.read_window(world, {}, AFTER, coll, Model())
    assert t.draw_test(world, AFTER, coll)["drawn"] == {"flagged": 1}
    with pytest.raises(t.TestError, match="never overwritten"):
        t.draw_test(world, AFTER, coll)


def test_pilot_uses_only_old_articles_the_prompt_was_not_tuned_on(world):
    tuned = next(iter(json.loads(t.DEV_SET_PATH.read_text(encoding="utf-8"))["articles"]["AGIIL"]))
    old = article(1, ["S0"], "Old news", datetime(2026, 12, 20))
    coll = collection(old, {**old, "_id": tuned + "0" * 32}, article(2, ["S0"], "In the window", datetime(2026, 12, 31)))
    news.review_news([{"symbol": "S0", "name": "S0"}], world, client=Model(), collection=coll, now=datetime(2027, 1, 1))
    sample = t.draw_pilot(world, {"buy": ["S0"]}, datetime(2027, 1, 1, tzinfo=timezone.utc), coll)
    assert [i["title"] for i in sample["items"]] == ["Old news"]


# ------------------------------------------------------------ pages and answers

@pytest.fixture()
def drawn(world):
    sample = {"test": t.NAME, **t.draw(pairs(3, 2, 5), t.SAMPLE)}
    t._write_once(t.folder() / "sample.json", sample)
    return sample


def page_data(html):
    return json.loads(re.search(r'<script id="data" type="application/json">(.*?)</script>', html, re.S).group(1))


def test_labelling_page_is_blind(drawn):
    html = build(drawn, "labels", "1", {"S0": "Zero Ltd"})
    data = page_data(html)
    assert set(data["items"][0]) == {"id", "symbol", "company", "title", "summary", "source", "published_at"}
    assert "SECRET" not in html and "stratum" not in html and "keyword" not in html and "weight" not in html.split("</style>")[1]
    assert html.count("</script>") == 2          # article text cannot close the script element
    other = page_data(build(drawn, "labels", "2", {}))
    assert [i["id"] for i in data["items"]] != [i["id"] for i in other["items"]]
    assert set(HELP) == set(news.CATEGORIES)


def answers_file(tmp_path, sample, stage, slot, answers):
    path = tmp_path / f"{stage}{slot}.json"
    path.write_text(json.dumps({"test": sample["test"], "sample": t.sample_id(sample), "stage": stage, "slot": slot, "answers": answers}))
    return path


def label_all(sample, trouble):
    return {i["id"]: {"about": True, "kinds": ["legal"] if i["article_id"] in trouble else []} for i in sample["items"]}


def test_answers_are_checked_and_locked(drawn, tmp_path):
    good = label_all(drawn, {"flagged0"})
    one = next(iter(good))
    for bad in ({k: v for k, v in good.items() if k != one}, {**good, one: {"about": False, "kinds": ["legal"]}},
                {**good, one: {"about": True, "kinds": ["gossip"]}}, {**good, one: {"kinds": []}}):
        with pytest.raises(t.TestError):
            t.store_answers(answers_file(tmp_path, drawn, "labels", "1", bad), "labels", "1", drawn)
    path = answers_file(tmp_path, drawn, "labels", "1", good)
    with pytest.raises(t.TestError, match="belongs to reader 1"):
        t.store_answers(path, "labels", "2", drawn)
    assert t.store_answers(path, "labels", "1", drawn) == 10
    with pytest.raises(t.TestError, match="never overwritten"):
        t.store_answers(path, "labels", "1", drawn)


def test_whole_round_from_answers_to_results(drawn, tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(script, "_names", lambda: {})
    add = lambda stage, slot, answers: script.main(["add", stage, slot, str(answers_file(tmp_path, drawn, stage, slot, answers))])
    folder = t.folder()
    assert add("labels", "1", label_all(drawn, {"flagged0", "flagged1", "neither0"})) == 0
    assert not (folder / "citations_1.html").exists()       # shows the AI's answers, so it waits for both readers
    assert add("labels", "2", label_all(drawn, {"flagged0", "flagged1"})) == 0
    assert (folder / "citations_1.html").exists()
    assert script.main(["score"]) == 4                       # one difference is not settled yet
    open_item = next(i["id"] for i in drawn["items"] if i["article_id"] == "neither0")
    assert [i["id"] for i in page_data((folder / "final_both.html").read_text(encoding="utf-8"))["items"]] == [open_item]
    assert add("final", "both", {open_item: {"about": True, "kinds": ["shock"]}}) == 0
    cites = [i["id"] for i in t.flag_items(drawn)]
    assert add("citations", "1", {c: {"quote_ok": True, "sentence_ok": True} for c in cites}) == 0
    assert add("citations", "2", {c: {"quote_ok": True, "sentence_ok": c != cites[0]} for c in cites}) == 0
    capsys.readouterr()
    assert script.main(["score"]) == 0
    out = json.loads((folder / "results.json").read_text())
    assert out["main"]["ai"]["precision"]["value"] == pytest.approx(2 / 3)
    assert out["main"]["ai"]["recall"]["value"] == pytest.approx(2 / 3)
    assert out["main"]["keywords"]["precision"]["value"] == 0
    assert out["citations"]["quote_ok"]["yes"] == 3 and out["citations"]["fully_right"]["yes"] == 2
    assert out["missed_where_nothing_fired"]["yes"] == 1 and out["readers"]["trouble"]["agree"] == 0.9


# ------------------------------------------------------------ arithmetic

def test_weights_change_recall_but_not_a_fully_drawn_group():
    items = ([{"symbol": f"A{i}", "weight": 1, "ai": True, "keywords": False, "real": i < 8} for i in range(10)]
             + [{"symbol": f"B{i}", "weight": 10, "ai": False, "keywords": False, "real": i < 1} for i in range(100)])
    out = metrics.compare(items)
    assert out["ai"]["precision"]["value"] == 0.8
    assert out["ai"]["recall"]["value"] == pytest.approx(8 / 18)     # the one miss stands for ten
    low, high = out["ai"]["recall"]["range"]
    assert low < 8 / 18 < high
    assert out["keywords"]["precision"] == {"value": None, "range": None}
    assert out["difference"]["precision"]["value"] is None


def test_repeated_reports_from_one_stock_widen_the_range():
    spread = [{"symbol": f"S{i}", "weight": 1, "ai": True, "keywords": True, "real": i % 2 == 0} for i in range(40)]
    clumped = [{**i, "symbol": f"S{n // 10}", "real": n < 20} for n, i in enumerate(spread)]
    width = lambda items: (lambda r: r[1] - r[0])(metrics.compare(items)["ai"]["precision"]["range"])
    assert width(clumped) > 1.5 * width(spread)


def test_agreement_and_exact_range():
    a = metrics.agreement([True, True, False, False], [True, False, False, False])
    assert (a["agree"], a["kappa"], a["agree_on_trouble"]) == (0.75, 0.5, pytest.approx(2 / 3))
    assert metrics.agreement([False] * 3, [False] * 3)["kappa"] is None
    assert metrics.exact_range(0, 100) == [0.0, pytest.approx(0.0362, abs=1e-3)]
    assert metrics.exact_range(5, 5)[1] == 1.0 and metrics.exact_range(0, 0) is None
