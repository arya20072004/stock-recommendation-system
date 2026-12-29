"""
src.evaluation.metrics
The numbers for the flag test. Articles were drawn at different rates from three groups, so every count is weighted
back to all the articles the AI read (`weight`). Ranges are 95% intervals from redrawing whole stocks: several articles
often report one event, and treating them as independent would make the ranges too narrow.
"""

from __future__ import annotations

import random
from collections import defaultdict

from scipy.stats import beta

REPEATS = 2000


def ratio(top: float, bottom: float) -> float | None:
    return top / bottom if bottom else None


def _counts(items: list[dict], method: str) -> list[float]:
    """[found and real, found, real], weighted."""
    hit = found = real = 0.0
    for i in items:
        w = i["weight"]
        hit += w * (bool(i[method]) and i["real"])
        found += w * bool(i[method])
        real += w * i["real"]
    return [hit, found, real]


def _scores(counts) -> dict:
    hit, found, real = counts
    return {"precision": ratio(hit, found), "recall": ratio(hit, real), "f1": ratio(2 * hit, found + real)}


def _range(values: list) -> list | None:
    values = sorted(v for v in values if v is not None)
    if len(values) < REPEATS * 0.9:   # often undefined: too few cases to give a range
        return None
    return [values[int(0.025 * len(values))], values[int(0.975 * len(values)) - 1]]


def compare(items: list[dict], methods=("ai", "keywords"), seed: int = 1) -> dict:
    """items: [{symbol, weight, real: bool, ai, keywords}]. Precision, recall and F1 of each, and the difference."""
    by_stock = defaultdict(list)
    for i in items:
        by_stock[i["symbol"]].append(i)
    stock_counts = [{m: _counts(found, m) for m in methods} for found in by_stock.values()]
    rng, draws = random.Random(seed), []
    for _ in range(REPEATS):
        chosen = rng.choices(stock_counts, k=len(stock_counts)) if stock_counts else []
        draws.append({m: _scores([sum(c[m][k] for c in chosen) for k in range(3)]) for m in methods})
    out = {m: {name: {"value": value, "range": _range([d[m][name] for d in draws])}
               for name, value in _scores(_counts(items, m)).items()} for m in methods}
    a, b = methods
    out["difference"] = {}
    for name in ("precision", "recall", "f1"):
        gaps = [None if None in (d[a][name], d[b][name]) else d[a][name] - d[b][name] for d in draws]
        values = out[a][name]["value"], out[b][name]["value"]
        out["difference"][name] = {"value": None if None in values else values[0] - values[1], "range": _range(gaps)}
    return out


def agreement(first: list[bool], second: list[bool]) -> dict:
    """How often two readers agree, beyond what chance would give (Cohen's kappa)."""
    n = len(first)
    same = sum(a == b for a, b in zip(first, second))
    yes_a, yes_b, both = sum(first), sum(second), sum(a and b for a, b in zip(first, second))
    chance = (yes_a * yes_b + (n - yes_a) * (n - yes_b)) / n**2 if n else 0
    return {"items": n, "agree": ratio(same, n), "kappa": ratio(same / n - chance, 1 - chance) if n else None,
            "agree_on_trouble": ratio(2 * both, yes_a + yes_b)}


def exact_range(successes: int, n: int) -> list | None:
    """95% Clopper-Pearson interval for a plain share."""
    if not n:
        return None
    return [float(beta.ppf(0.025, successes, n - successes + 1)) if successes else 0.0,
            float(beta.ppf(0.975, successes + 1, n - successes)) if successes < n else 1.0]


def share(values: list[bool]) -> dict:
    return {"yes": sum(values), "of": len(values), "value": ratio(sum(values), len(values)),
            "range": exact_range(sum(values), len(values))}


def score(sample: dict, final: dict, labels: list[dict], citations: list[dict] | None) -> dict:
    """Everything the paper reports. `real`: the readers agree the article reports trouble at this company."""
    items = [{"id": i["id"], "symbol": i["symbol"], "group": i["group"], "stratum": i["stratum"], "weight": i["weight"],
              "ai": [f["category"] for f in i["ai"]], "keywords": i["keywords"], "kinds": final[i["id"]]["kinds"],
              "real": bool(final[i["id"]]["kinds"])} for i in sample["items"]]
    flagged = [i for i in items if i["ai"]]
    shown = {}   # what a user sees: one flag per stock and kind, however many articles report it
    for i in flagged:
        for kind in i["ai"]:
            shown[(i["symbol"], kind)] = shown.get((i["symbol"], kind), False) or kind in i["kinds"]
    quiet = [i["real"] for i in items if i["stratum"] == "neither"]
    out = {
        "test": sample["test"], "articles": {k: sample[k] for k in ("pairs", "read_by_ai", "population", "drawn")},
        "real_trouble_in_sample": sum(i["real"] for i in items),
        "main": compare(items),
        "precision_by_group": {g: share([i["real"] for i in flagged if i["group"] == g]) for g in ("buy", "other")},
        "right_kind": share([kind in i["kinds"] for i in flagged for kind in i["ai"]]),
        "right_stock_and_kind": share(list(shown.values())),
        "missed_where_nothing_fired": share(quiet),
        "readers": {"trouble": agreement(*[[bool(answers[i["id"]]["kinds"]) for i in items] for answers in labels]),
                    "about_company": agreement(*[[answers[i["id"]]["about"] for i in items] for answers in labels])},
    }
    if citations:
        first, second = citations
        out["citations"] = {
            part: {**share([first[k][part] and second[k][part] for k in first]),
                   "readers": agreement([first[k][part] for k in first], [second[k][part] for k in first])}
            for part in ("quote_ok", "sentence_ok")}
        out["citations"]["fully_right"] = share([all(c[k][p] for c in citations for p in ("quote_ok", "sentence_ok")) for k in first])
    return out
