"""
src.evaluation.page
One self-contained HTML file per reader and task. It needs no login or internet, keeps progress in that browser and
downloads the answers as a file. The labelling page never contains the AI's or the keywords' answers.
"""

from __future__ import annotations

import json
import random
from pathlib import Path

from src.evaluation import flag_test
from src.flags import news

TEMPLATE = Path(__file__).with_name("page.html")

# The same definitions the AI was given (news.SYSTEM), in plain words.
HELP = {
    "legal": "an investigation, raid, charge, ban or large penalty by a regulator, agency or court, or alleged fraud or "
             "misconduct, where the company, its promoters, directors or senior managers are the ones accused",
    "accounts": "an auditor resigned, an audit opinion was qualified or adverse, or accounts were restated or irregular",
    "default": "this company missed a debt payment, faces insolvency, or had its credit rating or credit outlook cut",
    "leadership": "a sudden, unplanned exit of the CEO, CFO, managing director or chair, or a fight for control",
    "shock": "a plant shutdown, serious accident, cyberattack, loss of a major contract or licence, product recall, or an "
             "adverse finding by a drug or food regulator",
}
LABEL_RULES = [
    "Work alone. Do not discuss articles with the other reader, and do not look up the stock's red flags on StockIntel, until both of you have finished.",
    "Judge only the headline and summary shown. Do not search for more: the AI saw only this text too.",
    "Count an event that reports, filings or officials say has happened, even if the company disputes it.",
    "Do not tick anything for: a share price fall, weak results, or a broker's downgrade or target cut.",
    "Nor for: a denied rumour, or a case decided in the company's favour.",
    "Nor for: a case against someone else where this company is only the lender, creditor or victim.",
    "Nor for: a tax demand, unless the article calls it a serious risk or it runs to thousands of crores.",
    "Nor for: a planned retirement, an old event given as background, something that might happen later, or trouble at a competitor, customer or the whole market.",
    "“About the company” is No if it is only named in passing, for example in a list of stocks, or if it is a different company with a similar name.",
]
CITATION_RULES = [
    "Work alone, as before.",
    "First question: read only the quoted words. Do they report this kind of trouble at this company?",
    "Second question: every name, number and event in the AI's sentence must be in the headline or summary. If anything is added or changed, answer No.",
]
TASKS = {
    "labels": ("Reading the news", "Answer for every article, then download your answers and send the file back.", LABEL_RULES),
    "final": ("Settling differences", "For both readers together. These are the articles you answered differently.", LABEL_RULES[1:]),
    "citations": ("Checking the AI's citations", "Each item is one flag the AI raised. Answer both questions for every item.", CITATION_RULES),
}


def build(sample: dict, stage: str, slot: str, names: dict) -> str:
    if stage == "citations":
        items = flag_test.flag_items(sample)
        extra = ("kind", "quote", "sentence")
    else:
        items = (flag_test.disagreements(sample, flag_test.stored_labels(sample)) if stage == "final" else list(sample["items"]))
        extra = ("answers",) if stage == "final" else ()
    keep = ("id", "symbol", "title", "summary", "source", "published_at", *extra)   # a list of what may be shown
    items = [{**{k: i[k] for k in keep}, "company": names.get(i["symbol"]) or i["symbol"]} for i in items]
    random.Random(f"{sample['seed']}-{slot}").shuffle(items)   # each reader gets their own order
    title, intro, rules = TASKS[stage]
    pilot = sample["test"].endswith("_pilot")
    data = {"test": sample["test"], "sample": flag_test.sample_id(sample), "stage": stage, "slot": slot,
            "title": f"{title}{' (practice)' if pilot else ''}{'' if slot == 'both' else f': reader {slot}'}",
            "intro": intro, "rules": rules, "items": items,
            "kinds": {k: {"name": news.CATEGORIES[k][0], "help": HELP[k]} for k in flag_test.KINDS}}
    # "<" is escaped so that article text can never end the script element.
    return TEMPLATE.read_text(encoding="utf-8").replace("__DATA__", json.dumps(data, ensure_ascii=False).replace("<", "\\u003c"))
