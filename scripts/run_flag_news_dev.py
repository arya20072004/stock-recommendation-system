"""
Scores the news-review prompt on the development set (docs/flags/news_dev_set.json). Uses about 13 of the day's 100
free Groq requests and stores nothing. For checking a new prompt version before it is frozen, not for reporting.

    python scripts/run_flag_news_dev.py [--symbols AGIIL ZEEL]
"""

import argparse
import json
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbols", nargs="*")
    args = parser.parse_args()
    from src.flags import news
    from src.flags.llm import GroqClient
    from src.market.news_feeds import _collection
    from src.market.universe import _names_cache

    with open(os.path.join(PROJECT_ROOT, "docs", "flags", "news_dev_set.json"), encoding="utf-8") as fh:
        labels = json.load(fh)["articles"]
    coll, client, names = _collection(), GroqClient(news.MODEL, news.EFFORT), _names_cache()
    n = {"right": 0, "missed": 0, "false_alarm": 0, "wrong_kind": 0, "unverified": 0}
    tokens = 0
    for symbol, wanted in labels.items():
        if args.symbols and symbol not in args.symbols:
            continue
        docs = [coll.find_one({"_id": {"$regex": f"^{prefix}"}}) for prefix in wanted]
        batch = [{"title": d["title"], "summary": d.get("summary") or "", "published_at": d["published_at"].isoformat()}
                 for d in docs if d]
        answer = client.ask(news.SYSTEM, news.user_prompt(symbol, names.get(symbol) or symbol, batch), news.SCHEMA)
        tokens += answer["prompt_tokens"] + answer["completion_tokens"]
        expected = [w for w, d in zip(wanted.values(), docs) if d]
        for want, result in zip(expected, news.check_answer(answer["data"], batch)):
            got = [f["category"] for f in result["findings"]]
            kind = ("unverified" if result["outcome"] == "unverified" else "right" if bool(want) == bool(got)
                    and set(got) <= set(want) else "missed" if not got else "false_alarm" if not want else "wrong_kind")
            n[kind] += 1
            print(f"{kind:<11} {symbol:<10} {result['article']['title'][:80]}")
            for f in result["findings"]:
                print(f"{'':12}{f['category']}: {f['text']}")
            for d in result["dropped"]:
                print(f"{'':12}dropped: {d}")
    print(json.dumps({**n, "tokens": tokens}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
