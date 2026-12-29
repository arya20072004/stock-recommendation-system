"""
The blind test of the AI news review (src/evaluation/, plan in docs/evaluation/flag-test-protocol.md).

    python scripts/flag_test.py freeze               # once, before the window opens: fix the stocks and rules
    python scripts/flag_test.py read                 # nightly (step 8 of the 21:30 task): AI reads test articles
    python scripts/flag_test.py status               # where the test is, without showing any AI answer
    python scripts/flag_test.py draw                 # after the window: draw the articles, make the readers' pages
    python scripts/flag_test.py add labels 1 FILE    # store a reader's answers (labels or citations, reader 1 or 2)
    python scripts/flag_test.py add final both FILE  # store the answers settled together
    python scripts/flag_test.py score                # results, once every answer is in

Add --pilot to draw, add and score for the practice round, which never counts.
Exit codes: 0 fine, 4 the step cannot run yet, 5 the AI reading stopped early, 1 error.
"""

import argparse
import json
import logging
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("freeze", "read", "status"):
        sub.add_parser(name)
    for name in ("draw", "add", "score"):
        p = sub.add_parser(name)
        p.add_argument("--pilot", action="store_true")
        if name == "add":
            p.add_argument("stage", choices=["labels", "final", "citations"])
            p.add_argument("slot", choices=["1", "2", "both"])
            p.add_argument("file")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    sys.stdout.reconfigure(encoding="utf-8")
    from src.evaluation.flag_test import TestError

    try:
        return globals()[f"cmd_{args.cmd}"](args)
    except TestError as ex:
        print(ex)
        return 4


def _show(data) -> None:
    print(json.dumps(data, indent=1, ensure_ascii=False))


def _names() -> dict:
    from src.market.universe import _names_cache

    return _names_cache()


def _sheet():
    from src.calls.spec import PUBLISHED
    from src.calls.store import CallStore

    store = CallStore()
    date = store.latest_call_date(PUBLISHED)
    return store.calls(PUBLISHED, call_date=date).to_dict(orient="records") if date else []


def cmd_freeze(_args) -> int:
    from src.evaluation import flag_test as t

    plan = {"call_date": (_sheet() or [{}])[0].get("call_date"), **t.make_plan(_sheet())}
    t.PLAN_PATH.parent.mkdir(parents=True, exist_ok=True)
    t._write_once(t.PLAN_PATH, plan)
    _show({**plan, "stocks": {k: len(v) for k, v in plan["stocks"].items()}})
    return 0


def cmd_read(_args) -> int:
    from src.evaluation import flag_test as t
    from src.flags.store import FlagStore

    out = t.read_window(FlagStore(), _names())
    _show(out)
    return 5 if out.get("errors") or out.get("stopped") not in (None, "request limit for this run") else 0


def cmd_status(_args) -> int:
    from src.evaluation import flag_test as t
    from src.flags.store import FlagStore

    plan = t.load_plan()
    pairs = t.add_answers(t.load_pairs(plan["stocks"], *plan["window_utc"]), FlagStore())
    _show({"window_utc": plan["window_utc"], "articles_so_far": len(pairs), "read_by_ai": sum(p["ai"] is not None for p in pairs),
           "could_not_be_verified": sum(p["gave_up"] for p in pairs), "files": sorted(p.name for p in t.folder().iterdir())})
    return 0


def _pages(sample: dict, stage: str, pilot: bool) -> None:
    from src.evaluation import flag_test as t
    from src.evaluation.page import build

    for slot in ("both",) if stage == "final" else t.SLOTS:
        path = t.folder(pilot) / f"{stage}_{slot}.html"
        path.write_text(build(sample, stage, slot, _names()), encoding="utf-8")
        print(f"Page for {'both readers' if slot == 'both' else f'reader {slot}'}: {path}")


def cmd_draw(args) -> int:
    from src.evaluation import flag_test as t
    from src.flags.store import FlagStore

    if args.pilot:
        stocks = {"buy": [r["symbol"] for r in _sheet() if r["call"] == "BUY"]}
        sample = t.draw_pilot(FlagStore(), stocks)
    else:
        sample = t.draw_test(FlagStore())
    print(f"{len(sample['items'])} articles drawn from {sample['read_by_ai']}. Do not show anyone sample.json: it has the AI's answers.")
    _pages(sample, "labels", args.pilot)
    return 0


def cmd_add(args) -> int:
    from src.evaluation import flag_test as t

    if (args.stage == "final") != (args.slot == "both"):
        raise t.TestError("Use `both` with final, and 1 or 2 with labels and citations.")
    folder, sample = t.folder(args.pilot), t._read(t.folder(args.pilot) / "sample.json")
    print(f"Stored {t.store_answers(args.file, args.stage, args.slot, sample)} answers.")
    if args.stage == "labels" and all((folder / f"labels_{s}.json").exists() for s in t.SLOTS):
        differ = len(t.disagreements(sample, t.stored_labels(sample)))
        print(f"Both readers are in. They differ on {differ} articles.")
        if differ:
            _pages(sample, "final", args.pilot)
        if t.flag_items(sample):   # only now: this page shows the AI's answers
            _pages(sample, "citations", args.pilot)
    return 0


def cmd_score(args) -> int:
    from src.evaluation import flag_test as t
    from src.evaluation.metrics import score

    sample = t._read(t.folder(args.pilot) / "sample.json")
    labels, final = t.stored_labels(sample), t.final_labels(sample)
    citations = t.stored_labels(sample, "citations") if t.flag_items(sample) else None
    out = score(sample, final, labels, citations)
    if args.pilot:
        print("PRACTICE ROUND: only the readers' agreement means anything here.")
        _show({"readers": out["readers"], "differed_on": [i["title"] for i in t.disagreements(sample, labels)]})
        return 0
    (t.folder() / "results.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    _show(out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
