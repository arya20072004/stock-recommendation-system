"""
src.flags.store
Append-only SQLite record of red-flag reviews, in its own file: calls.db is never written.

  rule_sets      the frozen rules each review used
  reviews        one row per distinct result for a stock; a new row only when the findings change
  sheet_reviews  which review stood beside each call on the night it was published (never rewritten)
  news_rules     the frozen prompt, model and schema of each news review
  llm_runs       every request to the model: outcome, tokens and raw answer (or the error)
  article_reviews  the verified result for each article and stock
  sheet_news     the news result beside each call; a later run the same night adds a row, the newest is shown
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from src.flags import news, rules

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "saved_experiments" / "flags" / "flags.db"

SCHEMA = """
    CREATE TABLE IF NOT EXISTS rule_sets (
        rules_hash TEXT PRIMARY KEY, name TEXT NOT NULL, rules_json TEXT NOT NULL, created_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS reviews (
        id INTEGER PRIMARY KEY, rules_hash TEXT NOT NULL, symbol TEXT NOT NULL, findings_hash TEXT NOT NULL,
        status TEXT NOT NULL, news_reviewed INTEGER NOT NULL, findings_json TEXT NOT NULL, reviewed_at TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS reviews_symbol ON reviews (rules_hash, symbol, id);
    CREATE TABLE IF NOT EXISTS sheet_reviews (
        rules_hash TEXT NOT NULL, spec_hash TEXT NOT NULL, call_date TEXT NOT NULL, symbol TEXT NOT NULL,
        call TEXT NOT NULL, review_id INTEGER NOT NULL REFERENCES reviews (id), pledges_date TEXT, checked_at TEXT NOT NULL,
        PRIMARY KEY (rules_hash, spec_hash, call_date, symbol));
    CREATE TABLE IF NOT EXISTS news_rules (
        news_hash TEXT PRIMARY KEY, name TEXT NOT NULL, rules_json TEXT NOT NULL, created_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS llm_runs (
        id INTEGER PRIMARY KEY, news_hash TEXT NOT NULL, symbol TEXT NOT NULL, provider TEXT NOT NULL,
        model TEXT NOT NULL, outcome TEXT NOT NULL, error TEXT, prompt_tokens INTEGER NOT NULL,
        completion_tokens INTEGER NOT NULL, articles_json TEXT NOT NULL, raw_json TEXT, created_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS article_reviews (
        id INTEGER PRIMARY KEY, run_id INTEGER NOT NULL REFERENCES llm_runs (id), news_hash TEXT NOT NULL,
        symbol TEXT NOT NULL, article_id TEXT NOT NULL, text_hash TEXT NOT NULL, title TEXT NOT NULL,
        outcome TEXT NOT NULL, findings_json TEXT NOT NULL, dropped_json TEXT NOT NULL, reviewed_at TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS article_reviews_symbol ON article_reviews (news_hash, symbol, id);
    CREATE TABLE IF NOT EXISTS sheet_news (
        id INTEGER PRIMARY KEY, news_hash TEXT NOT NULL, spec_hash TEXT NOT NULL, call_date TEXT NOT NULL,
        symbol TEXT NOT NULL, news_json TEXT NOT NULL, checked_at TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS sheet_news_date ON sheet_news (spec_hash, call_date, symbol, id);
"""


def findings_hash(findings: list[dict], news_reviewed: bool) -> str:
    """Identity of a result. The pledge file's date moves nightly, so it is kept per sheet and is not a change."""
    kept = [{k: v for k, v in f.items() if not (k == "data_date" and f["check"] == "pledge")} for f in findings]
    return hashlib.sha256(json.dumps([kept, news_reviewed], sort_keys=True).encode()).hexdigest()[:16]


class FlagStore:
    def __init__(self, db_path: Path | None = None):
        self.db_path = Path(db_path or os.getenv("FLAGS_DB") or DEFAULT_DB_PATH)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            conn.executescript(SCHEMA)

    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def has_sheet(self, spec_hash: str, call_date: str) -> bool:
        with closing(self._connect()) as conn:
            return conn.execute("SELECT 1 FROM sheet_reviews WHERE rules_hash=? AND spec_hash=? AND call_date=? LIMIT 1",
                                (rules.rules_hash(), spec_hash, call_date)).fetchone() is not None

    def save_sheet(self, spec_hash: str, call_date: str, results: list[dict]) -> dict:
        """results: [{symbol, call, status, news_reviewed, findings}]. One transaction: all of the sheet or none."""
        rh, now = rules.rules_hash(), datetime.now(timezone.utc).isoformat(timespec="seconds")
        new = 0
        with closing(self._connect()) as conn, conn:
            conn.execute("INSERT OR IGNORE INTO rule_sets VALUES (?,?,?,?)",
                         (rh, rules.RULES_NAME, json.dumps(rules.rules_dict(), sort_keys=True), now))
            for r in results:
                fh = findings_hash(r["findings"], r["news_reviewed"])
                last = conn.execute("SELECT id, findings_hash FROM reviews WHERE rules_hash=? AND symbol=? "
                                    "ORDER BY id DESC LIMIT 1", (rh, r["symbol"])).fetchone()
                if last and last["findings_hash"] == fh:
                    review_id = last["id"]
                else:
                    review_id = conn.execute(
                        "INSERT INTO reviews (rules_hash, symbol, findings_hash, status, news_reviewed, findings_json, "
                        "reviewed_at) VALUES (?,?,?,?,?,?,?)",
                        (rh, r["symbol"], fh, r["status"], int(r["news_reviewed"]), json.dumps(r["findings"]),
                         now)).lastrowid
                    new += 1
                pledges_date = next((f["data_date"] for f in r["findings"] if f["check"] == "pledge"), None)
                conn.execute("INSERT OR IGNORE INTO sheet_reviews VALUES (?,?,?,?,?,?,?,?)",
                             (rh, spec_hash, call_date, r["symbol"], r["call"], review_id, pledges_date, now))
        return {"stocks": len(results), "new_reviews": new, "unchanged": len(results) - new}

    def latest_date(self, spec_hash: str) -> str | None:
        with closing(self._connect()) as conn:
            return conn.execute("SELECT MAX(call_date) FROM sheet_reviews WHERE rules_hash=? AND spec_hash=?",
                                (rules.rules_hash(), spec_hash)).fetchone()[0]

    def sheet(self, spec_hash: str, call_date: str, symbol: str | None = None) -> list[dict]:
        query = ("SELECT s.symbol, s.call, s.call_date, s.checked_at, s.pledges_date, r.status, r.news_reviewed, r.findings_json, "
                 "r.reviewed_at FROM sheet_reviews s JOIN reviews r ON r.id=s.review_id "
                 "WHERE s.rules_hash=? AND s.spec_hash=? AND s.call_date=?")
        params = [rules.rules_hash(), spec_hash, call_date]
        if symbol:
            query += " AND s.symbol=?"
            params.append(symbol)
        with closing(self._connect()) as conn:
            rows = conn.execute(query + " ORDER BY s.symbol", params).fetchall()
            news = self._sheet_news(conn, spec_hash, call_date)
        return [_row(row, news.get(row["symbol"])) for row in rows]

    # ------------------------------------------------------------ news

    @staticmethod
    def _sheet_news(conn, spec_hash: str, call_date: str) -> dict:
        rows = conn.execute("SELECT symbol, news_json, checked_at FROM sheet_news WHERE spec_hash=? AND call_date=? "
                            "ORDER BY id", (spec_hash, call_date)).fetchall()
        return {r["symbol"]: {**json.loads(r["news_json"]), "checked_at": r["checked_at"]} for r in rows}

    def llm_usage(self, since: datetime) -> dict:
        """Requests and tokens used since a naive-UTC time, across every version of the rules."""
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT COUNT(*) n, COALESCE(SUM(prompt_tokens + completion_tokens), 0) t FROM llm_runs "
                               "WHERE created_at>=? AND outcome!='unavailable'",
                               (since.replace(tzinfo=timezone.utc).isoformat(timespec="seconds"),)).fetchone()
        return {"requests": row["n"], "tokens": row["t"]}

    def save_llm_run(self, run: dict, results: list[dict]) -> None:
        nh, now = news.news_hash(), _now()
        with closing(self._connect()) as conn, conn:
            conn.execute("INSERT OR IGNORE INTO news_rules VALUES (?,?,?,?)",
                         (nh, news.NEWS_NAME, json.dumps(news.news_rules(), sort_keys=True), now))
            run_id = conn.execute(
                "INSERT INTO llm_runs (news_hash, symbol, provider, model, outcome, error, prompt_tokens, "
                "completion_tokens, articles_json, raw_json, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (nh, run["symbol"], run["provider"], run["model"], run["outcome"], run.get("error"),
                 run.get("prompt_tokens", 0), run.get("completion_tokens", 0), json.dumps(run["articles"]),
                 json.dumps(run["raw"]) if "raw" in run else None, now)).lastrowid
            conn.executemany(
                "INSERT INTO article_reviews (run_id, news_hash, symbol, article_id, text_hash, title, outcome, "
                "findings_json, dropped_json, reviewed_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                [(run_id, nh, run["symbol"], r["article"]["id"], news.text_hash(r["article"]), r["article"]["title"],
                  r["outcome"], json.dumps(r["findings"]), json.dumps(r["dropped"]), now) for r in results])

    def article_reviews(self, symbol: str) -> tuple[dict, dict]:
        """({(article id, text hash): latest result}, {same key: times asked}) under the current news rules."""
        latest, attempts = {}, {}
        with closing(self._connect()) as conn:
            for r in conn.execute("SELECT article_id, text_hash, outcome, findings_json FROM article_reviews "
                                  "WHERE news_hash=? AND symbol=? ORDER BY id", (news.news_hash(), symbol)):
                key = (r["article_id"], r["text_hash"])
                latest[key] = {"outcome": r["outcome"], "findings": json.loads(r["findings_json"])}
                attempts[key] = attempts.get(key, 0) + 1
        return latest, attempts

    def save_sheet_news(self, spec_hash: str, call_date: str, results: dict) -> int:
        """Adds a row for each stock whose news result differs from the one already beside this call."""
        nh, now, added = news.news_hash(), _now(), 0
        with closing(self._connect()) as conn, conn:
            have = self._sheet_news(conn, spec_hash, call_date)
            for symbol, result in results.items():
                old = {k: v for k, v in have.get(symbol, {}).items() if k != "checked_at"}
                if old == result:
                    continue
                conn.execute("INSERT INTO sheet_news (news_hash, spec_hash, call_date, symbol, news_json, checked_at) "
                             "VALUES (?,?,?,?,?,?)", (nh, spec_hash, call_date, symbol, json.dumps(result), now))
                added += 1
        return added


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _row(row, news_result: dict | None) -> dict:
    out = dict(row)
    pledges_date = out.pop("pledges_date")
    findings = json.loads(out.pop("findings_json"))
    for f in findings:
        if f["check"] == "pledge":
            f["data_date"] = pledges_date
    # The status is worked out from the two stored halves; reviews.status is the numbers alone.
    return {**out, "status": rules.overall_status(findings, news_result), "findings": findings, "news": news_result,
            "news_reviewed": (news_result or {}).get("state") == "reviewed"}
