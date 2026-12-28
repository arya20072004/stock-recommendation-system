"""
src.flags.store
Append-only SQLite record of red-flag reviews, in its own file: calls.db is never written.

  rule_sets      the frozen rules each review used
  reviews        one row per distinct result for a stock; a new row only when the findings change
  sheet_reviews  which review stood beside each call on the night it was published (never rewritten)
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from src.flags import rules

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
        return [_row(row) for row in rows]


def _row(row) -> dict:
    out = dict(row)
    pledges_date = out.pop("pledges_date")
    findings = json.loads(out.pop("findings_json"))
    for f in findings:
        if f["check"] == "pledge":
            f["data_date"] = pledges_date
    return {**out, "news_reviewed": bool(out["news_reviewed"]), "findings": findings}
