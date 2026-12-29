"""
src.shortlist.store
Append-only record of the nightly shortlist, in its own file: calls.db and flags.db are never written.

  rule_sets   the frozen rules each list used
  shortlists  one row per list, with the verdict on every BUY. Before the market opens on the call date a rerun may
              add a row if the list changed (the newest counts); after that nothing can be added for that date.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from datetime import datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from src.calls.spec import PUBLISHED
from src.calls.store import CallStore
from src.flags.store import FlagStore
from src.shortlist import rules

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "saved_experiments" / "shortlist" / "shortlist.db"
MARKET_OPEN = time(9, 15, tzinfo=ZoneInfo("Asia/Kolkata"))


class ShortlistStore:
    def __init__(self, db_path: Path | None = None):
        self.db_path = Path(db_path or os.getenv("SHORTLIST_DB") or DEFAULT_DB_PATH)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS rule_sets (
                    rules_hash TEXT PRIMARY KEY, name TEXT NOT NULL, rules_json TEXT NOT NULL, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS shortlists (
                    id INTEGER PRIMARY KEY, rules_hash TEXT NOT NULL, spec_hash TEXT NOT NULL, call_date TEXT NOT NULL,
                    verdicts_json TEXT NOT NULL, created_at TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS shortlists_date ON shortlists (rules_hash, spec_hash, call_date, id);
            """)

    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def get(self, spec_hash: str, call_date: str | None = None) -> dict | None:
        """The list that counts for `call_date` (default: the latest date)."""
        where, params = "rules_hash=? AND spec_hash=?", [rules.rules_hash(), spec_hash]
        if call_date:
            where, params = where + " AND call_date=?", [*params, call_date]
        with closing(self._connect()) as conn:
            row = conn.execute(f"SELECT call_date, verdicts_json, created_at FROM shortlists WHERE {where} "
                               "ORDER BY call_date DESC, id DESC LIMIT 1", params).fetchone()
        return row and {"call_date": row["call_date"], "created_at": row["created_at"],
                        "verdicts": json.loads(row["verdicts_json"])}

    def save(self, spec_hash: str, call_date: str, verdicts: list[dict], now: datetime | None = None) -> str:
        now = now or datetime.now(timezone.utc)
        have = self.get(spec_hash, call_date)
        if have and have["verdicts"] == verdicts:
            return "unchanged"
        if now >= datetime.combine(datetime.fromisoformat(call_date).date(), MARKET_OPEN):
            return "kept" if have else "too_late"
        stamp = now.isoformat(timespec="seconds")
        with closing(self._connect()) as conn, conn:
            conn.execute("INSERT OR IGNORE INTO rule_sets VALUES (?,?,?,?)",
                         (rules.rules_hash(), rules.RULES_NAME, json.dumps(rules.rules_dict(), sort_keys=True), stamp))
            conn.execute("INSERT INTO shortlists (rules_hash, spec_hash, call_date, verdicts_json, created_at) "
                         "VALUES (?,?,?,?,?)", (rules.rules_hash(), spec_hash, call_date, json.dumps(verdicts), stamp))
        return "saved"


def make_shortlist(spec=PUBLISHED, calls: CallStore | None = None, flags: FlagStore | None = None,
                   store: ShortlistStore | None = None, save: bool = True, now: datetime | None = None) -> dict:
    """Shortlist from the latest call sheet and the red-flag results stored beside it."""
    calls, flags = calls or CallStore(), flags or FlagStore()
    call_date = calls.latest_call_date(spec)
    if not call_date:
        return {"state": "no_calls"}
    statuses = {r["symbol"]: r["status"] for r in flags.sheet(spec.spec_hash(), call_date)}
    if not statuses:
        return {"state": "no_flag_checks", "call_date": call_date}
    sheet = calls.calls(spec, call_date=call_date)
    buys = sheet[sheet["call"] == "BUY"][["symbol", "rank", "sector"]].to_dict("records")
    verdicts = rules.choose(buys, statuses)
    state = (store or ShortlistStore()).save(spec.spec_hash(), call_date, verdicts, now) if save else "preview"
    return {"state": state, "call_date": call_date, "rules": rules.RULES_NAME, "buys": len(buys), "verdicts": verdicts}
