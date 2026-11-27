"""
src.positions.store
SQLite store for the user's holdings and their nightly reviews.

    positions  one row per holding (open or closed); edits update the row in place
    reviews    one row per (position, data date): the advisor's action that night, so the
               site can say "new since yesterday" when an action changes

The database lives in data/user/positions.db (POSITIONS_DB overrides it). There are no
accounts: this is a single-user, local app.
"""

from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "user" / "positions.db"

FIELDS = ["id", "symbol", "qty", "buy_price", "buy_date", "profile", "note", "status", "sell_price", "sell_date",
          "created_at", "updated_at"]
EDITABLE = {"symbol", "qty", "buy_price", "buy_date", "profile", "note"}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class PositionStore:
    def __init__(self, db_path: Path | str | None = None):
        self.db_path = Path(db_path or os.environ.get("POSITIONS_DB") or DEFAULT_DB_PATH)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS positions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL, qty REAL, buy_price REAL NOT NULL, buy_date TEXT NOT NULL,
                    profile TEXT NOT NULL DEFAULT 'protect', note TEXT,
                    status TEXT NOT NULL DEFAULT 'OPEN', sell_price REAL, sell_date TEXT,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS reviews (
                    position_id INTEGER NOT NULL, as_of TEXT NOT NULL, action TEXT NOT NULL,
                    payload TEXT NOT NULL, created_at TEXT NOT NULL,
                    PRIMARY KEY (position_id, as_of));
            """)

    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    # ------------------------------------------------------------ positions

    def list(self, status: str | None = None) -> list[dict]:
        sql, args = "SELECT * FROM positions", ()
        if status:
            sql, args = sql + " WHERE status = ?", (status,)
        with self._connect() as conn:
            return [dict(r) for r in conn.execute(sql + " ORDER BY buy_date DESC, id DESC", args)]

    def get(self, position_id: int) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM positions WHERE id = ?", (position_id,)).fetchone()
        return dict(row) if row else None

    def add(self, symbol: str, buy_price: float, buy_date: str, qty: float | None = None,
            profile: str = "protect", note: str | None = None) -> dict:
        now = _now()
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO positions (symbol, qty, buy_price, buy_date, profile, note, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (symbol, qty, buy_price, buy_date, profile, note, now, now))
            new_id = cur.lastrowid
        return self.get(new_id)

    def update(self, position_id: int, **changes) -> dict | None:
        changes = {k: v for k, v in changes.items() if k in EDITABLE}
        if changes:
            sets = ", ".join(f"{k} = ?" for k in changes)
            with self._connect() as conn:
                conn.execute(f"UPDATE positions SET {sets}, updated_at = ? WHERE id = ?",
                             (*changes.values(), _now(), position_id))
                # The plan depends on price, date and profile: old reviews no longer describe it.
                if changes.keys() & {"symbol", "buy_price", "buy_date", "profile"}:
                    conn.execute("DELETE FROM reviews WHERE position_id = ?", (position_id,))
        return self.get(position_id)

    def close(self, position_id: int, sell_price: float, sell_date: str) -> dict | None:
        with self._connect() as conn:
            conn.execute("UPDATE positions SET status = 'CLOSED', sell_price = ?, sell_date = ?, updated_at = ? "
                         "WHERE id = ?", (sell_price, sell_date, _now(), position_id))
        return self.get(position_id)

    def reopen(self, position_id: int) -> dict | None:
        with self._connect() as conn:
            conn.execute("UPDATE positions SET status = 'OPEN', sell_price = NULL, sell_date = NULL, updated_at = ? "
                         "WHERE id = ?", (_now(), position_id))
        return self.get(position_id)

    def delete(self, position_id: int) -> bool:
        with self._connect() as conn:
            conn.execute("DELETE FROM reviews WHERE position_id = ?", (position_id,))
            cur = conn.execute("DELETE FROM positions WHERE id = ?", (position_id,))
        return cur.rowcount > 0

    # ------------------------------------------------------------ reviews

    def save_review(self, position_id: int, as_of: str, action: str, payload: dict) -> None:
        with self._connect() as conn:
            conn.execute("INSERT OR REPLACE INTO reviews (position_id, as_of, action, payload, created_at) "
                         "VALUES (?, ?, ?, ?, ?)", (position_id, as_of, action, json.dumps(payload, default=str), _now()))

    def previous_action(self, position_id: int, before: str) -> dict | None:
        """The most recent stored review strictly before the data date `before`."""
        with self._connect() as conn:
            row = conn.execute("SELECT as_of, action FROM reviews WHERE position_id = ? AND as_of < ? "
                               "ORDER BY as_of DESC LIMIT 1", (position_id, before)).fetchone()
        return dict(row) if row else None

    def review_history(self, position_id: int) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("SELECT as_of, action FROM reviews WHERE position_id = ? ORDER BY as_of",
                                (position_id,)).fetchall()
        return [dict(r) for r in rows]
