"""
src.alerts.store
Who gets Telegram messages, and what they were already told. Kept in the accounts database.

    telegram        one row per account that turned alerts on: its chat and the last weekly summary sent
    telegram_codes  one-time codes that link a chat to an account; only a SHA-256 is kept, for 15 minutes
    alerted         the action last sent for each position, so the same one is not sent every night
"""

from __future__ import annotations

import hashlib
import os
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.accounts.store import DEFAULT_DB_PATH

CODE_MINUTES = 15
CODE_LETTERS, CODE_LENGTH = "abcdefghjkmnpqrstuvwxyz23456789", 10   # typed on a phone, so no 0/o or 1/i/l


def _stamp(when: datetime | None = None) -> str:
    return (when or datetime.now(timezone.utc)).isoformat(timespec="seconds")


def _digest(code: str) -> str:
    return hashlib.sha256(code.lower().encode()).hexdigest()   # phones like to start with a capital


class AlertStore:
    def __init__(self, db_path: Path | str | None = None):
        self.db_path = Path(db_path or os.environ.get("ACCOUNTS_DB") or DEFAULT_DB_PATH)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS telegram (
                    user_id INTEGER PRIMARY KEY, chat_id INTEGER NOT NULL, linked_at TEXT NOT NULL, week TEXT);
                CREATE TABLE IF NOT EXISTS telegram_codes (
                    code_hash TEXT PRIMARY KEY, user_id INTEGER NOT NULL, expires_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS alerted (
                    position_id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, action TEXT NOT NULL, at TEXT NOT NULL);
            """)

    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    # ------------------------------------------------------------ linking

    def new_code(self, user_id: int) -> str:
        """A fresh code; any earlier one for this account stops working."""
        code = "".join(secrets.choice(CODE_LETTERS) for _ in range(CODE_LENGTH))
        with self._connect() as conn:
            conn.execute("DELETE FROM telegram_codes WHERE user_id = ? OR expires_at < ?", (user_id, _stamp()))
            conn.execute("INSERT INTO telegram_codes VALUES (?, ?, ?)", (
                _digest(code), user_id, _stamp(datetime.now(timezone.utc) + timedelta(minutes=CODE_MINUTES))))
        return code

    def link(self, code: str, chat_id: int) -> int | None:
        """Use up a code: the account it belongs to now writes to this chat. None when it is wrong or too old."""
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT user_id FROM telegram_codes WHERE code_hash = ? AND expires_at >= ?",
                               (_digest(code), _stamp())).fetchone()
            if not row:
                return None
            user_id = row["user_id"]
            conn.execute("DELETE FROM telegram_codes WHERE user_id = ?", (user_id,))
            conn.execute("DELETE FROM alerted WHERE user_id = ?", (user_id,))   # a new chat starts from today's state
            conn.execute("INSERT OR REPLACE INTO telegram VALUES (?, ?, ?, NULL)", (user_id, chat_id, _stamp()))
        return user_id

    def get(self, user_id: int) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM telegram WHERE user_id = ?", (user_id,)).fetchone()
        return dict(row) if row else None

    def unlink(self, user_id: int) -> None:
        with self._connect() as conn:
            for table in ("telegram", "telegram_codes", "alerted"):
                conn.execute(f"DELETE FROM {table} WHERE user_id = ?", (user_id,))

    def unlink_chat(self, chat_id: int) -> int:
        with self._connect() as conn:
            users = [r["user_id"] for r in conn.execute("SELECT user_id FROM telegram WHERE chat_id = ?", (chat_id,))]
        for user_id in users:
            self.unlink(user_id)
        return len(users)

    # ------------------------------------------------------------ what was sent

    def alerted(self, user_id: int) -> dict[int, str]:
        with self._connect() as conn:
            return {r["position_id"]: r["action"] for r in
                    conn.execute("SELECT position_id, action FROM alerted WHERE user_id = ?", (user_id,))}

    def set_alerted(self, user_id: int, actions: dict[int, str]) -> None:
        """Replace what this account was told. A position back on plan drops out, so a later problem is sent again."""
        with self._connect() as conn:
            conn.execute("DELETE FROM alerted WHERE user_id = ?", (user_id,))
            conn.executemany("INSERT INTO alerted VALUES (?, ?, ?, ?)",
                             [(position_id, user_id, action, _stamp()) for position_id, action in actions.items()])

    def set_week(self, user_id: int, week: str) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE telegram SET week = ? WHERE user_id = ?", (week, user_id))
