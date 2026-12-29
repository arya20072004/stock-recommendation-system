"""
src.accounts.store
SQLite store for the team's accounts, their login sessions and their watchlists.

    users           one row per account; only a scrypt hash of the password is kept
    sessions        one row per signed-in browser; only a SHA-256 of the cookie's token is kept
    login_attempts  recent failed logins, to slow down password guessing
    watchlist       one row per (user, ticker)
    sizing          capital and risk per trade, for users who entered them

The database lives in data/user/accounts.db (ACCOUNTS_DB overrides it). There is no sign-up: accounts are made
with scripts/users.py.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path

from werkzeug.security import check_password_hash, generate_password_hash

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "user" / "accounts.db"

SESSION_DAYS = 30
MAX_ATTEMPTS = 5            # failed logins per username ...
ATTEMPT_MINUTES = 15        # ... in this window
MIN_PASSWORD, MAX_PASSWORD = 10, 200
MAX_WATCHLIST = 500
USERNAME = re.compile(r"[a-z0-9][a-z0-9._-]{1,29}")
TICKER = re.compile(r"[A-Z0-9&-]{1,20}(\.NS)?")


class AccountError(ValueError):
    """The request cannot be done; the message is safe to show."""


class TooManyAttempts(AccountError):
    pass


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _stamp(when: datetime) -> str:
    return when.isoformat(timespec="seconds")


def _digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


@lru_cache(maxsize=1)
def _dummy_hash() -> str:
    return generate_password_hash(secrets.token_urlsafe(16))


def check_new_password(password) -> str:
    if not isinstance(password, str) or not MIN_PASSWORD <= len(password) <= MAX_PASSWORD:
        raise AccountError(f"Use a password of at least {MIN_PASSWORD} characters.")
    return password


class AccountStore:
    def __init__(self, db_path: Path | str | None = None):
        self.db_path = Path(db_path or os.environ.get("ACCOUNTS_DB") or DEFAULT_DB_PATH)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, username TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
                    password_hash TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS sessions (
                    token_hash TEXT PRIMARY KEY, user_id INTEGER NOT NULL, created_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS login_attempts (username TEXT NOT NULL, at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS watchlist (
                    user_id INTEGER NOT NULL, ticker TEXT NOT NULL, added_at TEXT NOT NULL,
                    PRIMARY KEY (user_id, ticker));
                CREATE TABLE IF NOT EXISTS sizing (
                    user_id INTEGER PRIMARY KEY, capital REAL NOT NULL, risk_pct REAL NOT NULL, updated_at TEXT NOT NULL);
            """)

    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    # ------------------------------------------------------------ accounts

    def add_user(self, username: str, name: str, password: str) -> dict:
        username = username.strip().lower()
        if not USERNAME.fullmatch(username):
            raise AccountError("Usernames are 2 to 30 letters, digits, dots, dashes or underscores.")
        hashed = generate_password_hash(check_new_password(password))
        try:
            with self._connect() as conn:
                conn.execute("INSERT INTO users (username, name, password_hash, created_at) VALUES (?, ?, ?, ?)",
                             (username, name.strip() or username, hashed, _stamp(_now())))
        except sqlite3.IntegrityError:
            raise AccountError(f"The account {username} already exists.") from None
        return self.find(username)

    def find(self, username: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT id, username, name, active, created_at FROM users WHERE username = ?",
                               (username.strip().lower(),)).fetchone()
        return dict(row) if row else None

    def users(self) -> list[dict]:
        with self._connect() as conn:
            return [dict(r) for r in conn.execute("SELECT id, username, name, active, created_at FROM users ORDER BY id")]

    def set_password(self, user_id: int, password: str, keep_token: str | None = None) -> None:
        """Change the password and sign out every other browser."""
        hashed = generate_password_hash(check_new_password(password))
        with self._connect() as conn:
            conn.execute("UPDATE users SET password_hash = ? WHERE id = ?", (hashed, user_id))
            conn.execute("DELETE FROM sessions WHERE user_id = ? AND token_hash != ?",
                         (user_id, _digest(keep_token or "")))

    def set_active(self, user_id: int, active: bool) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE users SET active = ? WHERE id = ?", (int(active), user_id))
            if not active:
                conn.execute("DELETE FROM sessions WHERE user_id = ?", (user_id,))

    # ------------------------------------------------------------ login

    def verify(self, username: str, password: str) -> dict | None:
        """The account when the password is right. Unknown names take as long and are limited like real ones."""
        username, password = str(username or "").strip().lower()[:100], str(password or "")[:MAX_PASSWORD + 1]
        now = _now()
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("DELETE FROM login_attempts WHERE at < ?", (_stamp(now - timedelta(minutes=ATTEMPT_MINUTES)),))
            tries = conn.execute("SELECT COUNT(*) FROM login_attempts WHERE username = ?", (username,)).fetchone()[0]
            if tries < MAX_ATTEMPTS:   # counted before the check, so parallel guesses cannot slip through
                conn.execute("INSERT INTO login_attempts VALUES (?, ?)", (username, _stamp(now)))
            row = conn.execute("SELECT * FROM users WHERE username = ? AND active = 1", (username,)).fetchone()
        if tries >= MAX_ATTEMPTS:
            raise TooManyAttempts(f"Too many attempts. Try again in {ATTEMPT_MINUTES} minutes.")
        if not check_password_hash(row["password_hash"] if row else _dummy_hash(), password) or not row:
            return None
        with self._connect() as conn:
            conn.execute("DELETE FROM login_attempts WHERE username = ?", (username,))
        return {k: row[k] for k in ("id", "username", "name")}

    def open_session(self, user_id: int) -> str:
        token, now = secrets.token_urlsafe(32), _now()
        with self._connect() as conn:
            conn.execute("DELETE FROM sessions WHERE expires_at < ?", (_stamp(now),))
            conn.execute("INSERT INTO sessions VALUES (?, ?, ?, ?)",
                         (_digest(token), user_id, _stamp(now), _stamp(now + timedelta(days=SESSION_DAYS))))
        return token

    def session_user(self, token: str | None) -> dict | None:
        if not token:
            return None
        with self._connect() as conn:
            row = conn.execute(
                "SELECT u.id, u.username, u.name FROM sessions s JOIN users u ON u.id = s.user_id "
                "WHERE s.token_hash = ? AND s.expires_at > ? AND u.active = 1", (_digest(token), _stamp(_now()))).fetchone()
        return dict(row) if row else None

    def close_session(self, token: str | None) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM sessions WHERE token_hash = ?", (_digest(token or ""),))

    # ------------------------------------------------------------ watchlist

    def watchlist(self, user_id: int) -> list[str]:
        with self._connect() as conn:
            return [r["ticker"] for r in conn.execute(
                "SELECT ticker FROM watchlist WHERE user_id = ? ORDER BY added_at, rowid", (user_id,))]

    def watch(self, user_id: int, tickers: list[str]) -> list[str]:
        if not all(isinstance(t, str) and TICKER.fullmatch(t) for t in tickers):
            raise AccountError("That is not a stock symbol.")
        current = self.watchlist(user_id)
        if len(set(current) | set(tickers)) > MAX_WATCHLIST:
            raise AccountError(f"A watchlist can hold {MAX_WATCHLIST} stocks.")
        with self._connect() as conn:
            conn.executemany("INSERT OR IGNORE INTO watchlist VALUES (?, ?, ?)",
                             [(user_id, t, _stamp(_now())) for t in tickers])
        return self.watchlist(user_id)

    def unwatch(self, user_id: int, ticker: str) -> list[str]:
        with self._connect() as conn:
            conn.execute("DELETE FROM watchlist WHERE user_id = ? AND ticker = ?", (user_id, ticker))
        return self.watchlist(user_id)

    # ------------------------------------------------------------ sizing settings

    def sizing(self, user_id: int) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT capital, risk_pct FROM sizing WHERE user_id = ?", (user_id,)).fetchone()
        return dict(row) if row else None

    def set_sizing(self, user_id: int, settings: tuple[float, float] | None) -> None:
        """Save (capital, risk %), or remove them with None."""
        with self._connect() as conn:
            if settings is None:
                conn.execute("DELETE FROM sizing WHERE user_id = ?", (user_id,))
            else:
                conn.execute("INSERT OR REPLACE INTO sizing VALUES (?, ?, ?, ?)", (user_id, *settings, _stamp(_now())))
