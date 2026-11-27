"""
src.shadow.store
Isolated, append-only SQLite store for shadow predictions and their outcomes.

Predictions are immutable: (candidate_id, as_of_date, ticker) is the primary
key and rows are only ever INSERT OR IGNOREd. Outcomes live in a separate table
and are written once when the horizon has elapsed.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "saved_experiments" / "shadow" / "shadow_predictions.db"


class ShadowStoreError(Exception):
    pass


class ShadowStore:
    def __init__(self, db_path: Path | None = None):
        self.db_path = Path(db_path) if db_path else DEFAULT_DB_PATH
        name = self.db_path.name.lower()
        if any(token in name for token in ("model_registry", "stock_market", "prediction_history")):
            raise ShadowStoreError(f"Refusing to use a production-looking path: {self.db_path}")
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS predictions (
                    candidate_id TEXT NOT NULL,
                    spec_hash TEXT NOT NULL,
                    as_of_date TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    horizon INTEGER NOT NULL,
                    score REAL,
                    p_sell REAL, p_hold REAL, p_buy REAL,
                    predicted_class TEXT,
                    panel_end_date TEXT NOT NULL,
                    git_commit TEXT,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (candidate_id, as_of_date, ticker)
                );
                CREATE TABLE IF NOT EXISTS outcomes (
                    candidate_id TEXT NOT NULL,
                    as_of_date TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    fwd_ret REAL,
                    rel_fwd_ret REAL,
                    settled_at TEXT NOT NULL,
                    PRIMARY KEY (candidate_id, as_of_date, ticker)
                );
                CREATE TABLE IF NOT EXISTS runs (
                    run_at TEXT NOT NULL,
                    candidate_id TEXT NOT NULL,
                    as_of_date TEXT,
                    status TEXT NOT NULL,
                    detail TEXT
                );
            """)

    def _connect(self):
        return sqlite3.connect(self.db_path)

    # -------------------------------------------------------------- writes

    def spec_hashes(self, candidate_id: str) -> set[str]:
        with self._connect() as conn:
            rows = conn.execute("SELECT DISTINCT spec_hash FROM predictions WHERE candidate_id = ?",
                                (candidate_id,)).fetchall()
        return {r[0] for r in rows}

    def insert_predictions(self, frame: pd.DataFrame) -> int:
        cols = ["candidate_id", "spec_hash", "as_of_date", "ticker", "horizon", "score",
                "p_sell", "p_hold", "p_buy", "predicted_class", "panel_end_date", "git_commit", "created_at"]
        with self._connect() as conn:
            before = conn.total_changes
            conn.executemany(
                f"INSERT OR IGNORE INTO predictions ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                frame[cols].itertuples(index=False, name=None),
            )
            return conn.total_changes - before

    def insert_outcomes(self, frame: pd.DataFrame) -> int:
        cols = ["candidate_id", "as_of_date", "ticker", "fwd_ret", "rel_fwd_ret", "settled_at"]
        with self._connect() as conn:
            before = conn.total_changes
            conn.executemany(
                f"INSERT OR IGNORE INTO outcomes ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                frame[cols].itertuples(index=False, name=None),
            )
            return conn.total_changes - before

    def log_run(self, candidate_id: str, as_of_date, status: str, detail: str = "") -> None:
        with self._connect() as conn:
            conn.execute("INSERT INTO runs VALUES (?, ?, ?, ?, ?)",
                         (datetime.now(timezone.utc).isoformat(), candidate_id,
                          None if as_of_date is None else str(as_of_date), status, detail[:2000]))

    # -------------------------------------------------------------- reads

    def predictions(self, candidate_id: str | None = None) -> pd.DataFrame:
        query = "SELECT * FROM predictions" + (" WHERE candidate_id = ?" if candidate_id else "")
        with self._connect() as conn:
            return pd.read_sql_query(query, conn, params=(candidate_id,) if candidate_id else None)

    def unsettled(self, candidate_id: str) -> pd.DataFrame:
        with self._connect() as conn:
            return pd.read_sql_query(
                """SELECT p.* FROM predictions p
                   LEFT JOIN outcomes o USING (candidate_id, as_of_date, ticker)
                   WHERE p.candidate_id = ? AND o.settled_at IS NULL""",
                conn, params=(candidate_id,))

    def settled(self, candidate_id: str) -> pd.DataFrame:
        with self._connect() as conn:
            return pd.read_sql_query(
                """SELECT p.*, o.fwd_ret, o.rel_fwd_ret, o.settled_at FROM predictions p
                   JOIN outcomes o USING (candidate_id, as_of_date, ticker)
                   WHERE p.candidate_id = ?""",
                conn, params=(candidate_id,))
