"""
src.calls.store
Append-only SQLite store for published calls and their outcomes: the forward
track record users can check.

Calls are immutable: (spec_hash, call_date, symbol) is the primary key and rows
are only INSERT OR IGNOREd. Outcomes are written once, after the holding window.
The one exception is `call_since` (added 2026-11-28): it is derived from the stored
call history alone, so it is backfilled once for rows written before it existed.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.calls.spec import CallSpec

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "saved_experiments" / "calls" / "calls.db"

CALL_COLUMNS = ["call_date", "data_through", "symbol", "rank", "sector", "in_nifty500", "call", "call_since",
                "exp_r", "rank_pct",
                "p_stop", "p_timeout", "p_target", "ref_price", "stop_pct", "stop_price", "target_pct",
                "target_price", "review_date", "liq_rank", "fo_eligible", "reasons_for", "reasons_against",
                "notes", "universe_size"]
TEXT_COLUMNS = {"call_date", "data_through", "symbol", "sector", "call", "call_since", "review_date", "reasons_for",
                "reasons_against", "notes"}
OUTCOME_COLUMNS = ["call_date", "symbol", "plan_outcome", "plan_net", "plan_r", "ret_60", "ret_60_excess",
                   "window_end"]


class CallStore:
    def __init__(self, db_path: Path | None = None):
        self.db_path = Path(db_path) if db_path else DEFAULT_DB_PATH
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(f"""
                CREATE TABLE IF NOT EXISTS specs (
                    spec_hash TEXT PRIMARY KEY, name TEXT NOT NULL, spec_json TEXT NOT NULL, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS runs (
                    spec_hash TEXT NOT NULL, call_date TEXT NOT NULL, data_through TEXT, created_at TEXT NOT NULL,
                    train_json TEXT, n_stocks INTEGER, n_buy INTEGER, n_sell INTEGER,
                    PRIMARY KEY (spec_hash, call_date));
                CREATE TABLE IF NOT EXISTS calls (
                    spec_hash TEXT NOT NULL, {", ".join(f"{c} {'TEXT' if c in TEXT_COLUMNS else 'REAL'}" for c in CALL_COLUMNS)},
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (spec_hash, call_date, symbol));
                CREATE TABLE IF NOT EXISTS outcomes (
                    spec_hash TEXT NOT NULL, call_date TEXT NOT NULL, symbol TEXT NOT NULL,
                    plan_outcome TEXT, plan_net REAL, plan_r REAL, ret_60 REAL, ret_60_excess REAL,
                    window_end TEXT, settled_at TEXT NOT NULL,
                    PRIMARY KEY (spec_hash, call_date, symbol));
            """)
            have = {row[1] for row in conn.execute("PRAGMA table_info(calls)")}
            if "call_since" not in have:
                conn.execute("ALTER TABLE calls ADD COLUMN call_since TEXT")
                _backfill_call_since(conn)

    def _connect(self):
        return sqlite3.connect(self.db_path)

    # ------------------------------------------------------------ writes

    def save_calls(self, spec: CallSpec, calls: pd.DataFrame, train_info: dict) -> int:
        h, now = spec.spec_hash(), datetime.now(timezone.utc).isoformat()
        from dataclasses import asdict

        frame = calls[CALL_COLUMNS].copy()
        frame["in_nifty500"] = frame["in_nifty500"].astype(int)
        frame["fo_eligible"] = frame["fo_eligible"].astype(int)
        records = [(h, *[None if pd.isna(v) else v for v in row], now) for row in frame.itertuples(index=False)]
        placeholders = ",".join("?" * (len(CALL_COLUMNS) + 2))
        with self._connect() as conn:
            conn.execute("INSERT OR IGNORE INTO specs VALUES (?,?,?,?)",
                         (h, spec.name, json.dumps(asdict(spec), default=str), now))
            before = conn.total_changes
            conn.executemany(f"INSERT OR IGNORE INTO calls (spec_hash, {', '.join(CALL_COLUMNS)}, created_at) "
                             f"VALUES ({placeholders})", records)
            inserted = conn.total_changes - before
            counts = calls["call"].value_counts()
            conn.execute("INSERT OR IGNORE INTO runs VALUES (?,?,?,?,?,?,?,?)",
                         (h, str(calls["call_date"].iat[0]), str(calls["data_through"].iat[0]), now,
                          json.dumps(train_info, default=str), int(len(calls)), int(counts.get("BUY", 0)),
                          int(counts.get("SELL", 0))))
        return inserted

    def save_outcomes(self, spec: CallSpec, outcomes: pd.DataFrame) -> int:
        if outcomes is None or outcomes.empty:
            return 0
        h, now = spec.spec_hash(), datetime.now(timezone.utc).isoformat()
        records = [(h, *[None if pd.isna(v) else v for v in row], now)
                   for row in outcomes[OUTCOME_COLUMNS].itertuples(index=False)]
        with self._connect() as conn:
            before = conn.total_changes
            conn.executemany("INSERT OR IGNORE INTO outcomes VALUES (?,?,?,?,?,?,?,?,?,?)", records)
            return conn.total_changes - before

    # ------------------------------------------------------------ reads

    def has_calls(self, spec: CallSpec, call_date: str) -> bool:
        with self._connect() as conn:
            row = conn.execute("SELECT 1 FROM runs WHERE spec_hash=? AND call_date=?",
                               (spec.spec_hash(), call_date)).fetchone()
        return row is not None

    def latest_call_date(self, spec: CallSpec) -> str | None:
        with self._connect() as conn:
            row = conn.execute("SELECT MAX(call_date) FROM runs WHERE spec_hash=?", (spec.spec_hash(),)).fetchone()
        return row[0] if row else None

    def calls(self, spec: CallSpec, call_date: str | None = None, symbol: str | None = None) -> pd.DataFrame:
        query, params = "SELECT * FROM calls WHERE spec_hash=?", [spec.spec_hash()]
        if call_date:
            query += " AND call_date=?"
            params.append(call_date)
        if symbol:
            query += " AND symbol=?"
            params.append(symbol)
        with self._connect() as conn:
            frame = pd.read_sql_query(query + " ORDER BY call_date, rank", conn, params=params)
        for col in ("in_nifty500", "fo_eligible"):
            frame[col] = frame[col].fillna(0).astype(bool)
        for col in ("rank", "universe_size"):
            frame[col] = frame[col].astype("Int64")
        return frame

    def previous_calls(self, spec: CallSpec, before: str) -> pd.DataFrame:
        """The spec's most recent stored call sheet dated before `before` (empty if none)."""
        with self._connect() as conn:
            row = conn.execute("SELECT MAX(call_date) FROM runs WHERE spec_hash=? AND call_date<?",
                               (spec.spec_hash(), before)).fetchone()
        if not row or not row[0]:
            return pd.DataFrame(columns=["call_date", "symbol", "call", "call_since"])
        return self.calls(spec, call_date=row[0])[["call_date", "symbol", "call", "call_since"]]

    def open_calls(self, spec: CallSpec) -> pd.DataFrame:
        with self._connect() as conn:
            return pd.read_sql_query(
                "SELECT c.call_date, c.symbol, c.call, c.ref_price FROM calls c LEFT JOIN outcomes o "
                "ON c.spec_hash=o.spec_hash AND c.call_date=o.call_date AND c.symbol=o.symbol "
                "WHERE c.spec_hash=? AND o.symbol IS NULL", conn, params=[spec.spec_hash()])

    def track_record(self, spec: CallSpec) -> pd.DataFrame:
        with self._connect() as conn:
            return pd.read_sql_query(
                "SELECT c.call_date, c.symbol, c.call, c.exp_r, c.p_target, o.plan_outcome, o.plan_net, o.plan_r, "
                "o.ret_60, o.ret_60_excess, o.window_end FROM calls c JOIN outcomes o "
                "ON c.spec_hash=o.spec_hash AND c.call_date=o.call_date AND c.symbol=o.symbol "
                "WHERE c.spec_hash=?", conn, params=[spec.spec_hash()])

    def runs(self, spec: CallSpec) -> pd.DataFrame:
        with self._connect() as conn:
            return pd.read_sql_query("SELECT * FROM runs WHERE spec_hash=? ORDER BY call_date", conn,
                                     params=[spec.spec_hash()])


def _backfill_call_since(conn) -> None:
    """call_since for rows stored before the column existed: walk each spec's sheets in date order."""
    rows = conn.execute("SELECT spec_hash, call_date, symbol, call FROM calls ORDER BY spec_hash, call_date").fetchall()
    sheet_dates: dict = {}
    for spec_hash, call_date, _, _ in rows:
        dates = sheet_dates.setdefault(spec_hash, [])
        if not dates or dates[-1] != call_date:
            dates.append(call_date)
    previous = {(h, d): (ds[i - 1] if i else None) for h, ds in sheet_dates.items() for i, d in enumerate(ds)}
    last: dict = {}
    updates = []
    for spec_hash, call_date, symbol, call in rows:
        prev = last.get((spec_hash, symbol))  # (date, call, since) of the stock's last stored row
        carried = prev and prev[0] == previous[(spec_hash, call_date)] and prev[1] == call
        since = prev[2] if carried else call_date
        last[(spec_hash, symbol)] = (call_date, call, since)
        updates.append((since, spec_hash, call_date, symbol))
    conn.executemany("UPDATE calls SET call_since=? WHERE spec_hash=? AND call_date=? AND symbol=?", updates)
