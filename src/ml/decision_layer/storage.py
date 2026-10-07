"""
Research Decision Layer Storage Manager (Phase 7.0).
Provides isolated, immutable persistence for forward research observations.
Strictly isolated from production prediction_history and model_registry.
"""

from pathlib import Path
import sqlite3
import json
from typing import List, Optional, Dict, Any
from datetime import datetime, timezone
import hashlib

from src.ml.decision_layer.schema import (
    ResearchDecisionObservation,
    CorrectionRecord,
)

DEFAULT_STORAGE_DIR = Path("saved_experiments") / "decision_layer" / "observations"
DEFAULT_DB_PATH = DEFAULT_STORAGE_DIR / "research_observations.db"


class StorageIsolationError(Exception):
    """Raised when an operation attempts to target production database or artifacts."""
    pass


class ImmutabilityViolationError(Exception):
    """Raised when an existing immutable research observation is mutated without audit record."""
    pass


class ResearchDecisionStorage:
    """
    Isolated storage engine for research observations.
    Ensures complete isolation from production database and zero mutation of frozen records.
    """

    def __init__(self, db_path: Optional[Path] = None):
        self.db_path = Path(db_path) if db_path else DEFAULT_DB_PATH
        # Guard against production db collision
        resolved_name = self.db_path.name.lower()
        if "model_registry" in resolved_name or "stock_market" in resolved_name or "prediction_history" in resolved_name:
            raise StorageIsolationError(f"Refusing to initialize research storage on production path: {self.db_path}")

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self) -> None:
        """Create isolated research tables with strict constraints."""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS research_decision_observations (
                    observation_id TEXT PRIMARY KEY,
                    ticker TEXT NOT NULL,
                    session_date TEXT NOT NULL,
                    target_date TEXT NOT NULL,
                    universe_id TEXT NOT NULL,
                    universe_snapshot_id TEXT NOT NULL,
                    model_version TEXT NOT NULL,
                    model_artifact_hash TEXT NOT NULL,
                    feature_pipeline_hash TEXT NOT NULL,
                    candidate_config_hash TEXT NOT NULL,
                    calibration_version TEXT NOT NULL,
                    calibration_temperature REAL NOT NULL,
                    calibration_window INTEGER NOT NULL,
                    raw_p_sell REAL NOT NULL,
                    raw_p_hold REAL NOT NULL,
                    raw_p_buy REAL NOT NULL,
                    calibrated_p_sell REAL NOT NULL,
                    calibrated_p_hold REAL NOT NULL,
                    calibrated_p_buy REAL NOT NULL,
                    incumbent_v1_recommendation TEXT,
                    incumbent_v1_confidence REAL,
                    frozen_v2_argmax TEXT NOT NULL,
                    frozen_v2_argmax_confidence REAL NOT NULL,
                    frozen_v2_0_40_recommendation TEXT NOT NULL,
                    target_close REAL,
                    session_close REAL,
                    canonical_return REAL,
                    actual_class TEXT,
                    settlement_status TEXT NOT NULL,
                    settled_at TEXT,
                    settlement_provenance TEXT,
                    record_hash TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    is_immutable INTEGER NOT NULL,
                    corrections_json TEXT,
                    UNIQUE(ticker, session_date, model_artifact_hash)
                )
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_research_obs_ticker_date 
                ON research_decision_observations(ticker, session_date)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_research_obs_status 
                ON research_decision_observations(settlement_status)
            """)
            conn.commit()

    def insert_observation(self, obs: ResearchDecisionObservation) -> None:
        """Insert a validated, immutable research observation."""
        obs.validate()
        if not obs.record_hash:
            obs.record_hash = obs.compute_record_hash()

        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            # Check existing
            cursor.execute(
                "SELECT observation_id, record_hash FROM research_decision_observations WHERE observation_id = ?",
                (obs.observation_id,)
            )
            existing = cursor.fetchone()
            if existing:
                existing_id, existing_hash = existing
                if existing_hash != obs.record_hash:
                    raise ImmutabilityViolationError(
                        f"Cannot overwrite observation {obs.observation_id}: existing hash {existing_hash} != {obs.record_hash}"
                    )
                # Identical record already present
                return

            cursor.execute("""
                INSERT INTO research_decision_observations (
                    observation_id, ticker, session_date, target_date,
                    universe_id, universe_snapshot_id, model_version,
                    model_artifact_hash, feature_pipeline_hash, candidate_config_hash,
                    calibration_version, calibration_temperature, calibration_window,
                    raw_p_sell, raw_p_hold, raw_p_buy,
                    calibrated_p_sell, calibrated_p_hold, calibrated_p_buy,
                    incumbent_v1_recommendation, incumbent_v1_confidence,
                    frozen_v2_argmax, frozen_v2_argmax_confidence,
                    frozen_v2_0_40_recommendation, target_close, session_close,
                    canonical_return, actual_class, settlement_status,
                    settled_at, settlement_provenance, record_hash,
                    created_at, is_immutable, corrections_json
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
            """, (
                obs.observation_id, obs.ticker, obs.session_date, obs.target_date,
                obs.universe_id, obs.universe_snapshot_id, obs.model_version,
                obs.model_artifact_hash, obs.feature_pipeline_hash, obs.candidate_config_hash,
                obs.calibration_version, obs.calibration_temperature, obs.calibration_window,
                obs.raw_p_sell, obs.raw_p_hold, obs.raw_p_buy,
                obs.calibrated_p_sell, obs.calibrated_p_hold, obs.calibrated_p_buy,
                obs.incumbent_v1_recommendation, obs.incumbent_v1_confidence,
                obs.frozen_v2_argmax, obs.frozen_v2_argmax_confidence,
                obs.frozen_v2_0_40_recommendation, obs.target_close, obs.session_close,
                obs.canonical_return, obs.actual_class, obs.settlement_status,
                obs.settled_at, obs.settlement_provenance, obs.record_hash,
                obs.created_at, 1 if obs.is_immutable else 0,
                json.dumps(obs.corrections)
            ))
            conn.commit()

    def get_observation(self, observation_id: str) -> Optional[ResearchDecisionObservation]:
        """Fetch single observation by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM research_decision_observations WHERE observation_id = ?", (observation_id,))
            row = cursor.fetchone()
            if not row:
                return None
            return self._row_to_obs(row)

    def list_observations(
        self,
        status: Optional[str] = None,
        ticker: Optional[str] = None,
        limit: int = 10000
    ) -> List[ResearchDecisionObservation]:
        """List observations matching criteria."""
        query = "SELECT * FROM research_decision_observations WHERE 1=1"
        params = []
        if status:
            query += " AND settlement_status = ?"
            params.append(status)
        if ticker:
            query += " AND ticker = ?"
            params.append(ticker)
        query += " ORDER BY session_date ASC, ticker ASC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            cursor.execute(query, tuple(params))
            rows = cursor.fetchall()
            return [self._row_to_obs(row) for row in rows]

    def update_settlement(
        self,
        observation_id: str,
        target_close: float,
        session_close: float,
        canonical_return: float,
        actual_class: str,
        settlement_provenance: str
    ) -> None:
        """Update settlement results for a matured observation."""
        valid_classes = {"SELL", "HOLD", "BUY"}
        if actual_class not in valid_classes:
            raise ValueError(f"Invalid actual_class: {actual_class}")

        settled_at = datetime.now(timezone.utc).isoformat()
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT settlement_status, record_hash FROM research_decision_observations WHERE observation_id = ?",
                (observation_id,)
            )
            row = cursor.fetchone()
            if not row:
                raise ValueError(f"Observation not found: {observation_id}")
            current_status, _ = row
            if current_status == "SETTLED":
                raise ImmutabilityViolationError(f"Observation {observation_id} is already settled and immutable.")

            cursor.execute("""
                UPDATE research_decision_observations
                SET target_close = ?, session_close = ?, canonical_return = ?,
                    actual_class = ?, settlement_status = 'SETTLED',
                    settled_at = ?, settlement_provenance = ?
                WHERE observation_id = ?
            """, (
                target_close, session_close, canonical_return,
                actual_class, settled_at, settlement_provenance,
                observation_id
            ))
            conn.commit()

    def apply_audit_correction(
        self,
        observation_id: str,
        correction: CorrectionRecord,
        updated_fields: Dict[str, Any]
    ) -> None:
        """Apply an authorized audit correction, strictly recording audit lineage."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM research_decision_observations WHERE observation_id = ?", (observation_id,))
            row = cursor.fetchone()
            if not row:
                raise ValueError(f"Observation {observation_id} not found.")

            corrections = json.loads(row["corrections_json"] or "[]")
            corrections.append({
                "correction_id": correction.correction_id,
                "corrected_at": correction.corrected_at,
                "reason": correction.reason,
                "original_record_hash": row["record_hash"],
                "corrected_fields": updated_fields,
                "authorized_by": correction.authorized_by,
            })

            # Reconstruct and validate
            obs_dict = dict(row)
            obs_dict["corrections"] = corrections
            obs_dict.update(updated_fields)
            temp_obs = ResearchDecisionObservation.from_dict(obs_dict)
            temp_obs.record_hash = temp_obs.compute_record_hash()
            temp_obs.validate()

            # Dynamic update query
            set_clauses = ["corrections_json = ?", "record_hash = ?"]
            params = [json.dumps(corrections), temp_obs.record_hash]
            for k, v in updated_fields.items():
                set_clauses.append(f"{k} = ?")
                params.append(v)
            params.append(observation_id)

            cursor.execute(
                f"UPDATE research_decision_observations SET {', '.join(set_clauses)} WHERE observation_id = ?",
                tuple(params)
            )
            conn.commit()

    def count_observations(self) -> Dict[str, int]:
        """Return observation counts by status."""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM research_decision_observations")
            total = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM research_decision_observations WHERE settlement_status = 'SETTLED'")
            settled = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM research_decision_observations WHERE settlement_status = 'PENDING'")
            pending = cursor.fetchone()[0]
            return {"total": total, "settled": settled, "pending": pending}

    def _row_to_obs(self, row: sqlite3.Row) -> ResearchDecisionObservation:
        data = dict(row)
        data["is_immutable"] = bool(data["is_immutable"])
        data["corrections"] = json.loads(data.pop("corrections_json", "[]") or "[]")
        return ResearchDecisionObservation.from_dict(data)
