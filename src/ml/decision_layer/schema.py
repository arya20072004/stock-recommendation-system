"""
Research Decision Layer Observation Schema (Phase 7.0).
Defines immutable observation schema, validation, hashing, and correction lineage.
"""

from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
import hashlib
import json
from typing import Dict, Any, Optional, List

from src.universe import (
    PROJECT_UNIVERSE_V1_ID,
    PROJECT_UNIVERSE_V1_MEMBERS,
    PROJECT_UNIVERSE_V1_HASH,
)
from src.features.router import CANONICAL_V1_HASH

FROZEN_CANDIDATE_CONFIG_HASH = "f5f7aa9045fc2d0a66eb29f8488d7bf0c59cf1dff0c49915225f67399a5ea6f4"
FROZEN_HORIZON_SESSIONS = 10
CALIBRATION_METHOD = "temperature_scaling"
CALIBRATION_WINDOW_SESSIONS = 60


@dataclass
class CorrectionRecord:
    """Explicit audit record for any authorized correction to an observation."""
    correction_id: str
    corrected_at: str
    reason: str
    original_record_hash: str
    corrected_fields: Dict[str, Any]
    authorized_by: str


@dataclass
class ResearchDecisionObservation:
    """
    Authoritative research observation record for Phase 7.0 / Phase 8.0 forward OOS accumulation.
    Preserves complete calibrated and uncalibrated probability vectors and model provenance.
    """
    # 1. Identity
    observation_id: str
    ticker: str
    session_date: str          # YYYY-MM-DD
    target_date: str           # YYYY-MM-DD (H10 target date)
    universe_id: str = PROJECT_UNIVERSE_V1_ID
    universe_snapshot_id: str = PROJECT_UNIVERSE_V1_HASH

    # 2. Model Provenance
    model_version: str = "v2_candidate_frozen"
    model_artifact_hash: str = ""
    feature_pipeline_hash: str = CANONICAL_V1_HASH
    candidate_config_hash: str = FROZEN_CANDIDATE_CONFIG_HASH
    calibration_version: str = CALIBRATION_METHOD
    calibration_temperature: float = 1.0
    calibration_window: int = CALIBRATION_WINDOW_SESSIONS

    # 3. Probabilities (Raw and Calibrated)
    raw_p_sell: float = 0.0
    raw_p_hold: float = 0.0
    raw_p_buy: float = 0.0
    calibrated_p_sell: float = 0.0
    calibrated_p_hold: float = 0.0
    calibrated_p_buy: float = 0.0

    # 4. Existing Decisions (Analytical Baselines)
    incumbent_v1_recommendation: Optional[str] = None
    incumbent_v1_confidence: Optional[float] = None
    frozen_v2_argmax: str = "HOLD"
    frozen_v2_argmax_confidence: float = 0.0
    frozen_v2_0_40_recommendation: str = "HOLD"

    # 5. Settlement (Populated strictly at H10 maturity)
    target_close: Optional[float] = None
    session_close: Optional[float] = None
    canonical_return: Optional[float] = None
    actual_class: Optional[str] = None          # "SELL", "HOLD", "BUY"
    settlement_status: str = "PENDING"          # "PENDING" or "SETTLED"
    settled_at: Optional[str] = None
    settlement_provenance: Optional[str] = None

    # 6. Integrity & Immutability
    record_hash: str = ""
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    is_immutable: bool = True
    corrections: List[Dict[str, Any]] = field(default_factory=list)

    def compute_record_hash(self) -> str:
        """Compute deterministic SHA-256 hash over model inputs and probabilities."""
        payload = {
            "observation_id": self.observation_id,
            "ticker": self.ticker,
            "session_date": self.session_date,
            "target_date": self.target_date,
            "universe_id": self.universe_id,
            "model_version": self.model_version,
            "model_artifact_hash": self.model_artifact_hash,
            "feature_pipeline_hash": self.feature_pipeline_hash,
            "candidate_config_hash": self.candidate_config_hash,
            "raw_p_sell": round(self.raw_p_sell, 6),
            "raw_p_hold": round(self.raw_p_hold, 6),
            "raw_p_buy": round(self.raw_p_buy, 6),
            "calibrated_p_sell": round(self.calibrated_p_sell, 6),
            "calibrated_p_hold": round(self.calibrated_p_hold, 6),
            "calibrated_p_buy": round(self.calibrated_p_buy, 6),
            "frozen_v2_argmax": self.frozen_v2_argmax,
            "frozen_v2_0_40_recommendation": self.frozen_v2_0_40_recommendation,
        }
        raw_json = json.dumps(payload, sort_keys=True)
        return hashlib.sha256(raw_json.encode("utf-8")).hexdigest()

    def validate(self) -> None:
        """Enforce strict validation rules for research integrity."""
        # 1. Universe Check
        if self.universe_id != PROJECT_UNIVERSE_V1_ID:
            raise ValueError(f"Invalid universe_id {self.universe_id}, expected {PROJECT_UNIVERSE_V1_ID}")
        if self.ticker not in PROJECT_UNIVERSE_V1_MEMBERS:
            raise ValueError(f"Ticker {self.ticker} not a member of {PROJECT_UNIVERSE_V1_ID}")

        # 2. Hashes Check
        if self.feature_pipeline_hash != CANONICAL_V1_HASH:
            raise ValueError(f"Feature pipeline hash mismatch: {self.feature_pipeline_hash} != {CANONICAL_V1_HASH}")
        if self.candidate_config_hash != FROZEN_CANDIDATE_CONFIG_HASH:
            raise ValueError(f"Config hash mismatch: {self.candidate_config_hash} != {FROZEN_CANDIDATE_CONFIG_HASH}")

        # 3. Probability Vector Sum & Bounds Check
        for prefix, p_s, p_h, p_b in [
            ("raw", self.raw_p_sell, self.raw_p_hold, self.raw_p_buy),
            ("calibrated", self.calibrated_p_sell, self.calibrated_p_hold, self.calibrated_p_buy)
        ]:
            for p, name in [(p_s, f"{prefix}_p_sell"), (p_h, f"{prefix}_p_hold"), (p_b, f"{prefix}_p_buy")]:
                if p < 0.0 or p > 1.0 or (p != p):  # NaN check
                    raise ValueError(f"Probability {name}={p} out of bounds [0, 1]")
            p_sum = p_s + p_h + p_b
            if abs(p_sum - 1.0) > 1e-4:
                raise ValueError(f"{prefix.capitalize()} probabilities must sum to 1.0; got {p_sum:.6f}")

        # 4. Recommendations Valid Values
        valid_classes = {"SELL", "HOLD", "BUY"}
        if self.frozen_v2_argmax not in valid_classes:
            raise ValueError(f"Invalid frozen_v2_argmax: {self.frozen_v2_argmax}")
        if self.frozen_v2_0_40_recommendation not in valid_classes:
            raise ValueError(f"Invalid frozen_v2_0_40_recommendation: {self.frozen_v2_0_40_recommendation}")

        # 5. Settlement Status
        if self.settlement_status not in {"PENDING", "SETTLED"}:
            raise ValueError(f"Invalid settlement_status: {self.settlement_status}")
        if self.settlement_status == "SETTLED":
            if self.actual_class not in valid_classes:
                raise ValueError(f"Settled observation must have valid actual_class, got: {self.actual_class}")
            if self.canonical_return is None:
                raise ValueError("Settled observation must have canonical_return")

        # 6. Record Hash Verification
        if self.record_hash and self.record_hash != self.compute_record_hash():
            raise ValueError("Record hash mismatch! Probabilities or core inputs were mutated.")

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ResearchDecisionObservation":
        # Separate corrections list if dict format
        corrections = data.get("corrections", [])
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})


def create_observation_id(ticker: str, session_date: str, model_artifact_hash: str) -> str:
    """Generate a unique deterministic observation ID."""
    token = f"{ticker}:{session_date}:{model_artifact_hash[:16]}"
    return f"OBS-{hashlib.sha256(token.encode('utf-8')).hexdigest()[:24].upper()}"
