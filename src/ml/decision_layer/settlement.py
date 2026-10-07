"""
Research Decision Layer Settlement Engine (Phase 7.0).
Strictly implements canonical H=10 settlement linkage for forward research observations.
"""

from typing import Optional, Dict, Any, Callable
from datetime import datetime, timezone
import hashlib
import json

from src.ml.training.target import TargetConfig, compute_dynamic_hurdle, assign_three_class_labels
from src.ml.decision_layer.schema import ResearchDecisionObservation
from src.ml.decision_layer.storage import ResearchDecisionStorage, ImmutabilityViolationError

CLASS_REV_MAP = {0: "SELL", 1: "HOLD", 2: "BUY"}


def compute_settlement_provenance(
    observation_id: str,
    session_close: float,
    target_close: float,
    canonical_return: float,
    actual_class: str,
    hurdle: float,
    settled_at: str,
) -> str:
    """Generate cryptographic settlement provenance hash."""
    payload = {
        "observation_id": observation_id,
        "session_close": round(session_close, 4),
        "target_close": round(target_close, 4),
        "canonical_return": round(canonical_return, 6),
        "actual_class": actual_class,
        "hurdle": round(hurdle, 6),
        "settled_at": settled_at,
    }
    raw = json.dumps(payload, sort_keys=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class ResearchSettlementEngine:
    """Settles research observations once target session is reached."""

    def __init__(self, storage: ResearchDecisionStorage, target_config: Optional[TargetConfig] = None):
        self.storage = storage
        self.config = target_config or TargetConfig()

    def settle_single_observation(
        self,
        obs: ResearchDecisionObservation,
        target_close: float,
        session_close: Optional[float] = None,
        atr_pct: float = 0.0150,
    ) -> ResearchDecisionObservation:
        """
        Settle a single observation given realized prices and return updated record.
        """
        if obs.settlement_status == "SETTLED":
            raise ImmutabilityViolationError(f"Observation {obs.observation_id} is already settled.")

        s_close = session_close if session_close is not None else obs.session_close
        if s_close is None or s_close <= 0.0:
            raise ValueError(f"Valid session_close required for settlement, got {s_close}")
        if target_close <= 0.0:
            raise ValueError(f"Valid target_close required for settlement, got {target_close}")

        canonical_return = (target_close / s_close) - 1.0
        hurdle = float(compute_dynamic_hurdle(atr_pct, self.config))

        if canonical_return > hurdle:
            actual_class = "BUY"
        elif canonical_return < -hurdle:
            actual_class = "SELL"
        else:
            actual_class = "HOLD"

        settled_at = datetime.now(timezone.utc).isoformat()
        provenance = compute_settlement_provenance(
            observation_id=obs.observation_id,
            session_close=s_close,
            target_close=target_close,
            canonical_return=canonical_return,
            actual_class=actual_class,
            hurdle=hurdle,
            settled_at=settled_at,
        )

        # Update in storage
        self.storage.update_settlement(
            observation_id=obs.observation_id,
            target_close=target_close,
            session_close=s_close,
            canonical_return=canonical_return,
            actual_class=actual_class,
            settlement_provenance=provenance,
        )

        # Update object
        obs.target_close = target_close
        obs.session_close = s_close
        obs.canonical_return = canonical_return
        obs.actual_class = actual_class
        obs.settlement_status = "SETTLED"
        obs.settled_at = settled_at
        obs.settlement_provenance = provenance
        return obs
