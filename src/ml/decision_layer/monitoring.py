"""
Research Decision Layer Accumulation Monitoring (Phase 7.0).
Computes observation accumulation metrics, maturity, regime coverage, ticker coverage,
and generates the authoritative Phase 7.0 readiness report.
"""

from pathlib import Path
import json
import hashlib
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone
import numpy as np

from src.ml.decision_layer.storage import ResearchDecisionStorage
from src.universe import PROJECT_UNIVERSE_V1_MEMBERS, PROJECT_UNIVERSE_V1_ID

# Minimum readiness hurdles for Phase 8.0 activation
MIN_REQUIRED_TOTAL_OBSERVATIONS = 1000
MIN_REQUIRED_MATURED_OBSERVATIONS = 500
MIN_REQUIRED_TICKER_COVERAGE = 51
MIN_REQUIRED_SEVERE_CORRECTION_OBS = 50


class AccumulationMonitor:
    """Monitors live accumulation progress against Phase 8 readiness criteria."""

    def __init__(self, storage: Optional[ResearchDecisionStorage] = None):
        self.storage = storage or ResearchDecisionStorage()

    def generate_readiness_report(
        self,
        production_invariants: Dict[str, Any],
        candidate_model_invariants: Dict[str, Any],
        protocol_hash: str,
    ) -> Dict[str, Any]:
        """Generate comprehensive accumulation readiness report."""
        observations = self.storage.list_observations()
        counts = self.storage.count_observations()
        total_obs = counts["total"]
        settled_obs = counts["settled"]
        pending_obs = counts["pending"]

        # Ticker coverage
        observed_tickers = set(o.ticker for o in observations)
        missing_tickers = sorted(list(set(PROJECT_UNIVERSE_V1_MEMBERS) - observed_tickers))
        ticker_coverage_pct = round(len(observed_tickers) / len(PROJECT_UNIVERSE_V1_MEMBERS) * 100.0, 2)

        # Regime coverage (based on canonical forward returns of settled records)
        regimes = {
            "consolidation": 0,       # ret >= -0.015
            "moderate_decline": 0,    # -0.030 <= ret < -0.015
            "severe_correction": 0,   # ret < -0.030
            "bullish_expansion": 0,   # ret > +0.030
        }
        for o in observations:
            if o.settlement_status == "SETTLED" and o.canonical_return is not None:
                r = o.canonical_return
                if r < -0.030:
                    regimes["severe_correction"] += 1
                elif -0.030 <= r < -0.015:
                    regimes["moderate_decline"] += 1
                elif r > 0.030:
                    regimes["bullish_expansion"] += 1
                else:
                    regimes["consolidation"] += 1

        # Check readiness hurdles
        hurdles = {
            "sufficient_total_observations": total_obs >= MIN_REQUIRED_TOTAL_OBSERVATIONS,
            "sufficient_matured_observations": settled_obs >= MIN_REQUIRED_MATURED_OBSERVATIONS,
            "complete_ticker_coverage": len(missing_tickers) == 0,
            "sufficient_severe_correction_exposure": regimes["severe_correction"] >= MIN_REQUIRED_SEVERE_CORRECTION_OBS,
            "production_invariants_preserved": production_invariants.get("all_deltas_zero", False),
            "candidate_models_frozen": candidate_model_invariants.get("all_candidates_valid", False),
        }

        # Overall accumulation state
        if total_obs == 0:
            readiness_state = "ACCUMULATION_READY_ZERO_COLLECTED"
            summary_status = "PHASE_7_PROTOCOL_FROZEN_ACCUMULATION_READY"
        elif not all(hurdles.values()):
            readiness_state = "ACCUMULATION_ACTIVE_INSUFFICIENT_EVIDENCE"
            summary_status = "PHASE_7_PROTOCOL_FROZEN_ACCUMULATION_ACTIVE"
        else:
            readiness_state = "ACCUMULATION_COMPLETE_READY_FOR_PHASE_8"
            summary_status = "READY_FOR_PHASE_8_EVALUATION"

        report = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "phase": "PHASE_7.0_ACCUMULATION_READINESS",
            "protocol_hash": protocol_hash,
            "readiness_state": readiness_state,
            "summary_status": summary_status,
            "observation_metrics": {
                "total_observations": total_obs,
                "settled_observations": settled_obs,
                "pending_observations": pending_obs,
                "target_total_observations": MIN_REQUIRED_TOTAL_OBSERVATIONS,
                "target_settled_observations": MIN_REQUIRED_MATURED_OBSERVATIONS,
            },
            "ticker_coverage": {
                "universe_id": PROJECT_UNIVERSE_V1_ID,
                "total_universe_tickers": len(PROJECT_UNIVERSE_V1_MEMBERS),
                "observed_tickers_count": len(observed_tickers),
                "ticker_coverage_pct": ticker_coverage_pct,
                "missing_tickers": missing_tickers,
            },
            "regime_coverage": {
                "consolidation_count": regimes["consolidation"],
                "moderate_decline_count": regimes["moderate_decline"],
                "severe_correction_count": regimes["severe_correction"],
                "bullish_expansion_count": regimes["bullish_expansion"],
                "severe_correction_target": MIN_REQUIRED_SEVERE_CORRECTION_OBS,
            },
            "hurdle_checklist": hurdles,
            "production_invariants": production_invariants,
            "candidate_model_invariants": candidate_model_invariants,
            "next_authorized_action": (
                "ACTIVATE_PHASE_8_EVALUATION" if readiness_state == "ACCUMULATION_COMPLETE_READY_FOR_PHASE_8"
                else "CONTINUE_LIVE_FORWARD_ACCUMULATION"
            ),
        }
        return report
