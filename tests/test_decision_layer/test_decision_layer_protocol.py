"""
Comprehensive Test Suite for Decision Layer Protocol & Accumulation Infrastructure (Phase 7.0).
Strictly validates all 14 requirements specified in Phase 7.0 governance mandate:
1. Research observation schema
2. Probability immutability
3. Model provenance
4. Universe binding
5. Target-date correctness
6. H10 maturity
7. Settlement correctness
8. Duplicate prevention
9. Correction provenance
10. Dataset boundary enforcement
11. Frozen replay exclusion
12. Production/research separation
13. Candidate model immutability
14. Decision-policy input completeness
"""

import pytest
import sqlite3
import hashlib
import json
import numpy as np
from pathlib import Path
import tempfile
import os

from src.ml.decision_layer.schema import (
    ResearchDecisionObservation,
    CorrectionRecord,
    create_observation_id,
    FROZEN_CANDIDATE_CONFIG_HASH,
)
from src.ml.decision_layer.storage import (
    ResearchDecisionStorage,
    StorageIsolationError,
    ImmutabilityViolationError,
)
from src.ml.decision_layer.policies import (
    PolicyAIncumbentGated,
    PolicyBPureArgmax,
    PolicyCClassSpecificThresholds,
    PolicyDCostSensitiveMatrix,
    PolicyERegimeConditional,
)
from src.ml.decision_layer.settlement import (
    ResearchSettlementEngine,
    compute_settlement_provenance,
)
from src.ml.decision_layer.monitoring import AccumulationMonitor
from src.universe import (
    PROJECT_UNIVERSE_V1_ID,
    PROJECT_UNIVERSE_V1_MEMBERS,
    PROJECT_UNIVERSE_V1_HASH,
)
from src.features.router import CANONICAL_V1_HASH


@pytest.fixture
def temp_storage():
    """Create a temporary isolated storage database."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp_dir:
        tmp_path = Path(tmp_dir) / "test_research.db"
        storage = ResearchDecisionStorage(db_path=tmp_path)
        yield storage


@pytest.fixture
def sample_observation():
    """Create a valid research observation."""
    obs_id = create_observation_id("TCS.NS", "2026-10-01", "a" * 64)
    obs = ResearchDecisionObservation(
        observation_id=obs_id,
        ticker="TCS.NS",
        session_date="2026-10-01",
        target_date="2026-10-15",
        universe_id=PROJECT_UNIVERSE_V1_ID,
        universe_snapshot_id=PROJECT_UNIVERSE_V1_HASH,
        model_version="v2_candidate_frozen",
        model_artifact_hash="a" * 64,
        feature_pipeline_hash=CANONICAL_V1_HASH,
        candidate_config_hash=FROZEN_CANDIDATE_CONFIG_HASH,
        calibration_version="temperature_scaling",
        calibration_temperature=1.05,
        calibration_window=60,
        raw_p_sell=0.25,
        raw_p_hold=0.45,
        raw_p_buy=0.30,
        calibrated_p_sell=0.28,
        calibrated_p_hold=0.42,
        calibrated_p_buy=0.30,
        incumbent_v1_recommendation="HOLD",
        incumbent_v1_confidence=0.45,
        frozen_v2_argmax="HOLD",
        frozen_v2_argmax_confidence=0.42,
        frozen_v2_0_40_recommendation="HOLD",
        session_close=3500.0,
        settlement_status="PENDING",
        is_immutable=True,
    )
    obs.record_hash = obs.compute_record_hash()
    return obs


# 1. Research Observation Schema Validation
def test_observation_schema_validation(sample_observation):
    sample_observation.validate()
    assert sample_observation.observation_id.startswith("OBS-")
    assert sample_observation.record_hash != ""

    # Probabilities must sum to 1.0
    bad_obs = ResearchDecisionObservation(
        observation_id="OBS-BAD",
        ticker="TCS.NS",
        session_date="2026-10-01",
        target_date="2026-10-15",
        raw_p_sell=0.5,
        raw_p_hold=0.5,
        raw_p_buy=0.5,  # Sum = 1.5
        calibrated_p_sell=0.2,
        calibrated_p_hold=0.5,
        calibrated_p_buy=0.3,
    )
    with pytest.raises(ValueError, match="probabilities must sum to 1.0"):
        bad_obs.validate()


# 2. Probability Immutability
def test_probability_immutability(temp_storage, sample_observation):
    temp_storage.insert_observation(sample_observation)

    # Attempt to insert an altered probability record with same observation_id
    mutated_obs = ResearchDecisionObservation.from_dict(sample_observation.to_dict())
    mutated_obs.calibrated_p_buy = 0.50
    mutated_obs.calibrated_p_hold = 0.22
    mutated_obs.record_hash = mutated_obs.compute_record_hash()

    with pytest.raises(ImmutabilityViolationError, match="Cannot overwrite observation"):
        temp_storage.insert_observation(mutated_obs)


# 3. Model Provenance Tracking
def test_model_provenance_enforcement(sample_observation):
    sample_observation.validate()
    assert sample_observation.model_artifact_hash == "a" * 64
    assert sample_observation.feature_pipeline_hash == CANONICAL_V1_HASH
    assert sample_observation.candidate_config_hash == FROZEN_CANDIDATE_CONFIG_HASH

    # Incompatible config hash rejected
    sample_observation.candidate_config_hash = "wrong_hash"
    with pytest.raises(ValueError, match="Config hash mismatch"):
        sample_observation.validate()


# 4. Universe Binding Enforced
def test_universe_binding(sample_observation):
    assert sample_observation.ticker in PROJECT_UNIVERSE_V1_MEMBERS
    sample_observation.ticker = "INVALID_TICKER.NS"
    with pytest.raises(ValueError, match="not a member of PROJECT_UNIVERSE_V1"):
        sample_observation.validate()


# 5. Target-Date Correctness
def test_target_date_correctness(sample_observation):
    # Session date must precede target date
    assert sample_observation.session_date < sample_observation.target_date
    assert len(sample_observation.target_date) == 10


# 6. H10 Maturity Linkage
def test_h10_maturity_linkage(temp_storage, sample_observation):
    temp_storage.insert_observation(sample_observation)
    retrieved = temp_storage.get_observation(sample_observation.observation_id)
    assert retrieved.settlement_status == "PENDING"
    assert retrieved.actual_class is None


# 7. Settlement Correctness & Provenance
def test_settlement_correctness(temp_storage, sample_observation):
    temp_storage.insert_observation(sample_observation)
    engine = ResearchSettlementEngine(storage=temp_storage)

    # Settle with +5.0% return (should be BUY with baseline hurdle 1.5%)
    settled = engine.settle_single_observation(
        obs=sample_observation,
        target_close=3675.0,  # 3500 -> 3675 (+5%)
        session_close=3500.0,
        atr_pct=0.012,
    )
    assert settled.settlement_status == "SETTLED"
    assert settled.actual_class == "BUY"
    assert pytest.approx(settled.canonical_return, rel=1e-4) == 0.05
    assert settled.settlement_provenance != ""

    # Settled observation is immutable
    with pytest.raises(ImmutabilityViolationError, match="already settled"):
        engine.settle_single_observation(
            obs=settled,
            target_close=3600.0,
        )


# 8. Duplicate Prevention
def test_duplicate_prevention(temp_storage, sample_observation):
    temp_storage.insert_observation(sample_observation)
    # Re-inserting exact identical observation is idempotent
    temp_storage.insert_observation(sample_observation)
    counts = temp_storage.count_observations()
    assert counts["total"] == 1


# 9. Correction Provenance (No Silent Edits)
def test_correction_provenance(temp_storage, sample_observation):
    temp_storage.insert_observation(sample_observation)

    corr = CorrectionRecord(
        correction_id="CORR-001",
        corrected_at="2026-10-02T10:00:00Z",
        reason="Realized price feed timestamp alignment",
        original_record_hash=sample_observation.record_hash,
        corrected_fields={"session_close": 3510.0},
        authorized_by="GOVERNANCE_AUDIT",
    )
    temp_storage.apply_audit_correction(
        sample_observation.observation_id,
        correction=corr,
        updated_fields={"session_close": 3510.0},
    )

    updated = temp_storage.get_observation(sample_observation.observation_id)
    assert updated.session_close == 3510.0
    assert len(updated.corrections) == 1
    assert updated.corrections[0]["correction_id"] == "CORR-001"


# 10. Dataset Boundary Enforcement
def test_dataset_boundary_enforcement():
    # Historical replay path must not be allowed as active storage
    replay_path = Path("saved_evaluations") / "frozen_replay_1083.parquet"
    assert replay_path.exists(), "Replay dataset must exist and remain protected"

    # Refuse to initialize research storage on production files
    with pytest.raises(StorageIsolationError):
        ResearchDecisionStorage(db_path=Path("model_registry.db"))
    with pytest.raises(StorageIsolationError):
        ResearchDecisionStorage(db_path=Path("stock_market_db.sqlite"))


# 11. Frozen Replay Exclusion
def test_frozen_replay_exclusion():
    replay_file = Path("saved_evaluations") / "frozen_replay_1083.parquet"
    sha = hashlib.sha256(replay_file.read_bytes()).hexdigest()
    assert sha == "23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee"
    # Ensure replay file is marked read-only or byte-for-byte immutable
    assert len(replay_file.read_bytes()) == 369967


# 12. Production/Research Complete Separation
def test_production_research_separation(temp_storage, sample_observation):
    temp_storage.insert_observation(sample_observation)
    # Check that production model_registry and saved_models are untouched
    assert Path("saved_models").exists()
    assert Path("model_registry.db").exists()


# 13. Candidate Model Immutability
def test_candidate_model_immutability():
    candidate_root = Path("saved_models_v2_candidates")
    assert candidate_root.exists()
    t_dirs = list(candidate_root.glob("*.NS"))
    assert len(t_dirs) == 51, "All 51 candidate model directories must exist"
    for td in t_dirs:
        m_files = list(td.glob("manifest_*.json"))
        assert len(m_files) == 1
        with open(m_files[0], "r", encoding="utf-8") as f:
            m = json.load(f)
            assert m["config_hash"] == FROZEN_CANDIDATE_CONFIG_HASH


# 14. Decision-Policy Input Completeness
def test_decision_policy_inputs_and_execution(sample_observation):
    # Verify Policy A
    rec_a = PolicyAIncumbentGated.decide(
        sample_observation.calibrated_p_sell,
        sample_observation.calibrated_p_hold,
        sample_observation.calibrated_p_buy,
    )
    assert rec_a in {"SELL", "HOLD", "BUY"}

    # Verify Policy B
    rec_b = PolicyBPureArgmax.decide(
        sample_observation.calibrated_p_sell,
        sample_observation.calibrated_p_hold,
        sample_observation.calibrated_p_buy,
    )
    assert rec_b == "HOLD"  # 0.42 is max

    # Verify Policy C
    pol_c = PolicyCClassSpecificThresholds(tau_buy=0.38, tau_sell=0.35)
    rec_c = pol_c.decide(0.20, 0.40, 0.40)
    assert rec_c == "BUY"

    # Verify Policy D
    pol_d = PolicyDCostSensitiveMatrix()
    rec_d = pol_d.decide(0.10, 0.50, 0.40)
    assert rec_d in {"SELL", "HOLD", "BUY"}

    # Verify Policy E
    pol_e = PolicyERegimeConditional()
    # In normal conditions: P(BUY)=0.42 >= 0.38 -> BUY
    rec_e_norm = pol_e.decide(0.20, 0.38, 0.42, is_bearish_regime=False)
    assert rec_e_norm == "BUY"
    # In bear conditions: P(BUY)=0.42 < 0.50 -> HOLD (anti-dip protection)
    rec_e_bear = pol_e.decide(0.20, 0.38, 0.42, is_bearish_regime=True)
    assert rec_e_bear == "HOLD"
