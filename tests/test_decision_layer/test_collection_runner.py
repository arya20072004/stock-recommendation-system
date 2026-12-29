"""
Test Suite for Phase 7.1 Collection Runner (scripts/run_phase_7_1_collection.py).
Strictly validates all 20 required safety and fail-closed operational invariants:
1. Missing --session-date fails
2. Missing --production-run-id fails
3. Unknown production run ID fails
4. Production run status != SUCCESS fails
5. Production run/session mismatch fails
6. Unsafe unconstrained run lookup cannot occur
7. Explicit Oct 8 run resolves correctly
8. Oct 8 target resolves to Oct 23
9. Feature provenance is required
10. Feature hash mismatch fails
11. Universe mismatch fails
12. Candidate config mismatch fails
13. Dry-run performs zero research writes
14. Dry-run performs zero production writes
15. Missing provenance does not trigger live API fallback
16. Idempotent existing research records are preserved
17. Wrong production run cannot be substituted automatically
18. Explicit production run ID is preserved in generated manifest payload logic
19. Future-date feature data is rejected
20. The wrapper does not modify frozen V2 candidate artifacts
"""

import datetime
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import mongomock
import numpy as np
import pytest

from scripts.run_phase_7_1_collection import (
    CollectionRunner,
    CollectionRunnerError,
    InvalidSessionDateError,
    MissingProductionRunError,
    RunStatusError,
    RunSessionMismatchError,
    UniverseMismatchError,
    MissingProvenanceError,
    DuplicateProvenanceError,
    FeatureDimensionMismatchError,
    FeatureHashMismatchError,
    FeatureDataError,
    CandidateConfigMismatchError,
    compute_canonical_h10_target,
    PROTOCOL_HASH,
)
from src.features.router import CANONICAL_V1_HASH
from src.ml.decision_layer.schema import (
    FROZEN_CANDIDATE_CONFIG_HASH,
    ResearchDecisionObservation,
)
from src.universe import PROJECT_UNIVERSE_V1_MEMBERS


OCT8_SESSION = "2026-10-08"
OCT8_RUN_ID = "b124692b-788e-45ca-8014-236998c659e8"
OCT8_MARKET_DATE = "2026-10-09"
OCT8_TARGET_DATE = "2026-10-23"


@pytest.fixture
def mock_mongo():
    """Provides a mocked MongoDB database client."""
    client = MagicMock()
    db = MagicMock()
    client.__getitem__.return_value = db
    return client, db


def _dump(client):
    """Everything in the sample database, to show that a run changed nothing."""
    db = client["stock_market_db"]
    return {name: list(db[name].find()) for name in sorted(db.list_collection_names())}


@pytest.fixture
def sample_run():
    """
    An in-memory database holding one complete, made-up production run for Oct 8: the run, and a prediction and
    57 features for every ticker. The feature names are the candidate models' own; the values are arbitrary.
    A second successful run for the previous session is there to be picked by mistake.
    """
    manifest = next(Path("saved_models_v2_candidates/ADANIENT.NS").glob("manifest_*.json"))
    columns = json.loads(manifest.read_text(encoding="utf-8"))["features"]
    completed = datetime.datetime(2026, 10, 8, 14, 45, 16)
    client = mongomock.MongoClient()
    db = client["stock_market_db"]
    db.pipeline_runs.insert_many([
        {"run_id": "sample-previous-run", "status": "SUCCESS", "market_date": OCT8_SESSION,
         "completed_at": completed - datetime.timedelta(days=1)},
        {"run_id": OCT8_RUN_ID, "status": "SUCCESS", "market_date": OCT8_MARKET_DATE, "completed_at": completed},
    ])
    db.prediction_history.insert_many([
        {"symbol": t, "market_date": OCT8_MARKET_DATE, "recommendation": "HOLD", "confidence": 45.0,
         "price_at_prediction": 1000.0 + i}
        for i, t in enumerate(PROJECT_UNIVERSE_V1_MEMBERS)
    ])
    db.prediction_provenance.insert_many([
        {"symbol": t, "market_date": OCT8_MARKET_DATE, "feature_pipeline_hash": CANONICAL_V1_HASH,
         "feature_columns": columns, "features": {c: 0.01 * (i + j) for j, c in enumerate(columns)},
         "created_at": completed - datetime.timedelta(minutes=1)}
        for i, t in enumerate(PROJECT_UNIVERSE_V1_MEMBERS)
    ])
    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        yield client


# ---------------------------------------------------------------------
# Test 1: Missing --session-date fails
# ---------------------------------------------------------------------
def test_missing_session_date_cli_fails():
    cmd = [sys.executable, "-m", "scripts.run_phase_7_1_collection", "--production-run-id", OCT8_RUN_ID]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode != 0
    assert "the following arguments are required: --session-date" in res.stderr.lower()


# ---------------------------------------------------------------------
# Test 2: Missing --production-run-id fails
# ---------------------------------------------------------------------
def test_missing_production_run_id_cli_fails():
    cmd = [sys.executable, "-m", "scripts.run_phase_7_1_collection", "--session-date", OCT8_SESSION]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode != 0
    assert "the following arguments are required: --production-run-id" in res.stderr.lower()


# ---------------------------------------------------------------------
# Test 3: Unknown production run ID fails
# ---------------------------------------------------------------------
def test_unknown_production_run_id_fails(mock_mongo):
    client, db = mock_mongo
    db.pipeline_runs.find_one.return_value = None  # Not found

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id="non-existent-uuid")
        with pytest.raises(MissingProductionRunError, match="not found in pipeline_runs"):
            runner.validate_production_run(OCT8_MARKET_DATE)


# ---------------------------------------------------------------------
# Test 4: Production run status != SUCCESS fails
# ---------------------------------------------------------------------
def test_run_status_not_success_fails(mock_mongo):
    client, db = mock_mongo
    db.pipeline_runs.find_one.return_value = {
        "run_id": OCT8_RUN_ID,
        "status": "FAILED",
        "market_date": OCT8_MARKET_DATE,
    }

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        with pytest.raises(RunStatusError, match="status is 'FAILED', expected 'SUCCESS'"):
            runner.validate_production_run(OCT8_MARKET_DATE)


# ---------------------------------------------------------------------
# Test 5: Production run/session mismatch fails
# ---------------------------------------------------------------------
def test_run_session_mismatch_fails(mock_mongo):
    client, db = mock_mongo
    db.pipeline_runs.find_one.return_value = {
        "run_id": OCT8_RUN_ID,
        "status": "SUCCESS",
        "market_date": "2026-08-07",  # Stale date from August
    }

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        with pytest.raises(RunSessionMismatchError, match="does not match expected market_date"):
            runner.validate_production_run(OCT8_MARKET_DATE)


# ---------------------------------------------------------------------
# Test 6: Unsafe unconstrained run lookup cannot occur
# ---------------------------------------------------------------------
def test_unsafe_unconstrained_lookup_prohibited(mock_mongo):
    client, db = mock_mongo
    db.pipeline_runs.find_one.return_value = {
        "run_id": OCT8_RUN_ID,
        "status": "SUCCESS",
        "market_date": OCT8_MARKET_DATE,
    }

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        runner.validate_production_run(OCT8_MARKET_DATE)

        # Inspect query arguments: must be constrained by run_id
        for call_args in db.pipeline_runs.find_one.call_args_list:
            query = call_args[0][0]
            assert "run_id" in query or "_id" in query
            assert query != {"status": "SUCCESS"}


# ---------------------------------------------------------------------
# Test 7: Explicit Oct 8 run resolves correctly
# ---------------------------------------------------------------------
def test_explicit_oct8_run_resolves_correctly(sample_run):
    runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
    session_dt, exp_market, exp_target = runner.validate_session_date()
    assert exp_market == OCT8_MARKET_DATE
    assert exp_target == OCT8_TARGET_DATE

    run = runner.validate_production_run(exp_market)
    assert run["run_id"] == OCT8_RUN_ID
    assert run["status"] == "SUCCESS"
    assert run["market_date"] == OCT8_MARKET_DATE


# ---------------------------------------------------------------------
# Test 8: Oct 8 target resolves to Oct 23
# ---------------------------------------------------------------------
def test_oct8_target_resolves_to_oct23():
    session_dt = datetime.date.fromisoformat(OCT8_SESSION)
    target = compute_canonical_h10_target(session_dt)
    assert target.isoformat() == "2026-10-23"


# ---------------------------------------------------------------------
# Test 9: Feature provenance is required
# ---------------------------------------------------------------------
def test_missing_feature_provenance_fails(mock_mongo):
    client, db = mock_mongo
    db.prediction_provenance.find.return_value = []  # No provenance

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        with pytest.raises(MissingProvenanceError, match="Missing prediction provenance records"):
            runner.validate_feature_provenance(OCT8_MARKET_DATE, ["ADANIENT.NS"])


# ---------------------------------------------------------------------
# Test 10: Feature hash mismatch fails
# ---------------------------------------------------------------------
def test_feature_hash_mismatch_fails(mock_mongo):
    client, db = mock_mongo
    db.prediction_provenance.find.return_value = [{
        "symbol": "ADANIENT.NS",
        "market_date": OCT8_MARKET_DATE,
        "feature_pipeline_hash": "corrupt_hash_00000000000000000000000000000000",
        "features": {f"feat_{i}": 0.1 for i in range(57)},
    }]

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        with pytest.raises(FeatureHashMismatchError, match="feature_pipeline_hash .* != canonical"):
            runner.validate_feature_provenance(OCT8_MARKET_DATE, ["ADANIENT.NS"])


# ---------------------------------------------------------------------
# Test 11: Universe mismatch fails
# ---------------------------------------------------------------------
def test_universe_mismatch_fails(mock_mongo):
    client, db = mock_mongo
    # Only 50 predictions returned
    db.prediction_history.find.return_value = [
        {"symbol": t, "market_date": OCT8_MARKET_DATE} for t in PROJECT_UNIVERSE_V1_MEMBERS[:50]
    ]

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        with pytest.raises(UniverseMismatchError, match="missing 1 tickers"):
            runner.validate_prediction_cohort(OCT8_MARKET_DATE, list(PROJECT_UNIVERSE_V1_MEMBERS))


# ---------------------------------------------------------------------
# Test 12: Candidate config mismatch fails
# ---------------------------------------------------------------------
def test_candidate_config_mismatch_fails(tmp_path):
    # Setup corrupt candidate manifest
    import joblib
    t_dir = tmp_path / "TEST.NS"
    t_dir.mkdir()
    joblib.dump({"dummy": 1}, t_dir / "model_TEST.NS.joblib")
    (t_dir / "calibrator_TEST.NS.json").write_text(json.dumps({"temperature": 1.0}))
    (t_dir / "manifest_TEST.NS.json").write_text(json.dumps({"config_hash": "corrupt_cfg_hash"}))

    runner = CollectionRunner(
        session_date=OCT8_SESSION,
        production_run_id=OCT8_RUN_ID,
        candidate_root=tmp_path,
    )
    with pytest.raises(ValueError, match="config_hash .* != expected"):
        runner.validate_candidates(["TEST.NS"])


# ---------------------------------------------------------------------
# Test 13: Dry-run performs zero research writes
# ---------------------------------------------------------------------
def test_dry_run_zero_research_writes(sample_run, tmp_path):
    storage_db = tmp_path / "test_research.db"
    manifests_dir = tmp_path / "accumulation"

    runner = CollectionRunner(
        session_date=OCT8_SESSION,
        production_run_id=OCT8_RUN_ID,
        dry_run=True,
        ticker="ADANIENT.NS",
        storage_path=storage_db,
        manifests_dir=manifests_dir,
    )
    res = runner.run()
    assert res["status"] == "DRY_RUN_PASSED"
    assert res["writes_performed"] is False

    # Verify no files created
    assert not storage_db.exists()
    assert not manifests_dir.exists()


# ---------------------------------------------------------------------
# Test 14: Dry-run performs zero production writes
# ---------------------------------------------------------------------
def test_dry_run_zero_production_writes(sample_run):
    before = _dump(sample_run)
    runner = CollectionRunner(
        session_date=OCT8_SESSION,
        production_run_id=OCT8_RUN_ID,
        dry_run=True,
    )
    res = runner.run()
    assert res["status"] == "DRY_RUN_PASSED"
    assert res["tickers_count"] == len(PROJECT_UNIVERSE_V1_MEMBERS)
    assert _dump(sample_run) == before


# ---------------------------------------------------------------------
# Test 15: Missing provenance does not trigger live API fallback
# ---------------------------------------------------------------------
def test_missing_provenance_no_live_api_fallback(mock_mongo):
    client, db = mock_mongo
    db.prediction_provenance.find.return_value = []

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        with patch("urllib.request.urlopen") as mock_url, \
             patch("requests.get") as mock_req:
            with pytest.raises(MissingProvenanceError):
                runner.validate_feature_provenance(OCT8_MARKET_DATE, ["ADANIENT.NS"])
            mock_url.assert_not_called()
            mock_req.assert_not_called()


# ---------------------------------------------------------------------
# Test 16: Idempotent existing research records are preserved
# ---------------------------------------------------------------------
def test_idempotent_existing_records_preserved(tmp_path):
    from src.ml.decision_layer.storage import ResearchDecisionStorage
    storage_db = tmp_path / "test_research.db"
    storage = ResearchDecisionStorage(db_path=storage_db)

    obs = ResearchDecisionObservation(
        observation_id="OBS-TEST-123456",
        ticker="ADANIENT.NS",
        session_date="2026-10-08",
        target_date="2026-10-23",
        model_artifact_hash="test_hash",
        raw_p_sell=0.2, raw_p_hold=0.5, raw_p_buy=0.3,
        calibrated_p_sell=0.25, calibrated_p_hold=0.45, calibrated_p_buy=0.30,
        frozen_v2_argmax="HOLD", frozen_v2_argmax_confidence=0.45,
        frozen_v2_0_40_recommendation="HOLD",
    )
    obs.record_hash = obs.compute_record_hash()

    # Insert twice
    storage.insert_observation(obs)
    storage.insert_observation(obs)

    # Count must be exactly 1
    assert storage.count_observations()["total"] == 1


# ---------------------------------------------------------------------
# Test 17: Wrong production run cannot be substituted automatically
# ---------------------------------------------------------------------
def test_wrong_production_run_not_substituted(mock_mongo):
    client, db = mock_mongo
    wrong_uuid = "wrong-uuid-1111-2222-333344445555"
    db.pipeline_runs.find_one.return_value = None  # Wrong run not found

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=wrong_uuid)
        with pytest.raises(MissingProductionRunError):
            runner.validate_production_run(OCT8_MARKET_DATE)


# ---------------------------------------------------------------------
# Test 18: Explicit production run ID is preserved in manifest logic
# ---------------------------------------------------------------------
def test_production_run_id_preserved_in_manifest(sample_run, tmp_path):
    before = _dump(sample_run)
    manifests_dir = tmp_path / "accumulation"
    runner = CollectionRunner(
        session_date=OCT8_SESSION,
        production_run_id=OCT8_RUN_ID,
        dry_run=False,
        ticker="ADANIENT.NS",
        storage_path=tmp_path / "test.db",
        manifests_dir=manifests_dir,
    )
    res = runner.run()
    assert res["status"] == "COLLECTION_SUCCESS"

    session_manifest_path = manifests_dir / "sessions" / f"{OCT8_SESSION}.json"
    assert session_manifest_path.exists()
    with open(session_manifest_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    assert data["production_run_id"] == OCT8_RUN_ID
    assert [o["ticker"] for o in data["observations"]] == ["ADANIENT.NS"]
    assert _dump(sample_run) == before  # a real collection must not write to production either


# ---------------------------------------------------------------------
# Test 19: Future-date feature data is rejected
# ---------------------------------------------------------------------
def test_future_date_feature_data_rejected(mock_mongo):
    client, db = mock_mongo
    run_completed = datetime.datetime(2026, 10, 8, 14, 45, 16, tzinfo=datetime.timezone.utc)
    future_time = datetime.datetime(2026, 10, 8, 16, 0, 0, tzinfo=datetime.timezone.utc)

    db.prediction_provenance.find.return_value = [{
        "symbol": "ADANIENT.NS",
        "market_date": OCT8_MARKET_DATE,
        "feature_pipeline_hash": CANONICAL_V1_HASH,
        "features": {f"feat_{i}": 0.1 for i in range(57)},
        "created_at": future_time.isoformat(),
    }]

    with patch("scripts.run_phase_7_1_collection.MongoClient", return_value=client):
        runner = CollectionRunner(session_date=OCT8_SESSION, production_run_id=OCT8_RUN_ID)
        with pytest.raises(FeatureDataError, match="created_at .* is after run completed_at"):
            runner.validate_feature_provenance(OCT8_MARKET_DATE, ["ADANIENT.NS"], run_completed)


# ---------------------------------------------------------------------
# Test 20: The wrapper does not modify frozen V2 candidate artifacts
# ---------------------------------------------------------------------
def test_wrapper_does_not_modify_candidate_artifacts(sample_run):
    cand_dir = Path("saved_models_v2_candidates")
    adanient_joblib = list((cand_dir / "ADANIENT.NS").glob("model_*.joblib"))[0]
    adanient_json = list((cand_dir / "ADANIENT.NS").glob("calibrator_*.json"))[0]

    hash_before_joblib = hashlib.sha256(adanient_joblib.read_bytes()).hexdigest()
    hash_before_json = hashlib.sha256(adanient_json.read_bytes()).hexdigest()

    runner = CollectionRunner(
        session_date=OCT8_SESSION,
        production_run_id=OCT8_RUN_ID,
        dry_run=True,
        ticker="ADANIENT.NS",
    )
    runner.run()

    hash_after_joblib = hashlib.sha256(adanient_joblib.read_bytes()).hexdigest()
    hash_after_json = hashlib.sha256(adanient_json.read_bytes()).hexdigest()

    assert hash_before_joblib == hash_after_joblib
    assert hash_before_json == hash_after_json
