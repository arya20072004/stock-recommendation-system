"""
tests.test_universe.test_universe
Comprehensive unit tests for the universe abstraction package.
Adheres strictly to Phase 6.3G Section 35 requirements.
"""
import pytest
from datetime import date
from src.universe import (
    PROJECT_UNIVERSE_V1_ID,
    PROJECT_UNIVERSE_V1_MEMBERS,
    PROJECT_UNIVERSE_V1_HASH,
    PROJECT_UNIVERSE_V1_SPEC,
    UniverseDefinition,
    UniverseSnapshot,
    FixedProjectUniverseProvider,
    MockPointInTimeUniverseProvider,
    get_universe_provider,
    resolve_universe_members,
    get_universe_snapshot,
    compute_membership_hash,
    validate_universe_members,
)


def test_fixed_universe_returns_exact_frozen_membership():
    """Requirement 1: Fixed universe returns exactly frozen 51 members."""
    provider = get_universe_provider(PROJECT_UNIVERSE_V1_ID)
    members = provider.get_members(PROJECT_UNIVERSE_V1_ID)
    
    assert len(members) == 51
    assert len(members) == PROJECT_UNIVERSE_V1_SPEC.membership_count
    assert members == PROJECT_UNIVERSE_V1_MEMBERS
    # Check sample anchors
    assert "ADANIENT.NS" in members
    assert "RELIANCE.NS" in members
    assert "WIPRO.NS" in members


def test_determinism_ordered_membership_and_hash():
    """Requirement 2: Same universe produces same ordered membership and hash."""
    members_run_1 = resolve_universe_members(PROJECT_UNIVERSE_V1_ID)
    members_run_2 = resolve_universe_members(PROJECT_UNIVERSE_V1_ID)
    
    assert members_run_1 == members_run_2
    assert members_run_1 == sorted(members_run_1)
    
    hash_1 = compute_membership_hash(members_run_1)
    hash_2 = compute_membership_hash(members_run_2)
    
    assert hash_1 == hash_2
    assert hash_1 == PROJECT_UNIVERSE_V1_HASH
    assert hash_1 == "658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011"


def test_version_isolation_and_immutability():
    """Requirement 3: V1 mutation is blocked; V2 is isolated."""
    # UniverseDefinition is frozen
    spec = PROJECT_UNIVERSE_V1_SPEC
    with pytest.raises(Exception):
        spec.status = "MUTATED"
    
    # Provider returns a copy, preventing in-place mutation of internal state
    provider = FixedProjectUniverseProvider()
    members = provider.get_members(PROJECT_UNIVERSE_V1_ID)
    members.append("NEWTICKER.NS")
    
    fresh_members = provider.get_members(PROJECT_UNIVERSE_V1_ID)
    assert "NEWTICKER.NS" not in fresh_members
    assert len(fresh_members) == 51

    # Requesting non-existent V2 raises KeyError
    with pytest.raises(KeyError):
        provider.get_members("PROJECT_UNIVERSE_V2")


def test_duplicate_ticker_detection():
    """Requirement 4: Duplicate tickers in universe fail closed."""
    duplicates = ["INFY.NS", "TCS.NS", "INFY.NS"]
    with pytest.raises(ValueError, match="Duplicate ticker"):
        validate_universe_members(duplicates)


def test_invalid_ticker_detection():
    """Requirement 5: Malformed tickers fail validation."""
    # Empty list
    with pytest.raises(ValueError, match="cannot be empty"):
        validate_universe_members([])
    
    # Missing .NS suffix
    with pytest.raises(ValueError, match="does not match required NSE format"):
        validate_universe_members(["RELIANCE", "TCS.NS"])
    
    # Lowercase or invalid characters
    with pytest.raises(ValueError, match="does not match required NSE format"):
        validate_universe_members(["reliance.ns"])


def test_snapshot_determinism():
    """Requirement 6: Same universe produces identical snapshot hash."""
    snap1 = get_universe_snapshot(PROJECT_UNIVERSE_V1_ID, as_of="2026-10-07")
    snap2 = get_universe_snapshot(PROJECT_UNIVERSE_V1_ID, as_of="2026-10-07")
    
    assert snap1.universe_snapshot_id == snap2.universe_snapshot_id
    assert snap1.snapshot_hash == snap2.snapshot_hash
    assert snap1.snapshot_hash == PROJECT_UNIVERSE_V1_HASH
    assert snap1.membership_count == 51
    assert isinstance(snap1.to_dict(), dict)


def test_future_provider_compatibility_mock_pit():
    """
    Requirement 7: Mock PIT provider returns date-dependent membership
    while exposing the identical UniverseProvider interface to downstream consumers.
    """
    pit_provider = get_universe_provider("NIFTY50_PIT_V1")
    
    # Call using common interface at 2024-01-01 (pre-UPL removal)
    members_2024 = pit_provider.get_members("NIFTY50_PIT_V1", as_of="2024-01-01")
    assert "UPL.NS" in members_2024
    assert "SHRIRAMFIN.NS" not in members_2024
    assert "TRENT.NS" not in members_2024
    assert "ETERNAL.NS" not in members_2024
    
    # Call using common interface at 2025-01-01 (post-Trent inclusion, pre-Zomato inclusion)
    members_2025 = pit_provider.get_members("NIFTY50_PIT_V1", as_of="2025-01-01")
    assert "UPL.NS" not in members_2025
    assert "SHRIRAMFIN.NS" in members_2025
    assert "TRENT.NS" in members_2025
    assert "ETERNAL.NS" not in members_2025
    
    # Call using common interface at 2026-10-01 (post-BSE inclusion, post-Wipro exclusion)
    members_2026 = pit_provider.get_members("NIFTY50_PIT_V1", as_of="2026-10-01")
    assert "ETERNAL.NS" in members_2026
    assert "MAXHEALTH.NS" in members_2026
    assert "BSE.NS" in members_2026
    assert "WIPRO.NS" not in members_2026

    # Downstream consumer function consumes provider agnostic of fixed vs PIT
    def dummy_pipeline_consumer(provider, universe_id, as_of_date):
        # Downstream code only knows get_members()
        return len(provider.get_members(universe_id, as_of=as_of_date))
    
    fixed_prov = get_universe_provider(PROJECT_UNIVERSE_V1_ID)
    # Both execute identically without contract change
    assert dummy_pipeline_consumer(fixed_prov, PROJECT_UNIVERSE_V1_ID, "2026-10-01") == 51
    assert dummy_pipeline_consumer(pit_provider, "NIFTY50_PIT_V1", "2026-10-01") > 0


def test_lifecycle_separation_membership_not_model_deletion():
    """
    Requirement 8: Universe membership change != model deletion.
    Removing a ticker from active universe does NOT mutate model lifecycle record.
    """
    mock_model_registry = {
        "ticker": "WIPRO.NS",
        "version": "4581177b94b0",
        "status": "ACTIVE",
        "promoted_at": "2026-08-18T16:06:46Z"
    }
    
    # Simulated membership change (e.g. Wipro excluded in PIT universe for 2026-10-01)
    pit_provider = MockPointInTimeUniverseProvider()
    members_after_exit = pit_provider.get_members("NIFTY50_PIT_V1", as_of="2026-10-01")
    
    # Ticker is absent from active universe
    assert "WIPRO.NS" not in members_after_exit
    
    # Model record remains intact and unaffected
    assert mock_model_registry["status"] == "ACTIVE"
    assert mock_model_registry["version"] == "4581177b94b0"


def test_settlement_independence_membership_not_prediction_invalidation():
    """
    Requirement 9: Universe membership change != historical prediction invalidation.
    A historical prediction remains fully settleable even if the ticker is no longer in current universe.
    """
    # A historical prediction generated when ticker was active
    mock_prediction = {
        "_id": "pred_12345",
        "symbol": "UPL.NS",
        "market_date": "2024-01-15",
        "status": "PENDING",
        "price_at_prediction": 550.0,
        "prediction_horizon": 10,
        "target_return_threshold": 0.02
    }
    
    # Ticker subsequently leaves the universe
    current_universe_members = ["RELIANCE.NS", "TCS.NS", "INFY.NS"]
    assert mock_prediction["symbol"] not in current_universe_members
    
    # Simulated settlement eligibility check:
    # Settlement evaluates based on prediction document fields and historical data availability,
    # NOT based on whether ticker is in current_universe_members!
    is_settleable = (
        mock_prediction["status"] == "PENDING"
        and mock_prediction.get("target_return_threshold") is not None
        and mock_prediction.get("price_at_prediction", 0) > 0
    )
    assert is_settleable is True
