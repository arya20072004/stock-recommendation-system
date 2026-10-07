"""
src.universe.snapshot
Immutable universe snapshot representation for prediction cohorts and auditability.
"""
from dataclasses import dataclass
from typing import Dict, Any, List, Optional
import json
import hashlib
from datetime import datetime, timezone

from src.universe.definition import compute_membership_hash

@dataclass(frozen=True)
class UniverseSnapshot:
    """
    Cryptographically sealed snapshot of universe membership at a point in time.
    """
    universe_snapshot_id: str
    universe_id: str
    universe_version: int
    snapshot_date: str
    members: List[str]
    membership_count: int
    snapshot_hash: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "universe_snapshot_id": self.universe_snapshot_id,
            "universe_id": self.universe_id,
            "universe_version": self.universe_version,
            "snapshot_date": self.snapshot_date,
            "members": list(self.members),
            "membership_count": self.membership_count,
            "snapshot_hash": self.snapshot_hash,
        }


def create_universe_snapshot(
    universe_id: str,
    universe_version: int,
    snapshot_date: str,
    members: List[str],
) -> UniverseSnapshot:
    """
    Creates an immutable, canonically hashed UniverseSnapshot.
    """
    sorted_members = sorted(list(set(members)))
    if len(sorted_members) != len(members):
        raise ValueError("Members list cannot contain duplicate tickers.")
    
    membership_hash = compute_membership_hash(sorted_members)
    
    # Deterministic snapshot ID based on universe, date, and hash prefix
    snapshot_id = f"SNAP_{universe_id}_V{universe_version}_{snapshot_date}_{membership_hash[:8]}"

    return UniverseSnapshot(
        universe_snapshot_id=snapshot_id,
        universe_id=universe_id,
        universe_version=universe_version,
        snapshot_date=snapshot_date,
        members=sorted_members,
        membership_count=len(sorted_members),
        snapshot_hash=membership_hash,
    )
