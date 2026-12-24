"""
src.universe.definition
Universe definition data model and constants for the Stock Recommendation System.
"""
from dataclasses import dataclass, field
from typing import Dict, Any, Optional, List
import json
import hashlib
from datetime import datetime, timezone

# Governing Universe Identifier for V2
PROJECT_UNIVERSE_V1_ID = "PROJECT_UNIVERSE_V1"

# The 51 frozen canonical members derived from validated project scope
PROJECT_UNIVERSE_V1_MEMBERS: List[str] = sorted([
    "ADANIENT.NS", "ADANIPORTS.NS", "APOLLOHOSP.NS", "ASIANPAINT.NS", "AXISBANK.NS",
    "BAJAJ-AUTO.NS", "BAJAJFINSV.NS", "BAJFINANCE.NS", "BEL.NS", "BHARTIARTL.NS",
    "BRITANNIA.NS", "CIPLA.NS", "COALINDIA.NS", "DRREDDY.NS", "EICHERMOT.NS",
    "ETERNAL.NS", "GRASIM.NS", "HCLTECH.NS", "HDFCBANK.NS", "HDFCLIFE.NS",
    "HEROMOTOCO.NS", "HINDALCO.NS", "HINDUNILVR.NS", "ICICIBANK.NS", "INDIGO.NS",
    "INFY.NS", "ITC.NS", "JIOFIN.NS", "JSWSTEEL.NS", "KOTAKBANK.NS",
    "LT.NS", "M&M.NS", "MARUTI.NS", "MAXHEALTH.NS", "NESTLEIND.NS",
    "NTPC.NS", "ONGC.NS", "POWERGRID.NS", "RELIANCE.NS", "SBILIFE.NS",
    "SBIN.NS", "SHRIRAMFIN.NS", "SUNPHARMA.NS", "TATACONSUM.NS", "TATASTEEL.NS",
    "TCS.NS", "TECHM.NS", "TITAN.NS", "TRENT.NS", "ULTRACEMCO.NS",
    "WIPRO.NS"
])

def compute_membership_hash(members: List[str]) -> str:
    """
    Computes a deterministic SHA-256 hash over canonical JSON-serialized sorted members.
    """
    canonical_list = sorted(list(members))
    serialized = json.dumps(canonical_list, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()

PROJECT_UNIVERSE_V1_HASH = compute_membership_hash(PROJECT_UNIVERSE_V1_MEMBERS)


@dataclass(frozen=True)
class UniverseDefinition:
    """
    Formal specification of a stock universe.
    """
    universe_id: str
    universe_type: str  # "FIXED_PROJECT" | "POINT_IN_TIME"
    version: int
    name: str
    description: str
    status: str  # "FROZEN" | "ACTIVE" | "DEPRECATED"
    membership_count: int
    created_at: str
    source_lineage: str
    effective_from: Optional[str] = None
    effective_to: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "universe_id": self.universe_id,
            "universe_type": self.universe_type,
            "version": self.version,
            "name": self.name,
            "description": self.description,
            "status": self.status,
            "membership_count": self.membership_count,
            "created_at": self.created_at,
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "source_lineage": self.source_lineage,
            "metadata": self.metadata,
        }


# Static V1 definition instance
PROJECT_UNIVERSE_V1_SPEC = UniverseDefinition(
    universe_id=PROJECT_UNIVERSE_V1_ID,
    universe_type="FIXED_PROJECT",
    version=1,
    name="V2 Fixed Project Universe",
    description="Frozen 51-stock research and production universe for V2 candidate generation.",
    status="FROZEN",
    membership_count=len(PROJECT_UNIVERSE_V1_MEMBERS),
    created_at="2026-06-18T16:39:02+05:30",
    effective_from="2026-06-18",
    effective_to=None,
    source_lineage="Curated large-cap universe derived from repository 51-stock scope established in commit 60d66e29.",
    metadata={
        "membership_hash": PROJECT_UNIVERSE_V1_HASH,
        "is_point_in_time": False,
        "explicit_difference_from_nifty50": "Tracks 51 stocks including pre-demerger scope and historical entrants, independent of official NSE rebalancings."
    }
)
