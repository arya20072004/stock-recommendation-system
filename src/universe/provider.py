"""
src.universe.provider
Universe provider interface and implementations.
"""
from abc import ABC, abstractmethod
from typing import List, Optional, Any, Dict
from datetime import date, datetime

from src.universe.definition import (
    UniverseDefinition,
    PROJECT_UNIVERSE_V1_ID,
    PROJECT_UNIVERSE_V1_SPEC,
    PROJECT_UNIVERSE_V1_MEMBERS,
)
from src.universe.snapshot import UniverseSnapshot, create_universe_snapshot


class UniverseProvider(ABC):
    """
    Common interface for stock universe providers.
    Downstream ML, pipeline, cohort, and evaluation components depend exclusively
    on this contract rather than concrete hardcoded lists.
    """

    @abstractmethod
    def get_universe(self, universe_id: str) -> UniverseDefinition:
        """Returns the formal metadata definition for the specified universe."""
        pass

    @abstractmethod
    def get_members(self, universe_id: str, as_of: Optional[Any] = None) -> List[str]:
        """
        Returns the sorted list of member tickers.
        For fixed universes, `as_of` is accepted but returns the frozen members.
        For point-in-time universes, `as_of` resolves constituents effective on that date.
        """
        pass

    @abstractmethod
    def get_snapshot(self, universe_id: str, as_of: Optional[Any] = None) -> UniverseSnapshot:
        """Returns an immutable UniverseSnapshot for cohort binding and reproducibility."""
        pass


class FixedProjectUniverseProvider(UniverseProvider):
    """
    Provider for the frozen V2 Fixed Project Universe.
    Guarantees deterministic ordering, immutability, and version isolation.
    """

    def __init__(self):
        self._universes: Dict[str, UniverseDefinition] = {
            PROJECT_UNIVERSE_V1_ID: PROJECT_UNIVERSE_V1_SPEC
        }
        self._memberships: Dict[str, List[str]] = {
            PROJECT_UNIVERSE_V1_ID: list(PROJECT_UNIVERSE_V1_MEMBERS)
        }

    def get_universe(self, universe_id: str) -> UniverseDefinition:
        if universe_id not in self._universes:
            raise KeyError(f"Unknown fixed universe ID: '{universe_id}'. Available: {list(self._universes.keys())}")
        return self._universes[universe_id]

    def get_members(self, universe_id: str, as_of: Optional[Any] = None) -> List[str]:
        if universe_id not in self._memberships:
            raise KeyError(f"Unknown fixed universe ID: '{universe_id}'")
        # Return a copy to guarantee immutability
        return list(self._memberships[universe_id])

    def get_snapshot(self, universe_id: str, as_of: Optional[Any] = None) -> UniverseSnapshot:
        universe = self.get_universe(universe_id)
        members = self.get_members(universe_id, as_of=as_of)
        
        if as_of is None:
            snapshot_date = datetime.now().strftime("%Y-%m-%d")
        elif isinstance(as_of, (date, datetime)):
            snapshot_date = as_of.strftime("%Y-%m-%d")
        else:
            snapshot_date = str(as_of)

        return create_universe_snapshot(
            universe_id=universe.universe_id,
            universe_version=universe.version,
            snapshot_date=snapshot_date,
            members=members,
        )


class MockPointInTimeUniverseProvider(UniverseProvider):
    """
    Reference/Mock implementation demonstrating future Point-in-Time Nifty 50 resolution.
    Used for architectural validation and compatibility tests without modifying production data.
    """

    def __init__(self):
        self._universe = UniverseDefinition(
            universe_id="NIFTY50_PIT_V1",
            universe_type="POINT_IN_TIME",
            version=1,
            name="Point-in-Time Nifty 50 Index Universe",
            description="Reference point-in-time provider resolving historical constituency intervals.",
            status="ACTIVE",
            membership_count=50,
            created_at="2026-10-07T08:30:00Z",
            source_lineage="NSE Official Index Circulars (Simulated)",
            effective_from="2021-01-01",
            effective_to=None,
        )
        # Point-in-time intervals for simulated historical constituents
        self._historical_intervals = [
            # Ticker, Effective From, Effective To
            ("UPL.NS", "2020-01-01", "2024-03-27"),
            ("SHRIRAMFIN.NS", "2024-03-28", "2099-12-31"),
            ("DIVISLAB.NS", "2020-01-01", "2024-09-29"),
            ("BEL.NS", "2024-09-30", "2099-12-31"),
            ("LTIM.NS", "2020-01-01", "2024-09-29"),
            ("TRENT.NS", "2024-09-30", "2099-12-31"),
            ("BPCL.NS", "2020-01-01", "2025-03-27"),
            ("JIOFIN.NS", "2025-03-28", "2099-12-31"),
            ("ETERNAL.NS", "2025-03-28", "2099-12-31"),
            ("INDUSINDBK.NS", "2020-01-01", "2025-09-29"),
            ("INDIGO.NS", "2025-09-30", "2099-12-31"),
            ("HEROMOTOCO.NS", "2020-01-01", "2025-09-29"),
            ("MAXHEALTH.NS", "2025-09-30", "2099-12-31"),
            ("WIPRO.NS", "2020-01-01", "2026-09-29"),
            ("BSE.NS", "2026-09-30", "2099-12-31"),
            # Stable blue-chips throughout 2021-2026
            ("RELIANCE.NS", "2020-01-01", "2099-12-31"),
            ("TCS.NS", "2020-01-01", "2099-12-31"),
            ("INFY.NS", "2020-01-01", "2099-12-31"),
            ("HDFCBANK.NS", "2020-01-01", "2099-12-31"),
            ("ICICIBANK.NS", "2020-01-01", "2099-12-31"),
        ]

    def get_universe(self, universe_id: str) -> UniverseDefinition:
        if universe_id != "NIFTY50_PIT_V1":
            raise KeyError(f"Unknown PIT universe ID: {universe_id}")
        return self._universe

    def get_members(self, universe_id: str, as_of: Optional[Any] = None) -> List[str]:
        if universe_id != "NIFTY50_PIT_V1":
            raise KeyError(f"Unknown PIT universe ID: {universe_id}")
        
        if as_of is None:
            target_date = datetime.now().strftime("%Y-%m-%d")
        elif isinstance(as_of, (date, datetime)):
            target_date = as_of.strftime("%Y-%m-%d")
        else:
            target_date = str(as_of)

        active_members = []
        for ticker, eff_from, eff_to in self._historical_intervals:
            if eff_from <= target_date <= eff_to:
                active_members.append(ticker)
        
        return sorted(list(set(active_members)))

    def get_snapshot(self, universe_id: str, as_of: Optional[Any] = None) -> UniverseSnapshot:
        universe = self.get_universe(universe_id)
        members = self.get_members(universe_id, as_of=as_of)
        
        if as_of is None:
            snapshot_date = datetime.now().strftime("%Y-%m-%d")
        elif isinstance(as_of, (date, datetime)):
            snapshot_date = as_of.strftime("%Y-%m-%d")
        else:
            snapshot_date = str(as_of)

        return create_universe_snapshot(
            universe_id=universe.universe_id,
            universe_version=universe.version,
            snapshot_date=snapshot_date,
            members=members,
        )
