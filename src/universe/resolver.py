"""
src.universe.resolver
Registry and resolver for universe providers.
"""
from typing import Dict, List, Optional, Any
import re

from src.universe.definition import (
    UniverseDefinition,
    PROJECT_UNIVERSE_V1_ID,
)
from src.universe.snapshot import UniverseSnapshot
from src.universe.provider import (
    UniverseProvider,
    FixedProjectUniverseProvider,
    MockPointInTimeUniverseProvider,
)

# Registry of active providers
_PROVIDERS: Dict[str, UniverseProvider] = {
    PROJECT_UNIVERSE_V1_ID: FixedProjectUniverseProvider(),
    "NIFTY50_PIT_V1": MockPointInTimeUniverseProvider(),
}


def register_universe_provider(universe_id: str, provider: UniverseProvider) -> None:
    """Registers or replaces a provider for a given universe_id."""
    if not isinstance(provider, UniverseProvider):
        raise TypeError("Provider must implement UniverseProvider interface.")
    _PROVIDERS[universe_id] = provider


def get_universe_provider(universe_id: str = PROJECT_UNIVERSE_V1_ID) -> UniverseProvider:
    """Returns the registered provider for a given universe_id."""
    if universe_id not in _PROVIDERS:
        raise KeyError(
            f"Universe '{universe_id}' not found in registry. "
            f"Available universes: {list(_PROVIDERS.keys())}"
        )
    return _PROVIDERS[universe_id]


def validate_universe_members(members: List[str]) -> None:
    """
    Validates universe members list according to structural and formatting rules.
    Fails closed on duplicates, empty lists, or invalid ticker syntax.
    """
    if not members:
        raise ValueError("Universe members list cannot be empty.")

    seen = set()
    for m in members:
        if not isinstance(m, str) or not m.strip():
            raise ValueError(f"Invalid member value: '{m}' (must be non-empty string).")
        if not re.match(r"^[A-Z0-9\-&]+\.NS$", m):
            raise ValueError(f"Ticker '{m}' does not match required NSE format 'SYMBOL.NS'.")
        if m in seen:
            raise ValueError(f"Duplicate ticker detected in universe membership: '{m}'.")
        seen.add(m)


def resolve_universe_members(
    universe_id: str = PROJECT_UNIVERSE_V1_ID,
    as_of: Optional[Any] = None,
    validate: bool = True,
) -> List[str]:
    """
    Resolves member tickers for a given universe and optional date.
    """
    provider = get_universe_provider(universe_id)
    members = provider.get_members(universe_id, as_of=as_of)
    if validate:
        validate_universe_members(members)
    return members


def get_universe_snapshot(
    universe_id: str = PROJECT_UNIVERSE_V1_ID,
    as_of: Optional[Any] = None,
) -> UniverseSnapshot:
    """
    Resolves an immutable UniverseSnapshot for a given universe and optional date.
    """
    provider = get_universe_provider(universe_id)
    return provider.get_snapshot(universe_id, as_of=as_of)
