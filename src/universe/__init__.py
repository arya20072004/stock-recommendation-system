"""
src.universe
Governing universe abstraction package for the Stock Recommendation System.
"""
from src.universe.definition import (
    UniverseDefinition,
    PROJECT_UNIVERSE_V1_ID,
    PROJECT_UNIVERSE_V1_MEMBERS,
    PROJECT_UNIVERSE_V1_HASH,
    PROJECT_UNIVERSE_V1_SPEC,
    compute_membership_hash,
)
from src.universe.snapshot import (
    UniverseSnapshot,
    create_universe_snapshot,
)
from src.universe.provider import (
    UniverseProvider,
    FixedProjectUniverseProvider,
    MockPointInTimeUniverseProvider,
)
from src.universe.resolver import (
    register_universe_provider,
    get_universe_provider,
    resolve_universe_members,
    get_universe_snapshot,
    validate_universe_members,
)

__all__ = [
    "UniverseDefinition",
    "UniverseSnapshot",
    "UniverseProvider",
    "FixedProjectUniverseProvider",
    "MockPointInTimeUniverseProvider",
    "PROJECT_UNIVERSE_V1_ID",
    "PROJECT_UNIVERSE_V1_MEMBERS",
    "PROJECT_UNIVERSE_V1_HASH",
    "PROJECT_UNIVERSE_V1_SPEC",
    "compute_membership_hash",
    "create_universe_snapshot",
    "register_universe_provider",
    "get_universe_provider",
    "resolve_universe_members",
    "get_universe_snapshot",
    "validate_universe_members",
]
