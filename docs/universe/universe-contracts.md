# UNIVERSE DATA & INTERFACE CONTRACTS

**Specification:** `SPEC-UNIVERSE-CONTRACTS-V1`  
**Governing Phase:** `PHASE-6.3G`  

---

## 1. Core Python Interface Contracts

### 1.1 `UniverseProvider` Interface

```python
from abc import ABC, abstractmethod
from typing import List, Optional, Any
from src.universe.definition import UniverseDefinition
from src.universe.snapshot import UniverseSnapshot

class UniverseProvider(ABC):
    """
    Abstract contract for universe providers.
    All universe implementations must conform strictly to these three methods.
    """

    @abstractmethod
    def get_universe(self, universe_id: str) -> UniverseDefinition:
        """
        Retrieves formal metadata for the specified universe.
        Raises KeyError if universe_id is unrecognized.
        """
        pass

    @abstractmethod
    def get_members(self, universe_id: str, as_of: Optional[Any] = None) -> List[str]:
        """
        Retrieves canonical, sorted list of member tickers.
        - For fixed universes: returns frozen members; as_of is accepted for compatibility.
        - For point-in-time universes: resolves active constituents as of the provided date.
        """
        pass

    @abstractmethod
    def get_snapshot(self, universe_id: str, as_of: Optional[Any] = None) -> UniverseSnapshot:
        """
        Generates an immutable UniverseSnapshot sealed with a deterministic SHA-256 hash.
        Used for cohort provenance and historical auditability.
        """
        pass
```

---

## 2. Data Structure Specifications

### 2.1 `UniverseDefinition` Schema

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "UniverseDefinition",
  "type": "object",
  "required": [
    "universe_id",
    "universe_type",
    "version",
    "name",
    "status",
    "membership_count",
    "created_at",
    "source_lineage"
  ],
  "properties": {
    "universe_id": { "type": "string" },
    "universe_type": { "type": "string", "enum": ["FIXED_PROJECT", "POINT_IN_TIME"] },
    "version": { "type": "integer", "minimum": 1 },
    "name": { "type": "string" },
    "description": { "type": "string" },
    "status": { "type": "string", "enum": ["FROZEN", "ACTIVE", "DEPRECATED"] },
    "membership_count": { "type": "integer", "minimum": 1 },
    "created_at": { "type": "string", "format": "date-time" },
    "effective_from": { "type": ["string", "null"] },
    "effective_to": { "type": ["string", "null"] },
    "source_lineage": { "type": "string" },
    "metadata": { "type": "object" }
  }
}
```

### 2.2 `UniverseSnapshot` Schema

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "UniverseSnapshot",
  "type": "object",
  "required": [
    "universe_snapshot_id",
    "universe_id",
    "universe_version",
    "snapshot_date",
    "members",
    "membership_count",
    "snapshot_hash"
  ],
  "properties": {
    "universe_snapshot_id": { "type": "string" },
    "universe_id": { "type": "string" },
    "universe_version": { "type": "integer" },
    "snapshot_date": { "type": "string" },
    "members": {
      "type": "array",
      "items": { "type": "string" },
      "uniqueItems": true
    },
    "membership_count": { "type": "integer" },
    "snapshot_hash": { "type": "string", "pattern": "^[a-f0-9]{64}$" }
  }
}
```

---

## 3. Failure-Closed Rules & Validation Policies

| Failure Condition | Detection Mechanism | System Behavior |
| :--- | :--- | :--- |
| **Unregistered Universe ID** | `resolver.get_universe_provider(universe_id)` | Raises `KeyError`. Halts execution. |
| **Duplicate Tickers** | `validate_universe_members(members)` | Raises `ValueError`. Rejects snapshot/run. |
| **Invalid Ticker Format** | Regex `^[A-Z0-9\-&]+\.NS$` | Raises `ValueError`. Rejects malformed symbols. |
| **Empty Member Set** | `validate_universe_members(members)` | Raises `ValueError`. Rejects empty universe. |
| **Missing Active Model** | `daily.py` model loading gate | Flags ticker as `DEGRADED`. Does NOT generate fake prediction. |
| **Snapshot Hash Mismatch** | `snapshot.snapshot_hash != compute_hash(members)` | Raises `RuntimeError`. Fails closed. |

---

## 4. API & Dashboard Response Contract

To allow the frontend dashboard and external APIs to cleanly consume universe metadata without coupling to internal representations, the following response contract is defined:

```json
{
  "status": "SUCCESS",
  "data": {
    "universe": {
      "universe_id": "PROJECT_UNIVERSE_V1",
      "universe_type": "FIXED_PROJECT",
      "version": 1,
      "membership_count": 51,
      "membership_hash": "658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011",
      "as_of": "2026-10-07"
    },
    "predictions": [
      {
        "symbol": "RELIANCE.NS",
        "recommendation": "BUY",
        "confidence": 0.78,
        "confidence_tier": "HIGH"
      }
    ]
  }
}
```
The frontend displays the universe identity (`PROJECT_UNIVERSE_V1`) and can transparently consume future universe versions without modifying UI rendering components.
