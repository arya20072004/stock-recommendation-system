# UNIVERSE ABSTRACTION ARCHITECTURE

**System:** Stock Recommendation System V1 / V2  
**Architecture Spec:** `SPEC-UNIVERSE-CORE-V1`  
**Governing Phase:** `PHASE-6.3G`  

---

## 1. Architectural Philosophy

The universe abstraction decouples the **what** (which stocks are eligible for a given task) from the **how** (how individual models, pipelines, cohorts, and settlements operate).

Historically, the system imported a concrete Python list from `src/data/nifty50.py` across 30+ modules. This concrete coupling conflated distinct system responsibilities:
- Live inference was blocked if a newly added stock lacked a model.
- Settlement failed if a removed stock stopped receiving daily market data updates.
- Training datasets silently absorbed lookahead bias by assuming current membership applied across historical lookbacks.

The target architecture establishes a clean, unified provider interface that serves both the immediate frozen V2 universe (`PROJECT_UNIVERSE_V1`) and any future Point-in-Time universe (`NIFTY50_PIT_V1`).

---

## 2. Target Architecture Diagram

```text
                             ┌─────────────────────────────────┐
                             │       Universe Provider         │
                             │      (Abstract Interface)       │
                             └────────────────┬────────────────┘
                                              │
                    ┌─────────────────────────┴─────────────────────────┐
                    ▼                                                   ▼
      ┌───────────────────────────┐                       ┌───────────────────────────┐
      │FixedProjectUniverseProvider│                       │PointInTimeUniverseProvider│
      │  (PROJECT_UNIVERSE_V1)    │                       │     (NIFTY50_PIT_V1)      │
      │    Frozen 51 Members      │                       │    Date-Dependent PIT     │
      └─────────────┬─────────────┘                       └─────────────┬─────────────┘
                    │                                                   │
                    └─────────────────────────┬─────────────────────────┘
                                              ▼
                                 ┌─────────────────────────┐
                                 │    Universe Resolver    │
                                 │   (Registry & Gating)   │
                                 └────────────┬────────────┘
                                              │
         ┌─────────────────────────┬──────────┴──────────────┬─────────────────────────┐
         ▼                         ▼                         ▼                         ▼
┌──────────────────┐      ┌──────────────────┐      ┌──────────────────┐      ┌──────────────────┐
│ Training Engine  │      │ Daily Inference  │      │ Cohort Generator │      │ Settlement Gate  │
│ (Eligible Pool)  │      │ (Active Models)  │      │ (Sealed Snapshots│      │ (Independent OK) │
└──────────────────┘      └──────────────────┘      └──────────────────┘      └──────────────────┘
```

---

## 3. Core Architectural Concepts & Separation of Concerns

The architecture explicitly separates the following concerns:

| Domain Concept | Owner / Mechanism | Primary Invariant |
| :--- | :--- | :--- |
| **Universe Membership** | `src.universe.provider` | Dictates eligibility for universe membership. Independent of whether a model currently exists. |
| **Model Lifecycle** | MongoDB `model_registry` | Tracks approval state (`ACTIVE`, `CANDIDATE`, `RETIRED`). Distinct from index membership. |
| **Market Data Collection** | `src/data/collector.py` | Governs equity ingestion. Must collect all active inference stocks PLUS any pending settlement stocks. |
| **Training Eligibility** | `src.ml.training.dataset_resolver` | Evaluates whether a ticker satisfies row count, feature count, and data quality gates. |
| **Inference Eligibility** | `src/pipeline/daily.py` | Requires `Universe Member == True` AND `model_registry.ACTIVE == True`. Fails gracefully if model absent. |
| **Prediction Cohort** | `src/ml/history.py` | Binds generated prediction set to an immutable `UniverseSnapshot` via SHA-256 hash. |
| **Settlement Eligibility**| `src/ml/settlement.py` | Independent of current universe. Evaluates historical predictions purely based on price maturity. |

---

## 4. Multi-Dimensional Versioning Model

To eliminate version conflation, the system recognizes four distinct, orthogonal version axes:

```
[Universe Version]           e.g., PROJECT_UNIVERSE_V1, PROJECT_UNIVERSE_V2
        │
[Feature Pipeline Version]   e.g., v1 (canonical hash f0fa3983b011...)
        │
[Dataset Version]            e.g., 95138f428631, 0d2db96d5965
        │
[Model Version]              e.g., 34153fbfa3c3, aff9573e41eb
```

- Mutating a universe does NOT require changing the feature pipeline version.
- Training a new model version does NOT mutate the universe version.
- Resolving a candidate dataset operates under an explicit `(ticker, universe_id)` scope.

---

## 5. Subsystem Contracts

### 5.1 Training Contract
```python
# Training requests membership from the universe resolver:
members = resolve_universe_members(universe_id="PROJECT_UNIVERSE_V1")
for ticker in members:
    dataset = resolve_training_dataset_path(ticker, universe_id="PROJECT_UNIVERSE_V1")
    train_model(dataset, ticker)
```
The trainer never directly imports concrete lists. It receives an explicit `universe_id`.

### 5.2 Live Inference Contract
```python
# Daily pipeline queries inference-eligible pool:
universe_members = set(resolve_universe_members(universe_id="PROJECT_UNIVERSE_V1"))
active_models = db.model_registry.find({"status": "ACTIVE"})

# Safe intersection:
inference_pool = [m["ticker"] for m in active_models if m["ticker"] in universe_members]
```
If a universe member lacks an active model, it is flagged as `DEGRADED_UNIVERSE_MEMBER` rather than crashing the pipeline with `FileNotFoundError`.

### 5.3 Prediction Cohort Contract
When daily predictions are generated:
1. `UniverseSnapshot` is requested from the provider for the execution session date.
2. The snapshot's `snapshot_hash` and `universe_snapshot_id` are persisted into the cohort metadata.
3. Every prediction record links to the immutable snapshot.

### 5.4 Market Data & Settlement Contract
To resolve the settlement starvation defect identified in Phase 6.3U:
- Data collection must query:
  $$\text{Collection Scope} = \text{Current Universe Members} \cup \{ t \in \text{Pending Predictions} \}$$
- This guarantees that retiring a stock from `PROJECT_UNIVERSE_V1` will never starve its pending predictions of the necessary 10 trading sessions to settle.

---

## 6. Future Point-in-Time Nifty 50 Integration

When the system eventually transitions to a live/historical Nifty 50 index model:
1. `PointInTimeUniverseProvider` will be registered for `NIFTY50_PIT_V1`.
2. Downstream callers continue invoking `get_members(universe_id, as_of=date)`.
3. The downstream contracts of `trainer.py`, `daily.py`, `settlement.py`, and `app.py` remain **100% unchanged**.
4. Interchangeability is guaranteed by strict adherence to the `UniverseProvider` base interface.
