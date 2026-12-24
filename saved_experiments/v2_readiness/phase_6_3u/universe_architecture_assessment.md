# PHASE 6.3U — UNIVERSE ARCHITECTURE ASSESSMENT & REMEDIATION DESIGN

**Audit Identifier:** `AUDIT-PHASE-6-3U-UNIVERSE-CONSTITUENCY`  
**System Scope:** Stock Recommendation System V1 / V2  
**Date:** October 7, 2026  
**Verdict:** **UNIVERSE_ARCHITECTURE_REQUIRES_REMEDIATION**  

---

## 1. Executive Summary

This architecture assessment evaluates the structural representations of the ticker universe across the codebase.

The forensic audit revealed that the current architecture conflates multiple fundamentally distinct domain concepts into a single hardcoded Python list:
- Current official Nifty 50 constituents
- Historical point-in-time index constituents
- Historical ML training universe
- Live daily inference universe
- Historical prediction cohort snapshots
- Evaluation and settlement universe
- Production model registry deployments

By binding all subsystems directly to `from src.data.nifty50 import TICKERS`, the system has introduced:
1. **Arithmetic and Temporal Stale State**: The list contains 51 tickers (invalid for Nifty 50), retains removed constituents (Hero MotoCorp, Wipro), omits new constituents (BSE Ltd), and completely excludes Tata Motors (`TMPV.NS` commented out).
2. **Brittle Inference Failures**: Adding or removing a ticker breaks live inference because `daily.py` strictly expects all 51 models to be present, and settlement gets stalled when historical data collection ceases for departing stocks.
3. **Confirmed Survivorship Bias**: Training applies current constituents backward to 2021 without point-in-time constituent gating.

This document formally specifies the **minimum correct architectural remediation**.

---

## 2. Required Universe Domain Abstractions

To decouple these responsibilities, the architecture must define six formal universe abstractions:

```
                          ┌───────────────────────────┐
                          │     Universe Registry     │
                          │   (Temporal Truth Engine) │
                          └─────────────┬─────────────┘
                                        │
           ┌────────────────────────────┴───────────────────────────┐
           ▼                                                        ▼
┌───────────────────────┐                                ┌───────────────────────┐
│     CurrentUniverse   │                                │  HistoricalUniverse   │
│  (Active Index State) │                                │  (Point-in-Time Index)│
└──────────┬────────────┘                                └──────────┬────────────┘
           │                                                        │
           ▼                                                        ▼
┌───────────────────────┐                                ┌───────────────────────┐
│   InferenceUniverse   │                                │    TrainingUniverse   │
│  (Live Active Models) │                                │  (Gated Training Sets)│
└──────────┬────────────┘                                └───────────────────────┘
           │
           ▼
┌───────────────────────┐
│     CohortUniverse    │
│ (Immutable Snapshots) │
└──────────┬────────────┘
           │
           ▼
┌───────────────────────┐
│   EvaluationUniverse  │
│(Settlement by Cohort) │
└───────────────────────┘
```

### Abstraction Definitions:

1. **CurrentUniverse**:
   - **Definition**: The authoritative set of companies currently belonging to the benchmark index on the current calendar date (exactly 50 stocks for Nifty 50).
   - **Source**: Ingested periodically from official NSE Index constituent reports.
   - **Role**: Reference truth for benchmark tracking and rebalancing detection.

2. **HistoricalUniverse**:
   - **Definition**: A temporal point-in-time ledger recording the exact validity interval (`effective_from` to `effective_to`) for every company that has ever been a constituent of the index.
   - **Source**: Immutable database collection populated from exchange historical notices.
   - **Role**: Prevents survivorship bias in historical backtesting and feature engineering.

3. **TrainingUniverse**:
   - **Definition**: The governed set of tickers and observation date windows approved for model candidate training.
   - **Policy**: Dictated by the system training policy (e.g., whether to train only on observations during official index membership, or to allow liquid tenure beyond index membership).
   - **Role**: Consumed by `trainer.py` and `dataset_resolver.py`.

4. **InferenceUniverse**:
   - **Definition**: The set of tickers eligible for live daily prediction generation during pipeline execution.
   - **Invariant**: Ticker MUST have an active production model bundle in `model_registry` AND valid market data.
   - **Role**: Replaces the hardcoded `TICKERS` loop in `daily.py` and `history.py`.

5. **CohortUniverse**:
   - **Definition**: The immutable set of tickers that actually received a prediction on a specific `market_date`.
   - **Invariant**: Cryptographically bound to the prediction run via `universe_snapshot_id`. Once written, the cohort never changes.
   - **Role**: Cohort provenance and historical auditability.

6. **EvaluationUniverse**:
   - **Definition**: The set of historical prediction records eligible for maturity evaluation and settlement.
   - **Invariant**: Sourced directly from historical `CohortUniverse` records, NOT filtered by today's `CurrentUniverse`.
   - **Role**: Evaluates all mature predictions regardless of whether the stock subsequently left the index.

---

## 3. Minimum Correct Data Model Specification

To implement these abstractions without adding unnecessary complexity, the minimum data model requires a new MongoDB collection: `universe_constituents` (or `universe_registry`).

### 3.1 Conceptual Schema: `universe_constituents`

```json
{
  "_id": "ObjectId",
  "universe_id": "NIFTY_50",
  "ticker": "ETERNAL.NS",
  "company_name": "Eternal Ltd.",
  "fo_symbol": "ETERNAL",
  "effective_from": "2025-03-28",
  "effective_to": null,
  "is_current": true,
  "corporate_actions": [
    {
      "date": "2025-03-28",
      "action_type": "INDEX_INCLUSION",
      "notes": "Replaced TATAMOTORS.NS in semi-annual rebalancing"
    }
  ],
  "source": "NSE_CIRCULAR_20250315",
  "created_at": "2026-10-07T12:00:00Z"
}
```

### 3.2 Conceptual Schema: `prediction_cohorts`

```json
{
  "_id": "ObjectId",
  "cohort_id": "COHORT_2026-10-07_NIFTY50",
  "market_date": "2026-10-07",
  "universe_id": "NIFTY_50",
  "universe_snapshot_id": "SNAP_20261007_01",
  "expected_tickers": ["ADANIENT.NS", "ADANIPORTS.NS", "..."],
  "predicted_tickers": ["ADANIENT.NS", "ADANIPORTS.NS", "..."],
  "failed_tickers": [],
  "stale_tickers": [],
  "total_predictions": 51,
  "status": "COMPLETED",
  "created_at": "2026-10-07T15:45:00Z"
}
```

---

## 4. Subsystem Remediation Paths

### 4.1 Daily Inference Decoupling (`src/pipeline/daily.py`)
- **Before**: `from src.data.nifty50 import TICKERS; expected_count = len(TICKERS)` (Hard fails if 1 of 51 is missing).
- **After**: Resolve `InferenceUniverse` from `model_registry.find({"status": "ACTIVE"})` intersect with active universe configuration.
- **Fail-Safe Policy**: If a constituent leaves Nifty 50, mark its model as `DECOMMISSIONED_INFERENCE`, allowing existing pending predictions to settle while preventing new inference generation.

### 4.2 Settlement Protection (`src/ml/settlement.py`)
- **Problem**: When a stock leaves the universe, `collector.py` stops fetching prices, causing settlement to mark mature predictions as `MISSING_MARKET_DATA`.
- **Remediation**: `settlement.py` must maintain an explicit list of tickers with pending predictions (`pending_tickers = db.prediction_history.distinct("symbol", {"status": "PENDING"})`). The collector must fetch prices for all `InferenceUniverse` tickers PLUS any `pending_tickers` until all predictions have settled.

### 4.3 Candidate Training & Dataset Resolver (`src/ml/training/dataset_resolver.py`)
- **Remediation**: Separate candidate dataset selection from active production model pointers.
- Candidate datasets must be specified via explicit `TrainingUniverse` manifests rather than inferring versions from `model_registry.find_one({"status": "ACTIVE"})`.

---

## 5. Strategic Project Decision: Strict Nifty 50 vs Project Universe

The project leadership must make an explicit governance determination:

### Option A: Strict Dynamic Nifty 50 Index Architecture
- The system dynamically mirrors the official NSE Nifty 50 index.
- Requires building the `universe_registry` collection and handling semi-annual rebalancings automatically.
- **Trade-off**: Requires solving the data tenure shortage for new entrants (e.g., Max Healthcare only has ~250 trading days as an index constituent).

### Option B: Fixed Project Universe (Recommended for Immediate V2 Release)
- The system formally acknowledges that it trades a **Curated Fixed Universe of 51 Liquid Large-Cap Equities**.
- Re-brands `TICKERS` to `PROJECT_UNIVERSE_V1`.
- Retains full 5-year history for each stock as an individual asset, explicitly noting that it models company dynamics rather than the index itself.
- **Benefit**: Retains model stability, eliminates false claims of dynamic benchmark tracking, and unblocks V2 candidate finalization under a clear, honest contract.

---

## 6. Recommended Phase Boundary

Do NOT attempt to implement dynamic universe tables during Phase 6.3U.

Phase 6.3U must deliver this audit and recommend the governance decision. If the user selects Option A, execute a dedicated **PHASE 6.3V — UNIVERSE ARCHITECTURE REMEDIATION DESIGN**. If the user selects Option B, proceed directly to finalize the PCR decision and execute Phase 6.4 candidate training.
