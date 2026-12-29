# Phase 7.1 Decision-Layer Research Collection Runner Wrapper
## Execution Architecture, Interface Contract & Operational Guarantees

**Module**: `scripts.run_phase_7_1_collection`  
**Location**: `scripts/run_phase_7_1_collection.py`  
**Governing Phase**: Phase 7.1 Forward OOS Accumulation  

---

## 1. Overview & Objective

The Phase 7.1 collection wrapper provides a deterministic, fail-closed CLI and programmatic execution harness for the Phase 7.1 research sidecar collector (`ResearchObservationCollector`).

It eliminates the ad-hoc, unconstrained MongoDB querying defect (`find_one({"status": "SUCCESS"})`) discovered during the 2026-10-07 accumulation by enforcing explicit binding between:
1. An authoritative NSE trading session date (`--session-date`)
2. An authoritative, validated production pipeline run ID (`--production-run-id`)

---

## 2. CLI Command & Syntax

```bash
python -m scripts.run_phase_7_1_collection \
    --session-date <YYYY-MM-DD> \
    --production-run-id <UUID> \
    [--dry-run] \
    [--ticker <TICKER>]
```

### Required Arguments:
- `--session-date YYYY-MM-DD`: The authoritative NSE trading session date. Must be verified as a valid trading session via `src.data.session_calendar.is_session()`. Both flags are mandatory; omitting either immediately causes CLI exit with code 2.
- `--production-run-id UUID`: The explicit MongoDB `pipeline_runs` run identifier for the session's daily pipeline run. Must be status `SUCCESS` and associated with the requested session's market action date.

### Optional Arguments:
- `--dry-run`: Performs complete multi-tier data boundary validation, feature vector sanity checks, model loading, calibrator loading, and H10 target resolution, but **aborts prior to any state mutation**. Zero research writes, zero production writes.
- `--ticker TICKER`: Limits execution to a single universe member (e.g., `ADANIENT.NS`) for isolated unit testing. If omitted, executes across all 51 members of `PROJECT_UNIVERSE_V1`.

---

## 3. Core Operational Guarantees

### 3.1 Strict Prohibition on Unconstrained Run Resolution
> **The wrapper never resolves an arbitrary successful production run.**

The runner strictly queries `pipeline_runs` using the explicitly provided `production_run_id`. It never executes unconstrained queries like `find_one({"status": "SUCCESS"})` or searches for alternative runs if the provided ID fails verification. If the provided run ID is missing or mismatched, the wrapper **fails closed immediately**.

### 3.2 Sealed Provenance Feature Ingestion
> **Historical/session recovery is permitted only when the original frozen information boundary is available and the explicit production run is supplied and validated.**

The wrapper retrieves model inputs strictly from the sealed `prediction_provenance` collection in MongoDB for the matching session.
- **Live API Fallback is FORBIDDEN**: The wrapper never queries Yahoo Finance, NSE live endpoints, or current market feeds.
- If provenance records are missing, corrupted, or contain NaNs, the wrapper halts execution with a fail-closed error.

### 3.3 Target Date Resolution
The forward $H=10$ evaluation session target is calculated deterministically by applying `src.data.session_calendar.next_session()` 10 consecutive times from the validated session date. Dates are never hardcoded.

### 3.4 Storage Isolation
When executed without `--dry-run`:
- Writes are strictly confined to the isolated SQLite database (`saved_experiments/decision_layer/observations/research_observations.db`) and research accumulation manifest files (`saved_experiments/decision_layer/accumulation/sessions/` and `runs/`).
- Production MongoDB collections (`model_registry`, `prediction_history`) and production model artifacts (`saved_models/`) remain strictly read-only. `StorageIsolationError` guarantees zero writes to production tables.

---

## 4. Example Dry-Run Invocations

### Safe Oct 8 Dry-Run Validation:
```bash
python -m scripts.run_phase_7_1_collection \
    --session-date 2026-10-08 \
    --production-run-id b124692b-788e-45ca-8014-236998c659e8 \
    --dry-run
```

**Output**:
```text
============================================================
DRY RUN
NO RESEARCH WRITES PERFORMED
============================================================
Session Date:          2026-10-08
Production Run ID:     b124692b-788e-45ca-8014-236998c659e8
Expected Market Date:  2026-10-09
Canonical H10 Target:  2026-10-23
Validated Tickers:     51 / 51
Feature Provenance:    VALID (Canonical Hash: f0fa3983b0114cc6...)
Frozen V2 Candidates:  VALID (Config Hash: f5f7aa9045fc2d0a...)
============================================================
Collection result: DRY_RUN_PASSED
```
