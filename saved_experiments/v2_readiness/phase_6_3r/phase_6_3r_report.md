# PHASE 6.3R — DATASET POINTER REMEDIATION & RE-VALIDATION REPORT

**Remediation Identifier**: `REMED-PHASE-6-3R-DATASET-POINTERS`  
**Parent Audit**: `AUDIT-PHASE-6-3-READINESS`  
**Target Specification**: `SPEC-V2-TRAINER-FROZEN` (Pre-EXP-5 Baseline Retained)  
**Feature Pipeline**: `canonical_v1` (Hash: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`)  
**Scope**: `ETERNAL.NS`, `JIOFIN.NS`, `MAXHEALTH.NS` (and full 51-ticker revalidation)  
**Mode**: Controlled Read-Only-First Remediation  
**Status**: Completed Forensic Audit & Revalidation

---

## 1. Executive Verdict

```text
================================================================================
FINAL VERDICT: BLOCKED
================================================================================
```

Under the Governing Decision Rule (Section 14 & 20), a verdict of `READY_FOR_CANDIDATE_TRAINING` is strictly contingent upon **51 / 51** canonical production tickers achieving full readiness across all twelve validation gates. While the V2 dataset resolver was implemented and demonstrated 100% deterministic isolation from truncated active pointers for 48 tickers, independent schema validation of the candidate historical datasets (`95138f428631`, `0d2db96d5965`, `6687bf1b01c5`) revealed that **they contain 55 features and lack the 2 canonical stock-level PCR features** (`stock_pcr_oi`, `stock_pcr_chg_5d`) mandated by the frozen `canonical_v1` 57-feature pipeline. 

Consequently, the 3 affected tickers fail the canonical feature parity gate (55 / 57 features), and Phase 6.3R issues the final verdict **`BLOCKED`**.

Candidate model training in Phase 6.4 is **NOT AUTHORIZED**.

---

## 2. Root Cause Analysis

A rigorous forensic audit traced the dataset resolution and truncation mechanisms:

### 2.1 Why Stale Datasets Were Selected Originally
- Training diagnostics (`diagnostics_exp1a.py` through `diagnostics_exp5.py`) and pre-flight audit scripts resolved dataset versions directly from MongoDB `model_registry` via `db.model_registry.find_one({"ticker": ticker, "status": "ACTIVE"})["version"]`.
- The active model records for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS` were stamped with versions `34153fbfa3c3`, `9bf5c9ecc22f`, and `ce15b79a513d`, pointing to files with only 311, 395, and 395 rows.
- The pipeline architecture conflated *"the active production model version"* with *"the optimal historical dataset for training new V2 candidate models"*, ignoring historical depth metadata.

### 2.2 Deep Origin of the 311/395-Row Truncation
- In Phase 14/15, options PCR features (`stock_pcr_oi`, `stock_pcr_chg_5d`) were integrated into the canonical V1 feature pipeline, bringing the feature count from 55 to 57.
- In MongoDB collection `pcr_data`:
  - Blue-chip constituents (`INFY.NS`, `RELIANCE.NS`, `TCS.NS`) possess options PCR documents extending back to **January 2020** (1,671 sessions).
  - However, `ETERNAL.NS` options PCR documents only begin on **2025-04-09** (368 sessions).
  - `JIOFIN.NS` and `MAXHEALTH.NS` options PCR documents only begin on **2024-11-29** (457 sessions).
- When historical models were trained via legacy `src/ml/trainer.py`:
  - `stock_pcr_df` was left-joined to raw equity price data.
  - For all dates prior to late 2024 / early 2025, `stock_pcr_oi` and `stock_pcr_chg_5d` were `NaN`.
  - Line 307 of `trainer.py` applied `df.dropna(subset=required_columns)`, which included the two `stock_pcr` features.
  - This dropped all 800+ earlier trading sessions (2021 through 2024), truncating the datasets to 311–395 rows.

### 2.3 The 55 vs 57 Feature Conflict on the Older Full Datasets
- The multi-year datasets identified in Phase 6.3 (`dataset_ETERNAL.NS_95138f428631.parquet`, `dataset_JIOFIN.NS_0d2db96d5965.parquet`, `dataset_MAXHEALTH.NS_6687bf1b01c5.parquet`) were generated in early August 2026, **prior** to the addition of `stock_pcr_oi` and `stock_pcr_chg_5d`.
- Consequently, while they possess complete historical session depth (1,155, 667, 1,155 rows), they contain only **55 features** and fail the mandatory 57-feature `canonical_v1` schema contract (`f0fa3983...`).
- Under Governing Rule 7 ("If the full dataset does not match the canonical feature pipeline, STOP. Do not regenerate it automatically"), automatic feature regeneration was halted.

---

## 3. Remediation Implemented

The minimal necessary architectural remediation was implemented strictly within the V2 candidate domain:

1. **V2 Dataset Resolver Module (`src/ml/training/dataset_resolver.py`)**:
   - Implemented `resolve_candidate_dataset_version()` with deterministic candidate override mappings (`V2_CANDIDATE_DATASET_OVERRIDES`) and fallback to active model registry records for standard tickers.
   - Implemented `resolve_training_dataset_path()` providing deterministic filesystem resolution.
   - Implemented `validate_dataset_schema()` to explicitly check row count sufficiency ($\ge 400$) and 57-feature parity (including stock PCR features).
2. **Package Exposure (`src/ml/training/__init__.py`)**:
   - Exported resolver utilities to establish a single source of truth for V2 candidate training and diagnostics.
3. **Dedicated Regression Test Suite (`tests/test_training_v2/test_dataset_resolver.py`)**:
   - Added 6 unit tests confirming override resolution, rejection of stale active versions, fallback behavior, and schema parity validation.

Zero changes were made to production feature engineering, production inference, model registry records, or model artifacts.

---

## 4. Before / After Dataset Resolution (Affected Tickers)

| Ticker | Stale Active Version | Stale Labeled Rows | Candidate Full Version | Full Labeled Rows | Date Range | Feat Count | Feature Parity (57) | H10 Constructible | Validation Verdict |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `ETERNAL.NS` | `34153fbfa3c3` | 301 | `95138f428631` | 1,145 | 2021-09-23 to 2026-08-10 | 55 | **FAIL** (Missing Stock PCR) | Yes | **FAIL_SCHEMA_55_FEATURES** |
| `JIOFIN.NS` | `9bf5c9ecc22f` | 385 | `0d2db96d5965` | 657 | 2023-10-10 to 2026-08-10 | 55 | **FAIL** (Missing Stock PCR) | Yes | **FAIL_SCHEMA_55_FEATURES** |
| `MAXHEALTH.NS` | `ce15b79a513d` | 385 | `6687bf1b01c5` | 1,145 | 2021-09-23 to 2026-08-10 | 55 | **FAIL** (Missing Stock PCR) | Yes | **FAIL_SCHEMA_55_FEATURES** |

*Note: The candidate full datasets resolve the row count constraint ($\ge 400$ rows) and construct all 4 walk-forward folds, but are blocked by canonical V1 feature schema parity.*

---

## 5. 51-Ticker Revalidation Matrix

Full 51-ticker revalidation was executed through the V2 dataset resolver:

```text
Universe Summary:
  TOTAL:   51 tickers
  READY:   48 tickers (94.1%)
  BLOCKED:  3 tickers ( 5.9%)
```

- **All 48 unaffected tickers** passed 100% of the twelve readiness gates (historical depth, session calendar, H10 target, 57 features, zero NaN/Inf, 4 walk-forward folds, SQRT weighting, and 60-session temperature scaling).
- **The 3 affected tickers** (`ETERNAL.NS`, `JIOFIN.NS`, `MAXHEALTH.NS`) passed data coverage, session alignment, H10 target constructibility, and walk-forward constructibility, but are blocked at Gate 4 (57-feature parity: 55/57 features).

The complete per-ticker audit matrix is preserved in [`ticker_readiness_matrix_after.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3r/ticker_readiness_matrix_after.csv) and [`dataset_resolution_after.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3r/dataset_resolution_after.csv).

---

## 6. Frozen Specification Verification

The frozen V2 specification was preserved with zero modifications:
- **Target Horizon**: $H = 10$ valid NSE sessions, unadjusted close.
- **Dynamic Hurdle**: $\theta = \max(1.00 \times \text{ATR\%}_{14}, 0.0100)$ ($1.00\%$ minimum floor).
- **Classes**: `0 = SELL`, `1 = HOLD`, `2 = BUY`.
- **Feature Pipeline**: `canonical_v1`, hash `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`.
- **Sampling & Weighting**: Zero SMOTE; fold-isolated normalized square-root inverse frequency weighting ($w_c = \sqrt{N_{\text{train}}/N_c}$).
- **Walk-Forward Cross-Validation**: 4 expanding folds, 10-session purge, 60-session calibration, 60-session test.
- **Calibration**: Multiclass Temperature Scaling in logit space over 60 sessions.
- **XGBoost Hyperparameters**: Baseline frozen configuration (`n_estimators=150`, `max_depth=4`, `learning_rate=0.05`, `subsample=0.80`, `colsample_bytree=0.80`, `min_child_weight=8`, `reg_lambda=5.0`, `reg_alpha=1.0`, `gamma=0.0`).

---

## 7. Production Integrity Verification

System state was captured before and after remediation:

| Metric | Before Remediation | Post-Remediation State | Comparison Status |
| :--- | :---: | :---: | :---: |
| `model_registry` (Total) | 303 | 303 | **MATCH** |
| `model_registry` (Active) | 51 | 51 | **MATCH** |
| `prediction_history` (Total) | 1,691 | 1,691 | **MATCH** |
| `prediction_history` (Evaluated) | 1,083 | 1,083 | **MATCH** |
| `prediction_history` (Pending) | 604 | 604 | **MATCH** |
| `saved_models/` (File Count) | 759 | 759 | **MATCH** |
| `saved_models/` (SHA-256) | `ebcf0db3703a...` | `ebcf0db3703a...` | **MATCH** |
| Feature Pipeline Hash | `f0fa3983b011...` | `f0fa3983b011...` | **MATCH** |
| Frozen Replay SHA-256 | `23cdfcfe6bb9...` | `23cdfcfe6bb9...` | **MATCH** |

Full comparison is documented in [`production_integrity_comparison.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3r/production_integrity_comparison.json).

---

## 8. Test Suite Verification

All test suites were executed successfully with zero regressions:
1. **Focused Resolver Suite**:
   - `python -m pytest tests/test_training_v2/test_dataset_resolver.py -v`
   - **6 / 6 PASSED** (0 failures, 0 errors)
2. **V2 Dedicated Suite**:
   - `python -m pytest tests/test_training_v2/`
   - **80 / 80 PASSED** (0 failures, 0 errors)
3. **Full Repository Suite**:
   - `python -m pytest tests/ --ignore=tests/test_ohlv.py -q`
   - **377 / 377 PASSED** (0 failures, 0 errors, 1 benign deprecation warning)

Total repository test count increased from 371 to 377 with 100% pass rate. Recorded in [`test_results.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3r/test_results.json).

---

## 9. Git Scope Verification

Only the intended V2 candidate dataset resolver code and unit tests were added:
- Modified: `src/ml/training/__init__.py` (exposed resolver utilities).
- Added: `src/ml/training/dataset_resolver.py` (resolver implementation).
- Added: `tests/test_training_v2/test_dataset_resolver.py` (regression unit tests).
- Zero modifications to production models, registry, daily pipeline, feature engineering, or active manifests.

---

## 10. Final Gate Authorization Status

```text
================================================================================
Phase 6.4 Candidate Model Training: NOT AUTHORIZED
REASON: 3/51 TICKERS BLOCKED DUE TO 55 VS 57 FEATURE SCHEMA MISMATCH
================================================================================
```

### Required Next Action:
To reach 51/51 readiness, canonical 57-feature datasets must be generated for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS` from full MongoDB price history using zero-imputation for `stock_pcr` features prior to their respective options introduction dates. Until such feature regeneration is authorized and completed, candidate training remains failure-closed.
