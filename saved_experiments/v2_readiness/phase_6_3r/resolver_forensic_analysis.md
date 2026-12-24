# Phase 6.3R Resolver Forensic Analysis

**Audit Identifier**: `REMED-PHASE-6-3R-DATASET-POINTERS`  
**Parent Audit**: `AUDIT-PHASE-6-3-READINESS`  
**Target Specification**: `SPEC-V2-TRAINER-FROZEN`  
**Scope**: `ETERNAL.NS`, `JIOFIN.NS`, `MAXHEALTH.NS`

---

## 1. Code Path Trace

The candidate training and readiness dataset resolution follows this exact code path in the repository:

```text
Readiness Audit / Candidate Training Entrypoint
  (scratch/audit_51_ticker_readiness.py, scratch/generate_all_phase_6_3_artifacts.py,
   src/ml/training/diagnostics_exp1a.py through diagnostics_exp5.py)
        ↓
MongoDB Query to model_registry:
  active_rec = db.model_registry.find_one({"ticker": ticker, "status": "ACTIVE"})
  version = active_rec["version"]
        ↓
Parquet Filename Interpolation:
  dataset_path = features_dir / f"dataset_{ticker}_{version}.parquet"
        ↓
Feature Dataset Loading:
  features_df = pd.read_parquet(dataset_path)
        ↓
Price History Inner Join & H10 Target Assignment:
  merged = features_df.join(prices_df[["close"]], how="inner")
  future_return = compute_t10_return(merged["close"], horizon=10)
  hurdle = compute_dynamic_hurdle(merged["atr_pct"])
  target = assign_three_class_labels(future_return, hurdle)
```

---

## 2. Answers to Section 6 Forensic Questions

### 1. Is selection based on filename?
**No.** The resolver does not search or glob filenames directly. The filename is strictly synthesized by interpolating the version string obtained from the database: `f"dataset_{ticker}_{version}.parquet"`.

### 2. Is selection based on ticker?
**Yes.** The ticker symbol is used as the filter key when querying MongoDB `model_registry` (`{"ticker": ticker, "status": "ACTIVE"}`).

### 3. Is selection based on a registry?
**Yes.** Dataset selection is 100% coupled to MongoDB `model_registry`. The active model record's `"version"` field dictates which parquet file is loaded.

### 4. Is selection based on dataset metadata?
**No.** The resolver completely ignores dataset metadata fields stored in `model_registry` (such as `dataset_row_count`, `dataset_date_start`, `dataset_date_end`). If the resolver had inspected `dataset_row_count`, it would have observed that version `95138f428631` for `ETERNAL.NS` had 1,155 rows while active version `34153fbfa3c3` only had 311 rows.

### 5. Is there a “latest” dataset rule?
**Implicitly, yes.** The active record in `model_registry` represents the most recently promoted production model (trained on August 18, 2026). However, that model was trained on an incremental/recent historical slice rather than the complete multi-year historical depth.

### 6. Is there a hash/version selection rule?
**Yes.** The version hash string of the active model (`version`) is directly used to locate `dataset_{ticker}_{version}.parquet`.

### 7. Is there a hardcoded mapping?
**No.** No hardcoded dictionary or mapping exists for dataset selection.

### 8. Is the stale dataset referenced from model metadata?
**Yes.** The active model records in MongoDB `model_registry` explicitly reference these exact versions:
- `ETERNAL.NS`: `"version": "34153fbfa3c3"`, `"dataset_row_count": 311`
- `JIOFIN.NS`: `"version": "9bf5c9ecc22f"`, `"dataset_row_count": 395`
- `MAXHEALTH.NS`: `"version": "ce15b79a513d"`, `"dataset_row_count": 395`

### 9. Is the resolver selecting the first matching file?
**No.** It does not scan or sort the filesystem.

### 10. Is there an ordering or glob-selection bug?
**No.** The defect is an **architectural conflation**: the pipeline conflated *"the active production model version"* with *"the optimal historical dataset for training new V2 candidate models"*.

---

## 3. Deep Forensic Root Cause: Why Active Datasets Were Truncated

A critical deeper investigation revealed why the active datasets (`34153fbfa3c3`, `9bf5c9ecc22f`, `ce15b79a513d`) were truncated in the first place:

1. **Option PCR Feature Addition**: In Phase 14/15, two stock-level options features were added to the canonical V1 feature set: `stock_pcr_oi` and `stock_pcr_chg_5d`, bringing total features from 55 to 57.
2. **MongoDB `pcr_data` Depth Discrepancy**:
   - For established large-cap stocks (`INFY.NS`, `RELIANCE.NS`, `TCS.NS`), MongoDB `pcr_data` records extend back to **January 2020** (1,671 documents).
   - For `ETERNAL.NS`, `pcr_data` begins on **2025-04-09** (368 documents).
   - For `JIOFIN.NS`, `pcr_data` begins on **2024-11-29** (457 documents).
   - For `MAXHEALTH.NS`, `pcr_data` begins on **2024-11-29** (457 documents).
3. **The `dropna` Cascade in `trainer.py`**:
   In `src/ml/trainer.py` (lines 292-307):
   ```python
   required_columns = [ ... "stock_pcr_oi", "stock_pcr_chg_5d" ]
   df = df.dropna(subset=required_columns)
   ```
   When `trainer.py` joined `stock_pcr_df` with `prices_df` (which had 1,300+ sessions back to 2021), all dates prior to late 2024 / early 2025 had `NaN` in `stock_pcr_oi` and `stock_pcr_chg_5d`.
   The subsequent `df.dropna(subset=required_columns)` discarded over 800 valid historical sessions from 2021 to 2024, truncating the final feature matrix down to 311–395 rows!
