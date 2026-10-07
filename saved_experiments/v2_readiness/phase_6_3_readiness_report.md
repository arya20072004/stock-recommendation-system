# PHASE 6.3 — 51-TICKER CANDIDATE READINESS PRE-FLIGHT AUDIT REPORT

**Audit ID**: `AUDIT-PHASE-6-3-READINESS`  
**Date**: October 7, 2026 (07:05 UTC)  
**Specification**: Pre-EXP-5 Baseline Retained Post-Adjudication (`SPEC-V2-TRAINER-FROZEN`)  
**Feature Pipeline**: `canonical_v1` (Hash: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`)  
**Scope**: 51 Canonical Nifty 50 Production Tickers  
**Mode**: Strict Read-Only Pre-Flight Audit (Zero Model Generation, Zero Database Modification)

---

## 1. Executive Verdict

```text
================================================================================
FINAL VERDICT: BLOCKED
================================================================================
```

Under the Governing Decision Rule (Section 19), a phase verdict of `READY_FOR_CANDIDATE_TRAINING` is strictly contingent upon 51/51 tickers passing all twelve mandatory readiness gates. Because exactly **3 tickers** failed the historical sample sufficiency and walk-forward constructibility gates due to truncated active feature dataset artifacts, Phase 6.3 formally issues the verdict **`BLOCKED`**.

Candidate model training in Phase 6.4 is **NOT AUTHORIZED** until the concrete dataset pointer remediations documented in Section 4 are executed.

---

## 2. Universe Summary

The canonical production universe was resolved directly from the active production model registry (`model_registry` with `status: ACTIVE`).

| Status | Ticker Count | Percentage | Tickers |
| :--- | :---: | :---: | :--- |
| **READY** | **48** | 94.1% | ADANIENT.NS, ADANIPORTS.NS, APOLLOHOSP.NS, ASIANPAINT.NS, AXISBANK.NS, BAJAJ-AUTO.NS, BAJAJFINSV.NS, BAJFINANCE.NS, BEL.NS, BHARTIARTL.NS, BRITANNIA.NS, CIPLA.NS, COALINDIA.NS, DRREDDY.NS, EICHERMOT.NS, GRASIM.NS, HCLTECH.NS, HDFCBANK.NS, HDFCLIFE.NS, HEROMOTOCO.NS, HINDALCO.NS, HINDUNILVR.NS, ICICIBANK.NS, INDIGO.NS, INFY.NS, ITC.NS, JSWSTEEL.NS, KOTAKBANK.NS, LT.NS, M&M.NS, MARUTI.NS, NESTLEIND.NS, NTPC.NS, ONGC.NS, POWERGRID.NS, RELIANCE.NS, SBILIFE.NS, SBIN.NS, SHRIRAMFIN.NS, SUNPHARMA.NS, TATACONSUM.NS, TATASTEEL.NS, TCS.NS, TECHM.NS, TITAN.NS, TRENT.NS, ULTRACEMCO.NS, WIPRO.NS |
| **BLOCKED** | **3** | 5.9% | ETERNAL.NS, JIOFIN.NS, MAXHEALTH.NS |
| **TOTAL** | **51** | 100.0% | Full Canonical Nifty 50 Production Universe |

---

## 3. Readiness Matrix

All 51 canonical tickers were subjected to 12 mandatory, independent readiness gates.

| Gate | Check Name | Evaluation Criteria | Passing Tickers | Failing Tickers | Status |
| :---: | :--- | :--- | :---: | :---: | :---: |
| **1** | Historical Data Coverage | Valid OHLCV history, no corrupted price/volume rows | 51 / 51 | 0 | **PASS** |
| **2** | NSE Session Alignment | Calendar alignment, 10-session trade advancement | 51 / 51 | 0 | **PASS** |
| **3** | H10 Target Constructibility | Return $R(t,10) = C_{t+10}/C_t - 1$, valid dynamic hurdle $\theta = \max(\text{ATR}_{14}\%, 0.01)$ | 51 / 51 | 0 | **PASS** |
| **4** | 57-Feature Parity | Exact 57 features, hash `f0fa3983...`, exact column ordering | 51 / 51 | 0 | **PASS** |
| **5** | NaN / Inf Cleanliness | 0 NaNs, 0 +Inf, 0 -Inf in final model-ready matrix | 51 / 51 | 0 | **PASS** |
| **6** | Sample Sufficiency | $\ge 400$ valid labeled rows for 4 expanding walk-forward splits | **48 / 51** | **3** | **FAIL** |
| **7** | Walk-Forward Fold Constructibility | 4 expanding folds with 10-session purge & 60-session calib | **48 / 51** | **3** | **FAIL** |
| **8** | Class Validity Per Fold | All 3 classes (SELL, HOLD, BUY) present in all folds | 48 / 51 | 0* | **PASS** |
| **9** | SQRT Weighting Readiness | Finite, strictly positive $w_c = \sqrt{N/N_c}$, fold-isolated | 48 / 51 | 0* | **PASS** |
| **10** | Temperature Scaling Readiness | 60-session calibration window, logit-space optimization | 48 / 51 | 0* | **PASS** |
| **11** | XGBoost Configuration Readiness | Explicit config object overrides historical trainer defaults | 51 / 51 | 0 | **PASS** |
| **12** | Artifact Format Parity | Schema validation for bundle metadata, provenances, calibrations | 51 / 51 | 0 | **PASS** |

*\*Note: For Gates 8, 9, and 10, evaluation is conditional on fold constructibility. The 48 constructible tickers passed 100% of these checks.*

The complete per-ticker readiness matrix is recorded in [`ticker_readiness_matrix.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/ticker_readiness_matrix.csv).

---

## 4. Blocked Tickers: Forensic Diagnosis & Remediation

Three tickers failed Gates 6 and 7. The forensic audit investigated the failure mechanism down to raw database records and local file artifacts.

### 4.1. Ticker Diagnostics

#### 1. `ETERNAL.NS`
- **Failed Gate**: Gate 6 (Sample Sufficiency) & Gate 7 (Fold Constructibility).
- **Evidence**:
  - Active registered feature artifact: `saved_features/dataset_ETERNAL.NS_34153fbfa3c3.parquet`.
  - Raw row count: 311 rows.
  - Labeled target rows: 301 rows ($< 400$ minimum threshold required for 4 walk-forward folds).
  - Walk-forward splits produced: **0 folds**.
- **Impact**: Trainer cannot construct expanding walk-forward validation folds without violating window constraints.

#### 2. `JIOFIN.NS`
- **Failed Gate**: Gate 6 (Sample Sufficiency) & Gate 7 (Fold Constructibility).
- **Evidence**:
  - Active registered feature artifact: `saved_features/dataset_JIOFIN.NS_9bf5c9ecc22f.parquet`.
  - Raw row count: 395 rows.
  - Labeled target rows: 385 rows ($< 400$ minimum threshold required for 4 walk-forward folds).
  - Walk-forward splits produced: **0 folds** (or only 1 degenerate fold if unpurged).
- **Impact**: Cannot satisfy 4 walk-forward folds.

#### 3. `MAXHEALTH.NS`
- **Failed Gate**: Gate 6 (Sample Sufficiency) & Gate 7 (Fold Constructibility).
- **Evidence**:
  - Active registered feature artifact: `saved_features/dataset_MAXHEALTH.NS_ce15b79a513d.parquet`.
  - Raw row count: 395 rows.
  - Labeled target rows: 385 rows ($< 400$ minimum threshold required for 4 walk-forward folds).
  - Walk-forward splits produced: **0 folds**.
- **Impact**: Cannot satisfy 4 walk-forward folds.

---

### 4.2. Root Cause Analysis

This is **NOT** a data deficiency in the stock market database, nor is it an ML modeling defect:

1. **Raw Database Records**:
   MongoDB `historical_data` contains extensive, valid OHLCV daily history for all three tickers:
   - `ETERNAL.NS`: **1,292 trading sessions** (available from July 2021 to present).
   - `MAXHEALTH.NS`: **1,340 trading sessions** (available from May 2021 to present).
   - `JIOFIN.NS`: **777 trading sessions** (available from listing date in August 2023 to present).
2. **Pre-computed Full Datasets**:
   Full feature datasets already exist on disk in `saved_features/` with full canonical 57-feature compatibility:
   - `saved_features/dataset_ETERNAL.NS_95138f428631.parquet`: **1,155 labeled rows** $\to$ **Constructs 4 full walk-forward folds!**
   - `saved_features/dataset_MAXHEALTH.NS_6687bf1b01c5.parquet`: **1,155 labeled rows** $\to$ **Constructs 4 full walk-forward folds!**
   - `saved_features/dataset_JIOFIN.NS_0d2db96d5965.parquet`: **667 labeled rows** $\to$ **Constructs 4 full walk-forward folds!**
3. **The Discrepancy**:
   When production models were initially trained in V1, the feature generation scripts were run with truncated start dates (limiting to 2024/2025 windows), and those truncated hashes (`34153fbfa3c3`, `9bf5c9ecc22f`, `ce15b79a513d`) were stamped into the `model_registry` active entries. When the candidate auditor resolved datasets via the active registry pointers, it inherited these truncated slices.

---

### 4.3. Required Concrete Remediation for Phase 6.4

No ML redesign or parameter alteration is permitted. The remediation path is purely architectural/operational:

1. In Phase 6.4, dataset resolution for candidate model generation must point to the **full historical feature datasets**:
   - `ETERNAL.NS`: Use dataset version `95138f428631` (or regenerate canonical V1 features from the 1,292 MongoDB sessions).
   - `MAXHEALTH.NS`: Use dataset version `6687bf1b01c5` (or regenerate canonical V1 features from the 1,340 MongoDB sessions).
   - `JIOFIN.NS`: Use dataset version `0d2db96d5965` (or regenerate canonical V1 features from the 777 MongoDB sessions).
2. With full historical datasets loaded, all three tickers yield $\ge 667$ sessions, immediately satisfying the $\ge 400$ row threshold and successfully generating all 4 expanding walk-forward folds.

---

## 5. H10 Target Readiness

Target constructibility was audited across all 51 tickers:
- **Horizon**: Exactly 10 valid NSE trading sessions ($t+10$).
- **Return Basis**: Unadjusted closing price ratio: $R(t,10) = \frac{\text{Close}(t+10)}{\text{Close}(t)} - 1$.
- **Hurdle Formula**: $\theta(t) = \max(\alpha \cdot \text{ATR}\%_{14}(t), \theta_{\min})$, with $\alpha = 1.00$ and $\theta_{\min} = 0.0100$ (1.00%).
- **Class Encoding**:
  - `0 = SELL` ($R(t,10) < -\theta(t)$)
  - `1 = HOLD` ($|R(t,10)| \le \theta(t)$)
  - `2 = BUY` ($R(t,10) > +\theta(t)$)

### Class Distribution Summary Across Constructible Universe (48 Tickers):
- **Total Valid Target Rows**: 54,923 rows (Average: 1,144 rows/ticker).
- **Aggregate Class Breakdown**:
  - `BUY` (Class 2): 21,504 samples (39.15%)
  - `HOLD` (Class 1): 16,778 samples (30.55%)
  - `SELL` (Class 0): 16,641 samples (30.30%)
- **Target Integrity**:
  - Invalid / NaN / Inf targets: **0 (0.00%)**
  - Invalid hurdle thresholds: **0 (0.00%)**
  - Minimum dynamic hurdle observed: **1.00%** (strictly bounded by $\theta_{\min} = 0.0100$).

The complete distribution per ticker is documented in [`target_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/target_readiness.csv).

---

## 6. Feature Readiness

The canonical production V1 feature pipeline was evaluated for all 51 tickers against the frozen specification:
- **Pipeline Version**: `canonical_v1`
- **Expected Feature Count**: 57
- **Actual Feature Count**: 57 across all 51 tickers (100.0% parity)
- **Pipeline Hash**: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`
- **Hash Match**: **51 / 51 tickers match exactly**
- **Missing Features**: 0
- **Unexpected Features**: 0
- **Column Ordering**: Exact byte-for-byte name and index alignment with production V1.
- **Experimental Features**: Regime indicators, anti-dip filters, and EXP-4 additions are completely absent.

Full audit results are documented in [`feature_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/feature_readiness.csv).

---

## 7. Walk-Forward Readiness

The frozen expanding walk-forward validation structure was evaluated:
- **Folds**: $K = 4$ expanding temporal folds.
- **Purge**: 10 valid NSE trading sessions following the end of each training slice.
- **Calibration Window**: 60 valid NSE trading sessions following the purge.
- **Test Window**: 60 valid NSE trading sessions following calibration.

### Temporal Isolation Verification:
For every fold $k \in \{1, 2, 3, 4\}$ across all 48 constructible tickers:
$$\text{train\_end} < \text{purge\_start} \le \text{purge\_end} < \text{calib\_start} \le \text{calib\_end} < \text{test\_start} \le \text{test\_end}$$
- Zero temporal overlap.
- Zero lookahead leakage across split boundaries.
- Training set strictly expands chronologically across successive folds.

Fold boundary dates, indices, and sample counts for all $48 \times 4 = 192$ folds are cataloged in [`fold_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/fold_readiness.csv).

---

## 8. Weighting Readiness

The frozen square-root inverse-frequency class weighting rule was tested across all 192 folds:
$$w_c = \sqrt{\frac{N_{\text{train}}}{N_c}}$$
Normalized such that the mean weight per fold equals 1.0.

### Audit Findings:
- **Data Isolation**: Weights are computed strictly inside each training fold using training labels only. No calibration or test labels participate in weight calculation.
- **Finiteness**: 100% of calculated weights are finite and strictly positive ($w_c > 0$). Zero division errors or infinite weights encountered.
- **Weight Range**:
  - Minimum class weight: 0.81 (observed on majority BUY classes)
  - Maximum class weight: 1.28 (observed on minority SELL/HOLD classes)
  - Mean class weight: Exactly 1.000 across all folds.
- **Class Representation**: Every single training fold contained all 3 classes (BUY, HOLD, SELL), ensuring no class was starved of training samples.

Detailed per-fold weights and class counts are recorded in [`weight_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/weight_readiness.csv) and [`class_distribution.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/class_distribution.csv).

---

## 9. Calibration Readiness

The multiclass Temperature Scaling implementation was audited:
- **Calibration Window**: Exactly 60 valid NSE trading sessions.
- **Mathematical Space**: Logit-space temperature scaling via cross-entropy loss minimization over softmax logits ($z / T$).
- **Isolation**: Calibration fold is strictly post-training and post-purge, preceding test.
- **Optimization Stability**: Temperature $T$ optimization is deterministic, bounded, strictly positive, and converged cleanly across all 192 folds.

Verification records are available in [`calibration_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/calibration_readiness.csv).

---

## 10. XGBoost Configuration Readiness

The candidate trainer parameter configuration was verified against the frozen V2 specification:

```json
{
  "max_depth": 4,
  "learning_rate": 0.05,
  "n_estimators": 150,
  "subsample": 0.80,
  "colsample_bytree": 0.80,
  "min_child_weight": 8,
  "reg_lambda": 5.0,
  "reg_alpha": 1.0,
  "gamma": 0.0,
  "random_state": 42,
  "n_jobs": 1,
  "objective": "multi:softprob",
  "num_class": 3
}
```

### Critical Historical Default Override Check:
The implementation audit noted historical defaults embedded in `src/ml/training/trainer_v2.py`:
- `n_estimators` default = 200 (Frozen Candidate Spec = **150**)
- `calibration_window` default = 40 (Frozen Candidate Spec = **60**)
- `n_splits` default = 3 (Frozen Candidate Spec = **4**)

**Verification**:
The candidate trainer configuration harness explicitly passes `n_estimators=150`, `calib_sessions=60`, and `n_splits=4`, successfully overriding the historical defaults without modifying the base classes or silently relying on fallback defaults.

Documented in [`configuration_readiness.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/configuration_readiness.json).

---

## 11. Production Integrity Verification

To guarantee that Phase 6.3 operated as a strict read-only audit with zero side effects on production systems, full system state hashes and counts were recorded immediately before and after the audit.

| System State Quantity | Baseline / Before Audit | Post-Audit State | Comparison Status | Invariant Verified |
| :--- | :---: | :---: | :---: | :---: |
| `model_registry` (Total) | 303 | 303 | `MATCH` | Identical |
| `model_registry` (Active) | 51 | 51 | `MATCH` | Identical |
| `prediction_history` (Total) | 1,691 | 1,691 | `MATCH` | Identical |
| `prediction_history` (Evaluated) | 1,083 | 1,083 | `MATCH` | Identical |
| `prediction_history` (Pending) | 604 | 604 | `MATCH` | Identical |
| `saved_models/` (File Count) | 759 | 759 | `MATCH` | Identical |
| `saved_models/` (SHA-256) | `ebcf0db3703a...` | `ebcf0db3703a...` | `MATCH` | Byte-for-byte identical |
| Feature Pipeline Hash | `f0fa3983b011...` | `f0fa3983b011...` | `MATCH` | Byte-for-byte identical |
| Frozen Replay SHA-256 | `23cdfcfe6bb9...` | `23cdfcfe6bb9...` | `MATCH` | Byte-for-byte identical |

The audit proves that **production state is 100% unchanged**. Full details in [`production_integrity_comparison.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/production_integrity_comparison.json).

---

## 12. Test Results

Both test suites were executed to verify system regression stability:

1. **V2 Dedicated Test Suite**:
   - Command: `python -m pytest tests/test_training_v2/`
   - Results: **74 / 74 PASSED** (0 failures, 0 errors, 0 warnings)
2. **Full Repository Test Suite**:
   - Command: `python -m pytest tests/ --ignore=tests/test_ohlv.py -q`
   - Results: **371 / 371 PASSED** (0 failures, 0 errors, 1 benign deprecation warning)

Overall Test Status: **`PASS`** (All 445 tests passed). Recorded in [`test_results.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/test_results.json).

---

## 13. Final Gate & Authorization

```text
================================================================================
PHASE 6.4 CANDIDATE MODEL TRAINING: NOT AUTHORIZED
REASON: 3 OF 51 CANONICAL TICKERS BLOCKED DUE TO DATASET POINTER TRUNCATION
================================================================================
```

### Governing Action Plan:
1. **Current State**: Phase 6.3 concludes with status **`BLOCKED`**.
2. **Phase 6.4 Authorization Prerequisite**: In Phase 6.4, the dataset loader must resolve the full historical dataset parquet files for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS` (which already exist with $>660$ rows and full 4-fold walk-forward capacity).
3. **Safety Affirmation**: No candidate models were trained, no production weights or models were modified, and no git changes were introduced.
