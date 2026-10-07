# PHASE 6.3S — CANONICAL 57-FEATURE HISTORICAL DATASET RECONSTRUCTION AUDIT REPORT

**Audit Identifier**: `AUDIT-PHASE-6-3S-PCR-HISTORICAL-SEMANTICS`  
**Parent Phase**: `PHASE-6-3R` (`REMED-PHASE-6-3R-DATASET-POINTERS`)  
**Parent Verdict**: `BLOCKED`  
**Target Specification**: `SPEC-V2-TRAINER-FROZEN`  
**Feature Pipeline**: `canonical_v1` (Hash: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`)  
**Scope**: `ETERNAL.NS`, `JIOFIN.NS`, `MAXHEALTH.NS`  
**Mode**: Strict Read-Only Audit / Design Validation  

---

## 1. Executive Verdict

```text
================================================================================
FINAL VERDICT: RECONSTRUCTION_POLICY_NOT_VALIDATED
================================================================================
```

The design-validation audit has established that **zero-imputation for historical stock-level PCR features is semantically ungrounded, financially distorted, and produces synthetic market regime artifacts**. Furthermore, forensic examination of exchange data confirms that **no derivatives/options contracts existed on the National Stock Exchange (NSE) for Jio Financial Services (`JIOFIN.NS`) or Max Healthcare (`MAXHEALTH.NS`) prior to November 29, 2024, nor for `ETERNAL.NS` prior to April 9, 2025**. True historical Put-Call ratios before these dates do not exist anywhere in the financial market.

Because the candidate feature dataset cannot be reconstructed from empirical exchange data, and because zero-imputation alters the underlying economic meaning of the canonical V1 feature pipeline, Phase 6.3S issues the verdict: **`RECONSTRUCTION_POLICY_NOT_VALIDATED`**.

Candidate dataset reconstruction in Phase 6.3T is **NOT AUTHORIZED**.  
Candidate model generation in Phase 6.4 remains **FAILURE-CLOSED / BLOCKED**.

---

## 2. Problem Statement

Phase 6.3 and Phase 6.3R uncovered an impasse for the three affected tickers:
1. **The Active Datasets** (`34153fbfa3c3`, `9bf5c9ecc22f`, `ce15b79a513d`) conform to the 57-feature canonical V1 schema, but fail the sample sufficiency requirement (possessing only 311, 395, and 395 rows against the $\ge 400$ session minimum required for 4 walk-forward folds).
2. **The Candidate Full Datasets** (`95138f428631`, `0d2db96d5965`, `6687bf1b01c5`) possess sufficient historical sessions (1,155, 667, and 1,155 rows), but contain only 55 features because they predate the introduction of `stock_pcr_oi` and `stock_pcr_chg_5d`.
3. An informal hypothesis was advanced to "zero-impute" the missing PCR features on the full historical datasets to create 57 columns. Phase 6.3S was commissioned as a strict design-validation gate to test whether zero-imputation is semantically valid before any data regeneration is authorized.

---

## 3. Canonical Stock PCR Feature Semantics

The canonical definitions are embedded in `src/features/v1/engineering.py` (`_prepare_stock_pcr_data()`) and `src/data/pcr_builder.py` (`_compute_daily_stock_pcr()`):

### 3.1 `stock_pcr_oi` (Feature #56, Index 55)
- **Mathematical Formula**:
  $$\text{stock\_pcr\_oi}(t) = \frac{\sum_{k \in \text{PE}} \text{OpenInterest}_k(t-1)}{\sum_{j \in \text{CE}} \text{OpenInterest}_j(t-1)}$$
- **Numerator**: Total Open Interest in all Put options for the underlying equity.
- **Denominator**: Total Open Interest in all Call options for the underlying equity.
- **Shift**: Strictly shifted by 1 trading session (`shift(1)`), ensuring observation at date $t$ utilizes only EOD options data from session $t-1$.

### 3.2 `stock_pcr_chg_5d` (Feature #57, Index 56)
- **Mathematical Formula**:
  $$\text{stock\_pcr\_chg\_5d}(t) = \left( \text{pcr\_oi}(t-1) - \text{pcr\_oi}(t-6) \right)$$
- **Calculation Timing**: Computed as `pcr_df["pcr_oi"].diff(5)` along chronological trading sessions where PCR observations exist, followed by `shift(1)`.
- **Lookback**: Exactly 5 historical trading sessions. The first 5 recorded observations yield `NaN` differences; post-shift, the first 6 sessions after F&O introduction are undefined.

---

## 4. Historical Availability

Forensic queries against MongoDB collections `historical_data` and `pcr_data` confirmed the historical boundaries:

| Ticker | First Equity Session | First PCR Date in DB | Missing Equity Sessions | Pre-PCR Historical Proportion | F&O Listing Context |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `ETERNAL.NS` | 2021-07-23 | 2025-04-09 | **918 sessions** | **71.4%** of equity history | Late F&O addition (April 2025) |
| `JIOFIN.NS` | 2023-08-21 | 2024-11-29 | **318 sessions** | **41.0%** of equity history | NSE Circular: F&O listing Nov 29, 2024 |
| `MAXHEALTH.NS` | 2021-05-17 | 2024-11-29 | **883 sessions** | **65.9%** of equity history | NSE Circular: F&O listing Nov 29, 2024 |

For blue-chip benchmarks (`INFY.NS`, `RELIANCE.NS`, `TCS.NS`), PCR records extend continuously back to January 2020 ($>1,670$ sessions), covering 100% of their equity training windows.

Full availability audit records are cataloged in [`pcr_availability_timeline.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/pcr_availability_timeline.csv) and [`affected_ticker_pcr_boundaries.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/affected_ticker_pcr_boundaries.csv).

---

## 5. Historical Feature Evolution

The repository git commit log traces the 55 $\to$ 57 feature migration:
1. **Pre-PCR Era (Phase 1–13)**: The canonical V1 feature set comprised 55 features (hash `f4891c1b...`). Multi-year datasets generated during this period (`95138f428631`, `0d2db96d5965`, `6687bf1b01c5`) contained 55 features and 667–1,155 rows.
2. **Commit `35d5ac3e` ("Added a new feature of per stock pcr data")**: Introduced `stock_pcr_oi` and `stock_pcr_chg_5d`. Legacy `src/ml/trainer.py` added them to `required_columns`.
3. **The Unintended Truncation**: Because `engineering.py` left-joined `stock_pcr_df` to equity prices without backfilling, all sessions prior to F&O listing became `NaN`. Line 307 of `trainer.py` (`df.dropna(subset=required_columns)`) discarded 300 to 900 historical sessions, shrinking `ETERNAL` to 217 rows, and `JIOFIN`/`MAXHEALTH` to 301 rows.
4. **Phase 14/15 Hardening**: Canonical V1 was frozen at 57 features (hash `f0fa3983...`), locking the truncated versions as active in the registry.

Documented in [`historical_feature_evolution.md`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/historical_feature_evolution.md).

---

## 6. Existing Canonical Behavior

In `src/features/v1/engineering.py`, existing code contains two divergent behaviors:
- **Complete Ticker Absence (Lines 1079–1080)**: If `db.pcr_data` contains zero documents for a ticker (e.g. non-derivative equities), the pipeline executes:
  ```python
  df["stock_pcr_oi"] = 0.0
  df["stock_pcr_chg_5d"] = 0.0
  ```
- **Partial Ticker Presence (Lines 1075–1077)**: If a ticker has even one document in `pcr_data`, the dataframe is left-joined:
  ```python
  df = df.join(stock_pcr_df, how="left")
  ```
  leaving `NaN` for all pre-listing trading sessions.

The repository therefore has **no canonical mechanism** for blending a multi-year pre-listing equity history with a newly introduced F&O derivative series.

---

## 7. Zero-Imputation Assessment

```text
ZERO-IMPUTATION EVALUATION: NOT SUPPORTED
```

Imputing $0.0$ for dates before options listing was audited and found semantically invalid:

1. **Economic Falsehood**: In derivative pricing, $\text{PCR} = 0.0$ implies that Put Open Interest was exactly zero while Call Open Interest was positive ($\text{Put} = 0, \text{Call} > 0$). This represents **extreme, 100% unilateral bullishness**. Equating *"options do not exist on the exchange"* with *"extreme bullish institutional positioning"* is economically invalid.
2. **Machine Learning Regime Artifact**: Populating 300 to 900 consecutive trading sessions with $0.0$ creates an artificial cluster that an XGBoost tree model will isolate via splits like `stock_pcr_oi <= 0.05`. The model learns to use this feature as an artificial calendar/regime shortcut rather than an actual derivative positioning signal.
3. **Discontinuous First-Observation Spike**:
   - For `MAXHEALTH.NS`, on the listing date (2024-11-29), empirical `pcr_oi` was **3.1212** (54,075 Put contracts / 17,325 Call contracts).
   - If pre-listing dates were zero-imputed, the 5-session change on listing day would jump from $0.0$ to $+3.1212$, creating a synthetic institutional accumulation shock that never occurred in the physical market.

Documented in [`candidate_policy_comparison.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/candidate_policy_comparison.csv) and [`first_observation_transition_analysis.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/first_observation_transition_analysis.csv).

---

## 8. Temporal / Lookahead Assessment

The canonical feature pipeline's temporal semantics were audited:
- **Cutoff Isolation**: The 1-session shift (`shift(1)`) applied in `_prepare_stock_pcr_data()` ensures Day $t$'s feature vector strictly consumes Day $t-1$ EOD Bhavcopy options data. This is temporally valid and free of lookahead bias.
- **Pre-Listing Prohibition**: Any backward imputation that uses post-listing PCR averages or backward fills would introduce severe future lookahead leakage into 2021–2024 training folds.

Documented in [`temporal_semantics_audit.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/temporal_semantics_audit.csv).

---

## 9. Historical Reconstruction Feasibility

```text
HISTORICAL PCR RECONSTRUCTION NOT POSSIBLE FROM AVAILABLE RAW DATA
```

The audit verified that missing historical PCR **cannot be reconstructed from underlying market data**:
- Derivatives are exchange-traded contracts created by the National Stock Exchange of India.
- Jio Financial Services and Max Healthcare Institute were officially admitted to the F&O segment on November 29, 2024.
- Prior to that date, no option strikes, open interest, or derivative trading existed on any exchange.
- No raw Bhavcopy, options chain database, or market archive contains pre-listing derivative data because such contracts did not exist.

Documented in [`raw_reconstruction_availability.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/raw_reconstruction_availability.csv).

---

## 10. Affected Ticker Classification

Under Section 19 of the Phase 6.3S specification:

| Ticker | Classification | Forensic Justification |
| :--- | :---: | :--- |
| `ETERNAL.NS` | **CLASS D** (and **CLASS C**) | Raw exchange options data prior to 2025-04-09 does not exist. Existing canonical feature code provides no valid semantic rule for pre-listing history. |
| `JIOFIN.NS` | **CLASS D** (and **CLASS C**) | Options contracts did not exist prior to 2024-11-29. Historical exchange reconstruction is physically impossible. |
| `MAXHEALTH.NS` | **CLASS D** (and **CLASS C**) | Options contracts did not exist prior to 2024-11-29. Historical exchange reconstruction is physically impossible. |

---

## 11. Production Integrity Verification

System state was verified before and after the audit:

| System State Metric | Baseline / Before Audit | Post-Audit State | Comparison Status |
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

Full comparison is preserved in [`production_integrity_comparison.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/production_integrity_comparison.json).

---

## 12. Test Results

All repository test suites executed with 100% pass rate:
- **V2 Dedicated Test Suite**: `80 / 80 PASSED` (0 failures, 0 errors)
- **Dataset Resolver Suite**: `6 / 6 PASSED` (0 failures, 0 errors)
- **Full Repository Suite**: `377 / 377 PASSED` (0 failures, 0 errors, 1 benign deprecation warning)

Documented in [`test_results.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3s/test_results.json).

---

## 13. Final Recommendation & Authorization

```text
================================================================================
FINAL RECOMMENDATION: REQUIRE DESIGN DECISION BEFORE RECONSTRUCTION
PHASE 6.3T (DATASET RECONSTRUCTION): NOT AUTHORIZED
PHASE 6.4 (CANDIDATE MODEL TRAINING): NOT AUTHORIZED
================================================================================
```

### Strategic Architectural Options for Governance:
Because raw historical PCR cannot be backfilled from the exchange, achieving full 51-ticker V2 readiness requires an explicit governance decision among three structured paths:

1. **Option 1 — Formally Restrict Candidate Training Window for Late-F&O Tickers**:
   Train candidates for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS` using their post-F&O listing window (adjusting the walk-forward fold count from 4 to 1-2 folds exclusively for these 3 stocks). *Note: Currently blocked by the frozen V2 specification requiring 4 folds and 400 rows.*
2. **Option 2 — Canonical Pre-F&O Zero Imputation with Feature Gating**:
   Formally adopt zero-imputation in the V2 trainer preprocessing for pre-F&O periods, explicitly accepting the synthetic regime risk documented in this report.
3. **Option 3 — 48-Ticker V2 Production Candidate Scope**:
   Promote the 48 fully ready tickers to V2 candidates, while retaining the incumbent V1 models for the 3 late-F&O additions until their empirical derivative histories accumulate $\ge 400$ trading sessions.

Until one of these governing options is decided by the system authority, candidate training remains safely failure-closed.
