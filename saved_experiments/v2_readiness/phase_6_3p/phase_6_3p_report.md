# PHASE 6.3P: PCR / HISTORICAL DATA ELIGIBILITY POLICY AUDIT & POLICY DESIGN REPORT

**Phase ID:** `PHASE-6.3P`  
**Parent Phase:** `PHASE-6.3G`  
**Universe ID:** `PROJECT_UNIVERSE_V1`  
**Universe Status:** FROZEN (51 Canonical Constituents, Hash `658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011`)  
**Feature Pipeline:** `canonical_v1` (57 features, Hash `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`)  
**Audit Execution Mode:** STRICT READ-ONLY FORENSIC DATA / METHODOLOGY AUDIT + POLICY DESIGN  

---

## 1. Executive Verdict

```text
========================================================================================
FINAL VERDICT: POLICY_VALIDATED_WITH_TICKER_LIMITATIONS
========================================================================================
Governing Policy: POLICY A (PCR-Aligned Historical Truncation)
Universe Status: PROJECT_UNIVERSE_V1 (51 Members, Frozen)
Candidate Readiness Status:
  - 47 Tickers: ELIGIBLE (>= 510 valid sessions, 4 Purged WF folds, 60d calibration)
  -  3 Tickers: ELIGIBLE_WITH_TRUNCATION (451 to 929 valid sessions, 3 to 4 WF folds)
                [JIOFIN.NS, MAXHEALTH.NS, SHRIRAMFIN.NS]
  -  1 Ticker:  ELIGIBLE_WITH_REDUCED_HISTORY (362 valid sessions, 1 WF fold)
                [ETERNAL.NS]
  -  0 Tickers: BLOCKED_PENDING_MORE_DATA
Zero Synthetic Imputation: 100% Enforced (Zero-fill, forward-fill, proxy PCR strictly rejected)
Structural Gate Replacement: Legacy heuristic 400-row gate replaced by mathematical
                             PurgedWalkForwardCV feasibility gate (N >= 330 sessions)
Production Integrity: ZERO MUTATIONS (Bit-for-bit identical before and after audit)
Next Phase Authorized: PHASE 6.3T (Candidate Dataset / Training Readiness Remediation)
========================================================================================
```

---

## 2. Frozen Universe Context

The V2 machine learning architecture operates strictly under the immutable, fixed project universe:
- **Universe ID**: `PROJECT_UNIVERSE_V1`
- **Membership Count**: 51 canonical equities
- **Membership Hash**: `658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011`
- **Universe Lineage**: June 18, 2026 repository scope baseline, decoupled from historical and live Nifty 50 reconstitutions as established in Phase 6.3G.

No point-in-time Nifty 50 constituency filtering or universe mutation is performed. The universe question is permanently closed.

---

## 3. PCR Semantics & Observation Model

Forensic inspection of [`src/data/pcr_builder.py`](file:///c:/Users/aryab/Coding/stock_recommendations/src/data/pcr_builder.py) and [`src/features/v1/engineering.py`](file:///c:/Users/aryab/Coding/stock_recommendations/src/features/v1/engineering.py) establishes the exact valid mathematical observation model for stock-level PCR features:

### 3.1 `stock_pcr_oi` (Feature #55)
- **Raw Source**: Exchange F&O Bhavcopy (`fo<dd><MON><YYYY>bhav.csv.zip`).
- **Formula**:
  $$\text{stock\_pcr\_oi}(t) = \frac{\sum_{\text{strikes, expiries}} \text{Put Open Interest}(t-1)}{\sum_{\text{strikes, expiries}} \text{Call Open Interest}(t-1)}$$
- **Temporal Shift**: Applied as `result = result.shift(1)` in `_prepare_stock_pcr_data()`. Session $t$'s feature vector strictly consumes Day $t-1$ EOD Bhavcopy options data, providing 100% lookahead protection.
- **First Valid Observation**: Session 2 after exchange F&O listing (Listing Day is $t_0$, available at $t_1$ open via `shift(1)`).

### 3.2 `stock_pcr_chg_5d` (Feature #56)
- **Formula**:
  $$\text{stock\_pcr\_chg\_5d}(t) = \left( \text{pcr\_oi}(t-1) - \text{pcr\_oi}(t-6) \right)$$
- **Calculation Timing**: Computed via `pcr_df["pcr_oi"].diff(5)` along chronological trading sessions where PCR observations exist, followed by `shift(1)`.
- **Lookback Requirement**: The first 5 recorded observations yield `NaN` for `diff(5)`; following `shift(1)`, the first 6 sessions after F&O listing are undefined.
- **First Valid Observation**: Exactly the **7th trading session** after options contracts begin trading on the National Stock Exchange.

### 3.3 The Canonical Truncation Mechanism
In [`src/ml/trainer.py`](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/trainer.py) (line 307):
```python
df = df.dropna(subset=required_columns)
```
Because `stock_pcr_oi` and `stock_pcr_chg_5d` are mandatory members of `required_columns`, any trading session prior to Day 7 of F&O trading contains `NaN` in `stock_pcr_chg_5d` and is **unconditionally dropped**.

---

## 4. 51-Ticker Availability Audit

Comprehensive analysis across all 51 members of `PROJECT_UNIVERSE_V1` in the database reveals that missing PCR data is **not an ingestion anomaly or scraper bug**, but a structural reflection of exchange derivative listing dates:

1. **47 Tickers (Historical Constituents)**:
   - F&O Bhavcopy records exist continuously back to January 1, 2020 ($>1,671$ sessions).
   - Equity OHLCV data begins between April and September 2021 ($1,260$ to $1,351$ sessions).
   - Full 57-feature coverage is 100% across their entire equity histories.
2. **`SHRIRAMFIN.NS`**:
   - F&O trading commenced on **December 20, 2022** (post-merger listing).
   - Canonical 57-feature start: **December 28, 2022**.
   - Valid joint observations: **929 sessions** (4 Walk-Forward folds fully supported).
3. **`JIOFIN.NS` & `MAXHEALTH.NS`**:
   - F&O trading commenced on **November 29, 2024** (NSE Circular listing).
   - Canonical 57-feature start: **December 9, 2024** (7th session).
   - Valid joint observations: **451 sessions** (3 Walk-Forward folds fully supported; satisfies the legacy 400-row gate).
4. **`ETERNAL.NS`**:
   - F&O trading commenced on **April 9, 2025**.
   - Canonical 57-feature start: **April 22, 2025** (7th session).
   - Valid joint observations: **362 sessions** (1 Walk-Forward fold fully supported with complete 60-session calibration).

The full matrix is cataloged in [`pcr_availability_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/pcr_availability_51.csv) and [`canonical_feature_start_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/canonical_feature_start_51.csv).

---

## 5. Structural Missingness Classification (Step 7)

Every historical missing PCR session across the 51 tickers was evaluated against the formal taxonomy:
- **Class A (No underlying F&O instrument existed)**: **100% of pre-PCR missing sessions** for `ETERNAL.NS` (924 sessions), `JIOFIN.NS` (320 sessions), `MAXHEALTH.NS` (883 sessions), and `SHRIRAMFIN.NS` (398 sessions) belong to Class A. Options contracts did not exist on NSE.
- **Class B (F&O existed but source data unavailable)**: 0 sessions.
- **Class C (Temporary source/data outage)**: 6 to 7 exchange settlement holiday discrepancies common across all 51 tickers (e.g. Union Budget special session, general holiday shifts). Handled naturally by left-join without data fabrication.
- **Class D (Canonical builder defect)**: 0 sessions.
- **Class E (Unknown)**: 0 sessions.

**Governing Rule**: Structural Class A missingness must **never** be patched with synthetic numbers. Fabricating derivatives data before derivatives exist is financially and scientifically invalid.

---

## 6. Dedicated Affected Ticker Analysis

### 6.1 `ETERNAL.NS`
- **Equity History**: 2021-07-23 to 2026-10-06 (1,292 sessions).
- **Exchange F&O Listing**: 2025-04-09.
- **First Valid Canonical Feature Date**: **2025-04-22** (Accounting for 5-session diff + 1-session shift).
- **Valid Observations**: **362 sessions**.
- **Historical Loss**: 924 sessions (71.52%) discarded.
- **Feasibility**: 1 Purged Walk-Forward Fold (Train: 232, Purge: 10, Calib: 60, Test: 60).
- **Class Distribution**: BUY 35.69%, HOLD 41.80%, SELL 22.51% (Well-balanced; no degenerate folds).
- **Classification**: `ELIGIBLE_WITH_REDUCED_HISTORY`.

### 6.2 `JIOFIN.NS`
- **Equity History**: 2023-08-21 to 2026-10-06 (777 sessions).
- **Exchange F&O Listing**: 2024-11-29.
- **First Valid Canonical Feature Date**: **2024-12-09**.
- **Valid Observations**: **451 sessions**.
- **Historical Loss**: 320 sessions (41.18%) discarded.
- **Feasibility**: 3 Purged Walk-Forward Folds (Fold 1 Train: 201, Fold 2 Train: 261, Fold 3 Train: 321; Test: 60, Calib: 60, Purge: 10). Exceeds the legacy 400-row gate.
- **Class Distribution**: BUY 30.38%, HOLD 35.95%, SELL 33.67%.
- **Classification**: `ELIGIBLE_WITH_TRUNCATION`.

### 6.3 `MAXHEALTH.NS`
- **Equity History**: 2021-05-17 to 2026-10-06 (1,340 sessions).
- **Exchange F&O Listing**: 2024-11-29.
- **First Valid Canonical Feature Date**: **2024-12-09**.
- **Valid Observations**: **451 sessions**.
- **Historical Loss**: 883 sessions (65.90%) discarded.
- **Feasibility**: 3 Purged Walk-Forward Folds (identical structure to JIOFIN). Exceeds the legacy 400-row gate.
- **Class Distribution**: BUY 26.58%, HOLD 41.52%, SELL 31.90%.
- **Classification**: `ELIGIBLE_WITH_TRUNCATION`.

---

## 7. Policy Evaluation & Selection Matrix

Five candidate policy classes were evaluated against strict financial, temporal, and statistical criteria:

| Evaluation Dimension | Policy A (PCR-Aligned Truncation) | Policy B (Arbitrary Minimum Gate) | Policy C (Global Common Window) | Policy D (Missing PCR Allowed) | Policy E (Synthetic Reconstruction) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Financial / Semantic Validity** | **Flawless (10/10)** | Flawless (10/10) | Flawless (10/10) | Invalid (2/10) | **Fatal Error (0/10)** |
| **Temporal Correctness** | **Zero Leakage (10/10)** | Zero Leakage (10/10) | Zero Leakage (10/10) | Compromised (5/10) | Broken (2/10) |
| **Feature Hash Preservation** | **Preserved (10/10)** | Preserved (10/10) | Preserved (10/10) | **Violated (0/10)** | **Violated (0/10)** |
| **Walk-Forward Feasibility** | **1 to 4 Folds (9/10)** | Blocks Valid Ticker (9/10) | 1 Fold Only (4/10) | Untested (2/10) | Artificial (2/10) |
| **Calibration Feasibility** | **Full 60d (10/10)** | Full 60d (10/10) | Full 60d (10/10) | Compromised (2/10) | Artificial (2/10) |
| **Universe Coverage** | **51/51 Covered (10/10)**| 50/51 Covered (8/10) | 51/51 Covered (10/10) | 51/51 Covered (10/10)| 51/51 Covered (10/10) |
| **Information Retention** | **Max Valid (10/10)** | Discards Valid (8/10)| Catastrophic (2/10) | 100% (10/10) | 100% (10/10) |
| **Weighted Score** | **9.85 / 10** | **9.55 / 10** | **8.50 / 10** | **2.80 / 10** | **1.60 / 10** |
| **Recommendation** | **SELECTED** | REJECTED | REJECTED | REJECTED | **FORBIDDEN** |

### Absolute Rejection of Policy E (Synthetic Imputation)
Zero-imputing pre-listing PCR values ($0.0$) was audited and decisively rejected:
1. $\text{PCR} = 0.0$ implies Put Open Interest is zero while Call Open Interest is positive ($\text{Put} = 0, \text{Call} > 0$), representing **100% extreme institutional bullishness**. Equating "options contracts do not exist" with "extreme bullish speculative fervor" is economically absurd.
2. In tree-based models, populating 300 to 900 consecutive historical rows with $0.0$ creates an artificial regime partition. XGBoost learns to split on `stock_pcr_oi <= 0.05` as an ungeneralizable calendar shortcut.
3. Imputing $0.0$ creates an artificial open-interest accumulation shock on listing day (e.g., jumping from $0.0$ to $3.12$ on `MAXHEALTH` listing date).

---

## 8. Adjudication of the Legacy 400-Row Gate

The legacy requirement of $\ge 400$ rows was analyzed against the mathematical structure of the frozen V2 `PurgedWalkForwardCV` engine:
- **Engine Parameters**: `min_train_sessions=200`, `purge_sessions=10`, `calib_sessions=60`, `test_sessions=60`.
- **Minimum Feasible Sessions**:
  $$N_{\min} = \text{min\_train} + \text{purge} + \text{calib} + \text{test} = 200 + 10 + 60 + 60 = 330 \text{ sessions}$$
- **Sessions Required for 2 Splits**: $N \ge 390$ sessions.
- **Sessions Required for 3 Splits**: $N \ge 450$ sessions (Satisfied by `JIOFIN` and `MAXHEALTH` at 451 sessions).
- **Sessions Required for 4 Splits**: $N \ge 510$ sessions (Satisfied by all 48 long-history constituents).

**Conclusion**: The 400-row gate is an arbitrary legacy heuristic. It is hereby **REVISED AND REPLACED** with a **Structural Feasibility Gate**:
- Any ticker with $N \ge 330$ sessions is structurally capable of walk-forward validation and temperature-scaled calibration without altering any V2 ML hyperparameter or calibration window.
- Rather than binary blocking at 400 rows, tickers are explicitly classified into transparent eligibility tiers.

Detailed audit recorded in [`minimum_rows_analysis.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/minimum_rows_analysis.csv).

---

## 9. Final Eligibility Policy Specification

The authoritative training eligibility policy is defined by [`eligibility_contract.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/eligibility_contract.json):

```text
Algorithm TrainingEligibility(ticker, universe_spec, feature_pipeline_hash):
  1. Verify universe_spec matches PROJECT_UNIVERSE_V1 (51 members).
  2. Compute T_equity_valid = Earliest equity session + technical indicator warmup (20d).
  3. Compute T_fno_valid = Earliest exchange F&O listing session + 6 sessions (for 5d diff + shift 1).
  4. eligible_training_start = max(T_equity_valid, T_fno_valid).
  5. eligible_rows = count(sessions where date >= eligible_training_start).
  6. If eligible_rows < 330:
       status = BLOCKED_PENDING_MORE_DATA
     Else if eligible_rows < 390:
       status = ELIGIBLE_WITH_REDUCED_HISTORY (1 WF fold supported)
     Else if eligible_rows < 510:
       status = ELIGIBLE_WITH_TRUNCATION (2 to 3 WF folds supported)
     Else:
       status = ELIGIBLE (4 WF folds supported)
  7. Return (eligible_training_start, eligible_rows, status, reason)
```

---

## 10. 51-Ticker Eligibility Summary Table

| Ticker Group | Count | Eligible Training Start | Eligible Rows | WF Folds | Calibration (60d) | Status Classification |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **Historical Constituents** | 47 | 2021-10-01 | 1,149 to 1,321 | 4 | Supported | `ELIGIBLE` |
| **`SHRIRAMFIN.NS`** | 1 | 2022-12-28 | 929 | 4 | Supported | `ELIGIBLE_WITH_TRUNCATION` |
| **`JIOFIN.NS`** | 1 | 2024-12-09 | 451 | 3 | Supported | `ELIGIBLE_WITH_TRUNCATION` |
| **`MAXHEALTH.NS`** | 1 | 2024-12-09 | 451 | 3 | Supported | `ELIGIBLE_WITH_TRUNCATION` |
| **`ETERNAL.NS`** | 1 | 2025-04-22 | 362 | 1 | Supported | `ELIGIBLE_WITH_REDUCED_HISTORY` |

**Total Universe Coverage**: 51 / 51 tickers trainable without synthetic data.  
Full 51-ticker records saved in [`training_eligibility_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/training_eligibility_51.csv).

---

## 11. Dataset Resolver Requirements

The Phase 6.3R candidate dataset resolver ([`src/ml/training/dataset_resolver.py`](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/training/dataset_resolver.py)) must be updated in Phase 6.3T to incorporate this policy:
1. **Pointers vs. Usability**: A dataset parquet file existing on disk does not imply validity. The resolver must inspect metadata and confirm compliance with `CONTRACT-ELIGIBILITY-POLICY-V1`.
2. **Schema & Hash Validation**: Must assert 57 features with hash `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`.
3. **No Synthetic Data Fallback**: Hard fail (`ValueError`) if synthetic imputation is detected.
4. **Metadata Schema**: Candidate datasets must embed `universe_id`, `feature_pipeline_hash`, `eligibility_policy_version`, and `eligible_start`.

Formal contract documented in [`dataset_resolver_policy_contract.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/dataset_resolver_policy_contract.json).

---

## 12. Production Safety & Immutability Verification

Forensic capture of system state before and after Phase 6.3P confirms **100% mutation-free integrity**:

| System Metric | Baseline Before | Post-Audit After | Delta | Verification Status |
| :--- | :---: | :---: | :---: | :---: |
| `model_registry_total` | 303 | 303 | 0 | **MATCHED** |
| `model_registry_active` | 51 | 51 | 0 | **MATCHED** |
| `prediction_history_total` | 1691 | 1691 | 0 | **MATCHED** |
| `prediction_history_evaluated` | 1083 | 1083 | 0 | **MATCHED** |
| `prediction_history_pending` | 604 | 604 | 0 | **MATCHED** |
| `saved_models_file_count` | 759 | 759 | 0 | **MATCHED** |
| `saved_models_sha256` | `ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b` | `ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b` | 0 | **MATCHED** |
| `feature_pipeline_hash` | `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862` | `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862` | 0 | **MATCHED** |
| `frozen_replay_sha256` | `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee` | `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee` | 0 | **MATCHED** |

Automated test suites passed: **15 / 15 tests passed** ([`test_results.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/test_results.json)).

---

## 13. Authoritative Phase Manifest

All 22 required diagnostic artifacts have been created in [`saved_experiments/v2_readiness/phase_6_3p/`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/):
1. [`phase_6_3p_report.md`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/phase_6_3p_report.md)
2. [`phase_6_3p_manifest.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/phase_6_3p_manifest.json)
3. [`phase_6_3p_provenance.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/phase_6_3p_provenance.json)
4. [`baseline_system_state.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/baseline_system_state.json)
5. [`production_integrity_before.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/production_integrity_before.json)
6. [`production_integrity_after.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/production_integrity_after.json)
7. [`production_integrity_comparison.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/production_integrity_comparison.json)
8. [`test_results.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/test_results.json)
9. [`pcr_availability_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/pcr_availability_51.csv)
10. [`canonical_feature_start_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/canonical_feature_start_51.csv)
11. [`training_eligibility_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/training_eligibility_51.csv)
12. [`eternal_analysis.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/eternal_analysis.csv)
13. [`jiofin_analysis.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/jiofin_analysis.csv)
14. [`maxhealth_analysis.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/maxhealth_analysis.csv)
15. [`policy_comparison.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/policy_comparison.csv)
16. [`policy_scorecard.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/policy_scorecard.csv)
17. [`wf_feasibility_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/wf_feasibility_51.csv)
18. [`calibration_feasibility_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/calibration_feasibility_51.csv)
19. [`class_distribution_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/class_distribution_51.csv)
20. [`information_loss_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/information_loss_51.csv)
21. [`minimum_rows_analysis.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/minimum_rows_analysis.csv)
22. [`eligibility_contract.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/eligibility_contract.json)
23. [`dataset_resolver_policy_contract.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3p/dataset_resolver_policy_contract.json)

---

## 14. Next Phase Authorization

With `POLICY_VALIDATED_WITH_TICKER_LIMITATIONS` formally established and zero synthetic imputation enforced:
- **Phase 6.3T (Candidate Dataset / Training Readiness Remediation)** is **AUTHORIZED**.
- In Phase 6.3T, the candidate dataset resolver and generation scripts will be remediated to align candidate datasets for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS` to their canonical 57-feature start dates without synthetic imputation.
- **Phase 6.4 (Candidate Model Generation)** remains **LOCKED** until Phase 6.3T remediation passes pre-flight validation.
