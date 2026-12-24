# PHASE 6.3T: CANDIDATE DATASET & TRAINING READINESS REMEDIATION MASTER REPORT

**Phase ID:** `PHASE-6.3T`  
**Parent Phase:** `PHASE-6.3P`  
**Governing Universe:** `PROJECT_UNIVERSE_V1` (Frozen, 51 Constituents, Hash `658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011`)  
**Governing Eligibility Policy:** `POLICY_A — PCR-ALIGNED HISTORICAL TRUNCATION`  
**Feature Pipeline:** `canonical_v1` (57 features, Hash `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`)  
**Execution Mode:** STRICT READ-ONLY-FIRST + CONTROLLED CANDIDATE DATASET REMEDIATION  

---

## 1. Executive Verdict

```text
========================================================================================
FINAL VERDICT: CANDIDATE_DATASET_READINESS_PASS_WITH_LIMITATIONS
========================================================================================
Governing Universe: PROJECT_UNIVERSE_V1 (51 Members, Frozen)
Governing Policy: POLICY_A (PCR-Aligned Historical Truncation)
Candidate Dataset Status: 51 / 51 READY (Zero Blocked)
  - 48 Tickers: STANDARD EVIDENCE (4 expanding Purged WF folds, 60d calibration)
  -  3 Tickers: LIMITED EVIDENCE (1 to 2 expanding Purged WF folds, 60d calibration)
                [JIOFIN.NS (2 folds), MAXHEALTH.NS (2 folds), ETERNAL.NS (1 fold)]
Zero Synthetic Imputation: 100% Enforced (Zero-fill, forward-fill, proxy PCR strictly forbidden)
Feature Pipeline Hash: f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862 (100% Match)
Target Horizon: H = 10 Valid NSE Trading Sessions (Unadjusted close price basis)
Production Immutability: ZERO MUTATIONS (Bit-for-bit identical before and after audit)
Candidate Model Training: 0 Models Trained (Hard boundary strictly respected)
Phase 6.4 Gate: AUTHORIZED SUBJECT TO EVIDENCE-LEVEL METADATA RETENTION
========================================================================================
```

---

## 2. Universe Confirmation

The candidate datasets operate strictly under the governing fixed project universe:
- **Universe ID**: `PROJECT_UNIVERSE_V1`
- **Universe Type**: `FIXED_PROJECT`
- **Constituent Count**: 51 canonical equities
- **Universe Membership Hash**: `658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011`
- **Status**: FROZEN (Decoupled from historical and live Nifty 50 reconstitutions).

---

## 3. Policy Confirmation (POLICY_A)

In accordance with Phase 6.3P:
- **Governing Policy**: `POLICY_A — PCR-ALIGNED HISTORICAL TRUNCATION`.
- Each ticker begins candidate training at its earliest date on which all 57 canonical features (including `stock_pcr_oi` and `stock_pcr_chg_5d`) can be constructed from genuine exchange market data.
- **Strict Prohibitions Enforced**: Zero-fill imputation, forward-filling across unlisted derivative periods, synthetic proxy PCR, cross-ticker substitution, and feature removal were 100% rejected and excluded.

---

## 4. 51-Ticker Dataset Status Summary

All 51 project universe members possess valid, verified candidate datasets:

| Evidence Tier | Ticker Count | Walk-Forward Folds Supported | Calibration Window | Constituent Details |
| :--- | :---: | :---: | :---: | :--- |
| **STANDARD EVIDENCE** | **48** | 4 expanding folds | 60 sessions | All 47 historical constituents + `SHRIRAMFIN.NS` (888 rows) |
| **LIMITED EVIDENCE** | **3** | 1 to 2 expanding folds | 60 sessions | `JIOFIN.NS` (429 rows, 2 folds)<br>`MAXHEALTH.NS` (429 rows, 2 folds)<br>`ETERNAL.NS` (344 rows, 1 fold) |
| **NOT_READY / BLOCKED**| **0** | 0 folds | 0 sessions | None |

---

## 5. Dedicated Four-Ticker Remediation & Verification

### 5.1 `ETERNAL.NS`
- **Isolated Candidate Dataset**: [`candidate_dataset_ETERNAL.NS.parquet`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_datasets/candidate_dataset_ETERNAL.NS.parquet)
- **Eligible Training Date Range**: 2025-04-23 to 2026-10-06.
- **Eligible Observations**: **344 valid trading sessions** (Exceeds the 330-session structural threshold).
- **Feature Parity**: Exactly 57 canonical features.
- **Walk-Forward Feasibility**: **1 fold** yielded under frozen `PurgedWalkForwardCV` (`min_train=200`, `purge=10`, `calib=60`, `test=60`):
  - Fold 1: Train = 214 sessions, Purge = 10, Calibration = 60, Test = 60.
- **Class Balance**: BUY = 126 (36.63%), HOLD = 141 (40.99%), SELL = 77 (22.38%).
- **Evidence Level**: `LIMITED`.

### 5.2 `JIOFIN.NS`
- **Isolated Candidate Dataset**: [`candidate_dataset_JIOFIN.NS.parquet`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_datasets/candidate_dataset_JIOFIN.NS.parquet)
- **Eligible Training Date Range**: 2024-12-09 to 2026-10-06.
- **Eligible Observations**: **429 valid trading sessions**.
- **Feature Parity**: Exactly 57 canonical features.
- **Walk-Forward Feasibility**: **2 folds** yielded:
  - Fold 1: Train = 239 sessions, Purge = 10, Calibration = 60, Test = 60.
  - Fold 2: Train = 299 sessions, Purge = 10, Calibration = 60, Test = 60.
- **Class Balance**: BUY = 120 (27.97%), HOLD = 146 (34.03%), SELL = 163 (37.99%).
- **Evidence Level**: `LIMITED`.

### 5.3 `MAXHEALTH.NS`
- **Isolated Candidate Dataset**: [`candidate_dataset_MAXHEALTH.NS.parquet`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_datasets/candidate_dataset_MAXHEALTH.NS.parquet)
- **Eligible Training Date Range**: 2024-12-09 to 2026-10-06.
- **Eligible Observations**: **429 valid trading sessions**.
- **Feature Parity**: Exactly 57 canonical features.
- **Walk-Forward Feasibility**: **2 folds** yielded:
  - Fold 1: Train = 239 sessions, Purge = 10, Calibration = 60, Test = 60.
  - Fold 2: Train = 299 sessions, Purge = 10, Calibration = 60, Test = 60.
- **Class Balance**: BUY = 113 (26.34%), HOLD = 178 (41.49%), SELL = 138 (32.17%).
- **Evidence Level**: `LIMITED`.

### 5.4 `SHRIRAMFIN.NS`
- **Isolated Candidate Dataset**: [`candidate_dataset_SHRIRAMFIN.NS.parquet`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_datasets/candidate_dataset_SHRIRAMFIN.NS.parquet)
- **Eligible Training Date Range**: 2022-12-28 to 2026-10-06.
- **Eligible Observations**: **888 valid trading sessions**.
- **Feature Parity**: Exactly 57 canonical features.
- **Walk-Forward Feasibility**: **4 full expanding folds** yielded.
- **Class Balance**: BUY = 328 (36.94%), HOLD = 301 (33.90%), SELL = 259 (29.17%).
- **Evidence Level**: `STANDARD`.

---

## 6. Feature Integrity & Hash Preservation

Audit of all 51 candidate datasets verifies complete conformity to the frozen canonical V1 ML specification:
- **Feature Count**: Exactly 57 features in all 51 datasets.
- **Feature Pipeline Hash**: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`.
- **PCR Feature Origin**: 100% of `stock_pcr_oi` and `stock_pcr_chg_5d` features derive from genuine NSE Bhavcopy records shifted by 1 session (`shift(1)`), ensuring 0.0% lookahead bias.
- **Data Cleanliness**:
  - `NaN` values across all final feature matrices: **0**.
  - `+Inf` / `-Inf` values across all final feature matrices: **0**.
  - Index monotonicity: 100% strictly increasing.
  - Index duplicate timestamps: **0**.

Full records cataloged in [`feature_validation_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/feature_validation_51.csv).

---

## 7. Target Construction & Integrity

The target label follows the frozen V2 specification:
- **Horizon**: $H = 10$ valid NSE trading sessions.
- **Price Basis**: Unadjusted close price.
- **Target Formulation**:
  $$R(t, 10) = \frac{\text{Close}(t+10)}{\text{Close}(t)} - 1$$
- **Hurdle Formula**:
  $$\theta = \max(\alpha \times \text{ATR}\%(14), \theta_{\min}), \quad \alpha = 1.0, \quad \theta_{\min} = 1.00\%$$
- **Classes**: `0 = SELL`, `1 = HOLD`, `2 = BUY`.
- **Target Cleanliness**: 0 `NaN` or infinite target values in all 51 datasets. All 3 classes are present in every dataset.

Full records cataloged in [`target_validation_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/target_validation_51.csv) and [`class_distribution_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/class_distribution_51.csv).

---

## 8. Validation & Calibration Feasibility

Using the frozen `PurgedWalkForwardCV`:
- `min_train_sessions`: 200 sessions
- `purge_sessions`: 10 sessions (target overlap leakage protection)
- `calib_sessions`: 60 sessions (dedicated temperature scaling calibration)
- `test_sessions`: 60 sessions (out-of-sample evaluation)

All 51 candidate datasets satisfy the structural requirements:
- 48 tickers support 4 walk-forward folds (`STANDARD EVIDENCE`).
- 2 tickers (`JIOFIN.NS`, `MAXHEALTH.NS`) support 2 walk-forward folds (`LIMITED EVIDENCE`).
- 1 ticker (`ETERNAL.NS`) supports 1 walk-forward fold (`LIMITED EVIDENCE`).
- Calibration: **51 / 51 tickers** possess the required 60 calibration observations per fold.

Full details cataloged in [`wf_feasibility_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/wf_feasibility_51.csv) and [`calibration_feasibility_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/calibration_feasibility_51.csv).

---

## 9. Dataset Reproducibility & Cryptographic Hashes

Every candidate dataset has been hashed and indexed with cryptographic SHA-256 integrity:
- Complete hash table saved in [`candidate_dataset_hashes.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_dataset_hashes.csv).
- Machine-readable metadata cataloged in [`candidate_dataset_manifest_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_dataset_manifest_51.csv).
- Dedicated special ticker readiness profiles saved in:
  - [`eternal_candidate_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/eternal_candidate_readiness.csv)
  - [`jiofin_candidate_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/jiofin_candidate_readiness.csv)
  - [`maxhealth_candidate_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/maxhealth_candidate_readiness.csv)
  - [`shriramfin_candidate_readiness.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/shriramfin_candidate_readiness.csv)

---

## 10. Production Safety & Immutability Verification

Forensic capture of system state before and after Phase 6.3T confirms **100% mutation-free integrity**:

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
| **Candidate Models Trained** | 0 | 0 | 0 | **ZERO TRAINED** |

All regression test suites passed: **15 / 15 tests passed** ([`test_results.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/test_results.json)).

---

## 11. Final 51-Ticker Candidate Dataset Readiness Matrix

Summary of the 51 project universe members (full table in [`candidate_dataset_readiness_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_dataset_readiness_51.csv)):

| Ticker | Dataset Path | Rows | Start Date | End Date | Feats | WF Folds | Calib (60d) | Evidence Level | Status |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `ADANIENT.NS` | `saved_features/dataset_ADANIENT.NS_ceeda10d8801.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `ADANIPORTS.NS` | `saved_features/dataset_ADANIPORTS.NS_7198f4ec0688.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `APOLLOHOSP.NS` | `saved_features/dataset_APOLLOHOSP.NS_9ad34fea4272.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `ASIANPAINT.NS` | `saved_features/dataset_ASIANPAINT.NS_58911f543d75.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `AXISBANK.NS` | `saved_features/dataset_AXISBANK.NS_4642d5575015.parquet` | 1,150 | 2021-10-08 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `BAJAJ-AUTO.NS` | `saved_features/dataset_BAJAJ-AUTO.NS_2c420134e70c.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `BAJAJFINSV.NS` | `saved_features/dataset_BAJAJFINSV.NS_5685c72fcf2a.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `BAJFINANCE.NS` | `saved_features/dataset_BAJFINANCE.NS_2e5272b2a93b.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `BEL.NS` | `saved_features/dataset_BEL.NS_32850cdea389.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `BHARTIARTL.NS` | `saved_features/dataset_BHARTIARTL.NS_e71fb5058338.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `BRITANNIA.NS` | `saved_features/dataset_BRITANNIA.NS_bfcbd55f39ae.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `CIPLA.NS` | `saved_features/dataset_CIPLA.NS_665930155080.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `COALINDIA.NS` | `saved_features/dataset_COALINDIA.NS_1d723e5d2966.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `DRREDDY.NS` | `saved_features/dataset_DRREDDY.NS_5d0be40cef10.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `EICHERMOT.NS` | `saved_features/dataset_EICHERMOT.NS_4eb1e1ebf8ae.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `ETERNAL.NS` | `.../candidate_dataset_ETERNAL.NS.parquet` | 344 | 2025-04-23 | 2026-10-06 | 57 | 1 | Supported | **LIMITED** | **READY** |
| `GRASIM.NS` | `saved_features/dataset_GRASIM.NS_8460dc828717.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `HCLTECH.NS` | `saved_features/dataset_HCLTECH.NS_11f623487403.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `HDFCBANK.NS` | `saved_features/dataset_HDFCBANK.NS_77e484052dc5.parquet` | 677 | 2023-10-04 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `HDFCLIFE.NS` | `saved_features/dataset_HDFCLIFE.NS_17cf66227a3f.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `HEROMOTOCO.NS` | `saved_features/dataset_HEROMOTOCO.NS_0a507b9750d3.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `HINDALCO.NS` | `saved_features/dataset_HINDALCO.NS_1db77a6d4c14.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `HINDUNILVR.NS` | `saved_features/dataset_HINDUNILVR.NS_119e356f32ef.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `ICICIBANK.NS` | `saved_features/dataset_ICICIBANK.NS_3f20bec4a51c.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `INDIGO.NS` | `saved_features/dataset_INDIGO.NS_1cf4ac17df8c.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `INFY.NS` | `saved_features/dataset_INFY.NS_7e83eea1979d.parquet` | 1,150 | 2021-10-08 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `ITC.NS` | `saved_features/dataset_ITC.NS_21fe5baff1de.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `JIOFIN.NS` | `.../candidate_dataset_JIOFIN.NS.parquet` | 429 | 2024-12-09 | 2026-10-06 | 57 | 2 | Supported | **LIMITED** | **READY** |
| `JSWSTEEL.NS` | `saved_features/dataset_JSWSTEEL.NS_0c5916bfbfc8.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `KOTAKBANK.NS` | `saved_features/dataset_KOTAKBANK.NS_170dbc45765a.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `LT.NS` | `saved_features/dataset_LT.NS_e44848905f88.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `M&M.NS` | `saved_features/dataset_M&M.NS_2f5bf80aa091.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `MARUTI.NS` | `saved_features/dataset_MARUTI.NS_8d7a20b57421.parquet` | 677 | 2023-10-04 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `MAXHEALTH.NS` | `.../candidate_dataset_MAXHEALTH.NS.parquet` | 429 | 2024-12-09 | 2026-10-06 | 57 | 2 | Supported | **LIMITED** | **READY** |
| `NESTLEIND.NS` | `saved_features/dataset_NESTLEIND.NS_4b0bf50861b4.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `NTPC.NS` | `saved_features/dataset_NTPC.NS_294ee0be74f3.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `ONGC.NS` | `saved_features/dataset_ONGC.NS_d6e018207e0b.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `POWERGRID.NS` | `saved_features/dataset_POWERGRID.NS_6d1266173121.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `RELIANCE.NS` | `saved_features/dataset_RELIANCE.NS_809567b79d4b.parquet` | 1,150 | 2021-10-08 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `SBILIFE.NS` | `saved_features/dataset_SBILIFE.NS_0bdf68cf23da.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `SBIN.NS` | `saved_features/dataset_SBIN.NS_2f6d891a9830.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `SHRIRAMFIN.NS` | `.../candidate_dataset_SHRIRAMFIN.NS.parquet` | 888 | 2022-12-28 | 2026-10-06 | 57 | 4 | Supported | STANDARD | READY |
| `SUNPHARMA.NS` | `saved_features/dataset_SUNPHARMA.NS_74ff049afb8b.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `TATACONSUM.NS` | `saved_features/dataset_TATACONSUM.NS_482c6f5485f7.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `TATASTEEL.NS` | `saved_features/dataset_TATASTEEL.NS_d14d24be213e.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `TCS.NS` | `saved_features/dataset_TCS.NS_4e273db1a600.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `TECHM.NS` | `saved_features/dataset_TECHM.NS_772dbce93d30.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `TITAN.NS` | `saved_features/dataset_TITAN.NS_ac0dc5450cf8.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `TRENT.NS` | `saved_features/dataset_TRENT.NS_5fed98b95981.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `ULTRACEMCO.NS` | `saved_features/dataset_ULTRACEMCO.NS_12bd954e097b.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |
| `WIPRO.NS` | `saved_features/dataset_WIPRO.NS_3c3d88d7505b.parquet` | 1,155 | 2021-10-01 | 2026-08-19 | 57 | 4 | Supported | STANDARD | READY |

---

## 12. Phase 6.4 Authorization Gate

- **Status**: **AUTHORIZED WITH EVIDENCE-LEVEL METADATA RETENTION**.
- **Conditions**:
  1. Candidate model training in Phase 6.4 must preserve evidence-level tags (`STANDARD` for 48 tickers; `LIMITED` for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS`).
  2. No model promotion or production registry mutation may occur in Phase 6.4.
  3. All candidate models must consume the verified datasets identified in [`candidate_dataset_readiness_51.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3t/candidate_dataset_readiness_51.csv).
