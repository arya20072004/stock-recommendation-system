# Phase 6.5 — V2 Candidate Evaluation & Challenger Gate Audit Report

**Phase Identifier:** `PHASE-6.5-CHALLENGER-AUDIT`  
**Evaluation Target:** 51 V2 Candidate Models (`saved_models_v2_candidates/`) vs 51 V1 Incumbent Production Models (`saved_models/`)  
**Evaluation Scope:** Canonical Fixed Project Universe (`PROJECT_UNIVERSE_V1`), 51 Tickers, 1,083 Protected Replay Observations  
**Replay Dataset:** `saved_evaluations/frozen_replay_1083.parquet` (SHA-256: `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee`)  
**Evaluation Timestamp:** 2026-10-07T10:42:47Z  
**Governing Specification:** `SPEC-V2-TRAINER-FROZEN`  
**Final Governance Verdict:** **`REJECTED`**

---

## 1. Executive Summary

Phase 6.5 conducted an authoritative, strictly read-only challenger gate evaluation of all 51 V2 candidate models generated in Phase 6.4 against the frozen V1 incumbent models in production. The evaluation was conducted across all 1,083 paired historical observations in the frozen evaluation replay dataset spanning August 17 to September 22, 2026.

### Primary Question Answered
> **Do the 51 V2 candidate models demonstrate sufficient evidence of improvement over the current V1 incumbent models to justify promotion consideration?**

**Answer: NO.**  
Under the frozen challenger gate protocol and promotion gates:
- Out of 8 frozen promotion gates, **1 PASSED** and **7 FAILED**.
- Under production-gated inference (threshold 0.40), Macro F1 improved by only **+0.0094** (0.2481 vs 0.2387), failing the required **+0.0400** promotion hurdle.
- Balanced Accuracy improved by only **+0.0063** (0.3573 vs 0.3509), failing the required **+0.0300** promotion hurdle.
- The 2,000-iteration paired clustered bootstrap (clustered by ticker) yielded a 95% confidence interval of `[-0.0313, +0.0479]` with a p-value of `0.653`, failing the requirement for strictly positive statistical significance.
- SELL recall under the 0.40 confidence gate remained severely depressed at **5.39%**, failing the **$\ge 20.0\%$** safety threshold.
- Multiple tickers suffered from 0.0% Macro F1, failing the **15.0%** per-ticker floor gate.
- Although candidate calibration improved dramatically (ECE dropped from 0.2882 to 0.1341, Brier score dropped from 0.8590 to 0.7147, Log Loss dropped from 1.4798 to 1.1917), ECE still exceeded the strict **0.0800** ceiling gate.
- Production state remained 100% immutable throughout the entire evaluation ($\Delta = 0$ across all 9 tracked production hashes and counts).

Pursuant to Section 29 of the governing mandate, the V2 candidate cohort is classified as **`REJECTED`**. Production V1 remains active and completely untouched.

---

## 2. Governed Promotion Gate Matrix

| Gate | Criterion | V1 Incumbent | V2 Candidate | Delta | 95% Confidence Interval | p-value | Status |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Macro F1 Improvement** | $\Delta \text{Macro F1} \ge +0.0400$ | 0.2387 | 0.2481 | +0.0094 | `[-0.0313, +0.0479]` | 0.653 | **FAIL** |
| **2. Balanced Accuracy Improvement** | $\Delta \text{BalAcc} \ge +0.0300$ | 0.3509 | 0.3573 | +0.0063 | `[-0.0461, +0.0555]` | 0.759 | **FAIL** |
| **3. Statistical Significance** | Clustered Bootstrap CI strictly $> 0$ | 0.0000 | +0.0094 | +0.0094 | `[-0.0313, +0.0479]` | 0.653 | **FAIL** |
| **4. SELL Recall Threshold** | Candidate SELL Recall $\ge 20.0\%$ | 5.39% | 5.39% | 0.00% | N/A | N/A | **FAIL** |
| **5. Per-Ticker Performance Floor** | Min Ticker Macro F1 $\ge 15.0\%$ | 0.00% | 0.00% | 0.00% | N/A | N/A | **FAIL** |
| **6. Calibration ECE Ceiling** | Candidate ECE $\le 0.0800$ | 0.2882 | 0.1341 | -0.1541 | `[-0.1982, -0.1102]` | 0.000 | **FAIL** |
| **7. Economic BUY Return Preservation** | BUY Mean Return $> \text{Incumbent} - 2.37\%$ | -2.37% | -1.62% | +0.75% | `[-0.14%, +1.72%]` | 0.105 | **PASS** |
| **8. Economic BUY Loss Rate Ceiling** | Candidate BUY Loss Rate $< 60.0\%$ | 80.54% | 73.58% | -6.96% | N/A | N/A | **FAIL** |

**Summary:** 1 PASS / 7 FAIL.

---

## 3. Tier 0 — Integrity & Provenance Verification

All candidate and incumbent models underwent rigorous pre-evaluation integrity verification:

- **Candidate Artifacts Loaded:** 51 / 51 valid candidate model pipelines (`saved_models_v2_candidates/`).
- **Incumbent Artifacts Loaded:** 51 / 51 valid production model pipelines (`saved_models/`).
- **Configuration Hash Verification:** All 51 candidates matched `f5f7aa9045fc2d0a66eb29f8488d7bf0c59cf1dff0c49915225f67399a5ea6f4`.
- **Feature Pipeline Hash Verification:** Both cohorts strictly adhere to canonical 57-feature contract (`f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`).
- **Replay Dataset Integrity:** Verified exact SHA-256 match `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee`.
- **Paired Observation Preservation:** 1,083 / 1,083 rows paired with 0 missing rows across all 51 tickers (100.0% coverage).
- **Mathematical Validity:** 100% of candidate probability vectors sum to 1.0; exactly 3 classes; 0 NaN/Inf values.
- **Production Isolation:** No writes, mutations, or registry changes occurred in production storage.

---

## 4. Aggregate Performance: Raw Argmax vs Production-Gated

The post-EXP-5 adjudication demonstrated that model evaluation depends heavily on whether predictions are taken as raw argmax or evaluated after the production confidence gate (`max(P) >= 0.40`). Both modes were fully evaluated across all 1,083 observations:

| Metric | Incumbent Raw | Candidate Raw | Raw Delta | Incumbent Gated | Candidate Gated | Gated Delta |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Accuracy** | 0.2521 | 0.2733 | +0.0212 | 0.2982 | 0.3001 | +0.0018 |
| **Balanced Accuracy** | 0.3087 | 0.3474 | **+0.0387** | 0.3509 | 0.3573 | +0.0063 |
| **Macro F1** | 0.2369 | 0.2644 | **+0.0275** | 0.2387 | 0.2481 | +0.0094 |
| **BUY Precision** | 0.0937 | 0.1064 | +0.0128 | 0.1131 | 0.1698 | **+0.0567** |
| **BUY Recall** | 0.3524 | 0.4571 | **+0.1048** | 0.2381 | 0.2571 | +0.0190 |
| **BUY F1** | 0.1480 | 0.1727 | +0.0247 | 0.1534 | 0.2045 | **+0.0512** |
| **HOLD Precision** | 0.3043 | 0.3426 | +0.0382 | 0.3367 | 0.3139 | -0.0228 |
| **HOLD Recall** | 0.4438 | 0.4265 | -0.0173 | 0.7608 | 0.7608 | 0.0000 |
| **HOLD F1** | 0.3611 | 0.3800 | +0.0189 | 0.4668 | 0.4444 | -0.0224 |
| **SELL Precision** | 0.4505 | 0.5000 | +0.0495 | 0.4359 | 0.4096 | -0.0263 |
| **SELL Recall** | 0.1300 | 0.1585 | **+0.0285** | 0.0539 | 0.0539 | 0.0000 |
| **SELL F1** | 0.2017 | 0.2407 | **+0.0390** | 0.0959 | 0.0952 | -0.0007 |
| **Log Loss** | 1.4798 | 1.1917 | **-0.2881** | 1.4798 | 1.1917 | **-0.2881** |
| **Brier Score** | 0.8590 | 0.7147 | **-0.1443** | 0.8590 | 0.7147 | **-0.1443** |
| **Expected Calibration Error (ECE)** | 0.2882 | 0.1341 | **-0.1541** | 0.2882 | 0.1341 | **-0.1541** |
| **Mean Confidence** | 0.5468 | 0.4074 | -0.1394 | 0.5468 | 0.4074 | -0.1394 |
| **Prediction Entropy** | 0.9344 | 1.0654 | +0.1310 | 0.9344 | 1.0654 | +0.1310 |
| **% BUY Predicted** | 36.47% | 41.64% | +5.17% | 20.41% | 14.68% | -5.72% |
| **% HOLD Predicted** | 46.72% | 39.89% | -6.83% | 72.39% | 77.65% | +5.26% |
| **% SELL Predicted** | 16.81% | 18.47% | +1.66% | 7.20% | 7.66% | +0.46% |

### Key Forensic Insight on Gating Sensitivity
Under **Raw Argmax**, the candidate model displays noticeable improvements:
- Macro F1 is up +0.0275.
- Balanced Accuracy is up +0.0387 (which would have passed the +0.03 threshold).
- SELL F1 is up +0.0390 (SELL recall increases from 13.00% to 15.85%).
- Log Loss drops by -0.2881 and ECE drops by -0.1541.

However, because the candidate model is well-calibrated (temperature scaled), its probabilities are far more moderate: **Mean confidence is 0.4074** (vs Incumbent's overconfident 0.5468). Consequently, when subjected to the production **0.40 confidence gate**, candidate directional predictions frequently fall slightly below 0.40 and are collapsed into **HOLD**.
As a result:
- Candidate HOLD rate under gating surges to **77.65%**.
- Candidate SELL recall collapses from 15.85% (raw) down to **5.39%** (gated).
- The gated Macro F1 delta contracts from +0.0275 down to just **+0.0094**.

---

## 5. Clustered Bootstrap & Paired Significance

To prevent treating repeated daily observations of the same ticker as independent, paired clustered bootstrap resampling was conducted clustering by ticker (51 clusters, 2,000 resamples):

| Metric | Evaluation Mode | Incumbent | Candidate | Point Delta | 95% Bootstrap CI | p-value | Statistically Significant |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Macro F1** | Production Gated (0.40) | 0.2387 | 0.2481 | +0.0094 | `[-0.0313, +0.0479]` | 0.653 | No |
| **Macro F1** | Raw Argmax | 0.2369 | 0.2644 | +0.0275 | `[-0.0084, +0.0631]` | 0.136 | No |
| **Balanced Accuracy** | Production Gated (0.40) | 0.3509 | 0.3573 | +0.0063 | `[-0.0461, +0.0555]` | 0.759 | No |
| **Balanced Accuracy** | Raw Argmax | 0.3087 | 0.3474 | +0.0387 | `[-0.0062, +0.0833]` | 0.089 | No |
| **Accuracy** | Production Gated (0.40) | 0.2982 | 0.3001 | +0.0018 | `[-0.0284, +0.0310]` | 0.885 | No |
| **Accuracy** | Raw Argmax | 0.2521 | 0.2733 | +0.0212 | `[-0.0187, +0.0617]` | 0.312 | No |
| **BUY F1** | Production Gated (0.40) | 0.1534 | 0.2045 | +0.0512 | `[-0.0487, +0.1458]` | 0.302 | No |
| **BUY F1** | Raw Argmax | 0.1480 | 0.1727 | +0.0247 | `[-0.0182, +0.0640]` | 0.247 | No |
| **SELL F1** | Production Gated (0.40) | 0.0959 | 0.0952 | -0.0007 | `[-0.0524, +0.0483]` | 0.976 | No |
| **SELL F1** | Raw Argmax | 0.2017 | 0.2407 | +0.0390 | `[-0.0320, +0.1110]` | 0.314 | No |
| **BUY Mean Return** | Production Gated (0.40) | -0.0237 | -0.0162 | +0.0075 | `[-0.0014, +0.0172]` | 0.105 | No |
| **ECE** | Calibration Metric | 0.2882 | 0.1341 | -0.1541 | `[-0.1982, -0.1102]` | **0.000** | **Yes (Improved)** |

### Paired McNemar Test
- **Production Gated:** Both correct: 246, Incumbent only correct: 77, Candidate only correct: 79, Both incorrect: 681.  
  McNemar $\chi^2 = 0.0064$, $p = 0.9362$ (No statistically significant difference between incumbent and candidate).
- **Raw Argmax:** Both correct: 175, Incumbent only correct: 98, Candidate only correct: 121, Both incorrect: 689.  
  McNemar $\chi^2 = 2.2100$, $p = 0.1371$ (Candidate has 23 more correct predictions, but not statistically significant at $\alpha = 0.05$).

---

## 6. Economic Performance Analysis

The evaluation period was a severe market downturn (average forward return across all observations was -2.24%, median -2.50%).

| Segment | Incumbent Count | Candidate Count | Incumbent Mean Return | Candidate Mean Return | Delta Mean Return | Incumbent Loss Rate | Candidate Loss Rate | Delta Loss Rate |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **BUY Recommendations** | 221 | 159 | -2.37% | -1.62% | **+0.75%** | 80.54% | 73.58% | **-6.96%** |
| **SELL Recommendations** | 78 | 83 | -1.30% | -1.31% | -0.01% | 33.33% | 37.35% | +4.02% |

### Economic Assessment
- **BUY Capital Protection:** The candidate produced 62 fewer BUY recommendations during the downturn (159 vs 221), cutting erroneous long exposure by 28%.
- **BUY Loss Rate:** Although improved by 6.96% (73.58% vs 80.54%), the candidate still incurred losses on 73.58% of its BUY calls during the bear market, failing Gate 8 ($< 60\%$).
- **BUY Mean Return:** Candidate BUY recommendations lost -1.62% on average, beating the incumbent's -2.37% by +0.75%, satisfying Gate 7.

---

## 7. Market Regime Analysis

The 1,083 replay observations across 23 trading sessions were partitioned into three distinct market regimes based on realized 5-day market returns:

| Regime | Obs | Realized Distribution (SELL / HOLD / BUY) | Incumbent Acc | Candidate Acc | Delta Acc | Incumbent Macro F1 | Candidate Macro F1 | Delta Macro F1 | Incumbent BUY Rate | Candidate BUY Rate | Incumbent BUY Return | Candidate BUY Return |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Consolidation / Flat** ($\ge -1.5\%$) | 264 | 39.0% / 44.3% / 16.7% | 43.56% | 43.94% | +0.38% | 0.3560 | 0.3538 | -0.0022 | 18.18% | 9.47% | -0.20% | **+1.39%** |
| **Moderate Decline** ($-3.0\%$ to $-1.5\%$) | 573 | 59.2% / 32.5% / 8.4% | 29.14% | 29.14% | 0.00% | 0.2193 | 0.2322 | +0.0129 | 20.42% | 13.96% | -2.55% | -1.42% |
| **Severe Correction** ($< -3.0\%$) | 246 | 76.8% / 17.9% / 5.3% | 16.67% | 17.07% | +0.41% | 0.1510 | 0.1619 | +0.0109 | 22.76% | 21.95% | -3.85% | -3.30% |

### Regime Diagnostics
1. In the **Severe Correction** regime, 76.8% of realized returns were SELL. Neither incumbent nor candidate was able to capture this regime: Incumbent SELL recall was only 2.65%, and Candidate SELL recall was only 3.17%. Both models suffered severely from directional paralysis under the 0.40 confidence gate.
2. In the **Consolidation** regime, candidate selectivity was markedly superior: Candidate BUY rate was 9.47% with an average forward return of **+1.39%** (vs Incumbent BUY rate of 18.18% with forward return of -0.20%).

---

## 8. Confidence-Gating Forensics & Transition Dynamics

To understand the exact mechanism behind the 315 prediction changes between V1 and V2, transitions were analyzed:

| Transition | Count | Share (%) | Candidate Acc | Incumbent Acc | Net Acc Delta | Mean Incumbent Conf | Mean Candidate Conf | Realized Return | Forensic Interpretation |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **HOLD $\rightarrow$ HOLD** | 658 | 60.76% | 33.13% | 33.13% | 0.00% | 52.12% | 38.65% | -2.44% | Unchanged conservative baseline |
| **BUY $\rightarrow$ HOLD** | 143 | 13.20% | 23.08% | 4.90% | **+18.18%** | 60.37% | 38.61% | -2.78% | **Major Candidate Win**: Extinguished bad V1 longs in a falling market |
| **HOLD $\rightarrow$ BUY** | 83 | 7.66% | 12.05% | 37.35% | **-25.30%** | 50.24% | 47.01% | -1.54% | **Candidate Error**: Premature dip-buying during downward momentum |
| **BUY $\rightarrow$ BUY** | 74 | 6.83% | 22.97% | 22.97% | 0.00% | 68.31% | 48.47% | -1.68% | Persistent long convictions |
| **HOLD $\rightarrow$ SELL** | 43 | 3.97% | 48.84% | 34.88% | **+13.95%** | 46.93% | 44.32% | -1.57% | **Candidate Win**: Successfully triggered short signals |
| **SELL $\rightarrow$ HOLD** | 40 | 3.69% | 32.50% | 55.00% | **-22.50%** | 58.15% | 38.77% | -1.42% | **Candidate Loss**: Abandoned correct V1 SELL signals due to gate |
| **SELL $\rightarrow$ SELL** | 36 | 3.32% | 30.56% | 30.56% | 0.00% | 66.93% | 54.43% | -1.11% | Persistent short convictions |
| **BUY $\rightarrow$ SELL** | 4 | 0.37% | 50.00% | 25.00% | **+25.00%** | 48.23% | 42.45% | -0.31% | Extreme 180-degree reversal (candidate correct) |
| **SELL $\rightarrow$ BUY** | 2 | 0.18% | 0.00% | 50.00% | **-50.00%** | 58.80% | 45.80% | -2.50% | Extreme 180-degree reversal (candidate incorrect) |

### Transition Summary
- Total predictions changed: **315 / 1,083 (29.09%)**.
- Unchanged predictions: **768 / 1,083 (70.91%)**.
- In 143 cases (`BUY -> HOLD`), the candidate correctly withdrew from erroneous incumbent BUY calls, boosting accuracy on those rows by +18.18%.
- However, in 83 cases (`HOLD -> BUY`), the candidate stepped in to BUY falling stocks, suffering a 25.30% accuracy regression.
- The net effect of these opposing dynamics was almost flat: Candidate was correct on 79 changed rows where incumbent was wrong, while incumbent was correct on 77 changed rows where candidate was wrong (+2 net correct rows).

---

## 9. Limited-Evidence Tickers Audit

The three tickers with truncated PCR history (`ETERNAL.NS`, `JIOFIN.NS`, `MAXHEALTH.NS`) trained under `POLICY_A` were isolated and evaluated:

| Ticker | Evidence Level | Paired Rows | Incumbent Macro F1 | Candidate Macro F1 | Delta Macro F1 | Incumbent Acc | Candidate Acc | Delta Acc | Incumbent ECE | Candidate ECE | Delta ECE | Raw Change Rate | Gated Change Rate |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **ETERNAL.NS** | LIMITED | 22 | 0.4405 | 0.3718 | **-0.0687** | 0.5455 | 0.4545 | -0.0909 | 0.1852 | 0.2016 | +0.0164 | 13.64% | 13.64% |
| **JIOFIN.NS** | LIMITED | 22 | 0.1852 | 0.1852 | **0.0000** | 0.2273 | 0.2273 | 0.0000 | 0.2929 | 0.3076 | +0.0147 | 45.45% | **0.00%** |
| **MAXHEALTH.NS** | LIMITED | 22 | 0.4972 | 0.5417 | **+0.0445** | 0.5000 | 0.5455 | +0.0455 | 0.1896 | 0.1973 | +0.0077 | 22.73% | 40.91% |

### Findings for Limited-Evidence Tickers
1. **MAXHEALTH.NS** showed healthy improvements: Macro F1 rose from 0.4972 to 0.5417 (+0.0445), Balanced Accuracy rose +0.1095, BUY F1 reached 0.6250, and SELL F1 reached 0.7143.
2. **JIOFIN.NS** exhibited extreme gate suppression: While 45.45% of its raw argmax predictions shifted, 100% of its gated predictions remained HOLD. Net delta on gated Macro F1 was exactly 0.0000.
3. **ETERNAL.NS** experienced performance degradation: Macro F1 dropped by -0.0687 (0.3718 vs 0.4405) and accuracy fell from 54.55% to 45.45%.
4. **Calibration stability:** All three limited-evidence tickers experienced slight ECE degradation (+0.0077 to +0.0164), indicating that limited historical samples impede precise probability calibration.

---

## 10. High-Sensitivity Ticker Forensic Analysis

Special focus was directed at previously sensitive tickers (`TCS.NS`, `INFY.NS`, `TECHM.NS`) and tickers exhibiting large performance swings ($\Delta \text{Macro F1} \le -0.05$ or Gated Change Rate $\ge 20\%$):

### 1. IT Sector Cohort
- **TCS.NS (Strong Improvement):**
  - Incumbent Macro F1: 0.1867 $\rightarrow$ Candidate Macro F1: **0.2785 (+0.0918)**
  - Incumbent SELL F1: 0.0000 $\rightarrow$ Candidate SELL F1: **0.3810 (+0.3810)**
  - Raw prediction change rate: 81.82%, Gated change rate: 40.91%
  - Candidate successfully avoided incumbent's persistent bad BUY recommendations (-5.49% return) and generated profitable SELL signals.
- **TECHM.NS (Improvement):**
  - Incumbent Macro F1: 0.2083 $\rightarrow$ Candidate Macro F1: **0.2711 (+0.0628)**
  - Candidate SELL F1: 0.3333 (vs 0.0000 Incumbent). Gated change rate: 31.82%.
- **INFY.NS (Zero Gated Change):**
  - Incumbent Macro F1: 0.3846 $\rightarrow$ Candidate Macro F1: 0.3846 (0.0000 Delta).
  - Both models produced identical gated predictions (0.0% change rate).

### 2. Tickers with Significant Regressions ($\Delta \text{Macro F1} \le -0.05$)
The audit identified 8 tickers that experienced severe regressions under V2:
- **DRREDDY.NS:** Macro F1 dropped from 0.4611 to 0.1917 (**-0.2694**). Candidate lost both BUY and SELL capability.
- **BEL.NS:** Macro F1 dropped from 0.3030 to 0.0741 (**-0.2290**). Accuracy plummeted from 43.48% to 8.70% (-34.78%).
- **ICICIBANK.NS:** Macro F1 dropped from 0.3373 to 0.1235 (**-0.2138**).
- **BHARTIARTL.NS:** Macro F1 dropped from 0.2953 to 0.1379 (**-0.1573**).
- **POWERGRID.NS:** Macro F1 dropped from 0.3385 to 0.2222 (**-0.1162**).
- **SBIN.NS:** Macro F1 dropped from 0.1852 to 0.0870 (**-0.0982**).
- **APOLLOHOSP.NS:** Macro F1 dropped from 0.2667 to 0.1839 (**-0.0828**).
- **ETERNAL.NS:** Macro F1 dropped from 0.4405 to 0.3718 (**-0.0687**).
- **AXISBANK.NS:** Macro F1 dropped from 0.3056 to 0.2407 (**-0.0648**).

These severe per-ticker regressions demonstrate that the candidate models introduce sharp dispersion across individual tickers, failing Gate 5 (per-ticker floor).

---

## 11. Change-Concentration Analysis

Prediction changes are unevenly distributed across the universe:
- **Zero Gated Changes (11 tickers, 21.6% of universe):** `BAJAJ-AUTO.NS`, `HDFCBANK.NS`, `HDFCLIFE.NS`, `MARUTI.NS`, `JIOFIN.NS`, `JSWSTEEL.NS`, `INFY.NS`, `SHRIRAMFIN.NS`, `NTPC.NS`, `ONGC.NS`, `RELIANCE.NS`.  
  *Observation:* For these 11 tickers, candidate predictions are 100% identical to incumbent predictions under the production gate.
- **High Gated Changes ($> 50\%$ changed, 9 tickers, 17.6% of universe):** `LT.NS` (72.73%), `TRENT.NS` (68.18%), `BEL.NS` (65.22%), `KOTAKBANK.NS` (61.90%), `TITAN.NS` (59.09%), `M&M.NS` (54.55%), `ICICIBANK.NS` (50.00%), `HINDUNILVR.NS` (50.00%), `INDIGO.NS` (50.00%).
- **Moderate Changes ($20\%$ to $50\%$, 24 tickers, 47.1% of universe).**
- **Low Changes ($< 20\%$, 7 tickers, 13.7% of universe).**

---

## 12. Explicit Answers to Section 33 Requirements

1. **Did all 51 candidates pass integrity validation?**  
   **YES.** All 51 candidates loaded successfully, matched configuration and feature hashes, produced valid 3-class probability distributions, and passed all Tier 0 integrity checks.
2. **How many paired replay observations were available?**  
   **1,083 paired observations** (exactly matching the full frozen replay dataset).
3. **Were all 51 tickers evaluated?**  
   **YES.** All 51 tickers in `PROJECT_UNIVERSE_V1` were evaluated with 100% paired row coverage.
4. **How does V2 compare with V1 on Macro F1?**  
   - Production Gated: **0.2481 vs 0.2387 (+0.0094, +3.92%)**.
   - Raw Argmax: **0.2644 vs 0.2369 (+0.0275, +11.61%)**.
5. **How does V2 compare on Balanced Accuracy?**  
   - Production Gated: **0.3573 vs 0.3509 (+0.0063, +1.81%)**.
   - Raw Argmax: **0.3474 vs 0.3087 (+0.0387, +12.54%)**.
6. **How does V2 compare on Accuracy?**  
   - Production Gated: **0.3001 vs 0.2982 (+0.0018, +0.62%)**.
   - Raw Argmax: **0.2733 vs 0.2521 (+0.0212, +8.41%)**.
7. **How does V2 compare on BUY F1?**  
   - Production Gated: **0.2045 vs 0.1534 (+0.0512, +33.36%)**.
   - Raw Argmax: **0.1727 vs 0.1480 (+0.0247, +16.69%)**.
8. **How does V2 compare on SELL F1?**  
   - Production Gated: **0.0952 vs 0.0959 (-0.0007, -0.70%)**.
   - Raw Argmax: **0.2407 vs 0.2017 (+0.0390, +19.34%)**.
9. **How does V2 compare economically?**  
   - Candidate reduced bad BUY recommendations from 221 to 159.
   - BUY mean return improved from -2.37% to -1.62% (+0.75%).
   - BUY loss rate improved from 80.54% to 73.58% (-6.96%).
10. **How does V2 compare on ECE/Brier/LogLoss?**  
    - ECE: **0.1341 vs 0.2882 (-0.1541, 53.5% reduction in calibration error)**.
    - Brier Score: **0.7147 vs 0.8590 (-0.1443, 16.8% reduction)**.
    - Log Loss: **1.1917 vs 1.4798 (-0.2881, 19.5% reduction)**.
11. **What happens under raw argmax?**  
    Candidate improves more markedly across all metrics ($\Delta \text{Macro F1} = +0.0275$, $\Delta \text{BalAcc} = +0.0387$, $\Delta \text{SELL F1} = +0.0390$), showing that underlying candidate score discrimination is superior to V1.
12. **What happens under the frozen 0.40 confidence gate?**  
    Because candidate probabilities are calibrated (mean confidence 0.4074 vs 0.5468), candidate predictions are heavily damped into HOLD (77.65%), suppressing SELL recall to 5.39% and flattening Macro F1 improvement to +0.0094.
13. **How many predictions changed?**  
    - Gated mode: **315 out of 1,083 (29.09%)**.
    - Raw mode: **439 out of 1,083 (40.54%)**.
14. **Are changes concentrated in particular tickers?**  
    **YES.** 11 tickers had 0% gated prediction changes, while 9 tickers had $> 50\%$ changed predictions.
15. **What happens during bearish regimes?**  
    In severe corrections, both models fail to generate short signals due to the confidence gate (SELL recall $\approx 3\%$). However, the candidate protects capital better by suppressing long exposure (BUY count reduced from 221 to 159).
16. **What happens for ETERNAL/JIOFIN/MAXHEALTH?**  
    - MAXHEALTH.NS improved (+0.0445 Macro F1).
    - JIOFIN.NS was completely suppressed into HOLD by the gate (0.0000 delta).
    - ETERNAL.NS regressed materially (-0.0687 Macro F1).
    - All three showed slight ECE degradation.
17. **Do the clustered bootstrap intervals support superiority?**  
    **NO.** 95% CI for gated Macro F1 is `[-0.0313, +0.0479]` with $p = 0.653$, which comfortably spans zero.
18. **Which promotion gates pass?**  
    **Gate 7: Economic BUY Return Preservation** (PASS).
19. **Which promotion gates fail?**  
    **Gates 1, 2, 3, 4, 5, 6, and 8** (7 FAILS).
20. **Did production remain completely unchanged?**  
    **YES.** Absolute zero delta across all 9 production state tracking metrics ($\Delta = 0$).
21. **What is the final governance verdict?**  
    **`REJECTED`**.

---

## 13. Production Integrity Audit

Production state was audited before and immediately after evaluation execution:

```json
{
  "all_deltas_zero": true,
  "production_integrity_preserved": true,
  "comparison": {
    "model_registry_total": { "before": 303, "after": 303, "delta": 0 },
    "model_registry_active": { "before": 51, "after": 51, "delta": 0 },
    "prediction_history_total": { "before": 1691, "after": 1691, "delta": 0 },
    "prediction_history_evaluated": { "before": 1083, "after": 1083, "delta": 0 },
    "prediction_history_pending": { "before": 604, "after": 604, "delta": 0 },
    "saved_models_file_count": { "before": 759, "after": 759, "delta": 0 },
    "saved_models_sha256": {
      "before": "ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b",
      "after": "ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b",
      "delta": 0
    },
    "feature_pipeline_hash": {
      "before": "f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862",
      "after": "f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862",
      "delta": 0
    },
    "frozen_replay_sha256": {
      "before": "23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee",
      "after": "23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee",
      "delta": 0
    },
    "candidate_model_registry_total": { "before": 51, "after": 51, "delta": 0 }
  }
}
```

---

## 14. Final Governance Conclusion

Phase 6.5 strictly obeyed the governing principles:
- No goalposts were moved.
- No gates were rewritten.
- No candidates were altered or optimized against the replay dataset.
- Candidate models were evaluated exactly as built.

The evidence is definitive:
While V2 candidates exhibit clear statistical and calibration advancements in their raw probabilistic output (reducing Log Loss, Brier score, and ECE while raising raw Balanced Accuracy and raw F1), the interaction between properly calibrated probabilities and the frozen 0.40 production confidence gate suppresses candidate directional conviction during severe market corrections. Under the frozen challenger gates, the V2 candidate cohort fails 7 out of 8 required criteria and fails to demonstrate statistically significant improvement over V1 ($p = 0.653$).

Pursuant to Section 29, the governing verdict is:
```text
============================================================
                   FINAL VERDICT: REJECTED
============================================================
```

All 51 candidate models remain safely isolated in `saved_models_v2_candidates/` as an archived experimental cohort. Production V1 remains active, unmodified, and authoritative. Phase 6.5 is complete and halted.
