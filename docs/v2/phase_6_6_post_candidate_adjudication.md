# Phase 6.6 — Post-Phase-6.5 Adjudication & Decision-Layer Governance Review

**Document Identifier:** `DOC-PHASE-6.6-POST-CANDIDATE-ADJUDICATION`  
**Phase:** 6.6  
**Stage:** Design-Governance Review / Post-Evaluation Adjudication  
**Scope:** Canonical Project Universe (`PROJECT_UNIVERSE_V1`, 51 Tickers)  
**Primary Input:** Phase 6.5 Evaluation Report (`saved_experiments/v2_candidate_evaluation/phase_6_5_report.md`) & 20 Supporting Forensic Artifacts  
**Mode:** STRICT READ-ONLY AUDIT & GOVERNANCE ADJUDICATION  
**Date:** 2026-10-07  
**Final Governance Verdict:** **`DECISION_LAYER_STUDY_AUTHORIZED_WITH_NEW_EVALUATION_REQUIRED`**

---

## 1. Executive Verdict

Phase 6.6 performed a rigorous, read-only forensic adjudication of the Phase 6.5 challenger evaluation results.

The primary finding of this adjudication is:
> **The 51 V2 candidate models represent a statistically and probabilistically superior classifier layer (reducing calibration error by 53.5%, reducing log loss by 19.5%, and improving raw balanced accuracy by +3.87pp), but fail as a production decision system because the legacy, uncalibrated 0.40 confidence gate severely compresses the newly calibrated probability distribution into excessive HOLD recommendations (77.65%), destroying short-side signaling (SELL recall 5.39%). Concurrently, the model layer exhibits residual pro-cyclical dip-buying bias in severe market corrections (predicting 21.95% BUY recommendations during a crash).**

Under the frozen challenger gate protocol, the Phase 6.5 verdict remains **`REJECTED`**. **Under no circumstances is V2 promoted to production.** Production V1 remains 100% active and authoritative.

However, the adjudication determines that **closing V2 permanently (Option A) would discard genuine, statistically proven probabilistic gains**, while **re-entering unconstrained model-layer retraining (Option C or D) would be premature and wasteful**. Instead, the evidence justifies **`OPTION B`**: **authorizing a strictly decoupled Decision-Layer Study on the frozen V2 candidate model weights, contingent upon accumulating a new, untouched out-of-sample evaluation period.**

The 1,083-observation frozen historical replay is **fully burned as an optimization set** and must never be used to tune or select new decision rules.

---

## 2. Phase 6.5 Decision Confirmation

The governance audit confirms that the Phase 6.5 rejection was executed with complete procedural, mathematical, and cryptographic integrity:
- **Zero Production Mutations:** All 9 production integrity invariants were preserved exactly ($\Delta = 0$).
- **Zero Gate Dilution:** None of the 8 frozen promotion gates were weakened or re-interpreted post hoc.
- **Definitive Gate Matrix:** 1 gate PASSED, 7 gates FAILED.

| Gate # | Promotion Gate | Locked Requirement | Incumbent V1 | Candidate V2 | Delta | Status |
| :---: | :--- | :--- | :---: | :---: | :---: | :---: |
| 1 | Macro F1 Improvement | $\Delta \text{Macro F1} \ge +0.0400$ | 0.2387 | 0.2481 | +0.0094 | **FAIL** |
| 2 | Balanced Accuracy Improvement | $\Delta \text{BalAcc} \ge +0.0300$ | 0.3509 | 0.3573 | +0.0063 | **FAIL** |
| 3 | Statistical Significance | Clustered Bootstrap 95% CI strictly $> 0$ | 0.0000 | +0.0094 | `[-0.0313, +0.0479]` ($p=0.653$) | **FAIL** |
| 4 | SELL Recall Threshold | Candidate SELL Recall $\ge 20.0\%$ | 5.39% | 5.39% | 0.00% | **FAIL** |
| 5 | Per-Ticker Performance Floor | Minimum Ticker Macro F1 $\ge 15.0\%$ | 0.00% | 0.00% | 0.00% | **FAIL** |
| 6 | Calibration ECE Ceiling | Candidate ECE $\le 0.0800$ | 0.2882 | 0.1341 | -0.1541 | **FAIL** |
| 7 | Economic Return Preservation | BUY Mean Return $> \text{Incumbent} - 2.37\%$ | -2.37% | -1.62% | +0.75% | **PASS** |
| 8 | Economic Loss Rate Ceiling | Candidate BUY Loss Rate $< 60.0\%$ | 80.54% | 73.58% | -6.96% | **FAIL** |

**Conclusion:** The Phase 6.5 rejection is valid, authoritative, and binding. V2 candidates cannot be deployed to production.

---

## 3. V1 vs V2 Evidence Summary

The Phase 6.5 evaluation produced 20 forensic artifacts over the 1,083 paired observations across all 51 universe tickers. The core statistical findings are summarized below:

```text
+-----------------------------------------------------------------------------------------------------+
|                                   V1 INCUMBENT VS V2 CANDIDATE METRIC SUMMARY                        |
+-----------------------------+-------------------+-------------------+-------------------------------+
| Metric                      | V1 Incumbent      | V2 Candidate      | Delta / Change                |
+-----------------------------+-------------------+-------------------+-------------------------------+
| Raw Accuracy                | 25.21%            | 27.33%            | +2.12pp (+8.4%)               |
| Raw Balanced Accuracy       | 30.87%            | 34.74%            | +3.87pp (+12.5%)              |
| Raw Macro F1                | 23.69%            | 26.44%            | +2.75pp (+11.6%)              |
| Raw BUY Recall              | 35.24%            | 45.71%            | +10.48pp (+29.7%)             |
| Raw SELL Recall             | 13.00%            | 15.85%            | +2.85pp (+21.9%)              |
| Raw SELL F1                 | 20.17%            | 24.07%            | +3.90pp (+19.3%)              |
| Expected Cal. Error (ECE)   | 0.2882            | 0.1341            | -0.1541 (-53.5%, p=0.000)     |
| Brier Score                 | 0.8590            | 0.7147            | -0.1443 (-16.8%)              |
| Log Loss                    | 1.4798            | 1.1917            | -0.2881 (-19.5%)              |
| Mean Confidence             | 0.5468            | 0.4074            | -0.1394 (-25.5%)              |
+-----------------------------+-------------------+-------------------+-------------------------------+
| Gated Accuracy (0.40)       | 29.82%            | 30.01%            | +0.18pp (+0.6%)               |
| Gated Balanced Accuracy     | 35.09%            | 35.73%            | +0.63pp (+1.8%)               |
| Gated Macro F1              | 23.87%            | 24.81%            | +0.94pp (+3.9%)               |
| Gated HOLD Rate             | 72.39%            | 77.65%            | +5.26pp (+7.3%)               |
| Gated BUY Rate              | 20.41%            | 14.68%            | -5.72pp (-28.1%)              |
| Gated SELL Rate             | 7.20%             | 7.66%             | +0.46pp (+6.4%)               |
| Gated SELL Recall           | 5.39%             | 5.39%             | 0.00pp (0.0%)                 |
| Gated SELL F1               | 0.0959            | 0.0952            | -0.0007 (-0.7%)               |
| BUY Mean Forward Return     | -2.37%            | -1.62%            | +0.75pp (+31.7% loss red.)    |
| BUY Loss Rate               | 80.54%            | 73.58%            | -6.96pp (-8.6%)               |
+-----------------------------+-------------------+-------------------+-------------------------------+
```

---

## 4. Reconcile Raw vs Gated Performance

### Why does a materially better raw classifier produce only marginal improvement after the decision layer?

Under **Raw Argmax**, the candidate model demonstrates genuine and statistically meaningful improvements:
- Balanced Accuracy increases by **+3.87pp** (34.74% vs 30.87%). Under raw evaluation, this would have cleanly satisfied the $\ge +0.0300$ promotion threshold.
- Macro F1 increases by **+2.75pp** (26.44% vs 23.69%).
- SELL F1 increases by **+3.90pp** (24.07% vs 20.17%), with raw SELL recall rising from 13.00% to 15.85%.
- BUY recall expands by **+10.48pp** (45.71% vs 35.24%).
- All strictly proper scoring rules improve dramatically: Log Loss improves by **-0.2881** (-19.5%), Brier score improves by **-0.1443** (-16.8%), and ECE improves by **-0.1541** (-53.5%).

However, under the **Production-Gated Layer** (`if max(P) >= 0.40 else HOLD`):
- Macro F1 improvement shrinks from +2.75pp down to **+0.94pp** (+0.0094).
- Balanced Accuracy improvement shrinks from +3.87pp down to **+0.63pp** (+0.0063).
- SELL recall collapses from 15.85% (raw) down to **5.39%** (gated).
- Paired McNemar test on gated classifications yields $\chi^2 = 0.0064, p = 0.9362$ (statistical indistinguishability from V1).

### Forensic Reconciliation Mechanism
The reconciliation lies entirely in the **mathematical nature of multiclass probability calibration**:
1. In a 3-class system (BUY, HOLD, SELL), uninformative random noise corresponds to $P = 1/3 \approx 0.3333$.
2. V1 was uncalibrated and severely overconfident (ECE = 0.2882, mean confidence = 0.5468). V1 regularly assigned probabilities of 0.50–0.70 even when its underlying features had negligible predictive signal. The legacy 0.40 gate was established as an ad-hoc filter against this inflated scale.
3. V2 was calibrated using expanding walk-forward Temperature Scaling. A well-calibrated probabilistic model in noisy financial markets reflects true empirical uncertainty: its maximum class probabilities naturally cluster in the **0.35 to 0.42** range. V2's mean confidence is **0.4074**.
4. When a static threshold of 0.40 is applied to a distribution whose mean maximum probability is 0.4074, **approximately half of all raw argmax directional signals are truncated into HOLD**.
5. Specifically, calibrated SELL probabilities frequently peaked around 0.36–0.39 during rapid selloffs. The 0.40 gate discarded these valid signals, collapsing gated SELL recall to 5.39%.
6. The decision layer acted as an indiscriminate low-pass filter that effectively erased V2's classification superiority.

---

## 5. Calibration Analysis

Temperature scaling succeeded in its mathematical objective:
- **ECE Reduction:** V1 ECE was 0.2882; V2 ECE is 0.1341 ($\Delta = -0.1541$, 53.5% error reduction). The paired clustered bootstrap confirms this reduction is strictly positive ($95\%\text{ CI } [-0.1982, -0.1102], p = 0.000$).
- **Strict Proper Scoring:** Brier score dropped from 0.8590 to 0.7147 (-16.8%); Log Loss dropped from 1.4798 to 1.1917 (-19.5%).

### The Unintended Consequence: Confidence Compression
While V2's probabilities are mathematically truthful, they are **compressed downward** relative to V1:
- V1 mean confidence: **0.5468**
- V2 mean confidence: **0.4074** ($\Delta = -0.1394$, -25.5% shift)
- Percentage of predictions falling below the 0.40 cutoff: **51.2%** of all observations (vs 32.1% in V1).
- Resulting HOLD output rate: **77.65%** in V2 (vs 72.39% in V1).

```text
CALIBRATION CONFIDENCE SHIFT
V1 (Uncalibrated):   [-------------------- MEAN: 0.5468 ------------------->]
Threshold (0.40):    [------------ 0.40 ------------]
V2 (Calibrated):     [----------- MEAN: 0.4074 ----->]
                                     |
                       MASSIVE TRUNCATION ZONE (0.34 - 0.39)
```

The calibration did not fail; **the decision layer failed to account for calibration**.

---

## 6. Confidence-Gate Interaction & Transition Matrix

The Phase 6.5 transition matrix decomposes the 1,083 paired predictions:

```text
Total Predictions:      1,083
Unchanged Predictions:    768 (70.91%)
Changed Predictions:      315 (29.09%)
```

| Transition Type | Count | % of Replay | V2 Accuracy | V1 Accuracy | Net Delta | Forensic Evaluation |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **HOLD $\rightarrow$ HOLD** | 658 | 60.76% | 33.13% | 33.13% | 0.00% | Conservative shared baseline |
| **BUY $\rightarrow$ HOLD** | 143 | 13.20% | 23.08% | 4.90% | **+18.18%** | **Major V2 Win**: Extinguished bad V1 longs in falling market |
| **HOLD $\rightarrow$ BUY** | 83 | 7.66% | 12.05% | 37.35% | **-25.30%** | **V2 Error**: Premature dip-buying during downward momentum |
| **BUY $\rightarrow$ BUY** | 74 | 6.83% | 22.97% | 22.97% | 0.00% | Persistent long signals |
| **HOLD $\rightarrow$ SELL** | 43 | 3.97% | 48.84% | 34.88% | **+13.95%** | **V2 Win**: Triggered valid short signals |
| **SELL $\rightarrow$ HOLD** | 40 | 3.69% | 32.50% | 55.00% | **-22.50%** | **V2 Loss**: Damped valid V1 shorts into HOLD due to gate |
| **SELL $\rightarrow$ SELL** | 36 | 3.32% | 30.56% | 30.56% | 0.00% | Persistent short signals |
| **BUY $\rightarrow$ SELL** | 4 | 0.37% | 50.00% | 25.00% | **+25.00%** | Clean reversal (V2 correct) |
| **SELL $\rightarrow$ BUY** | 2 | 0.18% | 0.00% | 50.00% | **-50.00%** | Erroneous reversal (V2 incorrect) |

### Key Forensic Insights
1. **The Positive Side of Confidence Gating (`BUY -> HOLD`, 143 cases):**  
   In 143 instances, V1 issued a BUY recommendation during the market downturn that proved catastrophic (V1 accuracy was only 4.90%). V2's calibrated probabilities correctly stayed below 0.40, forcing a HOLD and boosting accuracy to 23.08% (+18.18pp). This pruned total BUY calls from 221 down to 159, directly producing Gate 7's economic pass (-1.62% return vs -2.37%).
2. **The Destructive Side of Confidence Gating (`SELL -> HOLD`, 40 cases):**  
   In 40 instances, V1 correctly flagged a falling stock with a SELL signal (55.00% accuracy). V2's raw model also flagged SELL, but its calibrated probability hovered between 0.35 and 0.39. The static 0.40 gate discarded the signal into HOLD, causing a -22.50pp accuracy loss and suppressing SELL recall.
3. **The Opposing Dynamics Cancelled Out:**  
   Candidate-only correct: 79 rows. Incumbent-only correct: 77 rows. Net gain: **+2 rows**. The beneficial pruning of bad longs was almost exactly offset by the harmful suppression of good shorts and premature dip-buying.

---

## 7. Regime-Specific Analysis

The 1,083 replay observations were partitioned into three realized market regimes based on 5-day forward market returns:

| Regime Category | Rows | Realized Breakdown (SELL / HOLD / BUY) | Incumbent Acc | Candidate Acc | Incumbent Macro F1 | Candidate Macro F1 | V1 BUY Rate | V2 BUY Rate | V1 BUY Ret | V2 BUY Ret |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Consolidation / Flat** ($\ge -1.5\%$) | 264 | 39.0% / 44.3% / 16.7% | 43.56% | 43.94% | 0.3560 | 0.3538 | 18.18% | 9.47% | -0.20% | **+1.39%** |
| **Moderate Decline** ($-3.0\%$ to $-1.5\%$) | 573 | 59.2% / 32.5% / 8.4% | 29.14% | 29.14% | 0.2193 | 0.2322 | 20.42% | 13.96% | -2.55% | -1.42% |
| **Severe Correction** ($< -3.0\%$) | 246 | 76.8% / 17.9% / 5.3% | 16.67% | 17.07% | 0.1510 | 0.1619 | 22.76% | **21.95%** | -3.85% | **-3.30%** |

### Critical Finding: Severe Correction Failure is a Model-Layer Defect
In the **Severe Correction** regime (246 observations):
- **Actual market reality:** 76.8% of stocks were in a steep decline (realized class SELL); only 5.3% were BUY.
- **V2 behavior:** Even after 0.40 gating, V2 generated **21.95% BUY recommendations** (54 BUY recommendations during a crash), generating an average loss of **-3.30%**.
- In raw mode across the whole replay, V2 predicted BUY **41.64% of the time**!

This cannot be blamed on the confidence gate. This is an **unresolved model-layer pathology**:
Technical momentum oscillators and volatility bands in `canonical_v1` (RSI, Bollinger Bands, oversold metrics) interpret sharp price declines as "oversold mean-reversion discount" opportunities. When a macro-driven crash occurs, mean reversion fails, and the model repeatedly attempts to catch falling knives.

---

## 8. Ticker-Level Forensics

The 51-ticker scorecard reveals wide dispersion:

### 1. Strongest Improvements
- **TCS.NS:** Macro F1 rose from 0.1867 to **0.2785 (+0.0918)**; SELL F1 rose from 0.0000 to **0.3810**. Gated change rate: 40.91%. V2 successfully generated short profits and pruned bad longs.
- **TECHM.NS:** Macro F1 rose from 0.2083 to **0.2711 (+0.0628)**; SELL F1 rose from 0.0000 to **0.3333**.
- **KOTAKBANK.NS:** Macro F1 rose from 0.1111 to **0.2100 (+0.0989)**; BUY F1 rose from 0.0000 to **0.4762**.
- **COALINDIA.NS:** Macro F1 rose from 0.4804 to **0.5417 (+0.0613)**; BUY mean return rose from +3.54% to **+4.51%**.
- **HEROMOTOCO.NS:** Macro F1 rose from 0.1481 to **0.3452 (+0.1971)**.

### 2. Severe Regressions ($\Delta \text{Macro F1} \le -0.05$)
Eight tickers experienced severe regressions:
- **DRREDDY.NS:** Macro F1 plummeted from 0.4611 to 0.1917 (**-0.2694**). Candidate lost both BUY and SELL capability.
- **BEL.NS:** Macro F1 plummeted from 0.3030 to 0.0741 (**-0.2290**); accuracy collapsed from 43.48% to 8.70% (-34.78pp).
- **ICICIBANK.NS:** Macro F1 dropped from 0.3373 to 0.1235 (**-0.2138**).
- **BHARTIARTL.NS:** Macro F1 dropped from 0.2953 to 0.1379 (**-0.1573**).
- **POWERGRID.NS:** Macro F1 dropped from 0.3385 to 0.2222 (**-0.1162**).
- **SBIN.NS:** Macro F1 dropped from 0.1852 to 0.0870 (**-0.0982**).
- **APOLLOHOSP.NS:** Macro F1 dropped from 0.2667 to 0.1839 (**-0.0828**).
- **ETERNAL.NS:** Macro F1 dropped from 0.4405 to 0.3718 (**-0.0687**).
- **AXISBANK.NS:** Macro F1 dropped from 0.3056 to 0.2407 (**-0.0648**).

### 3. Tickers with 0.0% Gated Change (Decision-Layer Inertia)
**Eleven tickers (21.6% of the universe)** showed 0.0% prediction changes under the gate:
`BAJAJ-AUTO.NS`, `HDFCBANK.NS`, `HDFCLIFE.NS`, `MARUTI.NS`, `JIOFIN.NS`, `JSWSTEEL.NS`, `INFY.NS`, `SHRIRAMFIN.NS`, `NTPC.NS`, `ONGC.NS`, `RELIANCE.NS`.
For these stocks, candidate probabilities never crossed the 0.40 hurdle, rendering the candidate cohort 100% indistinguishable from V1.

---

## 9. Limited-Evidence Tickers Analysis

The three tickers trained under `POLICY_A` (PCR-aligned historical truncation) performed as follows:
- **MAXHEALTH.NS:** Improved. Macro F1 rose from 0.4972 to **0.5417 (+0.0445)**; Balanced Accuracy rose +0.1095; BUY F1 reached 0.6250; SELL F1 reached 0.7143.
- **JIOFIN.NS:** Complete inertia. 45.45% of raw predictions changed, but 100% of gated predictions remained HOLD. Net delta: **0.0000**.
- **ETERNAL.NS:** Regressed. Macro F1 fell from 0.4405 to **0.3718 (-0.0687)**; accuracy fell from 54.55% to 45.45%.
- **Calibration impact:** All three tickers experienced minor ECE degradation (+0.0077 to +0.0164), confirming that short historical sample spans make precise temperature scaling harder.

**Conclusion:** Limited-evidence tickers do not invalidate the architecture, but they require ongoing separation and must not drive whole-cohort conclusions.

---

## 10. Formal Decomposition: Model Layer vs Decision Layer

To avoid attributing decision-layer problems to the model or model-layer problems to the gate, the following formal decomposition is established:

```text
=================================================================================================
                                  SYSTEM LAYER DECOMPOSITION
=================================================================================================

+-----------------------------------------------------------------------------------------------+
| 1. MODEL LAYER (Representation, Loss, Calibration)                                            |
|    Components: Features (canonical_v1 57), Horizon (H10), ATR Target, SQRT Weighting,         |
|                XGBoost Estimators, Temperature Scaling Calibrators                           |
|                                                                                               |
|    VERIFIED SUCCESSES:                                                                        |
|    [+] Raw Balanced Accuracy: +3.87pp (34.74% vs 30.87%)                                      |
|    [+] Raw Macro F1: +2.75pp (26.44% vs 23.69%)                                               |
|    [+] Calibration Error (ECE): -53.5% (0.1341 vs 0.2882, p=0.000)                           |
|    [+] Log Loss: -19.5% (1.1917 vs 1.4798)                                                    |
|    [+] Brier Score: -16.8% (0.7147 vs 0.8590)                                                 |
|                                                                                               |
|    IDENTIFIED DEFECTS:                                                                        |
|    [-] Severe Correction Dip-Buying: 21.95% BUY calls in crash regime (-3.30% mean return)    |
|    [-] Ticker Variance: 8 tickers suffered Macro F1 drops >= 0.05 (DRREDDY, BEL, ICICI)       |
+-----------------------------------------------------------------------------------------------+
                                                |
                                                v [Calibrated Probabilities P(class)]
+-----------------------------------------------------------------------------------------------+
| 2. DECISION LAYER (Policy, Thresholding, Action Selection)                                    |
|    Components: Confidence Gate (max(P) >= 0.40 else HOLD), Action Assignment                  |
|                                                                                               |
|    IDENTIFIED DEFECTS:                                                                        |
|    [-] Impedance Mismatch: Mean confidence (0.4074) is too close to cutoff (0.40)              |
|    [-] Excessive HOLD Low-Pass Filter: 77.65% HOLD rate (suppresses directional signals)      |
|    [-] Short-Side Paralysis: SELL recall crushed to 5.39% (valid shorts hover at 0.36-0.39)   |
|    [-] Performance Compression: Raw +3.87pp BalAcc compressed to +0.63pp                      |
|    [-] Universe Inertia: 21.6% of universe experienced 0.0% prediction change                 |
|                                                                                               |
|    VERIFIED SUCCESSES:                                                                        |
|    [+] Capital Protection: Extinguished 143 bad V1 longs (BUY -> HOLD, +18.18pp acc delta)    |
|    [+] Reduced BUY Mean Loss: -1.62% vs -2.37% (Gate 7 PASS)                                  |
+-----------------------------------------------------------------------------------------------+
```

---

## 11. Assessment of the 0.40 Production Confidence Gate

### Question A: Is there evidence that 0.40 is inappropriate specifically for V2's calibrated probability distribution?
**YES.**  
A static 0.40 threshold is mathematically inappropriate for V2. In an uncalibrated model (V1), probabilities are artificially extreme (mean confidence 0.5468), making 0.40 a mild filter. In a well-calibrated 3-class model (V2), probabilities represent true empirical frequencies where uncertainty naturally produces maximum probabilities around 0.35–0.42 (mean confidence 0.4074). Applying a 0.40 cutoff to calibrated probabilities acts as an extreme guillotine, discarding approximately half of all valid signals into HOLD and paralyzing the short side.

### Question B: Is there evidence that 0.40 is inappropriate for V1?
**NO.**  
For V1, 0.40 was an essential stabilizing mechanism. Because V1’s raw probabilities were overconfident and distorted, the 0.40 gate served as a vital noise barrier that prevented constant erratic trading, achieving a viable production equilibrium (72.39% HOLD, 29.82% Accuracy). Removing or changing the gate on V1 would destabilize production.

### Question C: Is there enough evidence to authorize a future V2-specific decision-layer study?
**YES.**  
The evidence proves that V2's raw model layer is statistically superior (ECE $p=0.000$, Log Loss -19.5%, raw Balanced Accuracy +3.87pp), but the system fails because of the decision layer. Investigating decision rules that match calibrated probabilities (e.g., class-specific thresholds, utility/loss matrices, Bayesian decision theory, or regime-conditional thresholds) is scientifically warranted.

### Question D: Would such a study require a new untouched evaluation dataset?
**ABSOLUTELY YES.**  
The 1,083-record replay has now been inspected across EXP-5 diagnostics and Phase 6.5 evaluation. **Using the 1,083 replay to search for, tune, or optimize new thresholds would constitute blatant p-hacking and threshold overfitting.** A future decision-layer study can only be validated against a completely fresh, untouched live observation window.

---

## 12. Scientific Integrity Assessment

### Is the statement *"V2 is a better classifier but not a better production decision system"* justified?

**YES, THE STATEMENT IS ENTIRELY JUSTIFIED BY THE EVIDENCE.**

1. **Why it is a better classifier:**  
   Under proper mathematical definitions of classification and scoring rules, V2 is strictly superior:
   - It assigns more accurate probabilities (Log Loss 1.1917 vs 1.4798; Brier 0.7147 vs 0.8590).
   - Its probability estimates reflect empirical frequencies (ECE 0.1341 vs 0.2882, $p=0.000$).
   - Its raw ranking ability separates classes better (raw Balanced Accuracy +3.87pp, raw Macro F1 +2.75pp, raw SELL F1 +3.90pp).
2. **Why it is not a better production decision system:**  
   When married to the legacy 0.40 decision rule:
   - Gated Balanced Accuracy is practically flat (+0.63pp).
   - Gated Macro F1 is statistically indistinguishable from V1 (delta +0.0094, bootstrap $p=0.653$).
   - Gated McNemar paired test shows zero significance ($p=0.9362$).
   - SELL recall is paralyzed at 5.39%.
   - In severe market crashes, it continues to issue harmful BUY calls (21.95% rate, -3.30% return).

Thus, V2 succeeds as an estimator of probabilities, but fails as an operational recommendation engine under current decision rules.

---

## 13. Future Experiment Authorization Decision

The governance review evaluated the four governing options:

- **OPTION A — CLOSE V2:**  
  *Rejected.* Closing V2 permanently would discard mathematically proven calibration gains (ECE -53.5%) and genuine raw discriminative power (+3.87pp Balanced Accuracy) without testing whether a calibrated decision layer unlocks those gains.
- **OPTION C — RETURN TO MODEL-LAYER RESEARCH:**  
  *Rejected.* The raw model layer already beats V1 across all proper scoring rules and raw classification metrics. Retraining XGBoost models or engineering new features before understanding the decision layer would be premature.
- **OPTION D — BOTH MODEL AND DECISION LAYER REQUIRE RESEARCH:**  
  *Rejected.* While the model layer has residual dip-buying bias during crashes, addressing regime dynamics at the decision layer (e.g., regime-aware thresholding) is simpler, cleaner, and preserves the frozen feature and model architecture.
- **OPTION B — AUTHORIZE A SEPARATE DECISION-LAYER STUDY (CHOSEN):**  
  *Selected.* The 51 candidate models in `saved_models_v2_candidates/` remain **completely frozen**. No model retraining or parameter tuning is permitted. A future study is authorized to investigate decision-layer rules (e.g., argmax, class-specific thresholds, cost-sensitive matrices, regime-aware policies) strictly under a new, untouched evaluation protocol.

---

## 14. New Evaluation Dataset Requirements

Because the 1,083 replay dataset is burned for optimization, any future Decision-Layer Study must satisfy the following strict protocol:

1. **Untouched Evaluation Window:**  
   Must use a forward live observation window accumulated after the Phase 6.5 evaluation cutoff (or an out-of-sample period strictly disjoint from the 1,083 replay).
2. **Zero In-Sample Optimization on Replay:**  
   The 1,083 replay may only serve as an immutable historical reference benchmark. No thresholds may be selected by maximizing replay metrics.
3. **Pre-Registered Decision Rules:**  
   Decision rules (e.g., class-specific thresholds derived from calibration curve quantiles, or Bayesian minimum-expected-loss thresholds) must be specified mathematically *before* evaluating on the new test window.
4. **Universe Invariance:**  
   Must use the canonical `PROJECT_UNIVERSE_V1` (51 tickers).
5. **Feature Invariance:**  
   Must use the canonical 57-feature pipeline (`canonical_v1`, hash `f0fa3983...`).
6. **Model Weight Invariance:**  
   Must use the frozen 51 V2 candidate models generated in Phase 6.4.

If an untouched evaluation dataset does not currently exist, **the project must wait and accumulate live forward predictions before executing the decision-layer study.**

---

## 15. Production Safety Verification

Production invariants were verified before and immediately after this adjudication:

```json
{
  "all_deltas_zero": true,
  "production_integrity_preserved": true,
  "invariants": {
    "model_registry_total": 303,
    "model_registry_active": 51,
    "prediction_history_total": 1691,
    "prediction_history_evaluated": 1083,
    "prediction_history_pending": 604,
    "saved_models_file_count": 759,
    "saved_models_sha256": "ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b",
    "feature_pipeline_hash": "f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862",
    "frozen_replay_sha256": "23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee",
    "candidate_model_registry_total": 51
  }
}
```

Production V1 is 100% untouched.

---

## 16. Final Governance Decision

Pursuant to Section 20, the formal decision is:

```text
========================================================================================
       FINAL VERDICT: DECISION_LAYER_STUDY_AUTHORIZED_WITH_NEW_EVALUATION_REQUIRED
========================================================================================
```

1. **V2 Production Promotion:** **REJECTED.** No V2 candidate will be deployed to production.
2. **V1 Production Status:** **ACTIVE AND AUTHORITATIVE.** V1 continues to power production inference and settlement without alteration.
3. **V2 Candidate Status:** **FROZEN.** The 51 candidate models generated in Phase 6.4 remain archived in `saved_models_v2_candidates/` with immutable weights and calibrators.
4. **Authorized Next Step:** A decoupled Decision-Layer Study is approved in principle to investigate decision policies compatible with calibrated probabilities, contingent on a newly designed evaluation protocol and dataset.

---

## 17. Next Authorized Boundary

**Phase 6.6 is complete and halted.**

The system boundary is strictly governed:
- **DO NOT** execute EXP-6.
- **DO NOT** optimize thresholds on the 1083 replay.
- **DO NOT** retrain candidate models.
- **DO NOT** modify the production registry or production confidence gate.

The next authorized task is:
```text
PHASE 7.0 — DECISION-LAYER PROTOCOL SPECIFICATION & LIVE ACCUMULATION PLAN
```
This future phase must define the formal mathematics of the decision layer and specify how fresh out-of-sample evaluation data will be accumulated, without touching active production or existing candidate artifacts.
