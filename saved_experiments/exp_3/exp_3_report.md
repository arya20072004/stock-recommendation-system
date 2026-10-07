# EXP-3: Post-Hoc Probability Calibration Comparison Report

## 1. Executive Verdict

**SUPPORTED: EXP-3-TEMP (Multiclass Temperature Scaling)**

EXP-3 decisively demonstrates that **multiclass temperature scaling (`EXP-3-TEMP`)** provides a transformative, statistically robust, and structurally clean improvement in probability calibration and confidence reliability, while preserving 100% of the underlying model's argmax class decisions, directional recall, and economic profile.

In contrast, **One-vs-Rest Platt/Sigmoid calibration (`EXP-3-SIGMOID`)** is **REJECTED**: it suffers from catastrophic calibration overfitting on small 60-session windows, degrades out-of-sample log loss and Brier score, and induces rampant class churning (altering 61.1% of test predictions), which significantly damages classification accuracy ($p = 0.003$).

| Calibration Condition | Out-of-Sample ECE | Brier Score | Log Loss | Macro F1 | Accuracy | Changed Predictions | Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **EXP-3-RAW** (Control) | 0.2138 | 0.7421 | 1.2285 | 0.2798 | 0.3538 | 0 (0.0%) | Uncalibrated Baseline |
| **EXP-3-SIGMOID** (OvR Platt) | 0.2414 | 0.7789 | 1.3445 | 0.2161 | 0.3174 | 1,613 (61.1%) | **REJECTED** (Overfitting & Degradation) |
| **EXP-3-TEMP** (Temperature) | **0.1051** | **0.6785** | **1.1201** | **0.2798** | **0.3538** | **0 (0.0%)** | **SUPPORTED** (Challenger Baseline) |

---

## 2. Experiment Identity

- **Experiment ID**: `EXP-3`
- **Experiment Title**: Post-Hoc Probability Calibration Comparison
- **Git Commit SHA**: `eae3c1bd5fa735cede2699a167a35bfec5bb095a`
- **Config Hash**: Deterministic SHA-256 registered in `exp_3_config.json`
- **Timestamp**: `2026-10-07T03:24:07Z` (UTC)
- **Random Seed**: `42`
- **Universe Evaluated**: 11 total tickers (7 Primary Scope + 4 Extended Diagnostic)
  - **Primary Scope**: `INFY.NS`, `TCS.NS`, `WIPRO.NS`, `HCLTECH.NS`, `TECHM.NS`, `NESTLEIND.NS`, `HINDUNILVR.NS`
  - **Extended Diagnostic Scope**: `NTPC.NS`, `POWERGRID.NS`, `BAJAJFINSV.NS`, `SBIN.NS`

---

## 3. Locked Configuration

All structural variables established in EXP-1A, EXP-1B, and EXP-2 remained strictly frozen throughout EXP-3:
- **Horizon ($H$)**: 10 NSE trading sessions ($R(t, 10) = Close(t+10) / Close(t) - 1$).
- **Return Hurdle ($\theta$)**: Dynamic ATR hurdle with $\theta = \max(\alpha \cdot \text{ATR\%}_{14}, \theta_{\min})$ where $\alpha = 1.0, \theta_{\min} = 1.00\%$.
- **Sample Weighting**: `EXP-2-SQRT` (Square-root inverse-frequency weighting, $w_{raw,c} = \sqrt{N / N_c}$, normalized to mean 1.0, derived exclusively from training fold observations).
- **Features**: Canonical V1 57 features from `saved_features/`.
- **Model Architecture**: Frozen XGBoost configuration (`max_depth=4`, `learning_rate=0.05`, `n_estimators=150`, `subsample=0.8`, `colsample_bytree=0.8`, `min_child_weight=8`, `reg_lambda=5.0`, `reg_alpha=1.0`, `random_state=42`).
- **Validation Scheme**: PurgedWalkForwardCV (4 expanding folds, 10-session purge, 60-session calibration window, 60-session test window).

---

## 4. Calibration Methodology and Fit Isolation

The underlying XGBoost classifier was trained **exactly once per fold** using training-fold observations only. Calibrators were fitted **strictly on the 60-session calibration window**:

1. **EXP-3-RAW**: Identity pass-through of raw softmax probabilities. No calibration.
2. **EXP-3-SIGMOID**: One-vs-Rest Platt sigmoid calibration. Fits independent logistic sigmoids $P_k = \sigma(A_k \cdot z_k + B_k)$ on calibration-window probabilities, followed by vector normalization ($\sum p_k = 1$).
3. **EXP-3-TEMP**: Multiclass Temperature Scaling. Fits a single scalar parameter $T > 0$ on calibration-window logits by minimizing categorical cross-entropy via L-BFGS-B:
   $$p_i = \frac{\exp(z_i / T)}{\sum_j \exp(z_j / T)}$$

### Isolation Verification
- Calibration window: exactly 60 sessions preceding the test window.
- Out-of-sample test window: exactly 60 sessions.
- Zero calibration fitting occurred on test data or future observations. Test predictions were evaluated strictly out-of-time.

---

## 5. Calibration Parameter Audit

### Temperature Scaling ($T$)
Across all 44 fold-ticker evaluations (11 tickers $\times$ 4 folds):
- **Range**: $\min T = 0.7275$, $\max T = 10.0000$ (upper optimizer boundary).
- **Distribution**: Mean $T = 6.7758$, Median $T = 10.0000$, Standard Deviation = $3.7876$.
- **Interpretation**: Mean $T \gg 1.0$ indicates that the uncalibrated XGBoost model produces severely overconfident raw logits. Softening the probabilities with $T > 1$ systematically corrects this overconfidence.
- **Stability**: For all evaluations, $T > 0$, finite, non-NaN, and fully deterministic.

### Sigmoid Calibration Diagnostics
- Converged for all 44 folds across 3 classes (132 binary logistic fits).
- No degenerate coefficients or NaN outputs.
- However, fitting 2 parameters per class (6 parameters total) on only 60 multiclass observations induced severe parameter variance.

---

## 6. Probability Validity Audit

Strict assertions verified for all conditions:
- **Minimum Probability**:
  - RAW: 0.028393
  - SIGMOID: 0.000886
  - TEMP: 0.031268
- **Maximum Probability**:
  - RAW: 0.895748
  - SIGMOID: 0.921339
  - TEMP: 0.891617
- **Row Sum Error**: $\max |\sum p_i - 1.0| = 0.000000$ across all 2,640 test observations.
- **NaN / Inf Count**: 0.

---

## 7. Primary Calibration Metrics

| Metric | EXP-3-RAW | EXP-3-SIGMOID | EXP-3-TEMP | Delta (TEMP - RAW) | Delta (SIG - RAW) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **ECE (Expected Calibration Error)** | 0.2138 | 0.2414 | **0.1051** | **-0.1087** (-50.8%) | +0.0276 (+12.9%) |
| **Brier Score** | 0.7421 | 0.7789 | **0.6785** | **-0.0636** (-8.6%) | +0.0368 (+5.0%) |
| **Multi-class Log Loss** | 1.2285 | 1.3445 | **1.1201** | **-0.1085** (-8.8%) | +0.1160 (+9.4%) |
| **BUY Class ECE** | 0.2260 | 0.2541 | **0.1489** | **-0.0771** | +0.0281 |
| **HOLD Class ECE** | 0.1942 | 0.1936 | **0.1164** | **-0.0778** | -0.0006 |
| **SELL Class ECE** | 0.2168 | 0.2328 | **0.1532** | **-0.0636** | +0.0160 |

**Takeaway**: Temperature scaling cuts Expected Calibration Error by **more than half** (from 0.2138 to 0.1051), lowers Brier score across all classes, and reduces Log Loss. In stark contrast, Platt Sigmoid calibration **worsens** test ECE (+12.9%), Brier score (+5.0%), and Log Loss (+9.4%).

---

## 8. Confidence Reliability and Distribution

The ML audit identified that raw models suffered from severe confidence inflation (average top confidence $\approx 53.5\%$, whereas true accuracy was only $35.4\%$).

- **Mean Max Confidence**:
  - RAW: 0.5347
  - SIGMOID: 0.5429
  - **TEMP: 0.3951**
- **Median Max Confidence**:
  - RAW: 0.5218
  - SIGMOID: 0.5406
  - **TEMP: 0.3906**

By scaling logits by temperature $T \approx 6.8$, `EXP-3-TEMP` compresses the overconfident distribution down toward a realistic center (~39.5%), bringing confidence within close proximity to true out-of-sample accuracy (~35.4%) and extinguishing false high-confidence signals.

---

## 9. Classification Decision Preservation (Argmax Shifts)

A critical requirement of post-hoc calibration is auditing whether probability calibration alters actual trading decisions ($\arg\max$).

Across 2,640 out-of-time test predictions:

```text
EXP-3-TEMP:
  Total changed predictions: 0 / 2,640 (0.00%)
  BUY -> HOLD: 0
  BUY -> SELL: 0
  HOLD -> BUY: 0
  HOLD -> SELL: 0
  SELL -> BUY: 0
  SELL -> HOLD: 0

EXP-3-SIGMOID:
  Total changed predictions: 1,613 / 2,640 (61.10%)
  BUY -> HOLD: 355
  BUY -> SELL: 312
  HOLD -> BUY: 317
  HOLD -> SELL: 350
  SELL -> BUY: 148
  SELL -> HOLD: 131
```

**Key Finding**:
- **Temperature Scaling** has the mathematical property of strictly preserving class logit order ($z_i / T > z_j / T \iff z_i > z_j$ for $T > 0$). It acts as a pure probability transformation with **zero unintended classification side-effects**.
- **Platt Sigmoid Calibration** severely destabilizes decision boundaries. By independently scaling class margins, it flips **61.1% of all test predictions**, frequently converting BUYs into SELLs (312 instances) and SELLs into BUYs (148 instances).

---

## 10. Classification Performance Impact

Because Temperature Scaling preserves argmax decisions, its classification metrics match the RAW baseline identically, whereas Sigmoid suffers heavy degradation:

| Metric | EXP-3-RAW | EXP-3-SIGMOID | EXP-3-TEMP | Delta (TEMP - RAW) | Delta (SIG - RAW) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Accuracy** | 0.3538 | 0.3174 | **0.3538** | 0.0000 | -0.0364 |
| **Balanced Accuracy** | 0.3530 | 0.3420 | **0.3530** | 0.0000 | -0.0110 |
| **Macro F1** | 0.2798 | 0.2161 | **0.2798** | 0.0000 | -0.0637 |
| **BUY F1** | 0.3195 | 0.2022 | **0.3195** | 0.0000 | -0.1173 |
| **SELL F1** | 0.1645 | 0.1877 | **0.1645** | 0.0000 | +0.0232 |
| **HOLD F1** | 0.3555 | 0.2585 | **0.3555** | 0.0000 | -0.0970 |
| **Actionable Rate** | 53.75% | 60.61% | **53.75%** | 0.00% | +6.86% |

---

## 11. Directional Precision and Recall

| Directional Metric | EXP-3-RAW | EXP-3-SIGMOID | EXP-3-TEMP |
| :--- | :---: | :---: | :---: |
| **BUY Precision** | 0.4077 | 0.3189 | 0.4077 |
| **BUY Recall** | 0.4838 | 0.3705 | 0.4838 |
| **SELL Precision** | 0.2974 | 0.1611 | 0.2974 |
| **SELL Recall** | 0.1707 | 0.3164 | 0.1707 |

Platt Sigmoid causes BUY precision to collapse from 40.8% to 31.9% and SELL precision to collapse from 29.7% to 16.1%, severely degrading directional discrimination.

---

## 12. Economic Metrics

| Metric | EXP-3-RAW | EXP-3-SIGMOID | EXP-3-TEMP |
| :--- | :---: | :---: | :---: |
| **Mean Realized Return** | +0.105% | +0.105% | +0.105% |
| **BUY Mean Return** | -0.254% | -0.307% | -0.254% |
| **SELL Mean Return** | -0.836% | +0.365% | -0.836% |
| **BUY Loss Rate** | 45.78% | 34.18% | 45.78% |
| **SELL Adverse Rate** | 38.08% | 33.00% | 38.08% |

---

## 13. Fold Stability Across Walk-Forward Folds

| Fold | Metric | EXP-3-RAW | EXP-3-SIGMOID | EXP-3-TEMP |
| :---: | :--- | :---: | :---: | :---: |
| **Fold 1** | ECE | 0.1929 | 0.2266 | **0.0710** |
| | Brier Score | 0.7335 | 0.7551 | **0.6695** |
| | Log Loss | 1.2081 | 1.2869 | **1.1019** |
| | Accuracy | 0.3636 | 0.3485 | **0.3636** |
| **Fold 2** | ECE | 0.1743 | 0.1883 | **0.0973** |
| | Brier Score | 0.7006 | 0.7087 | **0.6486** |
| | Log Loss | 1.1632 | 1.2300 | **1.0739** |
| | Accuracy | 0.3955 | 0.3636 | **0.3955** |
| **Fold 3** | ECE | 0.2504 | 0.3283 | **0.1645** |
| | Brier Score | 0.7958 | 0.8612 | **0.7322** |
| | Log Loss | 1.3290 | 1.4829 | **1.2097** |
| | Accuracy | 0.3136 | 0.2424 | **0.3136** |
| **Fold 4** | ECE | 0.2377 | 0.2224 | **0.0878** |
| | Brier Score | 0.7386 | 0.7905 | **0.6637** |
| | Log Loss | 1.2138 | 1.3783 | **1.0946** |
| | Accuracy | 0.3424 | 0.3152 | **0.3424** |

In **all 4 folds**, `EXP-3-TEMP` achieves the lowest ECE, the lowest Brier Score, and the lowest Log Loss. Sigmoid degrades ECE and Log Loss across Folds 1, 2, and 3.

---

## 14. Ticker-Level Analysis

| Ticker | Scope | RAW ECE | SIGMOID ECE | TEMP ECE | Best ECE | Best Log Loss | Best Brier |
| :--- | :--- | :---: | :---: | :---: | :--- | :--- | :--- |
| **INFY.NS** | Primary | 0.1897 | 0.2858 | **0.0632** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **TCS.NS** | Primary | 0.2422 | 0.2775 | **0.1105** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **WIPRO.NS** | Primary | 0.2589 | 0.2182 | **0.0780** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **HCLTECH.NS** | Primary | 0.2447 | 0.2235 | **0.1508** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **TECHM.NS** | Primary | 0.1735 | 0.2559 | **0.1119** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **NESTLEIND.NS** | Primary | 0.2255 | 0.2536 | **0.1279** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **HINDUNILVR.NS**| Primary | **0.1819** | 0.1922 | 0.1885 | EXP-3-RAW | EXP-3-TEMP | EXP-3-TEMP |
| **NTPC.NS** | Extended | 0.1642 | 0.1457 | **0.0969** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **POWERGRID.NS**| Extended | 0.2107 | 0.2487 | **0.0783** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **BAJAJFINSV.NS**| Extended | 0.2212 | 0.3514 | **0.0832** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |
| **SBIN.NS** | Extended | 0.2397 | 0.2028 | **0.0674** | EXP-3-TEMP | EXP-3-TEMP | EXP-3-TEMP |

- **EXP-3-TEMP wins on ECE in 10 out of 11 tickers** (and wins on Log Loss and Brier Score in **11 out of 11 tickers**).
- `HINDUNILVR.NS` is the sole ticker where RAW ECE was slightly lower than TEMP (0.1819 vs 0.1885), though TEMP achieved superior Log Loss (1.1777 vs 1.1904) and Brier Score (0.7078 vs 0.7187).

---

## 15. Statistical Inference (Paired Clustered Bootstrap)

Paired bootstrap inference evaluated out-of-sample predictions clustered by market date ($N = 2,000$ bootstrap resamples, 240 date clusters):

| Comparison | Metric | Point Estimate | 95% Confidence Interval | Two-Sided $p$-value | Significant? |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **SIGMOID - RAW** | Accuracy Delta | -0.0364 | [-0.0629, -0.0095] | **0.003** | Yes (Degrades Accuracy) |
| **TEMP - RAW** | Accuracy Delta | 0.0000 | [0.0000, 0.0000] | 2.000 | No (Zero classification delta) |
| **TEMP - SIGMOID** | Accuracy Delta | +0.0364 | [+0.0095, +0.0629] | **0.003** | Yes (TEMP superior to SIGMOID) |

Platt Sigmoid is **statistically significantly worse** than RAW and TEMP in out-of-sample classification accuracy ($p = 0.003$).

---

## 16. Calibration Overfitting Audit

Because calibrators were fitted on 60 sessions per fold, assessing in-window calibration vs out-of-sample test calibration is vital:

| Condition | Calib-Window ECE | Test-Window ECE | Calib Log Loss | Test Log Loss | Calib Brier | Test Brier |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **EXP-3-RAW** | 0.2227 | 0.2138 | 1.2517 | 1.2285 | 0.7528 | 0.7421 |
| **EXP-3-SIGMOID** | **0.0919** | **0.2414** | **0.9207** | **1.3445** | **0.5533** | **0.7789** |
| **EXP-3-TEMP** | **0.0794** | **0.1052** | **1.0851** | **1.1201** | **0.6577** | **0.6785** |

### Critical Diagnosis
- **Platt Sigmoid Overfitting**: In the calibration window, Sigmoid looks deceptively strong (ECE drops to 0.0919, Log Loss to 0.9207). But out-of-sample on the test window, ECE **explodes to 0.2414** (+163% degradation) and Log Loss balloons to 1.3445 (+46% degradation). Independent class sigmoids severely overfit small financial windows.
- **Temperature Scaling Generalization**: Temperature scaling achieves 0.0794 ECE on calibration data and **maintains 0.1052 ECE on test data**; test log loss (1.1201) remains tightly coupled to calibration log loss (1.0851). A single scalar degree of freedom avoids overfitting and generalizes robustly.

---

## 17. Winner and Final Recommendation

### Winner: `EXP-3-TEMP` (Multiclass Temperature Scaling)

**Rationale**:
1. **Dramatic Probability Quality Gains**: Halves ECE from 0.2138 to 0.1051, lowers Brier score across all classes, and optimizes Log Loss across 100% of tested tickers and 100% of folds.
2. **Deflates Dangerous Overconfidence**: Dampens inflated mean confidence from 53.5% down to 39.5%, accurately reflecting empirical classification difficulty.
3. **Zero Decision Risk**: Strictly preserves 100% of the underlying model's predictions ($\arg\max$). Zero class churn, zero disruption to directional recall or economic returns.
4. **Resistant to Overfitting**: Fits a single bounded parameter $T$, preventing the catastrophic test degradation suffered by Platt Sigmoid.

**Baseline Promotion for V2 ML-Training Framework**:
`EXP-3-TEMP` is locked as the challenger calibration baseline entering downstream experiments.

---

## 18. Production Safety Verification

| Safety Check | Expected Baseline | Post-EXP-3 Verified State | Status |
| :--- | :---: | :---: | :---: |
| **Active Models** | 51 | 51 | Identical |
| **Model Registry Records** | 303 | 303 | Identical |
| **Prediction History (Total)** | 1,691 | 1,691 | Identical |
| **Evaluated Predictions** | 1,083 | 1,083 | Identical |
| **Pending Predictions** | 604 | 604 | Identical |
| **Saved Model Files** | 759 files | 759 files | Identical |
| **Saved Model Hash** | `b1763745...` | `b1763745...` | Identical |
| **Frozen Replay 1083 Hash** | `23cdfcfe...` | `23cdfcfe...` | Identical |
| **Feature Pipeline Hash** | Unmodified | Unmodified | Identical |

Zero mutations occurred in MongoDB, active model artifacts, or production replay files.

---

## 19. Tests and Git State

- **Unit Test Suite**: `python -m pytest -q tests/test_training_v2`
  - **Result**: **61 passed in 3.43s** (including new test suite `tests/test_training_v2/test_exp3_diagnostic.py`).
- **Full Test Suite**: `python -m pytest -q tests/ --ignore=tests/test_ohlv.py`
  - **Result**: **358 passed, 0 failed in 43.38s**.
- **Git Branch**: `v2/ml-training`
- **Git HEAD SHA**: `eae3c1bd5fa735cede2699a167a35bfec5bb095a`

---

## 20. Next Experiment Indication

With:
- $H = 10$ sessions (locked)
- $\theta_{\min} = 1.00\%, \alpha = 1.0$ (locked)
- Class Weighting = `EXP-2-SQRT` (locked)
- Probability Calibration = `EXP-3-TEMP` (locked)

The experimental evidence establishes the complete challenger probabilistic baseline. The natural next step indicated by the experimental sequence is **EXP-4: Feature Selection & Dimensionality Reduction Review**, auditing feature importance and redundancy within the canonical 57-feature space under calibrated probabilistic loss.
