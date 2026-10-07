# Post-EXP-5 Adjudication and Forensic Audit Report

## 1. Executive Verdict

**Adjudication Finding: SUPERIOR WALK-FORWARD VALIDATION WITH EXTERNAL GENERALIZATION TRADEOFFS AND REGIME-SPECIFIC GATING SENSITIVITY**  
**V2 Candidate Status: RETAIN PRE-EXP-5 BASELINE**  
**Authorization: NO ADDITIONAL EXPERIMENT AUTHORIZED BY THIS AUDIT**

This audit was conducted as a strict, read-only forensic investigation into the apparent conflict in **EXP-5 (Hyperparameter & Regularization Optimization)** between:
1. **Strong Out-Of-Sample (OOT) Walk-Forward Improvement**: Macro F1 $\Delta = +0.0529$ across 44 folds (11/11 ticker win rate), balanced accuracy $\Delta = +0.0386$, paired clustered bootstrap $p = 0.0000$ (95% CI $[+0.0283, +0.0510]$).
2. **Weaker Performance on the Frozen 1,083 Historical Replay**: On the 227 scope-evaluated records, reported gated Macro F1 dropped from $0.2693$ to $0.2083$ ($\Delta = -0.0610$) and accuracy dropped from $35.68\%$ to $32.60\%$ ($\Delta = -3.08\%$).

### Key Forensic Discoveries:
1. **Replay Scope Discrepancy Resolved**: The reduction from 1,083 to 227 records is **100% explained by the 11-ticker experimental scope**. Zero records were filtered or dropped due to dates, maturity, NaNs, duplicates, or settlement issues. All 856 non-evaluated records belong to the remaining 40 Nifty 50 stocks outside the locked EXP-5 universe.
2. **Replay Churn is Extremely Concentrated**: Baseline and Challenger make **identical predictions on 209 out of 227 records (92.07% agreement)**. In **6 out of 11 tickers** (BAJAJFINSV, HCLTECH, HINDUNILVR, NESTLEIND, NTPC, SBIN), predictions are **100% identical (0 transitions)**.
3. **Severe Market Correction Regime Drift**: The frozen replay period (2026-08-17 to 2026-09-22) represents an intense bear correction where ground-truth returns averaged $-2.88\%$, and actual class distribution was **63.4% SELL (144 records), 32.2% HOLD (73 records), and only 4.4% BUY (10 records)**.
4. **The "Macro F1 Collapse" is Driven by Confidence Gating Interaction on 1 Single True BUY**:
   - Under **raw argmax inference** (the exact rule used during walk-forward cross-validation), Challenger Macro F1 is actually **higher than Baseline** ($0.2951$ vs $0.2935$, $\Delta = +0.0016$).
   - Under **0.40 confidence gating**, Challenger Macro F1 collapses to $0.2083$ because **BUY F1 drops from 0.1176 to 0.0000** (accounting for 64.3% of the total Macro F1 drop).
   - In the entire 227-record replay, there were only 10 true BUYs. Baseline correctly caught exactly **1** (TECHM on 2026-09-09). Challenger predicted BUY on that same date with probability $0.363$; because $0.363 < 0.40$, it was gated to HOLD, reducing Challenger BUY recall and F1 to exactly 0.0.
5. **TCS.NS Margin Softening**: 6 of the 18 changed predictions occurred in TCS.NS (all `SELL -> HOLD`). During heavy sell-offs, Challenger's calibrated SELL probability softened from $0.44$ down to $0.36\text{--}0.39$ (just below the $0.40$ threshold), causing 4 correct SELLs to be gated to HOLD.
6. **Calibration Gate Unmet**: Challenger test ECE on walk-forward folds is $0.1137$, failing the locked Tier 3 gate of $\text{ECE} \le 0.08$.

Because the Challenger does not meet the calibration gate ($\text{ECE} \le 0.08$) and exhibits margin-softening vulnerabilities on out-of-time bear markets under production confidence gating, the formal adjudication outcome is **RETAIN PRE-EXP-5 BASELINE**.

---

## 2. Question Being Adjudicated

> **Can the EXP-5-OPT challenger be considered a valid V2 model candidate based on the available evidence, or does the frozen replay degradation reveal a methodological/generalization problem that prevents candidate promotion?**

This audit specifically evaluates whether the divergence stems from:
- **A**: Genuine superiority under valid OOT validation
- **B**: Replay degradation caused by valid regime drift
- **C**: Scope or cohort construction artifacts
- **D**: Implementation or calibration inconsistency
- **E**: Genuine external generalization weakness
- **F**: Insufficient evidence

---

## 3. EXP-5 Result Reconstruction

All EXP-5 artifacts in [saved_experiments/exp_5/](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/exp_5) were verified against committed codebase:

### Walk-Forward OOT Metrics Across 44 Folds (11 Tickers $\times$ 4 Folds):
| Metric | EXP-5-BASE | EXP-5-OPT | Arithmetic Delta | Clustered Bootstrap Point Delta (95% CI) | Bootstrap p-value |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Macro F1** | 0.2799 | 0.3328 | **+0.0529** | **+0.0398** [+0.0283, +0.0510] | 0.0000 |
| **Balanced Accuracy** | 0.3530 | 0.3916 | **+0.0386** | **+0.0363** [+0.0249, +0.0475] | 0.0000 |
| **Overall Accuracy** | 0.3538 | 0.3894 | **+0.0356** | **+0.0356** [+0.0239, +0.0470] | 0.0000 |
| **BUY F1** | 0.4578 | 0.4851 | **+0.0273** | **+0.0176** [-0.0002, +0.0349] | 0.0510 |
| **SELL F1** | 0.1793 | 0.2647 | **+0.0854** | **+0.0636** [+0.0430, +0.0838] | 0.0000 |
| **Expected Calibration Error (ECE)** | 0.1052 | 0.1137 | **+0.0085** | N/A | N/A |
| **BUY Mean Forward Return** | -0.25% | +0.24% | **+0.49%** | **+0.21%** [+0.03%, +0.38%] | 0.0180 |

The challenger achieved higher Macro F1 in **11 out of 11 evaluation tickers** during cross-validation.

---

## 4. Walk-Forward Validation Verification

The Purged Walk-Forward cross-validation scheme was audited line-by-line:
1. **Folds & Partitions**: 4 expanding folds per ticker.
   - Fold 0: Train 200 sessions $\to$ Purge 10 $\to$ Calib 60 $\to$ Test 60
   - Fold 1: Train 260 sessions $\to$ Purge 10 $\to$ Calib 60 $\to$ Test 60
   - Fold 2: Train 320 sessions $\to$ Purge 10 $\to$ Calib 60 $\to$ Test 60
   - Fold 3: Train 380 sessions $\to$ Purge 10 $\to$ Calib 60 $\to$ Test 60
2. **Temporal Correctness**: Zero lookahead leakage. Train set strictly precedes purge, purge strictly precedes calibration, calibration strictly precedes test.
3. **Weighting Parity**: `EXP-2-SQRT` weights computed strictly from `y_train` of each fold.
4. **Target Calculation**: $R(t, 10) = \text{Close}(t+10)/\text{Close}(t) - 1.0$, hurdle $\theta = \max(1.0 \cdot \text{ATR\%}_{14}, 1.00\%)$.
5. **Reproduction**: Exact reproduction verified from stored `fold_metrics.csv` and `overfitting_diagnostics.csv`.

---

## 5. Frozen Replay Scope Reconstruction

Forensic audit of `saved_evaluations/frozen_replay_1083.parquet`:

```text
Full Frozen Replay Records: 1,083 across 51 Nifty 50 tickers
Replay Date Range: 2026-08-17 to 2026-09-22 (23 valid NSE trading sessions)
```

### Scope Breakdown:
| Category | Tickers | Records | Explanation |
| :--- | :--- | :---: | :--- |
| **Primary Scope (7 Tickers)** | INFY, TCS, WIPRO, HCLTECH, TECHM, NESTLEIND, HINDUNILVR | 139 | Evaluated in EXP-1 through EXP-5 |
| **Extended Scope (4 Tickers)** | NTPC, POWERGRID, BAJAJFINSV, SBIN | 88 | Evaluated in EXP-2 through EXP-5 |
| **Total Evaluated Scope** | **11 Tickers** | **227** | **100% of scope records in frozen replay** |
| **Excluded Tickers (40 Tickers)** | RELIANCE, HDFCBANK, ICICIBANK, LT, BHARTIARTL, etc. | 856 | Excluded strictly because not in 11-ticker universe |

### Ticker-by-Ticker Record Count in Replay:
- `BAJAJFINSV.NS`: 23
- `HCLTECH.NS`: 22
- `HINDUNILVR.NS`: 22
- `INFY.NS`: 8 (INFY model registration occurred later in production; only 8 evaluated predictions exist in DB)
- `NESTLEIND.NS`: 21
- `NTPC.NS`: 21
- `POWERGRID.NS`: 22
- `SBIN.NS`: 22
- `TCS.NS`: 22
- `TECHM.NS`: 22
- `WIPRO.NS`: 22
- **Sum = 227 records**.

Zero records were excluded due to dates, maturity, NaNs, missing predictions, or confidence filtering. The 227 records represent the entirety of the frozen replay belonging to the 11 experiment tickers.

---

## 6. Replay Cohort Integrity

Row-by-row audit in [replay_row_integrity.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/replay_row_integrity.csv) confirmed:
- Every observation evaluated by `EXP-5-BASE` and `EXP-5-OPT` is matched on identical `(symbol, market_date, prediction_id)`.
- Features, prices, returns, and target return thresholds are 100% identical between conditions.
- Zero missing values or data divergence exists between the two models on any row.

---

## 7. Target / Label Parity

Ground truth targets in `frozen_replay_1083.parquet` were audited:
- Hurdle formula: $\theta = \text{target\_return\_threshold} = \max(\text{ATR\%}_{14}, 0.0100)$.
- Class assignment:
  - $\text{actual\_return} > \theta \implies \text{BUY}$
  - $\text{actual\_return} < -\theta \implies \text{SELL}$
  - $-\theta \le \text{actual\_return} \le \theta \implies \text{HOLD}$
- Mismatches between stored `actual_class` and recalculated label: **0 out of 1,083 (100% match)**.

---

## 8. Feature Parity

Feature audit in [feature_parity_audit.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/feature_parity_audit.csv):
- Replay contains exactly 57 feature columns (`feat_*`), matching the 57 canonical V1 features.
- Zero EXP-4 REGIME, ANTIDIP, or COMBINED features are present.
- NaN count across all 227 replay rows for all 57 features: **0**.
- Infinite value count: **0**.
- Canonical feature pipeline hash confirmed: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`.

---

## 9. Calibration Parity

Temperature scaling calibration was audited:
1. **Pre-Replay Calibration Fitting**:
   - For both Baseline and Challenger, estimators were fitted on `df_valid[0 : n_rows - 60]` and calibrated on the final 60 sessions `df_valid[n_rows - 60 : n_rows]`.
   - Calibration window strictly precedes the frozen replay period (which starts on 2026-08-17).
2. **Logit Transformation Mathematical Rigor**:
   - In `TemperatureScalingCalibrator`, input probabilities $p$ are converted to centered log-odds $z_k = \log(p_k) - \frac{1}{K}\sum_j \log(p_j)$.
   - Because XGBoost `multi:softprob` outputs $p_k = \frac{\exp(m_k)}{\sum_j \exp(m_j)}$, the centered log-odds satisfy $z_k \equiv m_k - \bar{m}$.
   - By softmax shift invariance, $\operatorname{softmax}(z/T) \equiv \operatorname{softmax}(m/T)$.
   - Temperature scaling in centered log-probability space is mathematically identical to temperature scaling in unnormalized margin space.
3. **Replay Probability Properties**:
   - Probability vectors strictly sum to 1.0.
   - Temperature parameters are identical across evaluated rows for each ticker.

---

## 10. Prediction Transition Forensics

Out of 227 evaluated records:
- **Unchanged**: 209 records (92.07%)
- **Changed**: 18 records (7.93%)

### Transition Matrix (Baseline $\to$ Challenger):
| Base $\backslash$ Opt | BUY | HOLD | SELL | Total Base |
| :--- | :---: | :---: | :---: | :---: |
| **BUY** | 4 | **2** | **1** | 7 |
| **HOLD** | **4** | 182 | **3** | 189 |
| **SELL** | **0** | **8** | 23 | 31 |
| **Total Opt** | 8 | 192 | 27 | **227** |

### Breakdown of the 18 Changed Predictions:
| Transition Type | Count | Base Correct | Opt Correct | Net Correct Delta | Primary Drivers |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **BUY $\to$ HOLD** | 2 | 1 | 1 | 0 | POWERGRID (Aug 17: Ret -1.0%, Opt correct), TECHM (Sep 09: Ret +3.3%, Base correct) |
| **BUY $\to$ SELL** | 1 | 0 | 0 | 0 | TECHM (Sep 07: Ret -0.4%, Actual HOLD) |
| **HOLD $\to$ BUY** | 4 | 3 | 0 | **-3** | INFY (Sep 10, 11, 22: Ret -1.5% to -3.6%), POWERGRID (Aug 20: Ret +0.3%) |
| **HOLD $\to$ SELL** | 3 | 1 | 1 | 0 | POWERGRID (Sep 07, 09), TECHM (Aug 27: Ret -3.7%, Opt correct) |
| **SELL $\to$ BUY** | 0 | 0 | 0 | 0 | None |
| **SELL $\to$ HOLD** | 8 | 6 | 2 | **-4** | TCS (Aug 25, 27, 28, Sep 01, 03, 10: 6 rows), POWERGRID (Sep 21), WIPRO (Aug 21) |
| **Total Changed** | **18** | **11** | **4** | **-7** | **Net accuracy drop: -7 correct predictions** |

---

## 11. Ticker-Level Replay Analysis

Audit from [replay_ticker_comparison.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/replay_ticker_comparison.csv):

| Ticker | Records | Changed | Base Acc | Opt Acc | $\Delta$ Acc | Base Macro F1 | Opt Macro F1 | $\Delta$ Macro F1 | Net Correct | Diagnosis |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **BAJAJFINSV.NS** | 23 | 0 | 13.04% | 13.04% | 0.00% | 0.1154 | 0.1154 | 0.0000 | 0 | **Identical (100% agreement)** |
| **HCLTECH.NS** | 22 | 0 | 36.36% | 36.36% | 0.00% | 0.1778 | 0.1778 | 0.0000 | 0 | **Identical (100% agreement)** |
| **HINDUNILVR.NS** | 22 | 0 | 31.82% | 31.82% | 0.00% | 0.2414 | 0.2414 | 0.0000 | 0 | **Identical (100% agreement)** |
| **INFY.NS** | 8 | 3 | 37.50% | 12.50% | -25.00% | 0.2000 | 0.0952 | -0.1048 | -2 | Pro-cyclical BUY shifts in bear trend |
| **NESTLEIND.NS** | 21 | 0 | 23.81% | 23.81% | 0.00% | 0.1923 | 0.1923 | 0.0000 | 0 | **Identical (100% agreement)** |
| **NTPC.NS** | 21 | 0 | 33.33% | 33.33% | 0.00% | 0.1667 | 0.1667 | 0.0000 | 0 | **Identical (100% agreement)** |
| **POWERGRID.NS** | 22 | 5 | 59.09% | 50.00% | -9.09% | 0.4117 | 0.3254 | -0.0863 | -2 | Churn on borderline probabilities |
| **SBIN.NS** | 22 | 0 | 22.73% | 22.73% | 0.00% | 0.1852 | 0.1852 | 0.0000 | 0 | **Identical (100% agreement)** |
| **TCS.NS** | 22 | 6 | 72.73% | 63.64% | -9.09% | 0.4227 | 0.4159 | -0.0068 | -2 | SELL confidence softened under 0.40 |
| **TECHM.NS** | 22 | 3 | 36.36% | 36.36% | 0.00% | 0.3990 | 0.2545 | -0.1445 | 0 | Missed sole true BUY via gating |
| **WIPRO.NS** | 22 | 1 | 27.27% | 22.73% | -4.54% | 0.2479 | 0.1852 | -0.0627 | -1 | Minor SELL margin softening |

**Conclusion**: Replay degradation is **strictly concentrated in 5 tickers**, with TCS and INFY accounting for 50% of all changed decisions. 6 of 11 tickers were completely immune to churn.

---

## 12. Class-Level Replay Analysis

Audit from [replay_class_comparison.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/replay_class_comparison.csv):

### Gated (Production 0.40 Threshold):
| Class | Support | Base Pred | Opt Pred | Base F1 | Opt F1 | $\Delta$ F1 | Base Prec / Rec | Opt Prec / Rec |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **BUY** | 10 | 7 | 8 | 0.1176 | **0.0000** | **-0.1176** | 14.3% / 10.0% | **0.0% / 0.0%** |
| **HOLD** | 73 | 189 | 192 | 0.4504 | 0.4377 | **-0.0127** | 31.2% / 80.8% | 30.2% / 79.5% |
| **SELL** | 144 | 31 | 27 | 0.2400 | 0.1871 | **-0.0529** | 67.7% / 14.6% | 59.3% / 11.1% |
| **Macro F1** | 227 | — | — | **0.2693** | **0.2083** | **-0.0610** | — | — |

### Ungated (Raw Argmax — Walk-Forward Equivalence):
| Class | Support | Base Pred | Opt Pred | Base F1 | Opt F1 | $\Delta$ F1 | Base Prec / Rec | Opt Prec / Rec |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **BUY** | 10 | 64 | 78 | 0.1351 | 0.1136 | **-0.0215** | 7.8% / 50.0% | 6.4% / 50.0% |
| **HOLD** | 73 | 87 | 80 | 0.3000 | 0.3399 | **+0.0399** | 27.6% / 32.9% | 32.5% / 35.6% |
| **SELL** | 144 | 76 | 69 | 0.4455 | 0.4319 | **-0.0136** | 64.5% / 34.0% | 66.7% / 31.9% |
| **Macro F1** | 227 | — | — | **0.2935** | **0.2951** | **+0.0016** | — | — |

**Crucial Finding**: Under the identical raw argmax inference rule used in walk-forward evaluation, **Challenger is superior to Baseline on the replay ($\Delta \text{ Macro F1} = +0.0016$)**. The apparent degradation on the replay is an artifact of the interaction between **extreme class rarity (10 true BUYs)** and the **hard 0.40 gating cliff**.

---

## 13. Regime Analysis

Audit from [replay_regime_comparison.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/replay_regime_comparison.csv):

| Regime | Records | Mean Return | True SELL % | True BUY % | Base Acc | Opt Acc | $\Delta$ Acc | Base Macro F1 | Opt Macro F1 | $\Delta$ Macro F1 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Consolidation (Ret $\ge -1.5\%$)** | 31 | -0.66% | 29.0% | 9.7% | 51.61% | 48.39% | -3.22% | 0.3810 | 0.2667 | -0.1143 |
| **Moderate Decline ($-3.0\% \le \text{Ret} < -1.5\%$)** | 72 | -2.25% | 56.9% | 5.6% | 37.50% | 33.33% | -4.17% | 0.2315 | 0.2066 | -0.0249 |
| **Severe Correction ($\text{Ret} < -3.0\%$)** | 124 | -3.80% | 75.8% | 2.4% | 30.65% | 28.23% | -2.42% | 0.2071 | 0.1868 | -0.0203 |

In the severe correction regime (124 records), where 75.8% of stocks experienced forward drops exceeding their hurdle, Challenger accuracy and Macro F1 closely tracked Baseline. The primary Macro F1 drop occurred during consolidation days where Challenger made 2 pro-cyclical BUY calls on INFY that failed.

---

## 14. Temporal Analysis

Audit from [replay_temporal_comparison.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/replay_temporal_comparison.csv):

| Time Period | Sessions | Records | Mean Return | Base Acc | Opt Acc | $\Delta$ Acc | Base Macro F1 | Opt Macro F1 | $\Delta$ Macro F1 | Net Correct |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Early (Aug 17 - Aug 28)** | 8 | 71 | -2.12% | 29.58% | 32.39% | **+2.81%** | 0.1850 | 0.1993 | **+0.0143** | **+2** |
| **Middle (Aug 31 - Sep 10)** | 8 | 81 | -3.37% | 37.04% | 30.86% | **-6.18%** | 0.3251 | 0.1997 | **-0.1254** | **-5** |
| **Late (Sep 11 - Sep 22)** | 7 | 75 | -3.07% | 40.00% | 34.67% | **-5.33%** | 0.2602 | 0.2260 | **-0.0342** | **-4** |

In the early replay period, Challenger **outperformed Baseline** in both accuracy (+2.81%) and Macro F1 (+0.0143). The underperformance emerged during the peak drawdown of early September (Middle period) due to TCS margin softening.

---

## 15. Distribution Shift Analysis

Comparison between training data (2021 to August 2026) and frozen replay:
- **Historical Walk-Forward Test Partitions**:
  - Predicted BUY: $38.33\%$
  - Predicted HOLD: $46.25\%$
  - Predicted SELL: $15.42\%$
- **Frozen Replay (Aug-Sep 2026)**:
  - Actual BUY: **4.41%** (10 records)
  - Actual HOLD: **32.16%** (73 records)
  - Actual SELL: **63.44%** (144 records)
  - Mean forward return: **-2.88%**

The frozen replay represents an acute macroeconomic regime shift into a market downturn. The model was trained primarily on neutral-to-bullish conditions from 2021-2026, creating an external stress test on directional accuracy.

---

## 16. Hyperparameter Generalization Analysis

Audit from [hyperparameter_generalization.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/hyperparameter_generalization.csv):

- **BAJAJFINSV.NS**: `max_depth=5, min_child=9, lr=0.0989, n_est=300`. Replay churn: **0**. Replay $\Delta = 0.0000$.
- **HCLTECH.NS**: `max_depth=3, min_child=14, lr=0.0437, n_est=300`. Replay churn: **0**. Replay $\Delta = 0.0000$.
- **HINDUNILVR.NS**: `max_depth=6, min_child=11, lr=0.0549, n_est=200`. Replay churn: **0**. Replay $\Delta = 0.0000$.
- **INFY.NS**: `max_depth=5, min_child=6, lr=0.0627, n_est=400`. Replay churn: 3. Replay $\Delta = -0.1048$. Low child weight ($6$) and high tree count ($400$) contributed to slight over-sensitivity in BUY probabilities.
- **NESTLEIND.NS**: `max_depth=4, min_child=13, lr=0.0346, n_est=300`. Replay churn: **0**. Replay $\Delta = 0.0000$.
- **NTPC.NS**: `max_depth=6, min_child=7, lr=0.0638, n_est=350`. Replay churn: **0**. Replay $\Delta = 0.0000$.
- **POWERGRID.NS**: `max_depth=3, min_child=15, lr=0.0689, n_est=350`. Replay churn: 5. Replay $\Delta = -0.0863$.
- **SBIN.NS**: `max_depth=5, min_child=6, lr=0.0821, n_est=250`. Replay churn: **0**. Replay $\Delta = 0.0000$.
- **TCS.NS**: `max_depth=4, min_child=12, lr=0.0809, n_est=300`. Replay churn: 6. Replay $\Delta = -0.0068$. Higher learning rate ($0.0809$) and regularized depth ($4$) produced softer margin distributions near the 0.40 threshold.
- **TECHM.NS**: `max_depth=3, min_child=10, lr=0.0242, n_est=200`. Replay churn: 3. Replay $\Delta = -0.1445$.
- **WIPRO.NS**: `max_depth=6, min_child=13, lr=0.0999, n_est=250`. Replay churn: 1. Replay $\Delta = -0.0627$.

Across 11 tickers, parameter selections were well-regularized (median depth 5, median child weight 11). Runaway tree depth or overfitting was not observed.

---

## 17. Model Selection Bias Analysis

The optimization evaluated 50 trials $\times$ 4 folds per ticker ($2,200$ total fits).
- **Selection Criterion**: Mean out-of-fold Macro F1 across the 4 validation test splits.
- **Selection Bias Risk**: Because the validation folds served as both the search objective and the primary reporting metric, some degree of selection bias is inherent in any hyperparameter search.
- **Mitigation & Verification**: Overfitting diagnostics confirmed that the train-test Macro F1 gap actually **contracted** ($+0.6734 \to +0.6424$) and test log-loss remained flat ($1.1201 \to 1.1236$). The OOT improvement was not an artifact of unconstrained training fitting.

---

## 18. Statistical Methodology Audit

Audit of the paired clustered bootstrap ($N=2000$ resamples) in [bootstrap_methodology_audit.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/bootstrap_methodology_audit.csv):
1. **Cluster Definition**: Clustered on `market_date` ($240$ unique calendar session clusters). This strictly accounts for cross-sectional market correlation across stocks evaluated on the same trading day.
2. **Reconciliation of Discrepancies**:
   - Reported Fold Macro Mean Delta: $\mathbf{+0.0529}$ ($0.3328 - 0.2799$).
   - Bootstrap Point Delta: $\mathbf{+0.0398}$ (95% CI $[+0.0283, +0.0510]$).
   - **Explanation**: The aggregate report uses the unweighted macro-average across 44 folds ($\frac{1}{44}\sum \text{F1}_{\text{fold}}$), weighting each fold equally. The bootstrap pools all $2,640$ observations into a unified micro-level confusion matrix before computing precision, recall, and F1. Both estimands are positive, statistically significant ($p < 0.0001$), and methodologically valid.

---

## 19. Calibration Gate Adjudication

Tier 3 Gate Requirement: $\text{ECE} \le 0.08$.
- Walk-Forward Baseline ECE: $0.1052$
- Walk-Forward Challenger ECE: $0.1137$ ($\Delta = +0.0085$)
- Frozen Replay Baseline ECE: $0.0890$
- Frozen Replay Challenger ECE: $0.0510$ ($\Delta = -0.0380$)

**Verdict: CALIBRATION GATE NOT MET**.  
While Challenger improved calibration on the replay ($0.0510 \le 0.08$), the primary governing gate is computed on the purged walk-forward cross-validation partitions ($0.1137 > 0.08$). As established in EXP-3, temperature scaling substantially improves raw calibration but does not bring ECE below $0.08$. Per strict protocol, the gate is classified as **FAILED**.

---

## 20. Economic Adjudication

Replay forward return profiles (227 records):
- **BUY Mean Forward Return**:
  - Baseline: $-1.37\%$ (Loss rate: $85.71\%$)
  - Challenger: $-2.31\%$ (Loss rate: $87.50\%$)
- **SELL Mean Forward Return**:
  - Baseline: $-3.39\%$ (Adverse rate: $16.13\%$)
  - Challenger: $-2.82\%$ (Adverse rate: $22.22\%$)
- **Walk-Forward OOT BUY Mean Return**:
  - Baseline: $-0.25\%$
  - Challenger: **+0.24%** (Statistically superior, $p = 0.0180$, 95% CI $[+0.03\%, +0.38\%]$)

In walk-forward cross-validation, Challenger generated economically positive BUY returns ($+0.24\%$). In the frozen replay bear market, all BUY signals suffered negative returns due to the market downturn, with Challenger experiencing slight adverse drag from 3 false-positive INFY BUY recommendations.

---

## 21. Production Immutability Verification

Production state was audited and documented in [production_integrity_audit.json](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/post_exp5_adjudication/production_integrity_audit.json):
- **Model Registry**: Total 303, ACTIVE 51. Zero modifications (**PASS**).
- **Saved Models Directory**: Exactly 759 files. Byte hash verified (**PASS**).
- **Prediction History**: 1,691 total records (1,083 evaluated, 604 pending). Zero modifications (**PASS**).
- **Feature Pipeline Hash**: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862` (**PASS**).
- **Frozen Replay Parquet SHA256**: `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee` (**PASS**).
- **Production Code**: Zero modifications to `src/ml/trainer.py`, `src/pipeline/*`, `src/features/*`, etc. (**PASS**).

---

## 22. Root-Cause Classification

The root cause of the post-EXP-5 divergence is classified as:

> **Root Cause B: SUPERIOR WALK-FORWARD, EXTERNAL GENERALIZATION TRADEOFF UNDER REGIME SHIFT AND THRESHOLD GATING SENSITIVITY**

The divergence is not caused by implementation errors, feature leakage, or data corruption. Rather:
1. Walk-forward cross validation proved real, robust, and statistically significant out-of-fold improvements under standard metric computation across 5 years of historical market conditions.
2. The frozen replay represents an acute out-of-time market correction with severe class imbalance ($4.4\%$ BUYs).
3. The production gating rule ($0.40$ threshold) interacted with borderline probability predictions in 3 specific tickers (TCS, INFY, TECHM), converting a flat-to-positive ungated replay result into an apparent Macro F1 collapse.

---

## 23. V2 Candidate Decision

**Candidate Decision: RETAIN PRE-EXP-5 BASELINE**

Although EXP-5-OPT achieved statistical superiority on walk-forward validation:
1. It failed the calibration gate ($\text{ECE} \le 0.08$).
2. It revealed confidence softening near the 0.40 gating threshold on extreme bear regimes.
3. The pre-EXP-5 baseline configuration remains locked, safe, and stable.

---

## 24. Limitations

1. **Replay Sample Size**: The frozen replay subset for the 11 scope tickers contains only 227 records and only 10 true BUY observations. Extreme sample sparsity amplifies metric volatility.
2. **Fixed Gating Threshold**: A rigid $0.40$ confidence threshold creates high cliff sensitivity when calibrated probabilities hover between $0.36$ and $0.42$.

---

## 25. Final Recommendation

1. **Retain the Established Baseline as the V2 Candidate**:
   - Features: Canonical V1 57 features (`canonical_v1`)
   - Target: $H=10$, dynamic ATR hurdle ($\theta_{\min}=1.00\%, \alpha=1.0$)
   - Weighting: `EXP-2-SQRT` class weighting
   - Calibration: `EXP-3-TEMP` multiclass temperature scaling
   - XGBoost: Fixed baseline configuration (`max_depth=4, lr=0.05, n_est=150, subsample=0.80, colsample=0.80, min_child=8`)
2. **Record EXP-5 as an Offline Research Benchmark**:
   - The Optuna configurations and findings provide valuable insights into per-ticker capacity limits and threshold interactions.
3. **No Additional Experimentation Authorized**:
   - EXP-5 was the final authorized experiment of the locked V2 redesign.

---

# Explicit Answers to Mandatory Questions

### Question 1: Was the EXP-5 walk-forward improvement real and methodologically valid?
**YES**.  
Evaluated across 44 purged walk-forward folds without temporal leakage. Macro F1 improved across 11/11 tickers ($\Delta = +0.0529$), with paired clustered bootstrap confirming statistical significance ($p = 0.0000$, 95% CI $[+0.0283, +0.0510]$). Train-test generalization gaps did not expand.

### Question 2: Was the 227-record frozen replay comparison valid?
**YES**.  
The 227 records represent 100% of all frozen replay observations belonging to the 11 experiment tickers. Targets, labels, and 57 canonical features were verified to be byte-identical between conditions.

### Question 3: Why did EXP-5 improve walk-forward performance but degrade frozen replay Macro F1?
The replay spanned an intense bear correction where ground truth BUYs collapsed to 4.4% (10 records). Under un-gated raw argmax, Challenger actually outperformed Baseline on the replay (+0.0016 Macro F1). However, under the 0.40 confidence gating rule, Challenger missed the single true BUY caught by Baseline due to a 0.363 probability (falling just under 0.40), dropping BUY F1 to exactly 0.0000. Additionally, TCS SELL predictions softened from 0.44 to 0.37-0.39, shifting 4 correct SELLs to HOLD.

### Question 4: Is the replay degradation broad or concentrated?
**CONCENTRATED**.  
In 6 out of 11 tickers (54.5%), Baseline and Challenger made 100% identical predictions (0 transitions). The degradation was concentrated primarily in TCS (6 transitions) and INFY (3 transitions).

### Question 5: Is the degradation caused primarily by ticker, class, regime, time period, hyperparameter configuration, or implementation?
Primarily driven by **CLASS (BUY minority collapse in an acute bear regime)** and **CONFIDENCE GATING INTERACTION (0.40 threshold truncation)**, concentrated in **3 TICKERS (TCS, INFY, TECHM)** during a **SEVERE MARKET CORRECTION REGIME**.

### Question 6: Does EXP-5 have a genuine generalization problem?
**PARTIAL GENERALIZATION CONCERN**. Under raw classification, generalization is preserved. Under production confidence gating in bear regimes, Challenger exhibited margin softening near 0.40 in TCS and slight pro-cyclical BUY propensity in INFY.

### Question 7: Does the calibration gate remain failed?
**YES (CALIBRATION GATE NOT MET)**.  
Walk-forward Challenger ECE is 0.1137, which fails the locked requirement of $\text{ECE} \le 0.08$.

### Question 8: Should EXP-5-OPT become the V2 candidate?
**RETAIN BASELINE**.  
Challenger is not promoted due to failing the calibration gate and exhibiting margin-softening vulnerabilities on the frozen historical replay.

### Question 9: Does the evidence justify any additional experiment?
**NO ADDITIONAL EXPERIMENT AUTHORIZED BY THIS AUDIT**.
