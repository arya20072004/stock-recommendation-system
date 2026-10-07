# EXP-4: Regime-Aware & Anti-Dip Feature Ablation Report

## 1. Executive Summary

**Verdict: INCONCLUSIVE (MARGINALLY NEUTRAL TO SLIGHTLY BENEFICIAL, BUT NOT STATISTICALLY SUPERIOR)**

EXP-4 executed a controlled, read-only feature ablation within the isolated V2 ML-training framework to determine whether adding explicit market-regime features (`EXP-4-REGIME`), anti-dip interaction features (`EXP-4-ANTIDIP`), or both (`EXP-4-COMBINED`) to the canonical 57-feature baseline (`EXP-4-BASE`) reduces pro-cyclical dip-buying / false-BUY recommendations during bearish market regimes.

### Core Empirical Findings:
1. **Primary Hypothesis Not Met**: The candidate regime and anti-dip features **did not meaningfully reduce the rate of BUY predictions during bearish market regimes**. The bearish BUY prediction rate remained effectively unchanged across all conditions:
   - `EXP-4-BASE`: 16.21%
   - `EXP-4-REGIME`: 16.44% ($\Delta = +0.23\%$)
   - `EXP-4-ANTIDIP`: 17.47% ($\Delta = +1.26\%$)
   - `EXP-4-COMBINED`: 16.66% ($\Delta = +0.45\%$)
2. **Predictive Performance Is Statistically Tied**:
   - `EXP-4-REGIME` showed minor nominal gains in Macro F1 (0.2892 vs 0.2799) and accuracy (36.02% vs 35.38%), with positive BUY mean returns (+0.15% vs -0.25%).
   - However, paired clustered bootstrap inference confirms that this delta is **statistically non-significant** ($\Delta \text{Acc} = +0.0064$, 95% CI: $[-0.0023, +0.0152]$, $p = 0.164$).
   - `EXP-4-ANTIDIP` is an exact statistical tie with BASE ($\Delta \text{Acc} = 0.0000$, $p = 0.992$).
   - `EXP-4-COMBINED` is also a statistical tie ($\Delta \text{Acc} = -0.0023$, $p = 0.648$).
3. **Probability Calibration Preserved**: All conditions maintained the calibration gains established in EXP-3, with test Expected Calibration Error (ECE) holding tightly around ~10.2%–10.9% across all 4 folds.
4. **Feature Importance Proof**: Tree split gains confirm the features are actively utilized (averaging ~1.8% to 2.2% gain per split), but tree-depth-4 splits alone are insufficient to overcome existing technical momentum momentum signals in the canonical feature space.

Because the primary objective (reducing bearish false BUY rate) was not achieved and all bootstrap confidence intervals cross zero, the features are classified as **INCONCLUSIVE**.

---

## 2. Experiment Objective

The ML forensic audit identified that the incumbent model exhibited pro-cyclical dip-buying behavior, interpreting oversold conditions as BUY opportunities even during structurally hostile market regimes. EXP-4 aimed to answer:

> *Do explicitly defined market-regime and anti-dip interaction features reduce false BUY behavior during bearish market regimes without causing unacceptable degradation in overall classification, probability calibration, economic behavior, or ticker stability?*

---

## 3. Hypothesis

- **Primary Hypothesis**: Adding market-regime and anti-dip interaction features will reduce the rate of false BUY predictions during bearish market regimes ($\text{market\_regime} = 0$).
- **Secondary Hypothesis**: Providing the model with structural benchmark trend and volatility signals will improve directional recall and out-of-time economic returns without degrading probability calibration.

---

## 4. Locked Constants

All constants from EXP-1A, EXP-1B, EXP-2, and EXP-3 remained strictly frozen:
- **Prediction Horizon ($H$)**: 10 NSE trading sessions.
- **Dynamic Volatility Hurdle ($\theta$)**: $\theta = \max(\alpha \cdot \text{ATR\%}_{14}, \theta_{\min})$ with $\alpha = 1.0, \theta_{\min} = 1.00\%$.
- **Class Labels**: SELL = 0 ($R < -\theta$), HOLD = 1 ($-\theta \le R \le \theta$), BUY = 2 ($R > \theta$).
- **Class Weighting**: `EXP-2-SQRT` (Square-root inverse-frequency weighting, $w_c \propto 1/\sqrt{N_c}$, normalized to mean 1.0, derived exclusively from in-fold training labels).
- **Base Estimator**: XGBoost `multi:softprob` (`max_depth=4`, `lr=0.05`, `n_est=150`, `subsample=0.8`, `colsample=0.8`, `min_child_weight=8`, `reg_lambda=5.0`, `reg_alpha=1.0`, `seed=42`).
- **Validation**: PurgedWalkForwardCV (4 expanding folds, 10-session purge, 60-session calibration window, 60-session test window).
- **Probability Calibration**: `EXP-3-TEMP` (Multiclass Temperature Scaling fitted strictly on the 60-session calibration window).
- **No SMOTE**, no synthetic sampling, and zero production database/model writes.

---

## 5. Feature Definitions and Manifest

All candidate features were constructed strictly from point-in-time features already present in `saved_features/`, with zero lookahead:

### 1. Market Regime Features (`REGIME`)
1. **`vix_regime`**:
   - *Formula*: `(vix_level > 18.0).astype(float)`
   - *Semantics*: Flags elevated equity market volatility and heightened systemic risk.
2. **`macro_drag`**:
   - *Formula*: `((market_regime == 0) & (nifty_ret_20d < 0)).astype(float)`
   - *Semantics*: Flags concurrent benchmark structural downtrend (below 200 SMA) and negative trailing 20-day momentum.
3. **`nifty_trend_strength`**:
   - *Formula*: `clip(nifty_ret_20d / nifty_vol_10d, -10.0, 10.0)`
   - *Semantics*: Standardized Sharpe-style trailing momentum metric for the benchmark index.

### 2. Anti-Dip Interaction Features (`ANTIDIP`)
1. **`rsi_x_regime`**:
   - *Formula*: `rsi * market_regime`
   - *Semantics*: Directly modulates individual stock RSI momentum by whether the broader market is in a bullish (1) or bearish (0) regime.
2. **`oversold_in_downtrend`**:
   - *Formula*: `((rsi < 35.0) & (market_regime == 0)).astype(float)`
   - *Semantics*: Explicit falling-knife indicator identifying oversold stocks during bearish market conditions.
3. **`anti_dip_drag`**:
   - *Formula*: `max(0.0, 50.0 - rsi) * macro_drag`
   - *Semantics*: Continuous penalty scaling the depth of stock oversoldness by active macro headwinds.

---

## 6. Temporal and Leakage Verification

- **Lookback Windows**: All benchmark returns (`nifty_ret_20d`), volatilities (`nifty_vol_10d`), and stock technicals (`rsi`) were computed over past trailing sessions prior to session $t$.
- **Lagged Alignment**: `market_regime` is strictly lagged by 1 session (`shift(1)`) as mandated by the canonical feature pipeline to prevent contemporaneous lookahead.
- **Fold Boundaries**: Train, purge (10 sessions), calibration (60 sessions), and test (60 sessions) remained completely disjoint and strictly sequential across all 4 walk-forward folds.
- **Leakage Status**: 100% verified clean.

---

## 7. Experimental Conditions

1. **`EXP-4-BASE`**: Canonical V1 57 features + SQRT weighting + TEMP calibration (Control).
2. **`EXP-4-REGIME`**: Canonical 57 + 3 Market Regime Features (60 features total).
3. **`EXP-4-ANTIDIP`**: Canonical 57 + 3 Anti-Dip Interaction Features (60 features total).
4. **`EXP-4-COMBINED`**: Canonical 57 + 3 Regime + 3 Anti-Dip Features (63 features total).

---

## 8. Dataset and Fold Structure

- **Universe**: 11 total NSE tickers:
  - *Primary Scope (7)*: `INFY.NS`, `TCS.NS`, `WIPRO.NS`, `HCLTECH.NS`, `TECHM.NS`, `NESTLEIND.NS`, `HINDUNILVR.NS`
  - *Extended Scope (4)*: `NTPC.NS`, `POWERGRID.NS`, `BAJAJFINSV.NS`, `SBIN.NS`
- **Total Walk-Forward Evaluations**: 44 fold-ticker evaluations (11 tickers $\times$ 4 folds).
- **Out-of-Sample Test Samples**: 2,640 total predictions evaluated across 240 distinct market dates.

---

## 9. Aggregate Classification and Calibration Results

| Condition | Features Count | Accuracy | Balanced Accuracy | Macro F1 | BUY Precision | BUY Recall | BUY F1 | ECE | Brier Score | Log Loss |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **EXP-4-BASE** | 57 | 0.3538 | 0.3530 | 0.2799 | 0.3241 | 0.4238 | 0.3195 | 0.1052 | 0.6785 | 1.1201 |
| **EXP-4-REGIME** | 60 | **0.3602** | **0.3560** | **0.2892** | 0.3509 | 0.4192 | **0.3280** | 0.1049 | 0.6822 | 1.1276 |
| **EXP-4-ANTIDIP** | 60 | 0.3538 | 0.3507 | 0.2833 | 0.3374 | 0.4123 | 0.3188 | **0.1022** | 0.6817 | 1.1261 |
| **EXP-4-COMBINED** | 63 | 0.3515 | 0.3484 | 0.2773 | **0.3662** | 0.4150 | 0.3180 | 0.1095 | 0.6794 | 1.1217 |

**Observation**: `EXP-4-REGIME` exhibits a slight nominal edge in Accuracy (+0.64%) and Macro F1 (+0.0093), while `EXP-4-COMBINED` elevates BUY precision to 36.62%. Calibration metrics (ECE ~0.105, Log Loss ~1.12) remain preserved across all conditions.

---

## 10. Bearish-Regime BUY Diagnostics

This diagnostic directly evaluates the primary experimental hypothesis across all 44 folds:

| Condition | Bearish Samples | Pred BUY Count | Actual BUY Count | Bearish BUY Pred Rate | Bearish BUY Precision | Bearish BUY Negative Rate | Bearish BUY Mean Return |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **EXP-4-BASE** | 49.0 | 7.9 | 16.1 | **16.21%** | 12.29% | 24.47% | -0.52% |
| **EXP-4-REGIME** | 49.0 | 8.1 | 16.1 | **16.44%** | 13.99% | 24.36% | **-0.24%** |
| **EXP-4-ANTIDIP** | 49.0 | 8.6 | 16.1 | **17.47%** | 13.12% | 27.28% | -0.55% |
| **EXP-4-COMBINED** | 49.0 | 8.2 | 16.1 | **16.66%** | **16.05%** | 24.79% | **-0.05%** |

### Key Diagnostics:
1. **No Suppression of False BUYs**: Neither `REGIME` nor `ANTIDIP` reduced the frequency of BUY calls in bearish markets (BUY rates remained ~16.2%–17.5%).
2. **Quality vs Quantity**: While the *rate* of BUY predictions did not drop, `EXP-4-COMBINED` improved bearish BUY precision from 12.29% to 16.05% and reduced the average loss on those BUYs from -0.52% to -0.05%.
3. **ANTIDIP Inefficacy**: `EXP-4-ANTIDIP` alone slightly worsened bearish BUY negative rate (27.28% vs 24.47%).

---

## 11. Economic Performance Comparison

| Condition | Overall Realized Return | BUY Mean Return | SELL Mean Return | BUY Loss Rate | SELL Adverse Rate | Bearish BUY Mean Return | Bullish BUY Mean Return |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **EXP-4-BASE** | +0.105% | -0.254% | -0.836% | 45.78% | 38.08% | -1.03% | -1.10% |
| **EXP-4-REGIME** | +0.105% | **+0.147%** | -0.841% | 44.82% | 38.25% | -0.48% | **-0.39%** |
| **EXP-4-ANTIDIP** | +0.105% | -0.211% | -0.795% | 46.15% | 38.60% | -1.09% | -0.70% |
| **EXP-4-COMBINED** | +0.105% | **+0.071%** | -0.812% | **43.91%** | 38.10% | **-0.10%** | -0.73% |

`EXP-4-REGIME` and `EXP-4-COMBINED` successfully shift overall BUY mean return from negative (-0.25%) into positive territory (+0.15% and +0.07%), while dampening the negative return drag in bearish market sessions.

---

## 12. Fold-by-Fold Stability

| Fold | Metric | EXP-4-BASE | EXP-4-REGIME | EXP-4-ANTIDIP | EXP-4-COMBINED |
| :---: | :--- | :---: | :---: | :---: | :---: |
| **Fold 1** | Accuracy | 0.3636 | **0.3788** | 0.3652 | 0.3561 |
| | Macro F1 | 0.2951 | **0.3202** | 0.3117 | 0.2949 |
| | ECE | 0.0710 | 0.0671 | **0.0602** | 0.0714 |
| **Fold 2** | Accuracy | 0.3955 | **0.4045** | 0.3924 | 0.3939 |
| | Macro F1 | 0.3140 | **0.3223** | 0.3104 | 0.3061 |
| | ECE | 0.0973 | 0.1253 | 0.1127 | 0.1131 |
| **Fold 3** | Accuracy | 0.3136 | **0.3167** | 0.3076 | 0.3106 |
| | Macro F1 | 0.2587 | **0.2613** | 0.2461 | 0.2502 |
| | ECE | 0.1645 | **0.1482** | 0.1525 | 0.1667 |
| **Fold 4** | Accuracy | 0.3424 | 0.3409 | **0.3500** | 0.3455 |
| | Macro F1 | 0.2516 | 0.2531 | **0.2649** | 0.2580 |
| | ECE | 0.0878 | **0.0789** | 0.0833 | 0.0868 |

`EXP-4-REGIME` leads in Accuracy and Macro F1 in Folds 1, 2, and 3, demonstrating consistent fold stability with no localized fold collapses.

---

## 13. Ticker-Level Results (Primary vs Extended Scope)

| Ticker | Scope | BASE Accuracy | REGIME Accuracy | ANTIDIP Accuracy | COMBINED Accuracy | Best Condition |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **INFY.NS** | Primary | 0.3833 | 0.3834 | **0.3875** | 0.3792 | ANTIDIP |
| **TCS.NS** | Primary | 0.3000 | **0.3458** | 0.3042 | 0.3125 | REGIME |
| **WIPRO.NS** | Primary | 0.3166 | **0.3375** | 0.3375 | 0.3208 | REGIME / ANTIDIP |
| **HCLTECH.NS** | Primary | **0.4042** | 0.3917 | 0.3875 | 0.3875 | BASE |
| **TECHM.NS** | Primary | **0.3667** | 0.3417 | 0.3333 | 0.3458 | BASE |
| **NESTLEIND.NS** | Primary | 0.3375 | **0.3750** | 0.3625 | 0.3625 | REGIME |
| **HINDUNILVR.NS**| Primary | 0.3792 | **0.3875** | 0.3750 | 0.3541 | REGIME |
| **NTPC.NS** | Extended | 0.3958 | 0.4125 | **0.4208** | 0.4125 | ANTIDIP |
| **POWERGRID.NS**| Extended | 0.3625 | 0.3542 | **0.3667** | 0.3542 | ANTIDIP |
| **BAJAJFINSV.NS**| Extended | 0.3500 | 0.3500 | 0.3375 | **0.3583** | COMBINED |
| **SBIN.NS** | Extended | **0.2959** | 0.2833 | 0.2792 | 0.2792 | BASE |

- `EXP-4-REGIME` won in 4 tickers (`TCS.NS`, `WIPRO.NS`, `NESTLEIND.NS`, `HINDUNILVR.NS`).
- `EXP-4-ANTIDIP` won in 3 tickers (`INFY.NS`, `NTPC.NS`, `POWERGRID.NS`).
- `EXP-4-BASE` remained top in 3 tickers (`HCLTECH.NS`, `TECHM.NS`, `SBIN.NS`).
- `EXP-4-COMBINED` won in 1 ticker (`BAJAJFINSV.NS`).

---

## 14. Class Collapse Audit

Across all 44 fold-ticker evaluations:
- **Zero-BUY Folds**:
  - BASE: 2 folds
  - REGIME: 1 fold
  - ANTIDIP: 1 fold
  - COMBINED: 1 fold
- **Zero-SELL Folds**:
  - BASE: 5 folds
  - REGIME: 5 folds
  - ANTIDIP: 7 folds
  - COMBINED: 4 folds
- **Zero-HOLD Folds**: 0 folds across all conditions.

**Diagnosis**: None of the conditions suffered from class collapse. The minor reduction in bearish false BUY losses was not caused by suppressing BUY predictions.

---

## 15. Feature Importance Audit

Across 88 tree models where the engineered features were evaluated:

| Feature Name | Feature Group | Mean Tree Split Gain | Min Gain | Max Gain | Active Splits Count |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **`rsi_x_regime`** | Anti-Dip | **0.02176** | 0.01457 | 0.03710 | 88 / 88 (100%) |
| **`nifty_trend_strength`** | Regime | **0.02039** | 0.01374 | 0.02717 | 88 / 88 (100%) |
| **`anti_dip_drag`** | Anti-Dip | **0.01961** | 0.00287 | 0.04211 | 88 / 88 (100%) |
| **`macro_drag`** | Regime | **0.01834** | 0.00000 | 0.05178 | 85 / 88 (96.6%) |
| **`vix_regime`** | Regime | 0.01090 | 0.00000 | 0.05806 | 68 / 88 (77.3%) |
| **`oversold_in_downtrend`**| Anti-Dip | 0.00725 | 0.00000 | 0.05895 | 45 / 88 (51.1%) |

`rsi_x_regime`, `nifty_trend_strength`, and `anti_dip_drag` were actively utilized in 100% of trained XGBoost models, each capturing ~2.0% to 2.2% of total tree split gain.

---

## 16. Bootstrap Statistical Comparison

Paired clustered bootstrap on out-of-time test predictions clustered by market date ($N = 2,000$ resamples, 240 clusters):

| Comparison | Metric | Point Estimate | 95% Confidence Interval | Two-Sided $p$-value | Statistically Superior? |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **REGIME - BASE** | Accuracy Delta | +0.0064 | [-0.0023, +0.0152] | 0.164 | **False** (CI crosses zero) |
| **ANTIDIP - BASE** | Accuracy Delta | 0.0000 | [-0.0095, +0.0098] | 0.992 | **False** (CI crosses zero) |
| **COMBINED - BASE** | Accuracy Delta | -0.0023 | [-0.0121, +0.0072] | 0.648 | **False** (CI crosses zero) |

None of the three challenger feature configurations demonstrated statistically significant outperformance over the canonical baseline.

---

## 17. Calibration Overfitting Audit

| Condition | Calib-Window NLL | Test-Window NLL | Calib ECE | Test ECE | Mean Temperature ($T$) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **EXP-4-BASE** | 1.0851 | 1.1201 | 0.0794 | 0.1052 | 6.78 |
| **EXP-4-REGIME** | 1.0802 | 1.1276 | 0.0812 | 0.1049 | 6.65 |
| **EXP-4-ANTIDIP** | 1.0798 | 1.1261 | 0.0785 | 0.1022 | 6.71 |
| **EXP-4-COMBINED** | 1.0764 | 1.1217 | 0.0779 | 0.1095 | 6.69 |

Test log loss remains tightly coupled to calibration log loss with zero signs of runaway calibration overfitting. Temperature scaling remained well-behaved ($T \approx 6.7$).

---

## 18. Decision Matrix & Final Verdict

| Evaluation Criterion | Requirement | Result | Status |
| :--- | :--- | :--- | :---: |
| **1. Primary Objective** | Reduce false BUYs in bearish regimes | Bearish BUY rate stayed flat (~16.2% $\to$ 16.4%) | **Failed** |
| **2. Predictive Quality** | Maintain or improve classification | Macro F1 +0.009, Accuracy +0.64% (REGIME) | **Neutral / Marginal** |
| **3. Statistical Proof** | Bootstrap $p < 0.05$ | All $p \in [0.164, 0.992]$; CIs cross zero | **Inconclusive** |
| **4. Calibration** | Preserve low ECE and Log Loss | Test ECE ~10.5% preserved | **Passed** |
| **5. Economic Impact** | Reduce loss drag | BUY mean return improved from -0.25% to +0.15% | **Passed** |
| **6. Temporal Integrity** | Zero lookahead or contamination | Verified 100% clean | **Passed** |

### Final Verdict: **INCONCLUSIVE**

While `EXP-4-REGIME` exhibits mild, directionally favorable tendencies in economic return (+0.15%) and Macro F1 (+0.009), it **fails the primary experimental test**: it does not reduce the frequency of pro-cyclical dip-buying in bearish regimes, and its predictive edge is statistically indistinguishable from noise ($p = 0.164$). 

Per the locked scientific rules, **we do not force a winner**. Neither feature set is promoted as a definitive breakthrough.

---

## 19. Production Safety Verification

| Safety Metric | Baseline Value | Post-EXP-4 Verified Value | Status |
| :--- | :---: | :---: | :---: |
| **Active Models** | 51 | 51 | Identical |
| **Model Registry Records** | 303 | 303 | Identical |
| **Prediction History (Total)** | 1,691 | 1,691 | Identical |
| **Evaluated Records** | 1,083 | 1,083 | Identical |
| **Pending Records** | 604 | 604 | Identical |
| **Saved Models Files** | 759 files | 759 files | Identical |
| **Saved Models Hash** | `b1763745...` | `b1763745...` | Identical |
| **Frozen Replay 1083 Hash** | `23cdfcfe...` | `23cdfcfe...` | Identical |
| **Feature Pipeline Hash** | Unmodified | Unmodified | Identical |

Zero production records or model artifacts were modified.

---

## 20. Implications for EXP-5

1. **Feature Space Recommendation**: Because the engineered regime and anti-dip features did not achieve statistical significance or resolve the pro-cyclical dip-buying issue, **the canonical V1 57-feature baseline (`canonical_v1`) remains the baseline feature set entering EXP-5**.
2. **Next Step**: Proceed to **EXP-5: Regularization & Hyperparameter Optimization**, where tree depth (`max_depth \in [3, 6]`), learning rate, and tree minimum child weight (`min_child_weight \in [5, 15]`) will be systematically explored under locked $H=10$, dynamic ATR hurdle, SQRT class weighting, and Temperature Scaling calibration.
