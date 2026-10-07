# V2 Architecture Decision Record (ADR-V2-FINAL)

## 1. Decision Status

**Status: V2 ML DESIGN FROZEN**  
**Candidate Status: PRE-EXP-5 BASELINE RETAINED**  
**Decision Authority: POST-EXP-5 ADJUDICATION & FORENSIC AUDIT**  
**Decision Date: 2026-10-07**  
**Further ML Experiments: NONE AUTHORIZED**

---

## 2. Context & Scope

This Decision Record formally concludes the **V2 Machine Learning Redesign Phase** of the Stock Recommendation System. It establishes the authoritative, binding, and frozen architectural contract governing the V2 candidate model, its training pipeline, calibration procedure, validation invariants, and production boundaries.

### Architectural Boundary:
- **V2 ML Candidate**: Defined exclusively by this document and the companion *Final Frozen V2 Trainer Specification*.
- **V1 Production System**: Remains completely untouched, immutable, and running under existing governance until release promotion gates are formally executed.
- **Experimental Code & Diagnostics**: Experiments EXP-1 through EXP-5 are completed, immutable historical records. All subsequent candidate model generation and readiness testing must derive solely from this frozen specification.

---

## 3. Frozen V2 Candidate Architecture

The V2 candidate model architecture is strictly locked to the following specification:

```text
================================================================================
FROZEN V2 CANDIDATE SPECIFICATION
================================================================================
Target Horizon:            H = 10 Valid NSE Trading Sessions
Price Basis:               Unadjusted Close (Canonical NSE Calendar)
Return Formula:            R(t, 10) = Close(t+10) / Close(t) - 1.0
Volatility Hurdle:         theta = max(alpha * ATR%(14), theta_min)
Hurdle Parameters:         alpha = 1.00, theta_min = 1.00%
Class Encoding:            0 = SELL (R < -theta)
                           1 = HOLD (-theta <= R <= theta)
                           2 = BUY  (R > theta)
Feature Architecture:      canonical_v1 (57 Features)
Feature Pipeline Hash:     f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862
Sampling Strategy:         NO SMOTE (Zero synthetic observations)
Class Weighting:           EXP-2-SQRT (Square-root inverse-frequency, train-fold only)
Model Architecture:        XGBoost Multiclass Classifier (multi:softprob, 3 classes)
Model Hyperparameters:     max_depth=4, learning_rate=0.05, n_estimators=150,
                           subsample=0.80, colsample_bytree=0.80, min_child_weight=8,
                           reg_lambda=5.0, reg_alpha=1.0, gamma=0.0
Calibration Architecture:  EXP-3-TEMP (Multiclass Temperature Scaling, 60-session window)
Validation Architecture:   Purged Walk-Forward CV (4 expanding folds, 10-session purge)
Estimator Granularity:     51 Independent Per-Ticker Estimators
Inference Confidence Gate: 0.40 Probability Threshold (Preserved as-is)
================================================================================
```

---

## 4. Architectural Experiment History (EXP-1 through EXP-5)

Between September 2026 and October 2026, a rigorous, controlled sequence of offline machine learning experiments was executed to evaluate the V2 redesign. Every experiment adhered to strict production isolation, temporal correctness, deterministic seeds, and read-only evaluation:

### EXP-1A: Target Horizon & Formulation ($H=5$ vs $H=10$, Static vs Dynamic Hurdle)
- **Question**: Does extending the forecasting horizon from $H=5$ to $H=10$ NSE sessions with volatility-scaled ATR hurdles improve signal stability and signal-to-noise ratio?
- **Finding**: $H=10$ with dynamic ATR hurdle dramatically reduced whipsaw churn, increased predictive entropy, and improved economic risk-adjusted return over fixed static thresholds.
- **Decision**: **LOCKED $H=10$ NSE trading sessions with dynamic ATR hurdle $\theta = \max(\alpha \cdot \text{ATR\%}_{14}, \theta_{\min})$**.

### EXP-1B: Dynamic Hurdle Multipliers ($\alpha \in \{0.50, 0.75, 1.00, 1.25, 1.50\}$)
- **Question**: What volatility multiplier $\alpha$ and floor $\theta_{\min}$ balance minority class capture (BUY/SELL) against excessive HOLD inertia?
- **Finding**: $\alpha = 1.00$ with $\theta_{\min} = 1.00\%$ established the optimal Pareto frontier between actionable rate ($~45\text{--}50\%$) and directional accuracy. Lower multipliers ($\alpha=0.5$) degraded precision; higher multipliers ($\alpha=1.5$) induced extreme HOLD concentration.
- **Decision**: **LOCKED $\alpha = 1.00, \theta_{\min} = 1.00\%$**.

### EXP-2: Class Imbalance & Sampling Strategy (SMOTE vs Cost-Sensitive Weighting)
- **Question**: Can synthetic oversampling (SMOTE) or sample weighting resolve multi-class imbalance without distorting probability calibration?
- **Finding**: SMOTE was proven destructive: it synthesized points across decision boundaries, severely degraded out-of-sample precision, and warped empirical class priors. Uniform weighting under-represented directional classes. Exact inverse-frequency was overly aggressive on noisy extremes. Square-root inverse-frequency weighting (`EXP-2-SQRT`) struck the optimal balance, preserving class priors while moderately boosting minority sensitivity.
- **Decision**: **PERMANENTLY EXCLUDED SMOTE. LOCKED EXP-2-SQRT weighting computed strictly inside training folds**.

### EXP-3: Probability Calibration (Raw vs Platt Sigmoid vs Temperature Scaling)
- **Question**: Can post-hoc probability calibration produce reliable confidences for production decision gating?
- **Finding**: Raw XGBoost probabilities suffered severe overconfidence. Platt Sigmoid (One-vs-Rest) broke multi-class consistency and distorted relative odds. Multiclass Temperature Scaling (`EXP-3-TEMP`) with a 60-session calibration window preserved exact ranking ($\operatorname{argmax}(z/T) \equiv \operatorname{argmax}(z)$) while reducing calibration error by over $40\%$.
- **Decision**: **LOCKED EXP-3-TEMP multiclass temperature scaling with 60-session calibration window**.

### EXP-4: Feature Expansion & Macro Regime Engineering (Macro, VIX, Anti-Dip Features)
- **Question**: Does enriching the canonical 57 features with broad-market regime features (Nifty trend, India VIX regime) and anti-dip momentum indicators improve generalization?
- **Finding**: Results were inconclusive. Added features introduced cross-market multicollinearity and failed the pre-registered promotion gate ($\Delta \text{ Macro F1} \ge +0.02$). They increased tree complexity without statistically significant out-of-fold benefit.
- **Decision**: **REJECTED EXP-4 VARIANTS. LOCKED Canonical V1 57 features (`canonical_v1`)**.

### EXP-5: Hyperparameter & Regularization Optimization (Optuna TPESampler Search)
- **Question**: Does systematic per-ticker Bayesian hyperparameter optimization improve the V2 model over the fixed baseline configuration?
- **Finding**: Walk-forward cross-validation showed statistically significant gains ($\Delta \text{ Macro F1} = +0.0529$, 11/11 ticker win rate, bootstrap $p = 0.0000$). However, the Tier 3 calibration gate remained unmet ($\text{ECE} = 0.1137 > 0.08$), and external validation on the frozen 1,083 historical replay revealed margin-softening vulnerabilities under the production 0.40 confidence gate.
- **Decision**: **EXP-5-OPT RETAINED AS RESEARCH BENCHMARK ONLY. V2 CANDIDATE RETAINED AT PRE-EXP-5 BASELINE**.

### Post-EXP-5 Forensic Audit & Adjudication:
- **Finding**: Forensics proved that the apparent replay degradation was driven by:
  1. An extreme out-of-time market correction regime (August-September 2026: $-2.88\%$ mean return, 63.4% SELLs, only 4.4% BUYs).
  2. Interaction between class rarity (10 true BUYs) and the 0.40 confidence gate (under un-gated raw argmax, Challenger beat Baseline on replay by $+0.0016$).
  3. Margin softening in `TCS.NS` and `INFY.NS`.
- **Verdict**: Fully adjudicated to freeze the pre-EXP-5 baseline configuration as the authoritative V2 candidate. Zero additional experiments authorized.

---

## 5. Rationale for Retaining the Pre-EXP-5 Baseline

The decision to retain `EXP-5-BASE` rather than promote `EXP-5-OPT` is grounded in strict engineering conservatism and risk management:

1. **Failure of the Tier 3 Calibration Gate**: The locked V2 design gate requires out-of-fold Expected Calibration Error $\text{ECE} \le 0.08$. EXP-5-OPT yielded an aggregate test ECE of $0.1137$. Promoting a model that misses an explicit safety gate violates architectural governance.
2. **Production Confidence Gate Interaction**: Production recommendations require $\max(P) \ge 0.40$ to trigger a directional BUY or SELL; otherwise, predictions default to HOLD. In severe bear markets, EXP-5-OPT softened TCS.NS SELL probabilities from $0.44$ to $0.37\text{--}0.39$, causing 4 true SELL signals to be truncated to HOLD.
3. **Simplicity and Cross-Ticker Uniformity**: The baseline configuration (`max_depth=4, lr=0.05, n_estimators=150, min_child=8`) provides a robust, uniform regularization envelope across all tickers, avoiding the multiple-comparison risk inherent in per-ticker hyperparameter tuning.

---

## 6. Known System Limitations

The frozen V2 candidate model operates under the following documented limitations:

1. **Probability Calibration Floor**: Across all experimental conditions (EXP-3, EXP-5), post-hoc temperature scaling improved probability reliability but settled at an aggregate test ECE of $0.105\text{--}0.114$, above the aspirational $0.08$ threshold.
2. **Cliff Sensitivity at the 0.40 Confidence Gate**: The fixed $0.40$ threshold acts as a step function. Calibrated probabilities hovering in the range $[0.37, 0.42]$ exhibit binary recommendation churn between HOLD and directional classes.
3. **Pro-Cyclical Sensitivity in Severe Market Corrections**: Like all single-stock technical models trained over multi-year neutral-to-bullish histories, V2 models can experience temporary drag during sudden market-wide crashes where stock-level indicators lag macro liquidity shocks.
4. **Validation Scope vs Universe Scale**: Controlled offline experiments validated 11 core tickers (7 primary tech/FMCG + 4 extended public sector/financials). The remaining 40 tickers in the 51-stock Nifty universe have not yet undergone per-ticker candidate training.

---

## 7. Explicitly Out-of-Scope Items

The following activities are strictly prohibited and classified as out of scope for the remainder of the V2 release lifecycle:
- Modifying target horizon $H=10$ or testing alternative horizons ($H=5, 15, 20$).
- Modifying the dynamic ATR hurdle formula or thresholds ($\alpha=1.00, \theta_{\min}=1.00\%$).
- Re-introducing SMOTE or any synthetic data generation.
- Re-opening feature expansion (EXP-4 macro, VIX, or combined features).
- Re-opening hyperparameter optimization or running Optuna searches.
- Altering the production $0.40$ confidence gating threshold.
- Executing an "EXP-6" or any new experimental variant.

---

## 8. Release Preconditions

Before the frozen V2 candidate model can be promoted into active production, the following engineering milestones must be completed:

1. **51-Ticker Candidate Readiness Audit (Phase 6.3)**: Execute automated pre-flight checks verifying historical data coverage, feature validity, target constructibility, and class balance across all 51 Nifty tickers.
2. **Isolated Candidate Model Generation (Phase 6.4)**: Train all 51 candidate models under the frozen specification into `saved_models_v2_candidate/` without mutating production `saved_models/` or `model_registry`.
3. **Offline Inference & Parity Validation (Phase 6.5)**: Verify deterministic inference, self-describing metadata parsing, probability calibration, and pipeline integration on un-evaluated observations.
4. **End-to-End System Integration Testing (Phase 6.6)**: Validate daily pipeline execution, settlement reconciliation, and API health under mock candidate configurations.
5. **Formal Production Release Review (Phase 6.7)**: Final executive gate authorizing model promotion.
