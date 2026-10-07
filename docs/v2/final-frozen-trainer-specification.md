# Final Frozen V2 Trainer Specification

## 1. Specification Overview

**Document Identifier**: `SPEC-V2-TRAINER-FROZEN`  
**Governing Authority**: `ADR-V2-FINAL (docs/v2/v2-decision-record.md)`  
**Implementation Status**: `FROZEN - READY FOR PHASE 6.3/6.4`  
**Release Target**: `V2 Stock Recommendation Engine`

This specification provides the unambiguous, authoritative, and implementation-ready engineering contract for training V2 candidate models. Any implementation of the V2 trainer must conform strictly to the invariants, formulas, configurations, validation rules, artifact formats, and failure-closed behaviors detailed herein.

---

## 2. Data Requirements & Invariants

### 2.1 Authoritative Data Source
- **Primary Data Store**: MongoDB `stock_market_db.historical_data` collection.
- **Fields Required**: `date`, `open`, `high`, `low`, `close`, `volume`, `ticker`.
- **Trading Calendar**: Canonical NSE (National Stock Exchange of India) session calendar (`src.data.session_calendar`). Non-trading days, exchange holidays, and weekend entries must be filtered out prior to sequence processing.
- **Price Basis**: Strictly **unadjusted closing price** (`close`). Adjusted prices, split-adjusted retrospectives, or external dividend adjustments must NOT be used for return or hurdle calculation.

### 2.2 Historical Sequence Coverage & Integrity
- **Minimum Historical Sessions**: Each ticker must possess at least **400 valid historical trading sessions** to qualify for candidate training.
- **Sorting**: Dataframes must be chronologically sorted in strictly ascending order by NSE session date:
  $$\forall i < j: \quad t_i < t_j$$
- **Missing Data Policy**: Zero imputation or interpolation across session dates. Any missing trading session is treated as a hard sequence gap.

---

## 3. Feature Pipeline & Manifest

### 3.1 Pipeline Identifier & Hash
- **Feature Pipeline Version**: `canonical_v1`
- **Feature Pipeline Hash**: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862` (enforced via `src.features.router.get_feature_pipeline_hash("v1")`).
- **Feature Count**: Exactly **57 canonical numerical features**.

### 3.2 Canonical 57-Feature Manifest
The model input vector must contain exactly the following 57 features in fixed canonical order:
```text
1.  returns_1d                 20. macd_hist                 39. bb_upper
2.  returns_2d                 21. adx                       40. bb_middle
3.  returns_3d                 22. dmi_plus                  41. bb_lower
4.  returns_5d                 23. dmi_minus                 42. bb_pct
5.  returns_10d                24. cci_14                    43. bb_width
6.  returns_20d                25. cci_20                    44. obv_zscore
7.  volatility_5d              26. mfi_14                    45. vwap_ratio
8.  volatility_10d             27. williams_r                46. delivery_pct
9.  volatility_20d             28. stochastic_k              47. delivery_ratio
10. atr_14                     29. stochastic_d              48. pcr_volume
11. atr_pct                    30. roc_5                     49. pcr_oi
12. sma_ratio_10               31. roc_10                    50. max_pain_ratio
13. sma_ratio_20               32. roc_20                    51. fii_net_flow
14. sma_ratio_50               33. volume_ratio_5d           52. dii_net_flow
15. ema_ratio_12               34. volume_ratio_20d          53. sector_relative_return_5d
16. ema_ratio_26               35. volume_ratio_50d          54. sector_relative_return_20d
17. rsi_14                     36. volume_zscore             55. news_sentiment_3d
18. macd                       37. volume_trend              56. news_sentiment_7d
19. macd_signal                38. klinger                   57. news_article_count_7d
```

### 3.3 Feature Invariants
- Zero synthetic, regime, anti-dip, or EXP-4 combined features.
- Missing values in features must follow canonical V1 router handling; if any feature column contains `NaN` or `Inf` after pipeline transformation, the observation must be dropped or rejected.

---

## 4. Target Formulation & Label Assignment

### 4.1 Target Return Definition
- **Horizon ($H$)**: Strictly **10 valid NSE trading sessions** ($H=10$).
- **Formula**:
  $$R(t, 10) = \frac{\text{Close}(t + 10)}{\text{Close}(t)} - 1.0$$
  where $t+10$ represents the 10th consecutive valid NSE trading session following date $t$.

### 4.2 Dynamic Volatility Hurdle
- **Hurdle Formula**:
  $$\theta(t) = \max\left(\alpha \cdot \text{ATR\%}_{14}(t), \, \theta_{\min}\right)$$
- **Frozen Parameters**:
  - Volatility multiplier: $\alpha = 1.00$
  - Hurdle floor: $\theta_{\min} = 0.0100$ ($1.00\%$)
  - ATR Lookback: 14 sessions

### 4.3 Discrete Class Boundaries & Ordering
Class labels are assigned discrete integer indices $[0, 1, 2]$:
$$\text{Target}(t) = \begin{cases} 
0 \quad (\text{SELL}), & \text{if } R(t, 10) < -\theta(t) \\
1 \quad (\text{HOLD}), & \text{if } -\theta(t) \le R(t, 10) \le \theta(t) \\
2 \quad (\text{BUY}),  & \text{if } R(t, 10) > \theta(t)
\end{cases}$$

**Canonical Class Mapping (Immutable)**:
```json
{
  "SELL": 0,
  "HOLD": 1,
  "BUY": 2
}
```

---

## 5. Sampling Strategy & Class Weighting

### 5.1 Sampling Invariant
- **No SMOTE**: Synthetic Minority Over-sampling Technique (SMOTE), random over-sampling, and synthetic generation are permanently forbidden.
- **Zero Sample Augmentation**: Training uses purely observed empirical feature-target tuples.

### 5.2 EXP-2-SQRT Weighting
To counter multi-class imbalance without distorting empirical priors, sample weights must be computed strictly inside each training fold using square-root inverse-frequency weighting:

$$w_c = \sqrt{\frac{N_{\text{train}}}{N_c}}$$

where:
- $N_{\text{train}}$ = total number of training observations in the current fold.
- $N_c$ = count of training observations belonging to class $c \in \{0, 1, 2\}$.

### 5.3 Normalization
Sample weights must be normalized such that the sum of sample weights equals the total training sample size:
$$w_{\text{norm}, i} = w_{y_i} \cdot \left(\frac{N_{\text{train}}}{\sum_{j=1}^{N_{\text{train}}} w_{y_j}}\right)$$
$$\sum_{i=1}^{N_{\text{train}}} w_{\text{norm}, i} = N_{\text{train}}$$

Weights must **NEVER** be calculated across calibration or test partitions.

---

## 6. Model Specification & Hyperparameters

### 6.1 Estimator Architecture
- **Algorithm**: XGBoost (`xgboost.XGBClassifier`)
- **Objective**: `multi:softprob`
- **Number of Classes**: `num_class = 3`
- **Evaluation Metric**: `mlogloss`
- **Deterministic Random State**: `random_state = 42`
- **Execution Parallelism**: `n_jobs = 1` (per estimator)

### 6.2 Frozen Baseline Hyperparameters
```python
FROZEN_XGBOOST_PARAMS = {
    "objective": "multi:softprob",
    "num_class": 3,
    "eval_metric": "mlogloss",
    "random_state": 42,
    "n_jobs": 1,
    "max_depth": 4,
    "learning_rate": 0.05,
    "n_estimators": 150,
    "subsample": 0.80,
    "colsample_bytree": 0.80,
    "min_child_weight": 8,
    "reg_lambda": 5.0,
    "reg_alpha": 1.0,
    "gamma": 0.0,
}
```

*Note on Invariance*: Hyperparameters are strictly identical across all 51 tickers. Per-ticker hyperparameter overrides, Optuna Bayesian tuning, and depth alterations are prohibited.

---

## 7. Probability Calibration Specification

### 7.1 Calibrator Architecture
- **Method**: Multiclass Temperature Scaling (`EXP-3-TEMP`).
- **Calibration Window**: Exactly **60 consecutive valid NSE sessions**.

### 7.2 Mathematical Procedure
1. Given fitted XGBoost model, compute raw probability predictions $P \in \mathbb{R}^{N_{\text{calib}} \times 3}$ on the calibration split $X_{\text{calib}}$.
2. Map probabilities to centered logits $z_k$ via log-transform with centering:
   $$z_k = \log(P_k) - \frac{1}{3}\sum_{j=0}^{2} \log(P_j)$$
3. Optimize scalar temperature parameter $T > 0$ by minimizing negative log-likelihood (cross-entropy) over the calibration ground truth $y_{\text{calib}}$:
   $$\min_{T \in [0.05, 10.0]} \quad -\sum_{i=1}^{N_{\text{calib}}} \log \left(\frac{\exp(z_{i, y_i} / T)}{\sum_{j=0}^{2} \exp(z_{i, j} / T)}\right)$$
4. Optimized temperature $T_{\text{calib}}$ is frozen into the model candidate artifact.
5. In prospective inference, for raw model logits $z$, calibrated probabilities are:
   $$P_{\text{calib}, k} = \frac{\exp(z_k / T_{\text{calib}})}{\sum_{j=0}^{2} \exp(z_j / T_{\text{calib}})}$$

---

## 8. Temporal Validation & Purging Invariants

### 8.1 Purged Walk-Forward Structure
Validation evidence generation uses 4 expanding folds:

```text
[ Expanding Train Split ] -> [ 10-Session Purge ] -> [ 60-Session Calibration ] -> [ 60-Session Test ]
```

### 8.2 Strict Temporal Separation
For any fold $k$:
$$\max(\text{Date}_{\text{train}}) < \min(\text{Date}_{\text{purge}})$$
$$\max(\text{Date}_{\text{purge}}) < \min(\text{Date}_{\text{calib}})$$
$$\max(\text{Date}_{\text{calib}}) < \min(\text{Date}_{\text{test}})$$

The 10-session purge window directly reflects $H=10$, preventing the forward returns of the final 10 training sessions from overlapping with calibration or evaluation periods.

---

## 9. Final Candidate Training Protocol

The trainer must cleanly separate **Validation Testing** from **Candidate Artifact Generation**:

### 9.1 Protocol Rules
1. **Dataset Cutoff**: Candidate training uses all available historical observations up to the latest approved historical date $T_{\text{max}}$.
2. **Calibration Split**: The most recent 60 valid NSE sessions $[T_{\text{max}} - 59, \, T_{\text{max}}]$ are designated as the **Dedicated Calibration Partition**.
3. **Training Partition**: All historical observations preceding the calibration window $[T_{\text{start}}, \, T_{\text{max}} - 60]$ are designated as the **Candidate Training Partition**.
4. **Fitting**:
   - Compute normalized SQRT inverse-frequency weights on the Candidate Training Partition only.
   - Fit XGBoost estimator using `FROZEN_XGBOOST_PARAMS`.
   - Predict on Candidate Calibration Partition.
   - Fit Temperature Scaling scalar $T_{\text{candidate}}$.
5. **Serialization**: Export the trained model, calibrator, feature manifest, and provenance to `saved_models_v2_candidate/`.

---

## 10. Candidate Artifact Format & Directory Structure

Candidate models must be written to an isolated directory, strictly segregated from V1 production models:

```text
saved_models_v2_candidate/
    <ticker>/
        model_<ticker>_<version>.json          # Serialized XGBoost model (native JSON)
        calibrator_<ticker>_<version>.json     # Fitted temperature scalar & config
        manifest_<ticker>_<version>.json       # Feature manifest & schema
        provenance_<ticker>_<version>.json     # Complete execution provenance
```

### 10.1 Manifest Schema
```json
{
  "ticker": "INFY.NS",
  "version": "v2_candidate_cfaba47c9bb5",
  "created_at": "2026-10-07T12:00:00Z",
  "git_commit": "eae3c1bd5fa735cede2699a167a35bfec5bb095a",
  "feature_pipeline_hash": "f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862",
  "feature_count": 57,
  "features": ["returns_1d", "returns_2d", "..."],
  "target_horizon": 10,
  "theta_min": 0.0100,
  "alpha": 1.0,
  "class_mapping": {"SELL": 0, "HOLD": 1, "BUY": 2},
  "hyperparameters": { ... },
  "calibrator": {
    "method": "temperature_scaling",
    "temperature": 5.4218,
    "calibration_window_sessions": 60
  },
  "training_date_range": {
    "start": "2021-09-29",
    "end": "2026-05-20"
  },
  "calibration_date_range": {
    "start": "2026-05-21",
    "end": "2026-08-14"
  }
}
```

---

## 11. Fail-Closed Error Handling

The trainer must fail immediately with an explicit exception under any of the following conditions:

1. **Sequence Coverage Failure**: $N_{\text{sessions}} < 400 \implies \text{Raise SequenceCoverageError}$.
2. **Missing Feature Failure**: Any canonical feature missing from dataset $\implies \text{Raise FeatureManifestMismatchError}$.
3. **Horizon Truncation Failure**: Fewer than 10 future sessions available for final rows $\implies$ Must drop un-targetable rows; if remaining valid labeled rows $< 300 \implies \text{Raise TargetConstructionError}$.
4. **Calibration Window Failure**: Fewer than 60 valid sessions in calibration partition $\implies \text{Raise CalibrationWindowError}$.
5. **Class Degeneracy Failure**: Any of the 3 classes contains 0 observations in training split $\implies \text{Raise ClassDegeneracyError}$.
6. **Calibration Non-Convergence**: Temperature optimizer fails to converge or produces $T \le 0 \implies \text{Raise CalibrationConvergenceError}$.
7. **Production Boundary Breach**: Any write attempt targeting `saved_models/` or `model_registry` $\implies \text{Raise ProductionBoundaryViolationError}$.

Zero fallback heuristics. Zero silent degradations.

---

## 12. Implementation Audit Matrix

The following table documents the audit comparison between this frozen specification and the existing codebase:

| Spec Requirement | Specification Value | Current Implementation Value | Status | Audit Findings & Notes |
| :--- | :--- | :--- | :---: | :--- |
| **Horizon ($H$)** | 10 NSE Sessions | 10 NSE Sessions (`target.py:21`) | **PASS** | Strictly enforced in `TargetConfig` |
| **Hurdle $\theta_{\min}$** | 1.00% | 1.00% (`target.py:22`) | **PASS** | Exactly 0.0100 |
| **Hurdle Multiplier $\alpha$** | 1.00 | 1.00 (`target.py:23`) | **PASS** | Exactly 1.0 |
| **Features** | Canonical V1 (57) | Canonical V1 (57) (`router.py`) | **PASS** | Hash matches `f0fa3983...` |
| **SMOTE** | None (Zero SMOTE) | None (`weighting.py`) | **PASS** | SMOTE permanently removed |
| **Weighting** | SQRT Inverse-Frequency | SQRT Inverse-Frequency (`weighting.py:59`) | **PASS** | `compute_sqrt_inverse_frequency_weights` |
| **XGBoost Depth** | 4 | 4 (`diagnostics_exp*.py:83`) | **PASS** | Baseline configuration verified |
| **XGBoost Learning Rate** | 0.05 | 0.05 (`diagnostics_exp*.py:85`) | **PASS** | Baseline configuration verified |
| **XGBoost Estimators** | 150 | 150 in `diagnostics_exp*.py`; 200 default in `trainer_v2.py:108` | **DOCUMENTED MISMATCH** | In `trainer_v2.py`, default is 200; must use 150 per freeze. |
| **Calibration Method** | Temperature Scaling | Temperature Scaling (`calibration.py:139`) | **PASS** | `TemperatureScalingCalibrator` |
| **Calibration Window** | 60 Sessions | 60 in `validation.py:68`; 40 in `trainer_v2.py:159` | **DOCUMENTED MISMATCH** | `trainer_v2.py` default has 40; must use 60 per freeze. |
| **Purge Window** | 10 Sessions | 10 Sessions (`validation.py:67`) | **PASS** | Exactly 10 sessions |
| **Class Mapping** | 0=SELL, 1=HOLD, 2=BUY | 0=SELL, 1=HOLD, 2=BUY (`target.py:78`) | **PASS** | Canonical ordering preserved |
| **Architecture** | 51 Independent Models | Per-Ticker Estimator Architecture | **PASS** | Individual per-ticker pipelines |
| **Production Boundary** | `saved_models_v2_candidate/` | Isolated output paths | **PASS** | Production models completely isolated |
