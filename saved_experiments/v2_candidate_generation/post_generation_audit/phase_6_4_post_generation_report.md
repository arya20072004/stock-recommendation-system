# Phase 6.4 — Post-Generation Candidate Integrity Audit Report

**Phase Identifier**: `PHASE-6.4-POST-GENERATION-AUDIT`  
**Parent Phase**: `PHASE-6.4-CANDIDATE-RUNNER-IMPLEMENTATION`  
**Target Specification**: `SPEC-V2-TRAINER-FROZEN` (`docs/v2/final-frozen-trainer-specification.md`)  
**Audit Execution Mode**: **STRICT READ-ONLY FORENSIC AUDIT**  
**Audit Timestamp**: `2026-10-07T10:30:00Z`  
**Final Verdict**: `PASS_WITH_REPORTING_DEFECT`  
**Authoritative Universe**: `PROJECT_UNIVERSE_V1` (51 tickers, Hash: `658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011`)  
**Governing Data Policy**: `POLICY_A` (PCR-Aligned Historical Truncation)  
**Production Integrity Status**: **Delta = 0 across all 9 production invariants**

---

## Executive Summary

Following manual user execution of the batch training command (`python -m src.ml.candidate_runner --all`), this forensic audit evaluated all 51 generated V2 candidate models, artifacts, calibration parameters, walk-forward execution traces, and database records.

The audit conclusively answers the primary question:
> **Did Phase 6.4 actually generate 51 valid V2 candidate models according to the frozen specification, or did the batch runner merely create 51 artifacts while silently failing to execute or report part of the intended validation/training workflow?**

**Conclusion**: Phase 6.4 **genuinely and successfully executed the full training and validation workflow across all 51 tickers**. Every candidate model was trained on its verified Phase 6.3T canonical 57-feature dataset under `POLICY_A`, evaluated across expanding purged walk-forward cross-validation folds (197 folds total), calibrated via temperature scaling on a dedicated 60-session calibration partition, and serialized to an isolated directory with zero production side effects.

The widely observed console output displaying `Agg Macro F1: 0.0000, LogLoss: 0.0000` was forensically proven to be a **benign console reporting defect** at Line 884 of [`src/ml/candidate_runner.py`](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/candidate_runner.py#L884), where a top-level dictionary `.get()` query was performed against a nested metrics dictionary. All true, non-zero validation metrics (mean Macro F1 = 0.3319, mean LogLoss = 1.1179) are preserved in the serialized candidate manifests and candidate registry records.

---

## Audit Checklist & 17 Core Questions Answered

### 1. Are all 51 candidate artifacts present?
**YES.** Exactly 51 ticker subdirectories exist in [`saved_models_v2_candidates/`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_models_v2_candidates). Each directory contains:
- Serialized XGBoost model (`model_<ticker>_<version>.joblib`)
- Native XGBoost JSON model (`model_<ticker>_<version>.json`)
- Fitted Temperature Calibrator (`calibrator_<ticker>_<version>.json`)
- Candidate Manifest (`manifest_<ticker>_<version>.json`)
- Execution Provenance (`provenance_<ticker>_<version>.json`)
- Local Registry Record (`registry_record.json`)

Inventory documented in [`candidate_artifact_inventory.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_artifact_inventory.csv).

### 2. Are all 51 candidate registry entries present?
**YES.** Exactly 51 distinct candidate documents exist in MongoDB collection `candidate_model_registry` and local offline backups (`registry_record.json`), matching the 51 canonical tickers in `PROJECT_UNIVERSE_V1`.  
Documented in [`candidate_registry_inventory.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_registry_inventory.csv).

### 3. Are all entries CANDIDATE and none ACTIVE?
**YES.** In `candidate_model_registry`, $51/51$ records have `status = "CANDIDATE"`. Exactly $0$ have `status = "ACTIVE"`. The production `model_registry` contains $0$ references to any candidate version.

### 4. Do all 51 artifacts load?
**YES.** All 51 `.joblib` model artifacts loaded successfully via `joblib.load()`. Zero corruption, zero missing dependencies.  
Documented in [`candidate_loadability.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_loadability.csv).

### 5. Do all 51 contain the frozen configuration?
**YES.** Every candidate manifest confirms exact compliance with `SPEC-V2-TRAINER-FROZEN`:
- $H = 10$, $\theta_{\min} = 0.0100$ ($1.00\%$), $\alpha = 1.0$
- Canonical 57 numerical features in fixed order
- Weighting: `sqrt_inverse_frequency` ($w_c = \sqrt{N/N_c}$)
- SMOTE: permanently disabled (`False`)
- XGBoost: `n_estimators=150, max_depth=4, learning_rate=0.05, subsample=0.80, colsample_bytree=0.80, min_child_weight=8, reg_lambda=5.0, reg_alpha=1.0, gamma=0.0, random_state=42, n_jobs=1`  
Documented in [`candidate_config_compliance.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_config_compliance.csv).

### 6. Do all 51 have correct dataset/config/provenance hashes?
**YES.**
- Configuration hash: strictly `f5f7aa9045fc2d0a66eb29f8488d7bf0c59cf1dff0c49915225f67399a5ea6f4` for all 51 candidates.
- Feature pipeline hash: strictly `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`.
- Dataset hashes: $51/51$ match the Phase 6.3T authoritative manifest (`candidate_dataset_readiness_51.csv`).  
Documented in [`candidate_provenance_audit.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_provenance_audit.csv).

### 7. Are evidence levels exactly 48 STANDARD + 3 LIMITED?
**YES.**
- **STANDARD (48 tickers)**: 4 expanding walk-forward folds.
- **LIMITED (3 tickers)**:
  - `ETERNAL.NS`: 1 fold (344 rows total, 284 final train, 60 final calib)
  - `JIOFIN.NS`: 2 folds (429 rows total, 369 final train, 60 final calib)
  - `MAXHEALTH.NS`: 2 folds (429 rows total, 369 final train, 60 final calib)  
Documented in [`candidate_evidence_levels.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_evidence_levels.csv).

### 8. Are all models genuine 3-class XGBoost models?
**YES.** All 51 loaded models are `XGBClassifier` estimators configured with `objective = "multi:softprob"` and `num_class = 3`. Every model successfully predicts $(N, 3)$ probabilities summing to $1.0$ and exposes native multiclass margins $(N, 3)$ via `predict(..., output_margin=True)`.  
Documented in [`candidate_model_type.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_model_type.csv).

### 9. Is temperature scaling attached correctly?
**YES.** All 51 candidates possess a serialized `calibrator_<ticker>_<version>.json` containing a fitted `TemperatureScalingCalibrator` with an optimized temperature $T \in [0.7056, 10.0]$ (mean $T = 5.1689$) fitted on exactly 60 sessions.  
Documented in [`candidate_calibration_audit.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_calibration_audit.csv).

### 10. Did the batch runner actually execute the required walk-forward validation?
**YES.** A total of **197 expanding walk-forward folds** were executed across the 51 tickers ($48 \times 4 + 1 + 2 + 2 = 197$). Every fold has recorded training counts, 60-session test counts, optimized fold temperatures, per-class confusion matrices, precision/recall/F1, log-loss, Brier score, and ECE.  
Documented in [`candidate_validation_execution.csv`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/candidate_validation_execution.csv).

### 11. Why are aggregate metrics `0.0000` in batch mode?
**Forensic Root Cause Analysis**:
In [`src/ml/candidate_runner.py:884`](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/candidate_runner.py#L884), the batch runner console print was written as:
```python
print(f"    --> Agg Macro F1: {res['metrics'].get('macro_f1', 0.0):.4f}, LogLoss: {res['metrics'].get('logloss', 0.0):.4f}")
```
However, [`evaluate_full_metrics_suite()`](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/training/metrics.py#L230) returns a hierarchically nested dictionary:
```python
{
    "classification": {
        "accuracy": 0.4833,
        "balanced_accuracy": 0.4025,
        "macro_f1": 0.3761,
        ...
    },
    "probability": {
        "log_loss": 1.0802,
        "brier_score": 0.6533,
        "expected_calibration_error": 0.1240,
        ...
    }
}
```
Because `"macro_f1"` and `"logloss"` do NOT exist at the top level of `res['metrics']`, the dictionary `.get(..., 0.0)` call defaulted to `0.0000`!  
In single-ticker mode ([`Line 898`](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/candidate_runner.py#L898)), the code printed `res['metrics']` directly, dumping the full nested dictionary and thus correctly displaying the true values (`Macro F1 = 0.3761, LogLoss = 1.0802`).  
The true validation metrics were computed, aggregated, and stored in the candidate manifests and MongoDB records for all 51 models.  
Documented in [`metric_reporting_forensics.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/metric_reporting_forensics.json).

### 12. Why did TITAN emit the class warning?
In Fold 4 of `TITAN.NS` (a 60-session test window), the actual ground truth distribution happened to have **0 SELL instances** (`support = {'SELL': 0, 'HOLD': 22, 'BUY': 38}`). The model predicted 25 SELLs, 26 HOLDs, and 9 BUYs.  
Because class 0 (SELL) had 0 support in $y_{\text{true}}$ but was predicted in $y_{\text{pred}}$, scikit-learn's `balanced_accuracy_score` emitted:
```text
UserWarning: y_pred contains classes not in y_true
```
This is expected statistical behavior in out-of-time financial windows. The metric evaluation handled zero division cleanly (`zero_division=0`), and the final candidate model was fitted on the preceding 1095 observations where all 3 classes are fully represented (SELL: 289, HOLD: 457, BUY: 349).  
Documented in [`titan_warning_analysis.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/titan_warning_analysis.json).

### 13. Is the INFY single-vs-batch candidate identical or different?
**IDENTICAL.** Both runs executed `train_ticker('INFY.NS')` under identical deterministic conditions (`random_state=42`, `n_jobs=1`).  
- Candidate ID: `v2_cand_INFY_f5f7aa90_9afa3d4a` (identical)
- Model Joblib SHA-256: `7d12adda3f9d9bb34b8aed10b0cc74a83e6420acff8d3967e181588dbf0b4502` (identical)
- Model JSON SHA-256: `890410f1d72e1e0ad4cb1c0376139a3d4a41246b8718c5d9141128d8db855ed3` (identical)
- Validation Metrics: Accuracy = 0.4833, Macro F1 = 0.3761, LogLoss = 1.0802, ECE = 0.1240 (identical)  
Documented in [`infy_single_vs_batch_comparison.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/infy_single_vs_batch_comparison.json).

### 14. Is the final candidate model distinct from validation fold models?
**YES.** In walk-forward validation Fold 4, the training partition ends at session $N - 130$ (accounting for 10-session purge, 60-session calibration, and 60-session test).  
In final candidate model generation:
- The Dedicated Calibration Partition is the most recent 60 sessions $[N-60 : N]$.
- The Candidate Training Partition is all preceding historical observations $[0 : N-60]$.  
The final model was fitted on $N - 60$ historical sessions ($70$ more observations than Fold 4) with normalized SQRT inverse-frequency weights computed strictly on $[0 : N-60]$. The final calibrator was fitted on $[N-60 : N]$. The final model serialized to disk is this dedicated final model, not a validation fold model.

### 15. Was temporal integrity preserved?
**YES.**
- Strict chronological sorting verified across all 51 datasets.
- 10-session purge window eliminated forward-return leakage between training and calibration/test partitions.
- $60$-session calibration strictly preceded test windows in validation, and strictly formed the final calibration partition for candidate artifacts.

### 16. Was production completely unchanged?
**YES.** Complete bit-for-bit immutability confirmed ($\Delta = 0$):

| Production Metric | Baseline Snapshot | Post-Generation Audit | Delta | Status |
| :--- | :---: | :---: | :---: | :---: |
| `model_registry_total` | 303 | 303 | **0** | **MATCH** |
| `model_registry_active` | 51 | 51 | **0** | **MATCH** |
| `prediction_history_total` | 1691 | 1691 | **0** | **MATCH** |
| `prediction_history_evaluated` | 1083 | 1083 | **0** | **MATCH** |
| `prediction_history_pending` | 604 | 604 | **0** | **MATCH** |
| `saved_models_file_count` | 759 | 759 | **0** | **MATCH** |
| `saved_models_sha256` | `ebcf0db3...` | `ebcf0db3...` | **0** | **MATCH** |
| `feature_pipeline_hash` | `f0fa3983...` | `f0fa3983...` | **0** | **MATCH** |
| `frozen_replay_sha256` | `23cdfcfe...` | `23cdfcfe...` | **0** | **MATCH** |
| Candidate versions in prod ACTIVE | 0 | 0 | **0** | **MATCH** |

Documented in [`production_integrity_after_generation.json`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_candidate_generation/post_generation_audit/production_integrity_after_generation.json).

### 17. Is Phase 6.4 actually complete?
**YES.** Candidate model generation for all 51 canonical tickers is complete, validated, calibrated, and archived in full freeze compliance.

---

## Aggregate Validation Metrics Across All 51 Candidates

Summary statistics extracted directly from the 51 serialized candidate manifests and registry documents:

| Metric | Mean | Std Dev | Min | Median | Max |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Accuracy** | 0.3668 | 0.0489 | 0.2500 | 0.3708 | 0.4833 |
| **Balanced Accuracy** | 0.3524 | 0.0425 | 0.2443 | 0.3450 | 0.4358 |
| **Macro F1** | 0.3319 | 0.0446 | 0.2434 | 0.3319 | 0.4160 |
| **Log Loss** | 1.1179 | 0.0430 | 1.0409 | 1.1087 | 1.2676 |
| **Brier Score** | 0.6720 | 0.0245 | 0.6276 | 0.6698 | 0.7511 |
| **ECE (Calib Error)** | 0.0744 | 0.0424 | 0.0061 | 0.0734 | 0.1758 |

---

## Final Verdict & Recommendation

**Verdict**: `PASS_WITH_REPORTING_DEFECT`

### Governance Recommendation
1. The 51 candidate models in [`saved_models_v2_candidates/`](file:///c:/Users/aryab/Coding/stock_recommendations/saved_models_v2_candidates) are **statistically and architecturally valid**.
2. **Phase 6.5 (Candidate Evaluation)** is authorized to proceed using these candidates.
3. In a subsequent non-blocking cleanup phase, Line 884 of `src/ml/candidate_runner.py` should be updated from `res['metrics'].get('macro_f1', 0.0)` to `res['metrics']['classification']['macro_f1']` for cleaner console output during future runs.
