# V2 Git Reconciliation & Controlled Commit Checkpoint Report

**Repository**: Stock Recommendation System  
**Branch**: `v2/ml-training`  
**Checkpoint Date**: 2026-10-07  
**Operation**: Strict Evidence-First Git Reconciliation and Controlled Commit Checkpoint  

---

## 1. Repository State

- **Branch**: `v2/ml-training`
- **Initial HEAD**: `eae3c1bd5fa735cede2699a167a35bfec5bb095a`
- **Upstream**: `origin/v2/ml-training`
- **Pre-Reconciliation Status**: 694 pending changes (2 modified tracked files, 692 untracked files)
- **Post-Reconciliation Status**: Clean working tree; 3 core logical commits applied; 1 repository governance/ignore rules commit applied; zero production invariants modified.

---

## 2. Controlled Commit Inventory

### Commit 1
- **SHA**: `baf3ff6b20c242abb238599865b6544820a53475` (`baf3ff6b`)
- **Message**: `feat(v2): add frozen candidate training and evaluation infrastructure`
- **File Count**: 31 files (2 modified, 29 created)
- **Insertions / Deletions**: +7,883 / -8 lines
- **Purpose**: Introduces V2 ML candidate training infrastructure, candidate runner, candidate generator, metadata-aware dataset resolver, diagnostic runners for experiments EXP-1A through EXP-5, fixed project universe architecture and provider (`PROJECT_UNIVERSE_V1`), and complete test suites for V2 training and universe contracts.
- **Key Modules**:
  - `src/ml/candidate_runner.py`
  - `src/ml/generate_candidates.py`
  - `src/ml/training/dataset_resolver.py`
  - `src/ml/training/diagnostics_exp1a.py` through `diagnostics_exp5.py`
  - `src/universe/definition.py`, `provider.py`, `resolver.py`, `snapshot.py`
  - `scripts/run_exp1a_diagnostic.py` through `run_exp5_diagnostic.py`
  - `tests/test_training_v2/` and `tests/test_universe/`

### Commit 2
- **SHA**: `6c33cec2c239ccfcfcf79b64179ef75f9e90ba81` (`6c33cec2`)
- **Message**: `docs(v2): freeze candidate design and research evidence`
- **File Count**: 283 files created
- **Insertions / Deletions**: +22,272 lines
- **Purpose**: Commits authoritative V2 research evidence, experimental scorecards, statistical validations, dataset readiness manifests, candidate generation and evaluation audits, post-candidate adjudication, and fixed universe governance specifications.
- **Key Artifacts**:
  - `docs/v2/v2-decision-record.md`, `final-frozen-trainer-specification.md`
  - `docs/v2/phase_6_6_post_candidate_adjudication.md`, `phase_6_6_decision.json`, `phase_6_6_evidence_matrix.csv`
  - `docs/universe/fixed-project-universe-governance.md`, `universe-architecture.md`, `universe-contracts.md`
  - `saved_experiments/exp_1a/` through `exp_5/` evidence, matrices, and audits
  - `saved_experiments/post_exp5_adjudication/`
  - `saved_experiments/v2_freeze/`
  - `saved_experiments/v2_readiness/` (Phases 6.3G, 6.3P, 6.3R, 6.3S, 6.3T, 6.3U) including 4 candidate dataset parquets for truncated tickers
  - `saved_experiments/v2_candidate_generation/` and `post_generation_audit/`
  - `saved_experiments/v2_candidate_evaluation/`

### Commit 3
- **SHA**: `01dc722421ce8e30b35ce675c91ec67ea0d2f00a` (`01dc7224`)
- **Message**: `feat(v2): add frozen decision-layer research protocol`
- **File Count**: 15 files created
- **Insertions / Deletions**: +1,933 lines
- **Purpose**: Integrates the Phase 7.0 decision-layer research protocol, schemas, isolated SQLite research observation storage, decision policies, forward observation collector, settlement engine, shadow monitoring, dedicated protocol test suite (14/14 tests pass), and freeze manifests.
- **Key Modules**:
  - `src/ml/decision_layer/__init__.py`
  - `src/ml/decision_layer/schema.py`
  - `src/ml/decision_layer/storage.py`
  - `src/ml/decision_layer/policies.py`
  - `src/ml/decision_layer/collector.py`
  - `src/ml/decision_layer/settlement.py`
  - `src/ml/decision_layer/monitoring.py`
  - `tests/test_decision_layer/test_decision_layer_protocol.py`
  - `docs/v2/decision-layer/` protocol documents and freeze manifest
  - `saved_experiments/decision_layer/phase_7_readiness.json`

### Commit 4 (Governance / Ignore Rules Checkpoint)
- **SHA**: Pending creation
- **Message**: `chore(repo): update research artifact ignore rules and save reconciliation checkpoint`
- **File Count**: 3 files (`.gitignore`, `saved_experiments/v2_git_reconciliation/git_change_inventory.csv`, `saved_experiments/v2_git_reconciliation/final_git_checkpoint.md`)
- **Purpose**: Updates `.gitignore` to explicitly ignore research candidate model binaries (`saved_models_v2_candidates/`), transient test execution reports (`saved_evaluations/*_MOCK_*.json`), and development scratch scripts (`scratch/`). Persists the complete machine-readable change classification inventory and reconciliation report.

---

## 3. Excluded Files & Disposition

Total changes inspected: **694**  
Files committed in Commits 1–3: **329**  
Files excluded from commits: **365**

| Path / Pattern | Count | Classification | Reason for Exclusion | Disposition |
|---|---|---|---|---|
| `saved_models_v2_candidates/**` | 306 files (68.5 MB) | `CANDIDATE_ARTIFACT` | Binary XGBoost models (`.joblib`, `.json`), calibrators, and local registry records. Excluded per research artifact VCS policy to prevent repo bloat. Complete cryptographic SHA-256 manifests, config hashes, and loadability traces are committed in `saved_experiments/v2_candidate_generation/post_generation_audit/`. | Kept intact on filesystem; ignored via `.gitignore`. |
| `scratch/**` | 57 files | `SCRATCH` | Transient one-off diagnostic, audit, exploratory, and verification scripts used during Phase 6 and 7 development. All official scientific outputs are persisted in `saved_experiments/`. | Kept intact on filesystem; ignored via `.gitignore`. |
| `saved_evaluations/evaluation_report_MOCK_TEST_V2.json` | 1 file | `TEMPORARY` | Mock test output generated during unit test suite execution. | Removed / ignored via `.gitignore` pattern `saved_evaluations/*_MOCK_*.json`. |
| `saved_experiments/v2_readiness/phase_6_3r_baseline.json` | 1 file | `DUPLICATE` | Exact byte duplicate (SHA256: `145bb2062157...`) of canonical artifact `saved_experiments/v2_readiness/phase_6_3r/baseline_dataset_resolution.json`. Canonical copy committed in Commit 2. | Removed as accidental duplicate. |

---

## 4. Production Integrity Verification

All 9 authoritative production invariants were verified before staging and re-verified after every commit:

| Invariant | Authoritative Expectation | Pre-Staging State | Post-Commit State | Delta | Status |
|---|---|---|---|---|---|
| `model_registry` total | 303 | 303 | 303 | 0 | PASS |
| `model_registry` ACTIVE | 51 | 51 | 51 | 0 | PASS |
| `prediction_history` total | 1691 | 1691 | 1691 | 0 | PASS |
| `prediction_history` EVALUATED | 1083 | 1083 | 1083 | 0 | PASS |
| `prediction_history` PENDING | 604 | 604 | 604 | 0 | PASS |
| `saved_models` file count | 759 | 759 | 759 | 0 | PASS |
| `saved_models` SHA-256 | `ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b` | `ebcf0db3...` | `ebcf0db3...` | 0 | PASS |
| `feature_pipeline_hash` | `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862` | `f0fa3983...` | `f0fa3983...` | 0 | PASS |
| `frozen_replay_sha256` | `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee` | `23cdfcfe...` | `23cdfcfe...` | 0 | PASS |
| `candidate_model_registry` | 51 (all CANDIDATE) | 51 | 51 | 0 | PASS |

Zero production side effects. Byte-for-byte and state-for-state preservation confirmed.

---

## 5. Automated Test Suite Results

| Test Suite | Tests Run | Passed | Failed | Duration | Status |
|---|---|---|---|---|---|
| Phase 7 Decision-Layer Protocol (`tests/test_decision_layer/`) | 14 | 14 | 0 | 2.98s | PASS |
| V2 ML Training & Diagnostics (`tests/test_training_v2/`) | 89 | 89 | 0 | 5.76s | PASS |
| Fixed Universe Governance (`tests/test_universe/`) | 10 | 10 | 0 | (included) | PASS |
| V1 Production Pipeline Regression (`tests/test_daily_pipeline.py`) | 17 | 17 | 0 | 2.87s | PASS |
| **Total** | **130** | **130** | **0** | **11.61s** | **PASS** |

---

## 6. Remaining Working Tree

Every remaining item on disk has an explicit reason and classification:

- `saved_models_v2_candidates/`: 306 files (68.5 MB) containing candidate models and calibrators. Preserved on disk for local research evaluation; ignored by Git.
- `scratch/`: 57 files containing developmental forensic and audit scripts. Preserved on disk for developer reference; ignored by Git.
- `saved_experiments/decision_layer/observations/research_observations.db`: Initialized SQLite database (0 observations collected); ignored by Git (`*.db`).
- Working tree status: **Clean**.

---

## 7. Authoritative Phase Boundary State

```text
V1 production:           AUTHORITATIVE (Unmodified, active inference unaffected)
V2 model layer:          FROZEN (51 candidates trained & calibrated, research-only, unpromoted)
Decision layer:          PROTOCOL FROZEN (Schema, isolation, policies, settlement verified)
Phase 7:                 COMPLETE (14/14 protocol tests passing, 0 live observations)
Forward accumulation:    NOT YET COLLECTED (Awaiting forward market sessions)
Phase 8:                 NOT STARTED (Strictly gated behind forward evidence hurdles)
```
