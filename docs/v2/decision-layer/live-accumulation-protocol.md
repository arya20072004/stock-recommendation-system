# Live Forward Accumulation Protocol (Phase 7.0)

**Document Identifier:** `SPEC-LIVE-ACCUMULATION-PROTOCOL-V1`  
**Governing Phase:** Phase 7.0  
**Status:** **AUTHORITATIVE ACCUMULATION SPECIFICATION**  
**Target Environment:** Isolated Forward Research Observation Store (`saved_experiments/decision_layer/observations/`)  

---

## 1. Lifecycle of a Research Observation

Every forward research observation transitions through a strict, immutable lifecycle:

```text
1. SESSION CLOSE (t)
   ├── Market data settles for session t
   ├── 57 canonical features computed (Hash f0fa3983...)
   └── Frozen V2 candidate model predicts raw probabilities [p_sell, p_hold, p_buy]
       │
       ▼
2. PROBABILITY CALIBRATION (t)
   ├── Frozen temperature scaling calibrator applies temperature T_i
   ├── Calibrated probabilities computed [q_sell, q_hold, q_buy]
   └── Argmax & legacy 0.40 gate recommendations recorded
       │
       ▼
3. IMMUTABLE RECORD CREATION (t)
   ├── Record hash computed: SHA-256(inputs, probabilities)
   ├── Observation inserted into isolated research store: status = 'PENDING'
   └── Model outputs become permanently immutable
       │
       ▼
4. HORIZON MATURITY WINDOW (t + 10 Sessions)
   └── Observation waits exactly 10 valid exchange trading sessions
       │
       ▼
5. CANONICAL SETTLEMENT (t + 10 Sessions)
   ├── Target session close price C(t+10) recorded
   ├── Forward return computed: R(t, 10) = C(t+10) / C(t) - 1
   ├── Realized class assigned via dynamic ATR hurdle
   ├── Settlement provenance hash computed
   └── Observation status updated to 'SETTLED'
```

---

## 2. Research Data Schema

All observations must strictly adhere to `ResearchDecisionObservation` in `src.ml.decision_layer.schema`:

```json
{
  "observation_id": "OBS-511B45F2C816DA220D1A39AA",
  "ticker": "TCS.NS",
  "session_date": "2026-10-08",
  "target_date": "2026-10-22",
  "universe_id": "PROJECT_UNIVERSE_V1",
  "universe_snapshot_id": "658624a4136b1ebc0a229e07b8a59455df0edb62984e02fb4d21779023730011",
  "model_version": "v2_candidate_frozen",
  "model_artifact_hash": "2f10d93... (SHA-256 of candidate joblib)",
  "feature_pipeline_hash": "f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862",
  "candidate_config_hash": "f5f7aa9045fc2d0a66eb29f8488d7bf0c59cf1dff0c49915225f67399a5ea6f4",
  "calibration_version": "temperature_scaling",
  "calibration_temperature": 1.0542,
  "calibration_window": 60,
  "raw_p_sell": 0.2841,
  "raw_p_hold": 0.3621,
  "raw_p_buy": 0.3538,
  "calibrated_p_sell": 0.3125,
  "calibrated_p_hold": 0.3582,
  "calibrated_p_buy": 0.3293,
  "incumbent_v1_recommendation": "HOLD",
  "incumbent_v1_confidence": 0.4412,
  "frozen_v2_argmax": "HOLD",
  "frozen_v2_argmax_confidence": 0.3582,
  "frozen_v2_0_40_recommendation": "HOLD",
  "session_close": 3520.50,
  "target_close": null,
  "canonical_return": null,
  "actual_class": null,
  "settlement_status": "PENDING",
  "settled_at": null,
  "settlement_provenance": null,
  "record_hash": "e7b1a29...",
  "created_at": "2026-10-08T10:15:00Z",
  "is_immutable": true,
  "corrections": []
}
```

---

## 3. Immutability, Governance & Audit Lineage

1. **Write-Once Probability Guarantee:**  
   Once probabilities are inserted, they cannot be updated, recalibrated, or overwritten. An attempt to modify probabilities on an existing `observation_id` triggers `ImmutabilityViolationError`.
2. **Audit Corrections Policy:**  
   If real-world market data errors require an adjustment (e.g., retrospective stock split or exchange data revision), the correction must be logged via an explicit `CorrectionRecord` with authorizer signature and reason. Silent edits are technically blocked.
3. **Storage Isolation Guarantee:**  
   All research data resides strictly in `saved_experiments/decision_layer/observations/`. The storage manager asserts that no production tables or directories are ever opened for writing.

---

## 4. Minimum Evidence Requirements for Phase 8 Activation

Before Phase 8.0 evaluation may begin, the live forward observation store must satisfy all of the following:

| Evidence Metric | Minimum Requirement | Rationale |
| :--- | :---: | :--- |
| **Total Accumulated Observations** | $\ge 1,000$ | Ensures sufficient sample power across universe. |
| **Matured (Settled) Observations** | $\ge 500$ | Realized H=10 outcomes required for evaluation. |
| **Ticker Universe Coverage** | 51 / 51 Tickers ($100\%$) | No ticker omissions permitted. |
| **Severe Market Correction Exposure** | $\ge 50$ Observations | Validates that decision policies perform in crashes. |
| **Production Invariant Preservation** | All 9 Invariants $\Delta = 0$ | Proves zero production cross-contamination. |
