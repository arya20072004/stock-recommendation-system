# Decision-Layer Protocol Specification (Phase 7.0)

**Document Identifier:** `SPEC-DECISION-LAYER-PROTOCOL-V1`  
**Governing Phase:** Phase 7.0 (Design, Mathematical Specification & Live Accumulation)  
**Parent Phase:** Phase 6.6 (`DECISION_LAYER_STUDY_AUTHORIZED_WITH_NEW_EVALUATION_REQUIRED`)  
**Target Architecture:** Stock Recommendation System V2 — Calibrated Decision Layer  
**Target Model Artifacts:** Frozen 51 Candidate Models (`saved_models_v2_candidates/`)  
**Evaluation Scope:** Fixed Project Universe (`PROJECT_UNIVERSE_V1`, 51 Tickers)  
**Status:** **FROZEN PROTOCOL**  

---

## 1. Architectural Foundation & Separation of Concerns

The central finding of Phase 6.5 and Phase 6.6 is that machine learning prediction in financial markets comprises two mathematically distinct stages:
1. **The Probabilistic Model Layer:** Mapping historical market features $X_t$ to truthful posterior probabilities $P(y \mid X_t)$.
2. **The Decision Layer:** Mapping posterior probability distributions and utility considerations to discrete actions $a \in \{\text{SELL}, \text{HOLD}, \text{BUY}\}$.

```text
==================================================================================================
                                    SYSTEM PIPELINE ARCHITECTURE
==================================================================================================

[ Market OHLCV & PCR Data ]
            │
            ▼
[ Canonical Feature Pipeline (57 Features, Hash f0fa3983...) ]
            │
            ▼
[ Frozen XGBoost Multiclass Estimator (SPEC-V2-TRAINER-FROZEN) ]
            │
            ▼ Raw Logits / Probabilities [p_sell, p_hold, p_buy]
[ Frozen Temperature Scaling Calibrator (60-Session Walk-Forward) ]
            │
            ▼ Calibrated Posterior Probabilities [q_sell, q_hold, q_buy]
==================================================================================================
                             DECISION LAYER BOUNDARY (RESEARCH VARIABLE)
==================================================================================================
            │
            ▼
[ Decision Policy Engine δ(q, M_t) ]  <── Policy A, B, C, D, or E (Frozen Candidate Family)
            │
            ▼
[ Discrete Action Recommendation: a ∈ {SELL, HOLD, BUY} ]
```

### Governing Invariant
**The Model Layer is 100% frozen.** Model weights, hyperparameter configurations, feature definitions, target horizons ($H=10$), volatility hurdles ($\theta$), and calibrator temperature parameters $T_i$ are permanently immutable. The **Decision Layer** is the sole research variable in the forthcoming Phase 8.0 study.

---

## 2. Mathematical Formulation

Let $\mathcal{S} = \{0, 1, 2\}$ denote the discrete state space corresponding to $\{\text{SELL}, \text{HOLD}, \text{BUY}\}$.  
Let $\Delta^2 = \{ \mathbf{q} \in \mathbb{R}^3 : q_s \ge 0, \sum_{s=0}^2 q_s = 1 \}$ denote the 2-simplex of calibrated probabilities.

For ticker $i$ at session $t$:
1. **Feature Vector:** $\mathbf{x}_{i,t} \in \mathbb{R}^{57}$.
2. **Estimator Output:** $\mathbf{p}_{i,t} = \text{Softmax}(\mathbf{z}_{i,t}) \in \Delta^2$.
3. **Temperature Calibrated Probability:**  
   $$\mathbf{q}_{i,t} = \sigma\left(\frac{\mathbf{z}_{i,t}}{T_i^*}\right) = \left[ q_{i,t}^{\text{SELL}}, q_{i,t}^{\text{HOLD}}, q_{i,t}^{\text{BUY}} \right]$$
   where $T_i^* > 0$ is the frozen temperature parameter fitted on the pre-evaluation calibration window.
4. **Decision Mapping:**  
   A decision policy is a deterministic function:
   $$\delta: \Delta^2 \times \mathcal{M} \rightarrow \{\text{SELL}, \text{HOLD}, \text{BUY}\}$$
   where $\mathcal{M}$ represents optional market state/regime context (e.g., trend indicators).

---

## 3. Predeclared Candidate Policy Families

To prevent post-hoc threshold searching, exactly five candidate policy families are formally specified prior to forward data accumulation:

### Policy A — Incumbent Gated Baseline (Comparator)
```text
c = argmax(q_SELL, q_HOLD, q_BUY)
if max(q) >= 0.40:
    action = c
else:
    action = HOLD
```
*Purpose:* Represents the exact decision logic inherited from V1 production. Serves as the frozen incumbent benchmark.

### Policy B — Pure Argmax (Unconstrained Discriminator)
```text
action = argmax(q_SELL, q_HOLD, q_BUY)
```
*Purpose:* Isolates the raw discriminative ranking of the calibrated probabilities without confidence threshold filtering.

### Policy C — Class-Specific Calibrated Thresholds
```text
if q_BUY >= τ_BUY and q_BUY >= q_SELL:
    action = BUY
elif q_SELL >= τ_SELL and q_SELL > q_BUY:
    action = SELL
else:
    action = HOLD
```
*Mathematical Rationale:* In a 3-class system with an empirical mean confidence of 0.4074, symmetric 0.40 gating suppresses short signals whose probabilities peak around 0.35–0.39. Predeclared threshold ranges: $\tau_{\text{BUY}} \in [0.36, 0.40]$, $\tau_{\text{SELL}} \in [0.34, 0.38]$.

### Policy D — Cost-Sensitive Expected Loss Minimization
Let $C(a, s)$ denote the economic loss incurred when taking action $a$ when the true state realization is $s$. The optimal Bayesian decision minimizes expected loss:
$$a^* = \arg\min_{a \in \{\text{SELL}, \text{HOLD}, \text{BUY}\}} \sum_{s \in \{\text{SELL}, \text{HOLD}, \text{BUY}\}} q_s \cdot C(a, s)$$

*Pre-specified Cost Matrix:*
```text
               True State:   SELL    HOLD    BUY
Action: SELL  [             0.0,    1.0,    2.5  ]
Action: HOLD  [             0.5,    0.0,    0.5  ]
Action: BUY   [             3.0,    1.0,    0.0  ]
```
*Rationale:* Buying into a severe decline incurs severe capital loss ($C(\text{BUY}, \text{SELL}) = 3.0$), whereas missing an opportunity via HOLD incurs modest opportunity cost ($C(\text{HOLD}, \cdot) = 0.5$).

### Policy E — Regime-Conditional Decision Policy
Conditions directional hurdles on detected macro market state $M_t \in \{\text{Normal}, \text{Severe Bear}\}$:
```text
if M_t == Severe Bear:
    τ_BUY = 0.50   # Aggressive anti-dip-buying protection
    τ_SELL = 0.33  # Heightened short-side sensitivity
else:
    τ_BUY = 0.38
    τ_SELL = 0.35
```
*Rationale:* Specifically addresses Phase 6.5 forensic finding where V2 issued 21.95% BUY recommendations during severe market crashes.

---

## 4. Methodological Constraints & Governance Rules

1. **Replay Dataset Exclusion:**  
   The 1,083-record historical replay (`saved_evaluations/frozen_replay_1083.parquet`) is **permanently excluded** from policy optimization or threshold tuning. Any tuning against the replay is classified as scientific misconduct (p-hacking).
2. **Forward Accumulation Requirement:**  
   Decision policies must be evaluated exclusively on newly accumulated, live forward observations generated after this protocol freeze.
3. **Model Weight Immutability:**  
   No model weights in `saved_models_v2_candidates/` may be refit or adjusted.
4. **Production Isolation:**  
   Production V1 (`saved_models/`, `model_registry`, `prediction_history`) must remain completely insulated from all decision-layer experiments.
5. **Pre-registration:**  
   All evaluation metrics, statistical hypotheses, and promotion hurdles must be frozen before examining forward evaluation results.
