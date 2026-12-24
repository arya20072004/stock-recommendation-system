# Decision-Layer Policy Specification (Phase 7.0)

**Document Identifier:** `SPEC-DECISION-POLICIES-V1`  
**Governing Phase:** Phase 7.0  
**Status:** **LOCKED CANDIDATE FAMILIES**  
**Inputs:** Calibrated Probability Vector $\mathbf{q} = [q_{\text{SELL}}, q_{\text{HOLD}}, q_{\text{BUY}}] \in \Delta^2$  

---

## 1. Overview

This document formally specifies the mathematical definitions, decision rules, tie-breaking logic, and parameter boundaries for the five candidate decision policies evaluated in the future Phase 8.0 Decision-Layer Study (DL-1).

No additional policies may be added after this specification is frozen.

---

## 2. Policy Specifications

### Policy A — Incumbent Gated Baseline
- **Identifier:** `POLICY_A_INCUMBENT_GATED_0_40`
- **Rule Formulation:**
  $$c^* = \arg\max_{c \in \{\text{SELL}, \text{HOLD}, \text{BUY}\}} q_c$$
  $$\delta_A(\mathbf{q}) = \begin{cases} c^* & \text{if } \max(\mathbf{q}) \ge 0.40 \\ \text{HOLD} & \text{otherwise} \end{cases}$$
- **Tie-Breaking:** If $q_{\text{BUY}} = q_{\text{SELL}} = \max(\mathbf{q})$, default to $\text{HOLD}$.
- **Role:** Frozen comparator. Directly evaluates whether any candidate policy beats incumbent behavior.

---

### Policy B — Pure Argmax
- **Identifier:** `POLICY_B_PURE_ARGMAX`
- **Rule Formulation:**
  $$\delta_B(\mathbf{q}) = \arg\max_{c \in \{\text{SELL}, \text{HOLD}, \text{BUY}\}} q_c$$
- **Tie-Breaking:** Default to $\text{HOLD}$ if maximum probability is non-unique.
- **Role:** Evaluates the unconstrained discriminative ranking of the calibrated probabilities without threshold suppression.

---

### Policy C — Class-Specific Calibrated Thresholds
- **Identifier:** `POLICY_C_CLASS_SPECIFIC_THRESHOLDS`
- **Rule Formulation:**
  $$\delta_C(\mathbf{q}; \tau_{\text{BUY}}, \tau_{\text{SELL}}) = \begin{cases} \text{BUY} & \text{if } q_{\text{BUY}} \ge \tau_{\text{BUY}} \text{ and } q_{\text{BUY}} \ge q_{\text{SELL}} \\ \text{SELL} & \text{elif } q_{\text{SELL}} \ge \tau_{\text{SELL}} \text{ and } q_{\text{SELL}} > q_{\text{BUY}} \\ \text{HOLD} & \text{otherwise} \end{cases}$$
- **Predeclared Threshold Ranges:**
  - Standard baseline: $\tau_{\text{BUY}} = 0.38$, $\tau_{\text{SELL}} = 0.35$.
  - Range boundaries: $\tau_{\text{BUY}} \in [0.36, 0.40]$, $\tau_{\text{SELL}} \in [0.33, 0.38]$.
- **Role:** Eliminates the symmetric threshold distortion by accounting for lower posterior probabilities in bear regimes.

---

### Policy D — Cost-Sensitive Expected Loss Minimization
- **Identifier:** `POLICY_D_COST_SENSITIVE_MATRIX`
- **Rule Formulation:**
  $$\delta_D(\mathbf{q}; \mathbf{C}) = \arg\min_{a \in \{\text{SELL}, \text{HOLD}, \text{BUY}\}} \sum_{s \in \{\text{SELL}, \text{HOLD}, \text{BUY}\}} q_s \cdot C(a, s)$$
- **Locked Cost Matrix:**
  $$\mathbf{C} = \begin{pmatrix} C(\text{SELL}, \text{SELL}) & C(\text{SELL}, \text{HOLD}) & C(\text{SELL}, \text{BUY}) \\ C(\text{HOLD}, \text{SELL}) & C(\text{HOLD}, \text{HOLD}) & C(\text{HOLD}, \text{BUY}) \\ C(\text{BUY}, \text{SELL}) & C(\text{BUY}, \text{HOLD}) & C(\text{BUY}, \text{BUY}) \end{pmatrix} = \begin{pmatrix} 0.0 & 1.0 & 2.5 \\ 0.5 & 0.0 & 0.5 \\ 3.0 & 1.0 & 0.0 \end{pmatrix}$$
- **Economic Mechanics:**
  - Expected cost of BUY: $\mathbb{E}[C(\text{BUY})] = 3.0 \cdot q_{\text{SELL}} + 1.0 \cdot q_{\text{HOLD}}$.
  - Expected cost of SELL: $\mathbb{E}[C(\text{SELL})] = 1.0 \cdot q_{\text{HOLD}} + 2.5 \cdot q_{\text{BUY}}$.
  - Expected cost of HOLD: $\mathbb{E}[C(\text{HOLD})] = 0.5 \cdot q_{\text{SELL}} + 0.5 \cdot q_{\text{BUY}}$.
- **Role:** Provides an explicit financial decision-theoretic policy that penalizes buying falling stocks ($C=3.0$).

---

### Policy E — Regime-Conditional Policy
- **Identifier:** `POLICY_E_REGIME_CONDITIONAL`
- **Rule Formulation:**
  Let $R_t \in \{0, 1\}$ denote a binary regime flag, where $R_t = 1$ indicates a Severe Market Correction (e.g., market benchmark 20-session return $< -3.0\%$ or ATR-normalized breakdown).
  $$\delta_E(\mathbf{q}, R_t) = \begin{cases} \delta_C(\mathbf{q}; \tau_{\text{BUY}}^{\text{bear}}, \tau_{\text{SELL}}^{\text{bear}}) & \text{if } R_t = 1 \\ \delta_C(\mathbf{q}; \tau_{\text{BUY}}^{\text{normal}}, \tau_{\text{SELL}}^{\text{normal}}) & \text{if } R_t = 0 \end{cases}$$
- **Predeclared Parameters:**
  - Normal Regime ($R_t = 0$): $\tau_{\text{BUY}} = 0.38, \tau_{\text{SELL}} = 0.35$.
  - Bear Regime ($R_t = 1$): $\tau_{\text{BUY}} = 0.50, \tau_{\text{SELL}} = 0.33$.
- **Role:** Specifically addresses model-layer dip-buying bias by heavily throttling BUY calls during structural market downturns.
