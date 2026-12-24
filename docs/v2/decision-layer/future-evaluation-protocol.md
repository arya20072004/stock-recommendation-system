# Future Decision-Layer Evaluation Protocol (Phase 8.0 / DL-1)

**Document Identifier:** `SPEC-FUTURE-EVALUATION-PROTOCOL-V1`  
**Governing Phase:** Phase 7.0 (Specification) $\rightarrow$ Phase 8.0 (Future Execution)  
**Experiment Identifier:** `DL-1`  
**Target:** Pre-registered Candidate Decision Policies on Frozen V2 Probabilities  
**Status:** **LOCKED METHODOLOGICAL CONTRACT**  

---

## 1. Temporal Separation: The Four Isolated Horizons

To eliminate data leakage, hindsight bias, and threshold overfitting, the machine learning lifecycle is partitioned into four strictly non-overlapping temporal horizons:

```text
HORIZON 1: MODEL TRAINING
└── Historical trading sessions up to training cutoff
    └── Model weights θ_i* permanently frozen (SPEC-V2-TRAINER-FROZEN)

HORIZON 2: MODEL CALIBRATION
└── 60 trading sessions prior to evaluation window
    └── Temperature parameters T_i* permanently frozen

HORIZON 3: DECISION POLICY SPECIFICATION (PHASE 7.0)
└── Mathematical policy definitions frozen BEFORE forward data collection
    └── Zero threshold tuning on replay data

HORIZON 4: FORWARD OOS EVALUATION (PHASE 8.0)
└── Newly accumulated live forward sessions
    └── Final evaluation conducted strictly after maturity
```

---

## 2. Statistical Methodology

### 1. Primary Endpoint
The pre-registered primary endpoint of the Phase 8 Decision-Layer Study is:
$$\Delta \text{Macro F1} = \text{Macro F1}(\text{Candidate Policy}) - \text{Macro F1}(\text{Policy A Incumbent})$$
Candidate policy must demonstrate:
1. Point improvement: $\Delta \text{Macro F1} \ge +0.0300$.
2. Statistical significance: 95% Clustered Bootstrap Confidence Interval strictly $> 0$.

### 2. Clustered Bootstrap
- **Clustering Variable:** Ticker (51 clusters).
- **Resamples:** Exactly 2,000 bootstrap iterations.
- **Reporting:** Point delta, 95% percentile confidence interval, and one-sided p-value.

### 3. Paired Significance Tests
- McNemar test for paired binary classification shifts against Policy A.
- Paired t-test / Wilcoxon signed-rank test on per-ticker Macro F1 scores.

---

## 3. Decision-Layer Specific Metrics

In addition to standard classification and calibration metrics, Phase 8 must compute:

1. **Directional Coverage:**  
   $$\text{Coverage} = \frac{\#(\text{BUY}) + \#(\text{SELL})}{N_{\text{total}}}$$
2. **Signal Suppression Rate:**  
   $$\text{Suppression} = \frac{\#(\text{Raw Argmax} \in \{\text{BUY}, \text{SELL}\} \text{ and } \text{Policy Action} = \text{HOLD})}{\#(\text{Raw Argmax} \in \{\text{BUY}, \text{SELL}\})}$$
3. **Harmful vs Beneficial Suppression Ratio:**  
   $$\text{Suppression Quality} = \frac{\text{Correct Suppressions}}{\text{Harmful Suppressions}}$$
4. **Short-Side Vitality:**  
   SELL recall must remain $\ge 20.0\%$ overall and $\ge 15.0\%$ in market drawdowns.
5. **Regime Directional Exposure:**  
   BUY and SELL recommendation rates measured across market regimes (Consolidation, Moderate Decline, Severe Correction).

---

## 4. Predeclared Promotion Hurdles for Phase 8

A candidate policy is eligible for production promotion consideration if and only if it satisfies all 6 gates:

| Gate # | Promotion Criterion | Threshold Requirement |
| :---: | :--- | :--- |
| **G1** | Macro F1 Improvement over Policy A | $\Delta \text{Macro F1} \ge +0.0300$ |
| **G2** | Clustered Bootstrap Significance | 95% CI strictly $> 0$ ($p < 0.05$) |
| **G3** | Short-Side Recall Preservation | $\text{SELL Recall} \ge 20.0\%$ |
| **G4** | Crash Capital Protection | Severe Correction BUY rate $\le 10.0\%$ |
| **G5** | Economic Loss Ceiling | BUY Loss Rate $< 60.0\%$ |
| **G6** | Per-Ticker Floor | Minimum ticker Macro F1 $\ge 15.0\%$ |

If no policy passes all 6 gates, **V1 remains production-authoritative**, and the decision layer is rejected.
