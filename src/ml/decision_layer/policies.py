"""
Decision Layer Candidate Policies Specification (Phase 7.0).
Provides pure mathematical implementations of candidate decision policies.
STRICT RULE: Pure evaluation functions only; no parameter tuning or threshold optimization permitted.
"""

from typing import Dict, Any, Tuple, Optional
import numpy as np


class PolicyAIncumbentGated:
    """
    Policy A: Incumbent Argmax + 0.40 Confidence Gate.
    V1-compatible reference benchmark.
    Rule: if max(P) >= 0.40: argmax(P) else HOLD.
    """
    name = "POLICY_A_INCUMBENT_GATED_0_40"
    threshold = 0.40

    @classmethod
    def decide(cls, p_sell: float, p_hold: float, p_buy: float) -> str:
        probs = [p_sell, p_hold, p_buy]
        classes = ["SELL", "HOLD", "BUY"]
        max_idx = int(np.argmax(probs))
        if probs[max_idx] >= cls.threshold:
            return classes[max_idx]
        return "HOLD"


class PolicyBPureArgmax:
    """
    Policy B: Pure Argmax (Unconstrained Decision).
    Measures the intrinsic discriminative power of the calibrated probabilities without gating.
    Rule: argmax(P).
    """
    name = "POLICY_B_PURE_ARGMAX"

    @classmethod
    def decide(cls, p_sell: float, p_hold: float, p_buy: float) -> str:
        probs = [p_sell, p_hold, p_buy]
        classes = ["SELL", "HOLD", "BUY"]
        return classes[int(np.argmax(probs))]


class PolicyCClassSpecificThresholds:
    """
    Policy C: Class-Specific Calibrated Thresholds.
    Recognizes that in calibrated 3-class models, directional classes have different baselines.
    Rule:
      if P(BUY) >= tau_buy: BUY
      elif P(SELL) >= tau_sell: SELL
      else HOLD
    """
    name = "POLICY_C_CLASS_SPECIFIC_THRESHOLDS"

    def __init__(self, tau_buy: float = 0.38, tau_sell: float = 0.35):
        self.tau_buy = tau_buy
        self.tau_sell = tau_sell

    def decide(self, p_sell: float, p_hold: float, p_buy: float) -> str:
        if p_buy >= self.tau_buy and p_buy >= p_sell:
            return "BUY"
        elif p_sell >= self.tau_sell and p_sell > p_buy:
            return "SELL"
        return "HOLD"


class PolicyDCostSensitiveMatrix:
    """
    Policy D: Cost-Sensitive Expected Loss Minimization.
    Minimizes expected economic cost given action and state:
      ExpectedCost(action) = sum_s P(s | X) * Cost(action, s)
    Cost Matrix (Rows: Action, Cols: True State [SELL, HOLD, BUY]):
      Action SELL: [Cost(S, S)=0.0,  Cost(S, H)=1.0,  Cost(S, B)=2.5]
      Action HOLD: [Cost(H, S)=0.5,  Cost(H, H)=0.0,  Cost(H, B)=0.5]
      Action BUY:  [Cost(B, S)=3.0,  Cost(B, H)=1.0,  Cost(B, B)=0.0]
    """
    name = "POLICY_D_COST_SENSITIVE_MATRIX"

    DEFAULT_COST_MATRIX = np.array([
        [0.0, 1.0, 2.5],  # Action SELL
        [0.5, 0.0, 0.5],  # Action HOLD
        [3.0, 1.0, 0.0],  # Action BUY
    ])

    def __init__(self, cost_matrix: Optional[np.ndarray] = None):
        self.cost_matrix = cost_matrix if cost_matrix is not None else self.DEFAULT_COST_MATRIX
        self.actions = ["SELL", "HOLD", "BUY"]

    def decide(self, p_sell: float, p_hold: float, p_buy: float) -> str:
        prob_vec = np.array([p_sell, p_hold, p_buy])
        # Expected cost vector across 3 actions
        expected_costs = np.dot(self.cost_matrix, prob_vec)
        best_action_idx = int(np.argmin(expected_costs))
        return self.actions[best_action_idx]


class PolicyERegimeConditional:
    """
    Policy E: Regime-Conditional Decision Policy.
    Switches threshold policy based on detected market regime:
      - In Severe Bear / Downtrend: Raise BUY hurdle, lower SELL hurdle (anti-dip protection).
      - In Consolidation / Bull: Standard symmetric calibrated thresholds.
    """
    name = "POLICY_E_REGIME_CONDITIONAL"

    def __init__(
        self,
        normal_tau_buy: float = 0.38,
        normal_tau_sell: float = 0.35,
        bear_tau_buy: float = 0.50,
        bear_tau_sell: float = 0.33
    ):
        self.normal_tau_buy = normal_tau_buy
        self.normal_tau_sell = normal_tau_sell
        self.bear_tau_buy = bear_tau_buy
        self.bear_tau_sell = bear_tau_sell

    def decide(
        self,
        p_sell: float,
        p_hold: float,
        p_buy: float,
        is_bearish_regime: bool = False
    ) -> str:
        tau_buy = self.bear_tau_buy if is_bearish_regime else self.normal_tau_buy
        tau_sell = self.bear_tau_sell if is_bearish_regime else self.normal_tau_sell

        if p_buy >= tau_buy and p_buy >= p_sell:
            return "BUY"
        elif p_sell >= tau_sell and p_sell > p_buy:
            return "SELL"
        return "HOLD"
