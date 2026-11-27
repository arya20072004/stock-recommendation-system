"""
src.shadow.candidates
Frozen registry of shadow-tracked candidates.

A candidate's definition must never change once tracking starts: any change is
a NEW candidate id. The spec hash recorded with every prediction makes silent
edits detectable (src.shadow.runner refuses to write under a changed hash).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field


@dataclass(frozen=True)
class CandidateSpec:
    candidate_id: str
    universe: str            # "nifty51" | "wide200"
    horizon: int             # sessions; outcome = close(t+h) / close(t) vs Nifty
    model: str               # factory name in src.scorecard.models
    registered_on: str       # date tracking started
    rationale: str
    families: tuple = ("pv", "oi", "dlv", "earn")
    backtest_evidence: dict = field(default_factory=dict)

    def spec_hash(self) -> str:
        frozen = {k: v for k, v in asdict(self).items() if k not in ("rationale", "backtest_evidence")}
        payload = json.dumps(frozen, sort_keys=True, default=list)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    @property
    def panel_group(self) -> tuple[str, int]:
        return self.universe, self.horizon


CANDIDATES: dict[str, CandidateSpec] = {
    spec.candidate_id: spec
    for spec in [
        CandidateSpec(
            candidate_id="nifty51_reversal5_h5",
            universe="nifty51",
            horizon=5,
            model="rule_reversal_5d",
            registered_on="2026-11-23",
            rationale="Short-term reversal, pre-specified as a scorecard baseline before results were seen; "
                      "economically motivated (liquidity provision).",
            backtest_evidence={"run": "20261123_132430", "rank_ic": 0.0184, "ic_t": 2.11,
                               "long_short": 0.00154, "ls_t": 2.03, "independent_windows": 127},
        ),
        CandidateSpec(
            candidate_id="nifty51_pooled_logit_all_h20",
            universe="nifty51",
            horizon=20,
            model="pooled_logit_all",
            registered_on="2026-11-23",
            rationale="Pooled logistic regression on daily-ranked v1 + pv/oi/dlv/earn features; strongest "
                      "pooled result (signal grew with horizon). Selected among 33 configurations, so the "
                      "back-test t-stat is optimistic; forward evidence decides.",
            backtest_evidence={"run": "20261123_132852", "rank_ic": 0.0294, "ic_t": 2.06,
                               "long_short": 0.00548, "ls_t": 2.48, "independent_windows": 31},
        ),
    ]
}


def register(spec: CandidateSpec) -> None:
    if spec.candidate_id in CANDIDATES and CANDIDATES[spec.candidate_id] != spec:
        raise ValueError(f"Candidate {spec.candidate_id} already registered with a different spec")
    CANDIDATES[spec.candidate_id] = spec
