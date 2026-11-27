"""
src.scorecard
Honest, model-agnostic evaluation harness ("scorecard").

Every candidate model -- including the current production recipe -- is scored
on the same pooled (date, ticker) panel with purged expanding walk-forward
folds, against trivial baselines, using per-date ranking and economic metrics
in addition to classification metrics.

Entry point: scripts/run_scorecard.py
"""
