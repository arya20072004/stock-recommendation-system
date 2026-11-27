"""
src.shadow
Forward ("shadow") tracking of research candidates.

Each registered candidate is retrained on all labelled history every day and
scores the newest session. Predictions are written once to an isolated,
append-only SQLite store and settled when their horizon has elapsed. Nothing
here touches production models, prediction_history or the UI; the point is to
collect clean out-of-sample evidence that the back-test era can no longer give.

Entry point: scripts/run_shadow.py
"""
