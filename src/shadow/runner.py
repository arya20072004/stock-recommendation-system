"""
src.shadow.runner
Daily shadow cycle: refresh data -> build panel per (universe, horizon) ->
settle matured predictions -> retrain each candidate on all labelled history ->
score the newest session -> append to the shadow store.

Semantics of a prediction (identical to the scorecard): the row dated D uses
information through the close of D-1 and is graded on close(D) -> close(D+h)
relative to the Nifty.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from src.scorecard.metrics import class_return_metrics, ranking_metrics
from src.scorecard.targets import MIN_NAMES_PER_DATE, relative_tercile
from src.shadow.candidates import CandidateSpec
from src.shadow.store import ShadowStore

logger = logging.getLogger(__name__)

CLASS_NAMES = ("SELL", "HOLD", "BUY")
WIDE_TOP_N = 200


# ---------------------------------------------------------------- data

def refresh_data(universes: set[str]) -> None:
    """Incrementally refresh the research caches the panels read from."""
    from src.data.nifty50 import TICKERS
    from src.data.session_calendar import sessions_between
    from src.scorecard.extra_features import refresh_earnings_if_stale, update_delivery_cache

    today = pd.Timestamp(datetime.now().date())
    if "nifty51" in universes:
        update_delivery_cache(sessions_between(today - pd.Timedelta(days=200), today), TICKERS)
        refresh_earnings_if_stale(TICKERS)
    if "wide200" in universes:
        from src.scorecard.nse_archive import update_archive

        update_archive(today - pd.Timedelta(days=30), today)


def build_group_panel(universe: str, horizon: int, client):
    if universe == "nifty51":
        from src.data.nifty50 import TICKERS
        from src.scorecard.panel import build_panel

        return build_panel(TICKERS, client, horizon=horizon, download=True)
    if universe == "wide200":
        from src.scorecard.extra_features import EARNINGS_ATTEMPTED, refresh_earnings_if_stale
        from src.scorecard.wide_universe import build_wide_panel

        # Pick up newly reported quarters for every ticker already tracked; the
        # panel build then only fetches tickers that are new to the universe.
        if EARNINGS_ATTEMPTED.exists():
            refresh_earnings_if_stale(EARNINGS_ATTEMPTED.read_text().split())
        return build_wide_panel(top_n=WIDE_TOP_N, horizon=horizon, download_earnings=True)
    raise ValueError(f"Unknown universe {universe}")


def model_factory(spec: CandidateSpec, meta: dict):
    from src.scorecard.models import default_model_factories, pooled_model_factories, wide_model_factories

    factories = default_model_factories(meta.get("feature_columns", []))
    if spec.universe == "wide200":
        factories.update(wide_model_factories(meta.get("extra_feature_columns", {})))
    else:
        factories.update(pooled_model_factories(meta.get("feature_columns", []), meta.get("extra_feature_columns", {})))
    if spec.model not in factories:
        raise KeyError(f"{spec.candidate_id}: model {spec.model} unavailable for this panel")
    return factories[spec.model]


# ---------------------------------------------------------------- cycle

def settle(spec: CandidateSpec, panel: pd.DataFrame, store: ShadowStore) -> int:
    pending = store.unsettled(spec.candidate_id)
    if pending.empty:
        return 0
    keys = pd.MultiIndex.from_arrays(
        [pd.to_datetime(pending["as_of_date"]), pending["ticker"]], names=["date", "ticker"])
    found = panel[["fwd_ret", "rel_fwd_ret"]].reindex(keys)
    pending = pending.assign(fwd_ret=found["fwd_ret"].to_numpy(), rel_fwd_ret=found["rel_fwd_ret"].to_numpy())
    ready = pending[pending["rel_fwd_ret"].notna()].copy()
    if ready.empty:
        return 0
    ready["settled_at"] = datetime.now(timezone.utc).isoformat()
    return store.insert_outcomes(ready)


def generate(spec: CandidateSpec, panel: pd.DataFrame, meta: dict, store: ShadowStore, git_commit: str | None) -> dict:
    spec_hash = spec.spec_hash()
    known = store.spec_hashes(spec.candidate_id)
    if known and known != {spec_hash}:
        raise RuntimeError(
            f"{spec.candidate_id}: stored predictions were made under spec hash(es) {sorted(known)}, current "
            f"spec is {spec_hash}. A changed candidate must be registered under a new candidate_id."
        )

    dates = panel.index.get_level_values("date")
    as_of = dates.max()
    existing = store.predictions(spec.candidate_id)
    if not existing.empty and (existing["as_of_date"] == str(as_of.date())).any():
        return {"status": "ALREADY_PREDICTED", "as_of_date": str(as_of.date())}

    labels = relative_tercile(panel)
    usable = panel[~panel["excluded"] & labels.notna()]
    test = panel[(dates == as_of) & ~panel["excluded"]]
    if len(test) < MIN_NAMES_PER_DATE:
        return {"status": "TOO_FEW_NAMES", "as_of_date": str(as_of.date()), "n": int(len(test))}

    model = model_factory(spec, meta)()
    model.fit(usable, labels.loc[usable.index].astype(int))
    proba = model.predict_proba(test)
    score = np.asarray(model.score(test, proba), dtype=float)

    now = datetime.now(timezone.utc).isoformat()
    frame = pd.DataFrame({
        "candidate_id": spec.candidate_id,
        "spec_hash": spec_hash,
        "as_of_date": str(as_of.date()),
        "ticker": test.index.get_level_values("ticker"),
        "horizon": spec.horizon,
        "score": score,
        "p_sell": proba[:, 0], "p_hold": proba[:, 1], "p_buy": proba[:, 2],
        "predicted_class": [CLASS_NAMES[i] for i in proba.argmax(axis=1)],
        "panel_end_date": str(as_of.date()),
        "git_commit": git_commit,
        "created_at": now,
    })
    frame["score"] = frame["score"].where(np.isfinite(frame["score"]))
    inserted = store.insert_predictions(frame)
    return {"status": "OK", "as_of_date": str(as_of.date()), "inserted": inserted,
            "train_rows": int(len(usable))}


def score_candidate(spec: CandidateSpec, store: ShadowStore) -> dict:
    settled = store.settled(spec.candidate_id)
    total = store.predictions(spec.candidate_id)
    out = {
        "candidate_id": spec.candidate_id,
        "horizon": spec.horizon,
        "registered_on": spec.registered_on,
        "prediction_dates": int(total["as_of_date"].nunique()) if not total.empty else 0,
        "settled_dates": int(settled["as_of_date"].nunique()) if not settled.empty else 0,
    }
    if settled.empty:
        return out
    frame = settled.assign(date=pd.to_datetime(settled["as_of_date"])).set_index(["date", "ticker"])
    min_names = min(MIN_NAMES_PER_DATE, int(frame.groupby(level="date").size().min()))
    out["ranking"] = ranking_metrics(frame, spec.horizon, min_names)
    pred = frame["predicted_class"].map({n: i for i, n in enumerate(CLASS_NAMES)}).to_numpy()
    out["class_returns"] = class_return_metrics(pred, frame["fwd_ret"], frame["rel_fwd_ret"])
    return out


def run_cycle(specs: list[CandidateSpec], client, store: ShadowStore | None = None,
              refresh: bool = True) -> list[dict]:
    from src.scorecard.panel import _git_commit

    store = store or ShadowStore()
    git_commit = _git_commit()
    if refresh:
        refresh_data({s.universe for s in specs})
    results = []
    groups = sorted({s.panel_group for s in specs})
    for universe, horizon in groups:
        logger.info("shadow: building %s panel (h=%d)", universe, horizon)
        try:
            panel, meta = build_group_panel(universe, horizon, client)
        except Exception as ex:
            for spec in [s for s in specs if s.panel_group == (universe, horizon)]:
                store.log_run(spec.candidate_id, None, "PANEL_FAILED", f"{type(ex).__name__}: {ex}")
                results.append({"candidate_id": spec.candidate_id, "status": "PANEL_FAILED", "error": str(ex)})
            continue
        for spec in [s for s in specs if s.panel_group == (universe, horizon)]:
            try:
                settled = settle(spec, panel, store)
                outcome = generate(spec, panel, meta, store, git_commit)
                outcome.update({"candidate_id": spec.candidate_id, "settled_now": settled})
                store.log_run(spec.candidate_id, outcome.get("as_of_date"), outcome["status"], str(outcome))
            except Exception as ex:
                outcome = {"candidate_id": spec.candidate_id, "status": "FAILED", "error": f"{type(ex).__name__}: {ex}"}
                store.log_run(spec.candidate_id, None, "FAILED", outcome["error"])
            logger.info("shadow: %s", outcome)
            results.append(outcome)
    return results
