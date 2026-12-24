"""
src.calls.engine
Nightly call engine for Investor mode (positional, ~3 months) on the
point-in-time top-500 NSE universe.

Recipe = exactly what the walk-forward trade scorecard tested
(src.scorecard.trade_runner.evaluate_side), refit on all settled history:

  1. build the wide panel in live mode: one extra row date = the next session,
     whose features use data through tonight's close;
  2. fit the pooled model on every settled positional-long trade before it;
  3. expected R (after this stock's own costs) for every stock tomorrow;
  4. BUY = best `buy_top_pct` with expected R > `min_expected_r`,
     SELL / AVOID = weakest `sell_bottom_pct`, everything else HOLD; with a
     hysteresis buffer (spec.buy_keep_pct / sell_keep_pct) the previous sheet's
     BUYs and SELLs keep their call while they stay inside the wider band;
  5. a trade plan per stock: reference price (tonight's close), stop and target
     from ATR, review date = the last session of the 60-session window.

Calls are scored on the next session's row, so they are for the NEXT morning.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from functools import lru_cache
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from src.calls.spec import CallSpec, describe_feature
from src.scorecard.trade_runner import row_cost_per_side
from src.scorecard.trades import STOP_FIRST, STYLES, TARGET_FIRST, TIMEOUT, trade_columns

logger = logging.getLogger(__name__)

IST = ZoneInfo("Asia/Kolkata")
# NSE publishes the day's bhavcopy in the evening; before this hour (IST) the
# latest COMPLETE session is taken to be the previous one.
ARCHIVE_READY_HOUR_IST = 18


class StaleDataError(RuntimeError):
    pass


# ---------------------------------------------------------------- calendar helpers

def expected_last_session(now: datetime | None = None) -> pd.Timestamp:
    """The latest session whose closing data should be available now."""
    from src.data.session_calendar import is_session, previous_session

    now = now.astimezone(IST) if now is not None else datetime.now(IST)
    today = now.date()
    if is_session(today) and now.hour >= ARCHIVE_READY_HOUR_IST:
        return pd.Timestamp(today)
    return pd.Timestamp(previous_session(today))


def session_offset(start, n: int) -> pd.Timestamp:
    """The session n sessions after `start` (n=0 -> start itself).

    Same result as calling next_session() n times, but with one calendar lookup for the
    whole window instead of one per day (the position advisor calls this for every holding).
    """
    day = pd.Timestamp(start).normalize()
    if n <= 0:
        return day
    return _session_offset(day, int(n))


@lru_cache(maxsize=4096)
def _session_offset(day: pd.Timestamp, n: int) -> pd.Timestamp:
    from src.data.session_calendar import sessions_between

    span = 2 * n + 30
    while True:
        sessions = sessions_between(day + pd.Timedelta(days=1), day + pd.Timedelta(days=span))
        if len(sessions) >= n:
            return pd.Timestamp(sessions[n - 1])
        span *= 2


# ---------------------------------------------------------------- data

def refresh_data(lookback_days: int = 30) -> None:
    """Incremental refresh of the NSE archive and earnings caches the panel reads."""
    from src.scorecard.extra_features import EARNINGS_ATTEMPTED, refresh_earnings_if_stale
    from src.scorecard.nse_archive import update_archive

    today = pd.Timestamp(datetime.now(IST).date())
    update_archive(today - pd.Timedelta(days=lookback_days), today)
    if EARNINGS_ATTEMPTED.exists():
        refresh_earnings_if_stale(EARNINGS_ATTEMPTED.read_text().split())


def build_live_panel(spec: CallSpec, download_earnings: bool = True):
    from src.scorecard.wide_universe import build_wide_panel

    return build_wide_panel(top_n=spec.universe_top_n, start=spec.panel_start, horizon=10,
                            families=spec.families, download_earnings=download_earnings,
                            trade_styles=(spec.style,), trade_sides=("long",), exit_rules=False, live=True)


# ---------------------------------------------------------------- model

def _training_frame(panel: pd.DataFrame, spec: CallSpec, before: pd.Timestamp):
    """
    Settled trades whose FULL holding window lies before `before`, as in the
    walk-forward test (purge = holding period). Recent trades that already hit
    their stop/target are left out: keeping only the fast resolvers would skew
    the class mix of the most recent sample.
    """
    oc, net_col, r_col = trade_columns(spec.style, "long")
    hold = STYLES[spec.style].holding_sessions
    dates = panel.index.get_level_values("date")
    real = pd.DatetimeIndex(sorted(dates[panel["close"].notna() & (dates < before)].unique()))
    if len(real) < hold:
        return panel.iloc[:0], panel[oc].iloc[:0]
    last_complete_entry = real[len(real) - hold]
    usable = panel[(dates <= last_complete_entry) & ~panel["excluded"] & panel[oc].notna()
                   & panel[f"stop_pct_{spec.style}"].notna()]
    return usable, usable[oc].astype(int)


def train_model(panel: pd.DataFrame, meta: dict, spec: CallSpec, before: pd.Timestamp):
    """Fit on every settled trade before `before`. Returns (model, class_gross_r, info)."""
    from src.scorecard.models import wide_model_factories

    _, net_col, _ = trade_columns(spec.style, "long")
    train, y = _training_frame(panel, spec, before)
    if train.empty:
        raise RuntimeError("no settled trades to train on")
    cost = row_cost_per_side(train, "long")
    gross_r = (train[net_col] + 2 * cost) / train[f"stop_pct_{spec.style}"]
    class_gross_r = gross_r.groupby(y).mean().reindex([0, 1, 2]).fillna(0.0).to_numpy()
    factories = wide_model_factories({f: meta["extra_feature_columns"].get(f, []) for f in spec.families},
                                     train_date_stride=spec.train_date_stride)
    model = factories[spec.model]()
    model.fit(train, y)
    train_dates = train.index.get_level_values("date")
    info = {
        "train_rows": int(len(train)),
        "train_from": str(train_dates.min().date()),
        "train_through": str(train_dates.max().date()),
        "class_gross_r": [round(float(v), 4) for v in class_gross_r],
        "class_rates": {k: round(float((y == c).mean()), 4) for k, c in
                        (("stop", STOP_FIRST), ("timeout", TIMEOUT), ("target", TARGET_FIRST))},
        "features_used": list(getattr(model, "stock_features_", [])),
    }
    return model, class_gross_r, info


def explain(model, rows: pd.DataFrame, n_for: int = 3, n_against: int = 2, min_abs: float = 0.03):
    """
    Plain-language drivers for each row from a pooled logistic model: the
    contribution of each standardised input to log(P(target first) / P(stop first)).
    Returns two lists of strings per row (supporting, against). Empty for
    non-linear models.
    """
    pipe = getattr(model, "model_", None)
    steps = getattr(pipe, "named_steps", {})
    if "logisticregression" not in steps:
        return [[] for _ in range(len(rows))], [[] for _ in range(len(rows))]
    X = model._matrix(rows).fillna(0.0)
    scaler, lr = steps["standardscaler"], steps["logisticregression"]
    z = (X.to_numpy() - scaler.mean_) / scaler.scale_
    classes = list(lr.classes_)
    w = lr.coef_[classes.index(TARGET_FIRST)] - lr.coef_[classes.index(STOP_FIRST)]
    contrib = z * w
    cols = list(X.columns)
    supports, against = [], []
    for i in range(len(rows)):
        order = np.argsort(-contrib[i])
        pos = [j for j in order if contrib[i, j] > min_abs and cols[j] in model.stock_features_][:n_for]
        neg = [j for j in order[::-1] if contrib[i, j] < -min_abs and cols[j] in model.stock_features_][:n_against]
        supports.append([describe_feature(cols[j], X.iat[i, j]) for j in pos])
        against.append([describe_feature(cols[j], X.iat[i, j]) for j in neg])
    return supports, against


# ---------------------------------------------------------------- calls

def assign_calls(rank_pct, exp_r, spec: CallSpec, prev_call=None) -> np.ndarray:
    """
    The call rule, shared by the live engine and the walk-forward replay.
    rank_pct: percentile of expected R among the day's stocks (1 = best);
    prev_call: each stock's call on the previous call sheet ("BUY"/"HOLD"/"SELL",
    or None for stocks that had no call), aligned with rank_pct.
    """
    pct = np.asarray(rank_pct, dtype=float)
    er = np.asarray(exp_r, dtype=float)
    ok = np.isfinite(pct) & np.isfinite(er)
    pos = ok & (er > spec.min_expected_r)
    buy = pos & (pct > 1 - spec.buy_top_pct)
    sell = ok & (pct <= spec.sell_bottom_pct)
    if prev_call is not None:
        prev = np.asarray(prev_call, dtype=object)
        if spec.buy_keep_pct is not None:
            buy |= pos & (prev == "BUY") & (pct > spec.buy_keep_pct)
        if spec.sell_keep_pct is not None:
            sell |= ok & (prev == "SELL") & (pct <= spec.sell_keep_pct)
    sell &= ~buy
    return np.where(buy, "BUY", np.where(sell, "SELL", "HOLD"))


def score_calls(panel: pd.DataFrame, meta: dict, spec: CallSpec, model, class_gross_r,
                prev_calls: pd.DataFrame | None = None) -> pd.DataFrame:
    """Calls for the panel's last row date (the next session in live mode).

    prev_calls: the spec's previous stored call sheet (symbol, call, call_date,
    call_since); drives the hysteresis buffer and `call_since`."""
    proba, exp_r, rows = _score_rows(panel, spec, model, class_gross_r)
    return calls_frame(rows, proba, exp_r, meta, spec, model, prev_calls)


def _score_rows(panel: pd.DataFrame, spec: CallSpec, model, class_gross_r):
    call_date = panel.index.get_level_values("date").max()
    rows = panel.xs(call_date, level="date", drop_level=False)
    stop_col = f"stop_pct_{spec.style}"
    rows = rows[rows[stop_col].notna() & rows["prev_close"].notna() & (rows["prev_close"] > 0)]
    if rows.empty:
        raise RuntimeError(f"no scorable stocks on {call_date.date()}")
    proba = model.predict_proba(rows)
    cost = row_cost_per_side(rows, "long")
    exp_r = proba @ class_gross_r - (2 * cost / rows[stop_col]).to_numpy()
    return proba, exp_r, rows


def calls_frame(rows, proba, exp_r, meta, spec: CallSpec, model, prev_calls=None) -> pd.DataFrame:
    """One spec's call sheet from already-scored rows (specs sharing a model share one scoring)."""
    style = STYLES[spec.style]
    call_date = rows.index.get_level_values("date").max()
    stop_col = f"stop_pct_{spec.style}"
    symbols = rows.index.get_level_values("ticker")
    pct = pd.Series(exp_r, index=rows.index).rank(pct=True)
    prev = None
    if prev_calls is not None and not prev_calls.empty:
        prev = prev_calls.drop_duplicates("symbol").set_index("symbol")
    prev_call = None if prev is None else prev["call"].reindex(symbols).to_numpy()
    call = assign_calls(pct.to_numpy(), exp_r, spec, prev_call)
    since = np.full(len(call), call_date.strftime("%Y-%m-%d"), dtype=object)
    if prev is not None:
        prev_since = prev["call_since"] if "call_since" in prev else pd.Series(None, index=prev.index, dtype=object)
        prev_since = prev_since.fillna(prev["call_date"]).reindex(symbols).to_numpy()
        same = np.asarray(prev_call, dtype=object) == call
        since[same] = prev_since[same]
    supports, against = explain(model, rows)

    recent_ca = set()
    for ev in meta.get("corporate_actions", []):
        if pd.Timestamp(ev["date"]) >= call_date - pd.Timedelta(days=30):
            recent_ca.add(ev["symbol"])
    from src.scorecard.wide_universe import SECTOR_CACHE
    import json

    nifty500 = set(json.loads(SECTOR_CACHE.read_text(encoding="utf-8"))) if SECTOR_CACHE.exists() else set()

    ref = rows["prev_close"].to_numpy()
    stop_pct = rows[stop_col].to_numpy()
    out = pd.DataFrame({
        "call_date": call_date.strftime("%Y-%m-%d"),
        "data_through": meta.get("last_data_session"),
        "symbol": rows.index.get_level_values("ticker"),
        "sector": rows["sector"].to_numpy(),
        "in_nifty500": [s in nifty500 for s in rows.index.get_level_values("ticker")],
        "call": call,
        "call_since": since,
        "exp_r": np.round(exp_r, 4),
        "rank_pct": np.round(pct.to_numpy(), 4),
        "p_stop": np.round(proba[:, 0], 4),
        "p_timeout": np.round(proba[:, 1], 4),
        "p_target": np.round(proba[:, 2], 4),
        "ref_price": np.round(ref, 2),
        "stop_pct": np.round(stop_pct, 4),
        "stop_price": np.round(ref * (1 - stop_pct), 2),
        "target_pct": np.round(style.reward_ratio * stop_pct, 4),
        "target_price": np.round(ref * (1 + style.reward_ratio * stop_pct), 2),
        "review_date": session_offset(call_date, style.holding_sessions - 1).strftime("%Y-%m-%d"),
        "liq_rank": rows["liq_rank"].to_numpy(),
        "fo_eligible": rows["fo_eligible"].fillna(0).astype(bool).to_numpy(),
        "reasons_for": [" | ".join(s) for s in supports],
        "reasons_against": [" | ".join(a) for a in against],
        "notes": ["Recent split/bonus: prices adjusted" if s in recent_ca else ""
                  for s in rows.index.get_level_values("ticker")],
    })
    out = out.sort_values("exp_r", ascending=False).reset_index(drop=True)
    out.insert(3, "rank", np.arange(1, len(out) + 1))
    out["universe_size"] = len(out)
    return out


# ---------------------------------------------------------------- settlement

def settle_frame(panel: pd.DataFrame, spec: CallSpec, open_calls: pd.DataFrame) -> pd.DataFrame:
    """
    Outcomes for stored calls whose full holding window has passed:
      plan_*      the trade plan replayed exactly as tested (entry next open,
                  stop/target from ATR, costs), from the panel's trade columns;
      ret_60      close at the end of the window / reference price - 1
                  (what simply holding for the whole window returned, no costs);
      ret_60_excess  ret_60 minus the average ret_60 of all stocks called that day.
    """
    if open_calls.empty:
        return pd.DataFrame()
    hold = STYLES[spec.style].holding_sessions
    oc, net_col, r_col = trade_columns(spec.style, "long")
    real = panel[panel["close"].notna()]
    sessions = pd.DatetimeIndex(sorted(real.index.get_level_values("date").unique()))
    close = real["close"].unstack("ticker")
    rows = []
    for call_date, group in open_calls.groupby("call_date"):
        d = pd.Timestamp(call_date)
        pos = sessions.searchsorted(d)
        if pos >= len(sessions) or sessions[pos] != d or pos + hold - 1 >= len(sessions):
            continue  # window not complete yet
        end_day = sessions[pos + hold - 1]
        end_close = close.loc[end_day].reindex(group["symbol"]).to_numpy()
        ret = end_close / group["ref_price"].to_numpy() - 1.0
        excess = ret - np.nanmean(ret) if np.isfinite(ret).any() else ret
        keys = list(zip([d] * len(group), group["symbol"]))
        plan = panel.reindex(pd.MultiIndex.from_tuples(keys, names=["date", "ticker"]))[[oc, net_col, r_col]]
        for i, sym in enumerate(group["symbol"]):
            o = plan[oc].iat[i]
            rows.append({
                "call_date": call_date, "symbol": sym,
                "plan_outcome": None if pd.isna(o) else ("STOP", "TIMEOUT", "TARGET")[int(o)],
                "plan_net": None if pd.isna(plan[net_col].iat[i]) else float(plan[net_col].iat[i]),
                "plan_r": None if pd.isna(plan[r_col].iat[i]) else float(plan[r_col].iat[i]),
                "ret_60": None if not np.isfinite(ret[i]) else float(ret[i]),
                "ret_60_excess": None if not np.isfinite(excess[i]) else float(excess[i]),
                "window_end": str(end_day.date()),
            })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- orchestration

def _settle_all(panel, specs, store) -> dict:
    return {s.name: store.save_outcomes(s, settle_frame(panel, s, store.open_calls(s))) for s in specs}


def run_nightly(spec: CallSpec, store, refresh: bool = True, download_earnings: bool = True,
                allow_stale: bool = False, now: datetime | None = None, save_model_dir=None,
                companions: tuple = ()) -> dict:
    """
    refresh -> live panel -> stale check -> train -> score -> store (immutable) -> settle.
    With allow_stale the calls are computed but NOT stored (preview).

    companions: specs with the same model_key (same model, different call rule),
    scored from the same training run and stored as their own track records.
    """
    import time

    for other in companions:
        if other.model_key() != spec.model_key():
            raise ValueError(f"{other.name} needs its own model; it cannot be a companion of {spec.name}")
    started = time.time()
    if refresh:
        refresh_data()
    panel, meta = build_live_panel(spec, download_earnings=download_earnings)
    call_date = panel.index.get_level_values("date").max()
    data_through = pd.Timestamp(meta["last_data_session"])
    expected = expected_last_session(now)
    stale = data_through < expected
    every = (spec, *companions)
    result = {"spec": spec.name, "spec_hash": spec.spec_hash(), "call_date": str(call_date.date()),
              "data_through": str(data_through.date()), "expected_data_through": str(expected.date())}
    if stale and not allow_stale:
        result["settled_now"] = _settle_all(panel, every, store)
        result["status"] = "STALE_DATA"
        logger.warning("calls: data only through %s, expected %s; no calls stored", data_through.date(), expected.date())
        return result
    todo = [s for s in every if allow_stale or not store.has_calls(s, result["call_date"])]
    if not todo:
        result["settled_now"] = _settle_all(panel, every, store)
        result["status"] = "ALREADY_CALLED"
        return result

    model, class_gross_r, info = train_model(panel, meta, spec, before=call_date)
    proba, exp_r, rows = _score_rows(panel, spec, model, class_gross_r)
    sheets = {s.name: calls_frame(rows, proba, exp_r, meta, s, model, store.previous_calls(s, result["call_date"]))
              for s in todo}
    calls = sheets.get(spec.name)
    result.update({"status": "PREVIEW" if (stale or allow_stale) else "CALLED", "train": info})
    if calls is None:  # the published spec was already stored tonight; only a companion was missing
        result["status"] = "ALREADY_CALLED"
    else:
        new = calls["call_since"] == result["call_date"]
        result.update({"n_stocks": int(len(calls)), "counts": calls["call"].value_counts().to_dict(),
                       "new_today": {k: int(((calls["call"] == k) & new).sum()) for k in ("BUY", "SELL")}})
    result["companions"] = {name: sheet["call"].value_counts().to_dict()
                            for name, sheet in sheets.items() if name != spec.name}
    if not (stale or allow_stale):
        for s in todo:
            store.save_calls(s, sheets[s.name], info)
        if save_model_dir is not None:
            from pathlib import Path

            import joblib

            path = Path(save_model_dir)
            path.mkdir(parents=True, exist_ok=True)
            joblib.dump({"model": model, "class_gross_r": class_gross_r, "info": info, "spec": spec},
                        path / f"{spec.name}_{result['call_date']}.joblib")
    result["settled_now"] = _settle_all(panel, every, store)
    result["runtime_seconds"] = round(time.time() - started, 1)
    result["calls"] = calls
    return result
