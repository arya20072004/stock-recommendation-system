"""
src.scorecard.wide_universe
Point-in-time, survivorship-free research universe built from NSE's own daily
archives (src.scorecard.nse_archive).

Universe: on each session t, the `top_n` EQ-series stocks with the highest
median traded value over the previous `liquidity_lookback` sessions (data up to
t-1 only), among stocks with enough trading history. Stocks that later delisted
or fell out of favour are included while they were liquid, which removes the
survivorship bias of back-testing today's index members.

Prices: NSE archive prices are as traded. Splits/bonuses/consolidations are
detected as close-to-close jumps whose MARKET-ADJUSTED ratio (vs that day's
cross-sectional median move) matches a standard factor; earlier prices are
scaled to the post-event basis and quantities (volume, delivery, OI) inversely.
Rows near an event are additionally excluded from evaluation as a safety margin.
Dividends are not adjusted (small relative to 5-20 day returns).
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from src.scorecard.nse_archive import load_archive

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
WIDE_PANEL_FORMAT_VERSION = 1
SECTOR_CACHE = PROJECT_ROOT / "artifacts" / "scorecard" / "raw" / "nse_industry.json"
NIFTY500_LIST_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"

# Corporate-action rule (splits, bonuses, consolidations, demergers).
# NSE price bands cap daily moves at 20% for most stocks (F&O stocks move in
# similar bands), so an OPENING gap beyond these bounds is a change of share
# basis, not a price move. The ex-date base price is adjusted before trading, so
# the open is the clean signal; the close can drift several % after the open
# (TATASTEEL 2022-07-28 opened at 0.102 of the previous close, closed at 0.105).
# Gaps inside (CA_DOWN_GAP, CA_UP_GAP) are left alone: 1:3 and 1:4 bonuses
# (0.75, 0.80) are indistinguishable from 20% lower-circuit crashes (PAYTM
# 2024-02-02, ADANIENSOL 2024-11-21) and remain unadjusted (known limitation).
CA_DOWN_GAP = 0.72
CA_UP_GAP = 1.40
CA_SNAP_TOLERANCE = 0.03


def _plausible_ratios() -> tuple:
    """Price factors produced by real NSE actions: splits 1:k, bonuses a:b (= b/(a+b)),
    a split combined with a bonus, and consolidations k:1."""
    splits = [1.0, 1 / 2, 1 / 4, 1 / 5, 1 / 10]
    # Common bonus forms only: a:1, 1:b, 3:2 and 2:3 (factor = b / (a + b)).
    forms = {(a, 1) for a in range(1, 6)} | {(1, b) for b in range(1, 6)} | {(3, 2), (2, 3)}
    bonuses = [1.0] + [b / (a + b) for a, b in forms]
    factors = {s * b for s in splits for b in bonuses} | {2.0, 5.0, 10.0}
    return tuple(sorted(round(f, 6) for f in factors if f <= CA_DOWN_GAP or f >= CA_UP_GAP))


CA_RATIOS = _plausible_ratios()
# Kept for the jump filter: only sessions with a large close-to-close move are inspected.
CA_MIN_ABS_MOVE = 0.18
CA_EXCLUSION_AFTER = 5

QUANTITY_FIELDS = ("volume", "deliv_qty", "call_oi", "put_oi", "fut_oi")
PRICE_FIELDS = ("open", "high", "low", "close", "fut_close_near")


# ---------------------------------------------------------------- matrices

def _pivot(long: pd.DataFrame, field: str, sessions, symbols) -> pd.DataFrame:
    return (long.pivot_table(index="date", columns="symbol", values=field, aggfunc="last")
            .reindex(index=sessions, columns=symbols))


def liquidity_ranks(turnover: pd.DataFrame, close: pd.DataFrame, lookback: int = 60,
                    min_history: int = 250, min_price: float = 10.0) -> pd.DataFrame:
    """
    Daily rank (1 = most liquid) by trailing median traded value among eligible
    stocks; NaN when ineligible. Uses only data through t-1.
    """
    prev_turnover = turnover.shift(1)
    liquidity = prev_turnover.rolling(lookback, min_periods=int(lookback * 0.8)).median()
    history = close.shift(1).notna().rolling(min_history, min_periods=1).sum()
    eligible = (history >= int(min_history * 0.9)) & (close.shift(1) >= min_price) & liquidity.notna()
    return liquidity.where(eligible).rank(axis=1, ascending=False, method="first")


def liquidity_universe(turnover: pd.DataFrame, close: pd.DataFrame, top_n: int = 200,
                       lookback: int = 60, min_history: int = 250, min_price: float = 10.0) -> pd.DataFrame:
    """Boolean (session x symbol) membership: top_n by liquidity rank (data through t-1)."""
    return liquidity_ranks(turnover, close, lookback, min_history, min_price) <= top_n


def detect_corporate_actions(close: pd.DataFrame, open_: pd.DataFrame | None = None) -> list[dict]:
    """
    Ex-dates of splits/bonuses/consolidations/demergers: sessions whose OPEN
    gaps beyond the price-band range (<= CA_DOWN_GAP or >= CA_UP_GAP of the
    previous close). The applied factor snaps to the nearest simple fraction
    within CA_SNAP_TOLERANCE, otherwise the observed opening gap is used
    (e.g. demergers). Without opens, the close-to-close ratio is used instead.
    """
    prev = close.ffill(limit=10).shift(1)
    ratio = close / prev
    gap_frame = (open_ / prev) if open_ is not None else ratio
    candidates = ((ratio - 1.0).abs() >= CA_MIN_ABS_MOVE) & close.notna() & prev.notna()
    candidates &= (gap_frame <= CA_DOWN_GAP) | (gap_frame >= CA_UP_GAP)
    events = []
    for date, symbol in zip(*np.where(candidates.to_numpy())):
        day, sym = close.index[date], close.columns[symbol]
        gap = float(gap_frame.iat[date, symbol])
        if not np.isfinite(gap) or gap <= 0:
            continue
        nearest = min(CA_RATIOS, key=lambda x: abs(np.log(gap / x)))
        snapped = abs(np.log(gap / nearest)) <= np.log(1 + CA_SNAP_TOLERANCE)
        events.append({"symbol": sym, "date": str(day.date()), "raw_ratio": round(float(ratio.iat[date, symbol]), 4),
                       "open_gap": round(gap, 4), "applied_ratio": round(nearest if snapped else gap, 6),
                       "snapped_to_fraction": bool(snapped)})
    return events


def apply_adjustments(matrices: dict, events: list[dict]) -> dict:
    """Scale history before each event onto the post-event basis."""
    out = {k: v.copy() for k, v in matrices.items()}
    for ev in events:
        sym, ratio, day = ev["symbol"], ev["applied_ratio"], pd.Timestamp(ev["date"])
        for field, frame in out.items():
            if sym not in frame.columns:
                continue
            before = frame.index < day
            if field in PRICE_FIELDS:
                frame.loc[before, sym] = frame.loc[before, sym] * ratio
            elif field in QUANTITY_FIELDS:
                frame.loc[before, sym] = frame.loc[before, sym] / ratio
    return out


def event_exclusion(sessions: pd.DatetimeIndex, symbols, events, horizon: int) -> pd.DataFrame:
    excluded = pd.DataFrame(False, index=sessions, columns=list(symbols))
    for ev in events:
        if ev["symbol"] not in excluded.columns:
            continue
        pos = sessions.searchsorted(pd.Timestamp(ev["date"]))
        lo, hi = max(0, pos - horizon), min(len(sessions), pos + CA_EXCLUSION_AFTER)
        excluded.iloc[lo:hi, excluded.columns.get_loc(ev["symbol"])] = True
    return excluded


# ---------------------------------------------------------------- sectors

def load_sector_map(symbols) -> dict:
    """NSE industry classification (current Nifty 500 list) + project SECTOR_MAP; else 'Unknown'."""
    from src.features.v1.engineering import SECTOR_MAP

    mapping = {}
    if SECTOR_CACHE.exists():
        mapping = json.loads(SECTOR_CACHE.read_text(encoding="utf-8"))
    else:
        try:
            from src.scorecard.nse_archive import _get
            import io

            content = _get(NIFTY500_LIST_URL)
            if content:
                table = pd.read_csv(io.BytesIO(content))
                mapping = dict(zip(table["Symbol"].str.strip(), table["Industry"].str.strip()))
                SECTOR_CACHE.parent.mkdir(parents=True, exist_ok=True)
                SECTOR_CACHE.write_text(json.dumps(mapping, indent=1), encoding="utf-8")
        except Exception as ex:
            logger.warning("sector list download failed: %s", ex)
    for ticker, sector in SECTOR_MAP.items():
        mapping.setdefault(ticker.replace(".NS", ""), sector)
    return {s: mapping.get(s, "Unknown") for s in symbols}


# ---------------------------------------------------------------- panel

def build_wide_panel(top_n: int = 200, start="2016-01-01", end=None, horizon: int = 10,
                     families=("pv", "oi", "dlv", "earn"), download_earnings: bool = True,
                     trade_styles=(), trade_sides=None, exit_rules: bool = True, live: bool = False):
    """
    Returns (panel indexed (date, ticker=NSE symbol), metadata).

    trade_sides  subset of trades.SIDES to simulate (default: all).
    exit_rules   also simulate the position-advisor exit-rule variants (research only).
    live         append the NEXT NSE session after the last archived one as an
                 extra row date. Its features use data through the last close
                 (the usual t-1 convention), so it is the row a call for the
                 next morning is scored on. It has no prices/outcomes (excluded).
                 Adds `prev_close` (close of t-1, split-adjusted) for every row.
    """
    from src.features.v1 import engineering as eng
    from src.scorecard.extra_features import (
        delivery_from_matrices, earnings_features, options_oi_from_matrices,
        price_volume_features, update_earnings_cache, FAMILIES,
    )
    from src.scorecard.panel import forward_returns, reference_signals

    # Pass 1: liquidity universe from turnover/close only (all symbols).
    eq = load_archive("equity", start=start, end=end)
    if eq.empty:
        raise RuntimeError("NSE equity archive is empty; run nse_archive.update_archive first")
    sessions = pd.DatetimeIndex(sorted(eq["date"].unique()))
    if live:
        from src.data.session_calendar import next_session

        sessions = sessions.append(pd.DatetimeIndex([pd.Timestamp(next_session(sessions[-1]))]))
    # Equity shares only: ETFs / fund units (e.g. GOLDBEES, LIQUIDBEES) trade in the
    # EQ series too and would otherwise dominate a liquidity-ranked universe.
    from src.scorecard.nse_archive import is_equity_share, update_isin_map

    isin_map = update_isin_map(start=start, end=end)
    non_equity = sorted(s for s in eq["symbol"].unique() if not is_equity_share(s, isin_map))
    eq = eq[~eq["symbol"].isin(non_equity)]
    all_symbols = sorted(eq["symbol"].unique())
    logger.info("wide universe: removed %d ETF/fund symbols (non-INE ISIN)", len(non_equity))
    close_all = _pivot(eq, "close", sessions, all_symbols)
    turnover_all = _pivot(eq, "turnover_lacs", sessions, all_symbols)

    # Corporate actions shift price levels but not traded value, so the
    # liquidity ranking can use raw data.
    ranks_all = liquidity_ranks(turnover_all, close_all)
    membership = ranks_all <= top_n
    members = [s for s in all_symbols if membership[s].any()]
    liq_rank = ranks_all[members]
    del ranks_all
    open_members = _pivot(eq[eq["symbol"].isin(members)], "open", sessions, members)
    events = detect_corporate_actions(close_all[members], open_members)
    logger.info("wide universe: %d sessions, %d symbols ever in top-%d, %d corporate actions",
                len(sessions), len(members), top_n, len(events))
    del close_all, turnover_all, open_members

    # Pass 2: full matrices for members only.
    eq = eq[eq["symbol"].isin(members)]
    fo = load_archive("fo", start=start, end=end)
    fo = fo[fo["symbol"].isin(members)]
    raw = {f: _pivot(eq, f, sessions, members) for f in ("open", "high", "low", "close", "volume", "deliv_qty", "deliv_per")}
    for f in ("call_oi", "put_oi", "fut_oi"):
        raw[f] = _pivot(fo, f, sessions, members)
    member_events = [e for e in events if e["symbol"] in set(members)]
    adj = apply_adjustments(raw, member_events)
    membership = membership[members]

    nifty = eng._fetch_cached_macro("^NSEI", sessions.min() - pd.Timedelta(days=10), sessions.max())["Close"]
    nifty.index = pd.to_datetime(nifty.index).tz_localize(None).normalize()
    nifty = nifty.reindex(sessions)

    sector_map = load_sector_map(members)
    built, columns = {}, {}
    if "pv" in families:
        built.update(price_volume_features(adj, nifty, sector_map))
    if "oi" in families:
        # Non-F&O stocks have no OI rows -> NaN features (ranked to the median by the model).
        built.update(options_oi_from_matrices(adj["call_oi"], adj["put_oi"], adj["close"], adj["fut_oi"]))
    if "dlv" in families:
        built.update(delivery_from_matrices(adj["deliv_per"], adj["deliv_qty"], adj["close"]))
    if "earn" in families:
        from src.scorecard.extra_features import EARNINGS_CACHE

        yf_tickers = [f"{s}.NS" for s in members]
        if download_earnings:
            events_e = update_earnings_cache(yf_tickers)
        else:
            events_e = pd.read_parquet(EARNINGS_CACHE) if EARNINGS_CACHE.exists() else pd.DataFrame()
        if not events_e.empty:
            events_e = events_e[events_e["ticker"].isin(yf_tickers)].copy()
            events_e["ticker"] = events_e["ticker"].str.replace(".NS", "", regex=False)
            built.update(earnings_features(events_e, sessions, members))
    for family in families:
        columns[family] = [c for c in FAMILIES[family] if c in built]

    fwd = forward_returns(adj["close"], horizon)
    nifty_fwd = forward_returns(nifty, horizon)
    rel = fwd.sub(nifty_fwd, axis=0)
    excluded = event_exclusion(sessions, members, member_events, horizon)
    trade_aux = {}
    if trade_styles:
        from src.scorecard.trades import (
            EXIT_RULES, FUTURES_CARRY_PER_SESSION, FUTURES_COST_PER_SIDE, SIDES, STYLES, atr_pct,
            long_cost_per_side, simulate, simulate_exit_rule, trade_columns,
        )

        # F&O-eligible (tradable via stock futures) if it had futures OI on the previous session.
        fo_eligible = adj["fut_oi"].notna().shift(1, fill_value=False)
        atr = atr_pct(adj["high"], adj["low"], adj["close"])
        long_cost = long_cost_per_side(liq_rank)
        everyone = pd.DataFrame(True, index=sessions, columns=members)
        trade_aux["liq_rank"] = liq_rank
        trade_aux["fo_eligible"] = fo_eligible.astype(float)
        trade_aux["atr_pct14"] = atr
        # Market trend at the time of the call (data through t-1): Nifty above its 200-session average.
        sma200 = nifty.rolling(200, min_periods=200).mean()
        above = (nifty > sma200).astype(float).where(sma200.notna()).shift(1)
        trade_aux["nifty_above_200dma"] = pd.DataFrame({s: above for s in members})
        for style_name in trade_styles:
            style = STYLES[style_name]
            stop_pct = style.stop_atr_mult * atr
            trade_aux[f"stop_pct_{style_name}"] = stop_pct
            for side in (trade_sides or SIDES):
                sim_side = "short" if side == "short" else "long"
                cost = long_cost if side == "long" else FUTURES_COST_PER_SIDE
                carry = 0.0 if side == "long" else FUTURES_CARRY_PER_SESSION
                res = simulate(adj["open"], adj["high"], adj["low"], adj["close"], stop_pct, style, sim_side,
                               cost, carry_per_session=carry)
                outcome_col, net_col, r_col = trade_columns(style_name, side)
                keep = everyone if side == "long" else fo_eligible
                trade_aux[outcome_col] = res["outcome"].where(keep)
                trade_aux[net_col] = res["net_return"].where(keep)
                trade_aux[r_col] = res["r_multiple"].where(keep)
            # Exit-rule variants on the same delivery-long entries (position advisor research).
            for rule in (EXIT_RULES if exit_rules else ()):
                ex = simulate_exit_rule(adj["open"], adj["high"], adj["low"], adj["close"], stop_pct, style,
                                        rule, long_cost)
                trade_aux[f"tbx_{style_name}_{rule}_net"] = ex["net_return"]
                trade_aux[f"tbx_{style_name}_{rule}_r"] = ex["r_multiple"]
                trade_aux[f"tbx_{style_name}_{rule}_days"] = ex["exit_offset"] + 1
            logger.info("wide universe: trade outcomes simulated for style %s", style_name)
    aux = {
        "close": adj["close"],
        "fwd_ret": fwd,
        "nifty_fwd_ret": pd.DataFrame({s: nifty_fwd for s in members}),
        "rel_fwd_ret": rel,
        "excluded": excluded,
        **reference_signals(adj["close"]),
        **built,
        **trade_aux,
    }
    if live:
        aux["prev_close"] = adj["close"].shift(1)
    mask = membership.stack(future_stack=True)
    mask = mask[mask.fillna(False)].index
    mask = mask.set_names(["date", "ticker"])
    columns_out = {}
    for name, frame in aux.items():
        s = frame.reindex(index=sessions, columns=members).stack(future_stack=True)
        s.index = s.index.set_names(["date", "ticker"])
        columns_out[name] = s.reindex(mask)
    panel = pd.DataFrame(columns_out)
    panel = panel.replace([np.inf, -np.inf], np.nan)
    panel["excluded"] = panel["excluded"].fillna(False).astype(bool)
    panel["sector"] = panel.index.get_level_values("ticker").map(sector_map).fillna("Unknown")
    # Rows with no usable price on the row date cannot be evaluated or traded.
    panel.loc[panel["close"].isna(), "excluded"] = True

    from src.scorecard.panel import PANEL_FORMAT_VERSION

    metadata = {
        "panel_format_version": PANEL_FORMAT_VERSION,
        "panel_kind": "wide",
        "wide_panel_format_version": WIDE_PANEL_FORMAT_VERSION,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "horizon": horizon,
        "top_n": top_n,
        "date_start": str(panel.index.get_level_values("date").min().date()),
        "date_end": str(panel.index.get_level_values("date").max().date()),
        "rows": int(len(panel)),
        "symbols_ever_member": len(members),
        "tickers_built": members,
        "feature_columns": [],
        "extra_feature_columns": columns,
        "corporate_actions": member_events,
        "corporate_actions_applied": len(member_events),
        "non_equity_symbols_removed": non_equity,
        "excluded_rows": int(panel["excluded"].sum()),
        "failures": {},
        "engineering_source_sha256": "",
        "git_commit": None,
        "corporate_action_jumps": [],
        "trade_styles": list(trade_styles),
        "live_next_session": str(sessions[-1].date()) if live else None,
        "last_data_session": str(sessions[-2].date()) if live else str(sessions[-1].date()),
    }
    return panel, metadata
