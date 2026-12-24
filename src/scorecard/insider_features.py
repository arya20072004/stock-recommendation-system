"""
src.scorecard.insider_features
The six pre-registered features of the insider / promoter families
(docs/research/insider-shareholding-preregistration.md), as (session x ticker) frames.

Every disclosure enters on its `usable_from` session (see insider_data.usable_from), so a
row on session t only uses what a nightly run on the evening before t could have known.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

WINDOW = 90  # sessions
MARKET_MODES = {"Market Purchase", "Market Sale"}
PROMOTER = {"promoters", "promoter group", "promoter", "member of the promoter group", "promoter & director"}
MANAGEMENT = {"director", "directors", "kmp", "key managerial personnel", "employees/designated employees",
              "designated employees", "designated person", "designated persons", "employee"}
INS_COLUMNS = ["ins_promoter_net_90d", "ins_mgmt_net_90d", "ins_breadth_90d", "ins_pledge_net_90d"]
SHP_COLUMNS = ["shp_promoter_chg_1q", "shp_promoter_chg_4q"]


def _category(series: pd.Series) -> pd.Series:
    s = series.fillna("").str.strip().str.lower()
    return np.where(s.isin(PROMOTER), "promoter", np.where(s.isin(MANAGEMENT), "management", "other"))


def market_trades(pit: pd.DataFrame) -> pd.DataFrame:
    """Open-market equity buys and sells, signed (+ buy / - sell), with the insider group."""
    t = pit[(pit["sec_type"] == "Equity Shares") & pit["mode"].isin(MARKET_MODES) & pit["side"].isin(["Buy", "Sell"])
            & pit["usable_from"].notna() & (pit["value"] > 0)].copy()
    t["signed"] = np.where(t["side"] == "Buy", t["value"], -t["value"])
    t["group"] = _category(t["person_category"])
    return t


def _daily(events: pd.DataFrame, value: str, sessions: pd.DatetimeIndex, tickers) -> pd.DataFrame:
    if events.empty:
        return pd.DataFrame(0.0, index=sessions, columns=list(tickers))
    m = events.pivot_table(index="usable_from", columns="symbol", values=value, aggfunc="sum")
    return m.reindex(index=sessions, columns=list(tickers)).fillna(0.0)


def _rolling_sum(daily: pd.DataFrame) -> pd.DataFrame:
    return daily.rolling(WINDOW, min_periods=1).sum()


def _signed_log(x: pd.DataFrame) -> pd.DataFrame:
    return np.sign(x) * np.log1p(x.abs())


def breadth(trades: pd.DataFrame, sessions: pd.DatetimeIndex, tickers) -> pd.DataFrame:
    """Distinct insiders whose market trades over the window net to a buy, minus those netting to a sell."""
    out = pd.DataFrame(0.0, index=sessions, columns=list(tickers))
    pos = {d: i for i, d in enumerate(sessions)}
    trades = trades[trades["usable_from"].isin(pos) & trades["symbol"].isin(out.columns)]
    for symbol, g in trades.groupby("symbol"):
        persons = g["person"].fillna("?").str.strip().str.lower()
        per = g.assign(person=persons).pivot_table(index="usable_from", columns="person", values="signed", aggfunc="sum")
        dense = per.reindex(sessions).fillna(0.0).to_numpy()
        csum = np.cumsum(dense, axis=0)
        lagged = np.vstack([np.zeros((WINDOW, dense.shape[1])), csum[:-WINDOW]]) if len(csum) > WINDOW else np.zeros_like(csum)
        window = csum - lagged[: len(csum)]
        out[symbol] = (window > 0).sum(axis=1) - (window < 0).sum(axis=1)
    return out


def insider_features(pit: pd.DataFrame, sessions: pd.DatetimeIndex, tickers, turnover_20d: pd.DataFrame) -> dict:
    """turnover_20d: average daily traded value (Rs) known at each row (same alignment as the panel features)."""
    sessions = pd.DatetimeIndex(sessions)
    trades = market_trades(pit)
    scale = turnover_20d.reindex(index=sessions, columns=list(tickers)).where(lambda x: x > 0)
    out = {}
    for group, col in (("promoter", "ins_promoter_net_90d"), ("management", "ins_mgmt_net_90d")):
        net = _rolling_sum(_daily(trades[trades["group"] == group], "signed", sessions, tickers))
        out[col] = _signed_log(net / scale).where(scale.notna())
    out["ins_breadth_90d"] = breadth(trades[trades["group"].isin(["promoter", "management"])], sessions, tickers)
    pledges = pit[(pit["side"].isin(["Pledge", "Pledge Revoke"])) & (_category(pit["person_category"]) == "promoter")
                  & pit["usable_from"].notna()].copy()
    pledges["n"] = np.where(pledges["side"] == "Pledge", 1.0, -1.0)
    out["ins_pledge_net_90d"] = _rolling_sum(_daily(pledges, "n", sessions, tickers))
    return out


STALE_SESSIONS = 200  # a pattern with no newer filing for ~3 quarters is dropped, not carried forever


def shareholding_features(shp: pd.DataFrame, sessions: pd.DatetimeIndex, tickers) -> dict:
    """Promoter % change vs the previous quarter and vs four quarters earlier, as of each session."""
    sessions = pd.DatetimeIndex(sessions)
    s = shp.dropna(subset=["quarter_end", "usable_from", "promoter_pct"]).sort_values(["symbol", "quarter_end"]).copy()
    s = s.drop_duplicates(["symbol", "quarter_end"], keep="first")
    # Consecutive quarters only: a gap in the history must not pass a 2-quarter change off as a 1-quarter one.
    s["q"] = s["quarter_end"].dt.year * 4 + s["quarter_end"].dt.quarter
    g = s.groupby("symbol")
    for lag, col in ((1, "shp_promoter_chg_1q"), (4, "shp_promoter_chg_4q")):
        ok = (s["q"] - g["q"].shift(lag)) == lag
        s[col] = (s["promoter_pct"] - g["promoter_pct"].shift(lag)).where(ok)
    # Filings published before the first session enter on the first session.
    s["enter"] = s["usable_from"].clip(lower=sessions[0])
    s = s[s["enter"] <= sessions[-1]]
    s["enter"] = sessions[sessions.searchsorted(s["enter"])]
    pos = np.arange(len(sessions), dtype=float)
    out = {}
    for col in SHP_COLUMNS:
        # Every filing resets the value, even when its change can't be computed (then it is unknown, not stale).
        e = s.sort_values(["enter", "quarter_end"]).drop_duplicates(["symbol", "enter"], keep="last")
        marked = e.assign(v=e[col].fillna(np.inf))
        values = marked.pivot(index="enter", columns="symbol", values="v").reindex(index=sessions, columns=list(tickers))
        last_pub = pd.DataFrame(np.where(values.notna(), pos[:, None], np.nan), index=sessions,
                                columns=values.columns).ffill()
        age = pos[:, None] - last_pub.to_numpy()
        out[col] = values.ffill().replace(np.inf, np.nan).where(age <= STALE_SESSIONS)
    return out
