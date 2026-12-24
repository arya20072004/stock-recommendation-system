"""
src.scorecard.targets
Label definitions the scorecard can evaluate against. Classes: SELL=0, HOLD=1, BUY=2.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

CLASS_NAMES = ("SELL", "HOLD", "BUY")
MIN_NAMES_PER_DATE = 20


def legacy_absolute(panel: pd.DataFrame) -> pd.Series:
    """
    Production definition: absolute forward return vs a volatility hurdle
    max(scale * atr_pct, 1%), with the production per-ticker ATR scale.
    Evaluated at the scorecard horizon for every ticker.
    """
    from src.features.v1.engineering import TICKER_ATR_THRESHOLD_SCALE

    tickers = panel.index.get_level_values("ticker")
    scale = pd.Series(tickers.map(TICKER_ATR_THRESHOLD_SCALE), index=panel.index).fillna(1.0)
    threshold = np.maximum(scale * panel["atr_pct"], 0.01)
    ret = panel["fwd_ret"]
    labels = pd.Series(1.0, index=panel.index)
    labels[ret > threshold] = 2.0
    labels[ret < -threshold] = 0.0
    labels[ret.isna() | threshold.isna()] = np.nan
    return labels.rename("legacy_abs")


def relative_tercile(panel: pd.DataFrame, min_names: int = MIN_NAMES_PER_DATE) -> pd.Series:
    """
    Cross-sectional definition: each date, rank stocks by forward return in
    excess of the Nifty; bottom third SELL, middle HOLD, top third BUY.
    Balanced by construction and immune to the market's overall direction.
    """
    rel = panel["rel_fwd_ret"]
    by_date = rel.groupby(level="date")
    pct = by_date.rank(pct=True)
    counts = by_date.transform("count")
    labels = pd.Series(1.0, index=panel.index)
    labels[pct <= 1 / 3] = 0.0
    labels[pct > 2 / 3] = 2.0
    labels[rel.isna() | (counts < min_names)] = np.nan
    return labels.rename("relative_tercile")


TARGETS = {
    "legacy_abs": legacy_absolute,
    "relative_tercile": relative_tercile,
}
