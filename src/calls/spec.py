"""
src.calls.spec
The frozen definition of a call service ("Investor mode" first) plus the plain-
language text used to explain calls.

Changing anything in CallSpec changes its spec_hash. Calls are stored per hash,
so a changed recipe starts a new forward track record instead of silently
mixing with the old one.

investor_v2 (published from 2026-11-30) adds a hysteresis buffer to v1: a stock
enters BUY in the best 10% and stays BUY while it ranks in the best 20%
(SELL: enters in the weakest 10%, stays while in the weakest 20%). Without it the
v1 lists turned over ~21% a day and a BUY lasted 4.8 sessions on average; 74% of
new BUYs were stocks that had dropped off within the previous 20 sessions. In the
walk-forward replay (scripts/run_call_buffer_replay.py) the buffer cuts daily
turnover to ~9% with no loss of per-call quality. investor_v1 keeps being
computed nightly from the same model as a comparison track record.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field

from src.scorecard.trades import STYLES


@dataclass(frozen=True)
class CallSpec:
    name: str = "investor_v1"
    label: str = "Investor (about 3 months)"
    style: str = "positional"            # trades.STYLES key: 60 sessions, stop 3xATR, target 2x stop
    universe_top_n: int = 500            # point-in-time top-500 NSE stocks by traded value
    model: str = "pooled_logit_all"      # scorecard.models.wide_model_factories key
    families: tuple = ("pv", "oi", "dlv", "earn")
    train_date_stride: int = 5
    panel_start: str = "2016-01-01"
    buy_top_pct: float = 0.10            # BUY = best 10% by expected R that day ...
    min_expected_r: float = 0.0          # ... and expected R after costs above this
    sell_bottom_pct: float = 0.10        # SELL / AVOID = weakest 10%
    research_run: str = "20261123_201049"
    # Hysteresis (None = off). A stock that was BUY on the previous call sheet stays
    # BUY while its rank percentile is above buy_keep_pct (and expected R is still
    # above min_expected_r); a SELL stays SELL while at or below sell_keep_pct.
    buy_keep_pct: float | None = None
    sell_keep_pct: float | None = None

    def style_params(self) -> dict:
        return asdict(STYLES[self.style])

    def model_key(self) -> str:
        """Hash of everything that decides the model and its scores (not the call rule).
        Specs with the same model_key can share one nightly training run."""
        rule = set(RULE_FIELDS) | {"name", "label", "research_run"}
        payload = {k: v for k, v in asdict(self).items() if k not in rule}
        payload["style_params"] = self.style_params()
        return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:16]

    def spec_hash(self) -> str:
        fields = asdict(self)
        for key in OPTIONAL_FIELDS:  # added after investor_v1: left out when unset so v1's hash is unchanged
            if fields[key] is None:
                del fields[key]
        payload = json.dumps({**fields, "style_params": self.style_params()}, sort_keys=True, default=str)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def buy_rule_text(self) -> str:
        text = f"Enters in the best {self.buy_top_pct:.0%} by expected result after costs"
        if self.buy_keep_pct is not None:
            text += f", stays while in the best {1 - self.buy_keep_pct:.0%}"
        return text

    def sell_rule_text(self) -> str:
        text = f"Enters in the weakest {self.sell_bottom_pct:.0%}"
        if self.sell_keep_pct is not None:
            text += f", stays while in the weakest {self.sell_keep_pct:.0%}"
        return text


RULE_FIELDS = ("buy_top_pct", "min_expected_r", "sell_bottom_pct", "buy_keep_pct", "sell_keep_pct")
OPTIONAL_FIELDS = ("buy_keep_pct", "sell_keep_pct")

INVESTOR_V1 = CallSpec()
INVESTOR_V2 = CallSpec(name="investor_v2", buy_keep_pct=0.80, sell_keep_pct=0.20)
SPECS = {s.name: s for s in (INVESTOR_V1, INVESTOR_V2)}
# The spec the app shows and the nightly run publishes ...
PUBLISHED = INVESTOR_V2
# ... and specs scored alongside it from the same model, kept as comparison track records.
COMPANIONS = (INVESTOR_V1,)

# Walk-forward evidence for the spec (research run 20261123_201049, Mar 2019 - Nov 2026,
# top-500 universe, after costs). Shown next to calls so users see what a call has
# historically meant -- including how often it went wrong.
EVIDENCE = {
    "investor_v1": {
        "period": "Mar 2019 – Nov 2026 (walk-forward, after costs)",
        "BUY": {"target_rate": 0.312, "stop_rate": 0.456, "mean_net": 0.022, "profit_factor": 1.52,
                "mean_60d": 0.044},
        "SELL": {"mean_60d": 0.017, "down_share_60d": 0.539},
        "ALL": {"mean_60d": 0.040, "target_rate": 0.282, "mean_net": 0.018},
    },
    # Same walk-forward scores, replayed with the buffer (scripts/run_call_buffer_replay.py).
    # mean_60d = holding the full 60 sessions, after costs. Every day's call counts as a call.
    "investor_v2": {
        "period": "Mar 2019 – Nov 2026 (walk-forward, after costs)",
        "BUY": {"target_rate": 0.312, "stop_rate": 0.452, "mean_net": 0.023, "profit_factor": 1.54,
                "mean_60d": 0.045},
        "SELL": {"mean_60d": 0.019, "down_share_60d": 0.526},
        "ALL": {"mean_60d": 0.040, "target_rate": 0.282, "mean_net": 0.018},
    },
}

CALL_TEXT = {
    "BUY": {
        "headline": "BUY",
        "holder": "Hold, and follow the stop-loss and target below.",
        "new": "Buy near the reference price; place the stop-loss and target below.",
        "fno": "Delivery (cash) buy. Futures were not better after carry costs in testing.",
    },
    "HOLD": {
        "headline": "HOLD / NO NEW ENTRY",
        "holder": "No strong view. Keep holding with your own plan (add it in My Positions for a stop-loss and target).",
        "new": "No new entry today. Better-ranked stocks are available.",
        "fno": "No trade.",
    },
    "SELL": {
        "headline": "SELL / AVOID",
        "holder": "Consider selling for now and buying back later. It ranks among the weakest stocks.",
        "new": "Don't buy now.",
        "fno": "Short calls are not offered yet: shorting these stocks did not pay after costs in testing.",
    },
}

# Plain-language description of each model input: (when the stock ranks HIGH, when it ranks LOW).
FEATURE_TEXT = {
    "pv_rel_ret_5d": ("Beat the Nifty over the last week", "Lagged the Nifty over the last week"),
    "pv_rel_ret_20d": ("Beat the Nifty over the last month", "Lagged the Nifty over the last month"),
    "pv_rev_1d": ("Fell in the last session", "Rose in the last session"),
    "pv_dist_52w_high": ("Trading close to its 52-week high", "Trading well below its 52-week high"),
    "pv_vol_20d": ("Volatile over the last month", "Calm, low-volatility trading over the last month"),
    "pv_beta_60d": ("Moves more than the market (high beta)", "Moves less than the market (low beta)"),
    "pv_idio_vol_60d": ("Large stock-specific price swings", "Small stock-specific price swings"),
    "pv_max_ret_20d": ("Had a big one-day jump this month", "No big one-day jump this month"),
    "pv_volume_shock": ("Trading volume well above normal", "Trading volume below normal"),
    "pv_log_turnover_20d": ("Heavily traded", "Lightly traded"),
    "pv_amihud_20d": ("Price moves a lot on small trades (thin liquidity)", "Deep, liquid trading"),
    "pv_sector_rel_5d": ("Beat its sector over the last week", "Lagged its sector over the last week"),
    "pv_sector_rel_20d": ("Beat its sector over the last month", "Lagged its sector over the last month"),
    "oi_total_chg_5d": ("Options open interest rising this week", "Options open interest falling this week"),
    "oi_total_chg_20d": ("Options open interest rising this month", "Options open interest falling this month"),
    "oi_call_chg_5d": ("Call-option positions building up", "Call-option positions unwinding"),
    "oi_put_chg_5d": ("Put-option positions building up", "Put-option positions unwinding"),
    "oi_pcr_z_60d": ("Put-call ratio unusually high", "Put-call ratio unusually low"),
    "oi_buildup_5d": ("Options long build-up (price and open interest rising)",
                      "Options short build-up (price falling, open interest rising)"),
    "oi_fut_chg_5d": ("Futures open interest rising", "Futures open interest falling"),
    "oi_fut_buildup_5d": ("Futures long build-up (price and open interest rising)",
                          "Futures short build-up (price falling, open interest rising)"),
    "dlv_pct_5d": ("High delivery share (buyers taking delivery)", "Low delivery share (mostly intraday trading)"),
    "dlv_pct_abnormal": ("Delivery share above its usual level", "Delivery share below its usual level"),
    "dlv_qty_shock": ("Delivery volumes surging", "Delivery volumes below normal"),
    "dlv_accumulation": ("Accumulation: price up on heavy delivery", "Distribution: price down on heavy delivery"),
    "earn_sessions_since": ("Last results were a while ago", "Results announced recently"),
    "earn_last_surprise": ("Last quarterly results beat estimates", "Last quarterly results missed estimates"),
    "earn_recent_surprise": ("Results in the last month beat estimates", "Results in the last month missed estimates"),
    "earn_post_window": ("Results announced in the last two weeks", "No results in the last two weeks"),
}


def describe_feature(column: str, ranked_value: float) -> str:
    high, low = FEATURE_TEXT.get(column, (column + " high", column + " low"))
    return high if ranked_value > 0 else low
