"""
src.scorecard.models
Models the scorecard can evaluate. Every model implements

    fit(train: DataFrame, y: Series) -> None
    predict_proba(test: DataFrame) -> ndarray (n, 3)   columns SELL, HOLD, BUY
    score(test, proba) -> ndarray (n,)                  higher = more bullish

The score drives the ranking/economic metrics; it defaults to P(BUY) - P(SELL).
"""

from __future__ import annotations

import logging
from typing import Callable

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

N_CLASSES = 3
RANDOM_STATE = 42


def _class_frequencies(y: pd.Series, smoothing: float = 1.0) -> np.ndarray:
    counts = np.bincount(y.astype(int), minlength=N_CLASSES).astype(float) + smoothing
    return counts / counts.sum()


def _date_terciles(values: pd.Series) -> pd.Series:
    """Per-date tercile bucket (0, 1, 2) of values; NaN where values is NaN."""
    pct = values.groupby(level="date").rank(pct=True)
    return np.ceil(pct * 3).clip(1, 3) - 1


class ScorecardModel:
    name = "base"
    description = ""

    def fit(self, train: pd.DataFrame, y: pd.Series) -> None:
        raise NotImplementedError

    def predict_proba(self, test: pd.DataFrame) -> np.ndarray:
        raise NotImplementedError

    def score(self, test: pd.DataFrame, proba: np.ndarray) -> np.ndarray:
        return proba[:, 2] - proba[:, 0]


class TickerPrior(ScorecardModel):
    """Each ticker's historical class frequencies. Predicts its most common class."""

    name = "baseline_ticker_prior"
    description = "Per-ticker training class frequencies (no features)"

    def fit(self, train, y):
        self.global_ = _class_frequencies(y)
        self.by_ticker_ = {
            t: _class_frequencies(g) for t, g in y.groupby(level="ticker")
        }

    def predict_proba(self, test):
        tickers = test.index.get_level_values("ticker")
        return np.vstack([self.by_ticker_.get(t, self.global_) for t in tickers])


class CrossSectionalRule(ScorecardModel):
    """
    One price signal, ranked across stocks each day. Class probabilities are the
    training-set label frequencies of the signal's daily tercile, so the rule is
    calibrated on training data only.
    """

    def __init__(self, signal: str, sign: float = 1.0, name: str | None = None, description: str = ""):
        self.signal = signal
        self.sign = sign
        self.name = name or f"rule_{signal}"
        self.description = description or f"Daily cross-sectional tercile of {signal}"

    def _signal(self, frame):
        return self.sign * frame[self.signal]

    def fit(self, train, y):
        buckets = _date_terciles(self._signal(train))
        self.global_ = _class_frequencies(y)
        self.table_ = {
            int(b): _class_frequencies(y[buckets == b]) for b in (0, 1, 2) if (buckets == b).any()
        }

    def predict_proba(self, test):
        buckets = _date_terciles(self._signal(test))
        return np.vstack([
            self.table_.get(int(b), self.global_) if pd.notna(b) else self.global_ for b in buckets
        ])

    def score(self, test, proba):
        return self._signal(test).to_numpy(dtype=float)


# Median of the Optuna-tuned best_params across the 51 ACTIVE production models
# (saved_models/metrics_*.json, Nov 2026). Re-running 75 Optuna trials per
# ticker per fold is impractical; the median is a faithful stand-in.
LEGACY_XGB_PARAMS = {
    "n_estimators": 393,
    "max_depth": 5,
    "learning_rate": 0.168,
    "subsample": 0.821,
    "colsample_bytree": 0.818,
    "min_child_weight": 9,
    "reg_lambda": 7.451,
    "reg_alpha": 1.767,
    "gamma": 0.557,
}
LEGACY_SMOTE_FLOOR = 0.50
LEGACY_MAX_SELL_BOOST = 1.5
LEGACY_MIN_TRAIN_ROWS = 150

# Features that mainly encode *when* a row is (time proxies), see the Nov-2026 audit.
TIME_PROXY_FEATURES = ("month_sin", "month_cos", "atr", "sentiment_7d_avg", "sentiment_30d_avg")


class LegacyPerTickerXGB(ScorecardModel):
    """
    Replica of the production recipe in src/ml/trainer.py::train_model:
    one XGBoost per ticker, SMOTE to a 50% class floor, SELL/HOLD sample-weight
    boosts, argmax decision. Excluded on purpose: per-ticker overrides (SMOTE
    floors, class thresholds, horizons, min_child_weight) because they were
    chosen by inspecting test results, and per-ticker Optuna tuning.
    """

    def __init__(self, feature_columns, exclude=(), name="legacy_per_ticker_xgb", description=""):
        self.features = [c for c in feature_columns if c not in set(exclude)]
        self.name = name
        self.description = description or (
            f"Production recipe replica: per-ticker XGB + SMOTE + class boosts ({len(self.features)} features)"
        )

    def _fit_one(self, X: pd.DataFrame, y: pd.Series):
        from imblearn.over_sampling import SMOTE
        from xgboost import XGBClassifier

        counts = y.value_counts()
        majority = counts.max()
        target = {int(c): min(majority, max(int(n), int(majority * LEGACY_SMOTE_FLOOR))) for c, n in counts.items()}
        try:
            smote = SMOTE(random_state=RANDOM_STATE, sampling_strategy=target,
                          k_neighbors=min(5, int(counts.min()) - 1))
            X_res, y_res = smote.fit_resample(X, y)
        except ValueError:
            X_res, y_res = X, y

        res_counts = pd.Series(y_res).value_counts()
        sell, hold, buy = (res_counts.get(c, 1) for c in (0, 1, 2))
        sell_boost = min((hold + buy) / max(sell, 1), LEGACY_MAX_SELL_BOOST)
        hold_boost = 1.2 if sell_boost > 1.2 else 1.0
        weights = np.where(y_res == 0, sell_boost, np.where(y_res == 1, hold_boost, 1.0))

        model = XGBClassifier(
            objective="multi:softprob", num_class=N_CLASSES, eval_metric="mlogloss",
            random_state=RANDOM_STATE, n_jobs=-1, **LEGACY_XGB_PARAMS,
        )
        model.fit(X_res, y_res, sample_weight=weights)
        return model

    def fit(self, train, y):
        self.global_ = _class_frequencies(y)
        self.models_, self.priors_ = {}, {}
        y = y.astype(int)
        for ticker, rows in train.groupby(level="ticker"):
            y_t = y.loc[rows.index]
            self.priors_[ticker] = _class_frequencies(y_t)
            if len(y_t) < LEGACY_MIN_TRAIN_ROWS or y_t.nunique() < N_CLASSES:
                continue
            self.models_[ticker] = self._fit_one(rows[self.features], y_t)

    def predict_proba(self, test):
        proba = np.empty((len(test), N_CLASSES))
        tickers = test.index.get_level_values("ticker")
        for ticker in tickers.unique():
            mask = np.asarray(tickers == ticker)
            model = self.models_.get(ticker)
            if model is None:
                proba[mask] = self.priors_.get(ticker, self.global_)
            else:
                proba[mask] = model.predict_proba(test.loc[mask, self.features])
        return proba


# ---------------------------------------------------------------- pooled models

# A column is market-wide when it is (near) identical across stocks on almost
# every date (macro, calendar). Market-wide values cannot rank stocks against
# each other, so they are only used as raw "context" inputs, if at all.
MARKET_WIDE_DATE_SHARE = 0.95
DEFAULT_CONTEXT_FEATURES = ("vix_level", "nifty_ret_20d", "market_regime")

# Deliberately low-capacity: 10-day relative returns are mostly noise, so the
# model must not be able to memorise individual rows. min_child_weight is in
# hessian units (~0.2 per row for 3 balanced classes) -> roughly 500 rows/leaf.
POOLED_XGB_PARAMS = {
    "n_estimators": 300,
    "max_depth": 3,
    "learning_rate": 0.03,
    "subsample": 0.7,
    "colsample_bytree": 0.7,
    "min_child_weight": 100,
    "reg_lambda": 10.0,
    "tree_method": "hist",
}


def market_wide_columns(frame: pd.DataFrame, columns) -> list[str]:
    """Columns whose cross-sectional spread is ~zero on most dates."""
    out = []
    grouped = frame[list(columns)].groupby(level="date")
    spread = grouped.std()
    for col in columns:
        share_flat = (spread[col].fillna(0.0) < 1e-12).mean()
        if share_flat >= MARKET_WIDE_DATE_SHARE:
            out.append(col)
    return out


class PooledCrossSectional(ScorecardModel):
    """
    One model for all stocks. Stock-specific features are converted to their
    daily cross-sectional percentile rank (centred on 0), which removes
    level drift over time and makes stocks comparable; missing values become 0
    (the cross-sectional median). Market-wide columns are dropped unless listed
    as context features, which are passed through raw.
    """

    def __init__(self, feature_columns, estimator="xgb", context_features=DEFAULT_CONTEXT_FEATURES,
                 name="pooled_xgb", description="", params=None, train_date_stride: int = 1):
        self.candidate_features = list(dict.fromkeys(feature_columns))
        self.context_features = [c for c in context_features]
        self.estimator = estimator
        self.name = name
        self.params = params
        # Adjacent dates share most of their forward window; fitting on every
        # k-th date loses little information and cuts training time ~k-fold.
        self.train_date_stride = max(1, int(train_date_stride))
        self.description = description or (
            f"Pooled cross-sectional {estimator} on daily-ranked features ({len(self.candidate_features)} candidates)"
        )

    def _matrix(self, frame):
        ranked = frame[self.stock_features_].groupby(level="date").rank(pct=True) - 0.5
        X = ranked.fillna(0.0)
        for col in self.context_used_:
            X[f"ctx_{col}"] = frame[col].astype(float)
        return X

    def fit(self, train, y):
        if self.train_date_stride > 1:
            dates = train.index.get_level_values("date")
            keep_dates = pd.DatetimeIndex(sorted(dates.unique()))[:: self.train_date_stride]
            keep = dates.isin(keep_dates)
            train, y = train[keep], y[keep]
        available = [c for c in self.candidate_features if c in train.columns]
        wide = set(market_wide_columns(train, available))
        self.stock_features_ = [c for c in available if c not in wide and c not in self.context_features]
        self.context_used_ = [c for c in self.context_features if c in train.columns]
        X = self._matrix(train)
        y = y.astype(int).to_numpy()
        if self.estimator == "xgb":
            from xgboost import XGBClassifier

            self.model_ = XGBClassifier(
                objective="multi:softprob", num_class=N_CLASSES, eval_metric="mlogloss",
                random_state=RANDOM_STATE, n_jobs=-1, **(self.params or POOLED_XGB_PARAMS),
            )
            self.model_.fit(X, y)
        elif self.estimator == "logit":
            from sklearn.linear_model import LogisticRegression
            from sklearn.pipeline import make_pipeline
            from sklearn.preprocessing import StandardScaler

            self.model_ = make_pipeline(
                StandardScaler(),
                LogisticRegression(C=(self.params or {}).get("C", 0.01), max_iter=2000),
            )
            self.model_.fit(X.fillna(0.0), y)
        else:
            raise ValueError(f"Unknown estimator {self.estimator}")

    def predict_proba(self, test):
        X = self._matrix(test)
        if self.estimator == "logit":
            X = X.fillna(0.0)
        return self.model_.predict_proba(X)

    def feature_importance(self) -> dict:
        if self.estimator == "xgb":
            names = list(self._matrix_columns())
            return dict(zip(names, self.model_.feature_importances_.tolist()))
        return {}

    def _matrix_columns(self):
        return self.stock_features_ + [f"ctx_{c}" for c in self.context_used_]


def pooled_model_factories(v1_features, extra_columns: dict) -> dict[str, Callable[[], ScorecardModel]]:
    """Ablation ladder for the pooled model, by feature family."""
    families = {k: list(v) for k, v in (extra_columns or {}).items() if v}
    all_new = [c for cols in families.values() for c in cols]
    factories = {
        "pooled_logit_v1": lambda: PooledCrossSectional(
            v1_features, "logit", name="pooled_logit_v1", description="Pooled logistic regression, v1 stock features"),
        "pooled_xgb_v1": lambda: PooledCrossSectional(
            v1_features, "xgb", name="pooled_xgb_v1", description="Pooled XGB, v1 stock features"),
    }
    for family, cols in families.items():
        factories[f"pooled_xgb_v1+{family}"] = (
            lambda cols=cols, family=family: PooledCrossSectional(
                v1_features + cols, "xgb", name=f"pooled_xgb_v1+{family}",
                description=f"Pooled XGB, v1 stock features + {family} family"))
    if all_new:
        factories["pooled_xgb_new_only"] = lambda: PooledCrossSectional(
            all_new, "xgb", name="pooled_xgb_new_only", description="Pooled XGB, new families only (no v1)")
        factories["pooled_xgb_all"] = lambda: PooledCrossSectional(
            v1_features + all_new, "xgb", name="pooled_xgb_all", description="Pooled XGB, v1 + all new families")
        factories["pooled_logit_all"] = lambda: PooledCrossSectional(
            v1_features + all_new, "logit", name="pooled_logit_all",
            description="Pooled logistic regression, v1 + all new families")
    return factories


def wide_model_factories(extra_columns: dict, train_date_stride: int = 3) -> dict[str, Callable[[], ScorecardModel]]:
    """Ablation ladder for the wide universe (no v1 features: they need per-ticker MongoDB data)."""
    fam = {k: list(v) for k, v in (extra_columns or {}).items() if v}
    pv = fam.get("pv", [])
    all_new = [c for cols in fam.values() for c in cols]

    def pooled(name, cols, estimator, description):
        return lambda: PooledCrossSectional(
            cols, estimator, name=name, description=description, train_date_stride=train_date_stride)

    factories = {
        "pooled_logit_pv": pooled("pooled_logit_pv", pv, "logit", "Pooled logistic, price/volume family"),
        "pooled_xgb_pv": pooled("pooled_xgb_pv", pv, "xgb", "Pooled XGB, price/volume family"),
    }
    for family, cols in fam.items():
        if family == "pv":
            continue
        factories[f"pooled_xgb_pv+{family}"] = pooled(
            f"pooled_xgb_pv+{family}", pv + cols, "xgb", f"Pooled XGB, price/volume + {family}")
    if all_new:
        factories["pooled_xgb_all"] = pooled("pooled_xgb_all", all_new, "xgb", "Pooled XGB, all families")
        factories["pooled_logit_all"] = pooled("pooled_logit_all", all_new, "logit", "Pooled logistic, all families")
    return factories


def default_model_factories(feature_columns) -> dict[str, Callable[[], ScorecardModel]]:
    """Name -> zero-arg factory. A fresh model is created for every fold."""
    return {
        "baseline_ticker_prior": TickerPrior,
        "rule_momentum_20d": lambda: CrossSectionalRule(
            "mom_20d", 1.0, "rule_momentum_20d", "Buy last month's relative winners"),
        "rule_reversal_5d": lambda: CrossSectionalRule(
            "rev_5d", 1.0, "rule_reversal_5d", "Buy last week's relative losers (short-term reversal)"),
        "rule_momentum_12_1": lambda: CrossSectionalRule(
            "mom_12_1", 1.0, "rule_momentum_12_1", "12-month momentum skipping the latest month"),
        "legacy_per_ticker_xgb": lambda: LegacyPerTickerXGB(feature_columns),
        "legacy_xgb_no_time_proxies": lambda: LegacyPerTickerXGB(
            feature_columns, exclude=TIME_PROXY_FEATURES, name="legacy_xgb_no_time_proxies",
            description="Production recipe replica without month/atr/sentiment time proxies",
        ),
    }
