"""
src.scorecard.splits
Date-based purged expanding walk-forward folds for a pooled (date, ticker) panel.

For a test block starting at session k, training uses sessions < k - horizon, so
the label window of every training row (t -> t + horizon) ends strictly before
the first test session. All tickers share the same fold boundaries.
"""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd


@dataclass(frozen=True)
class Fold:
    fold_id: int
    train_start: pd.Timestamp
    train_end: pd.Timestamp
    test_start: pd.Timestamp
    test_end: pd.Timestamp
    n_train_sessions: int
    n_test_sessions: int

    def as_dict(self) -> dict:
        return {
            "fold_id": self.fold_id,
            "train": f"{self.train_start.date()}..{self.train_end.date()}",
            "test": f"{self.test_start.date()}..{self.test_end.date()}",
            "n_train_sessions": self.n_train_sessions,
            "n_test_sessions": self.n_test_sessions,
        }


def walk_forward_folds(
    dates,
    horizon: int,
    min_train_sessions: int = 500,
    test_sessions: int = 63,
) -> list[Fold]:
    sessions = pd.DatetimeIndex(sorted(pd.DatetimeIndex(dates).unique()))
    if horizon < 0 or test_sessions <= 0 or min_train_sessions <= 0:
        raise ValueError("horizon >= 0, test_sessions > 0 and min_train_sessions > 0 required")

    folds = []
    k = min_train_sessions + horizon
    while k < len(sessions):
        train = sessions[: k - horizon]
        test = sessions[k: k + test_sessions]
        folds.append(Fold(
            fold_id=len(folds) + 1,
            train_start=train[0],
            train_end=train[-1],
            test_start=test[0],
            test_end=test[-1],
            n_train_sessions=len(train),
            n_test_sessions=len(test),
        ))
        k += test_sessions
    if not folds:
        raise ValueError(
            f"Not enough sessions ({len(sessions)}) for min_train_sessions={min_train_sessions} "
            f"+ horizon={horizon}"
        )
    return folds


def fold_frames(frame: pd.DataFrame, fold: Fold) -> tuple[pd.DataFrame, pd.DataFrame]:
    dates = frame.index.get_level_values("date")
    train = frame[dates <= fold.train_end]
    test = frame[(dates >= fold.test_start) & (dates <= fold.test_end)]
    return train, test
