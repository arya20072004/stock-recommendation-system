"""
src.ml.training.dataset_resolver
V2 Training Dataset Resolver.

Provides deterministic, metadata-aware dataset resolution for V2 candidate training,
ensuring training consumers isolate from truncated active production pointers.
"""

from pathlib import Path
from typing import Dict, Optional, Tuple, Any
import logging
import pandas as pd
from pymongo.database import Database

logger = logging.getLogger(__name__)

# Explicit V2 candidate dataset version mappings for tickers whose active production
# registry pointers were historically truncated by legacy training runs.
V2_CANDIDATE_DATASET_OVERRIDES: Dict[str, str] = {
    "ETERNAL.NS": "95138f428631",
    "JIOFIN.NS": "0d2db96d5965",
    "MAXHEALTH.NS": "6687bf1b01c5",
}

STALE_ACTIVE_DATASET_VERSIONS: Dict[str, str] = {
    "ETERNAL.NS": "34153fbfa3c3",
    "JIOFIN.NS": "9bf5c9ecc22f",
    "MAXHEALTH.NS": "ce15b79a513d",
}


def resolve_candidate_dataset_version(
    ticker: str,
    db: Optional[Database] = None,
    use_overrides: bool = True,
) -> str:
    """
    Resolves the canonical dataset version string for a given ticker.
    Prioritizes explicit V2 candidate overrides over active registry pointers
    to prevent inheriting truncated historical slices.
    """
    if use_overrides and ticker in V2_CANDIDATE_DATASET_OVERRIDES:
        return V2_CANDIDATE_DATASET_OVERRIDES[ticker]

    if db is not None:
        active_rec = db["model_registry"].find_one({"ticker": ticker, "status": "ACTIVE"})
        if active_rec and "version" in active_rec:
            return active_rec["version"]

    raise RuntimeError(f"Unable to resolve dataset version for ticker: {ticker}")


def resolve_training_dataset_path(
    ticker: str,
    features_dir: Path = Path("saved_features"),
    db: Optional[Database] = None,
    use_overrides: bool = True,
) -> Path:
    """
    Resolves the filesystem Path for a ticker's training dataset parquet.
    """
    version = resolve_candidate_dataset_version(ticker, db=db, use_overrides=use_overrides)
    dataset_path = features_dir / f"dataset_{ticker}_{version}.parquet"
    if not dataset_path.exists():
        raise FileNotFoundError(f"Resolved dataset file not found: {dataset_path}")
    return dataset_path


def validate_dataset_schema(
    dataset_path: Path,
    expected_feature_count: int = 57,
) -> Dict[str, Any]:
    """
    Validates a training dataset's row count and feature column parity against
    the canonical production V1 specification.
    """
    df = pd.read_parquet(dataset_path)
    feat_cols = [
        c for c in df.columns
        if c not in ["target", "close", "future_return", "hurdle"]
    ]
    has_pcr = "stock_pcr_oi" in df.columns and "stock_pcr_chg_5d" in df.columns
    is_canonical_57 = (len(feat_cols) == expected_feature_count) and has_pcr

    return {
        "dataset_path": str(dataset_path),
        "total_rows": len(df),
        "feature_count": len(feat_cols),
        "has_stock_pcr": has_pcr,
        "is_canonical_57": is_canonical_57,
        "sufficient_rows": len(df) >= 400,
        "status": "PASS" if (is_canonical_57 and len(df) >= 400) else "FAIL",
    }


PHASE_6_3T_READINESS_CSV = Path("saved_experiments/v2_readiness/phase_6_3t/candidate_dataset_readiness_51.csv")


def get_candidate_dataset_inventory(inventory_path: Optional[Path] = None) -> pd.DataFrame:
    """
    Loads the verified candidate dataset readiness inventory from Phase 6.3T.
    """
    path = inventory_path or PHASE_6_3T_READINESS_CSV
    if not path.exists():
        raise FileNotFoundError(f"Candidate dataset inventory not found: {path}")
    return pd.read_csv(path)


def resolve_candidate_dataset_v2(
    ticker: str,
    inventory_path: Optional[Path] = None,
) -> Path:
    """
    Authoritative Phase 6.4 dataset resolution: resolves the verified
    candidate dataset established by Phase 6.3T under POLICY_A.
    Ensures complete isolation from active production pointers and legacy datasets.
    """
    inv = get_candidate_dataset_inventory(inventory_path)
    row = inv[inv["ticker"] == ticker]
    if row.empty:
        raise ValueError(f"Ticker '{ticker}' not found in Phase 6.3T candidate dataset inventory.")
    dataset_path = Path(row.iloc[0]["dataset_path"])
    if not dataset_path.exists():
        raise FileNotFoundError(f"Candidate dataset for {ticker} not found at {dataset_path}")
    return dataset_path
