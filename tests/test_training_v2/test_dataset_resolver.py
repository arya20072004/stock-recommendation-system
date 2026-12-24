"""
tests.test_training_v2.test_dataset_resolver
Unit tests for V2 dataset resolver and candidate override verification.
"""

from pathlib import Path
import pytest
from unittest.mock import MagicMock

from src.ml.training.dataset_resolver import (
    resolve_candidate_dataset_version,
    resolve_training_dataset_path,
    validate_dataset_schema,
    V2_CANDIDATE_DATASET_OVERRIDES,
    STALE_ACTIVE_DATASET_VERSIONS,
)


def test_eternal_resolves_full_dataset():
    """Verify ETERNAL.NS resolves to full dataset version 95138f428631 and not stale 34153fbfa3c3."""
    version = resolve_candidate_dataset_version("ETERNAL.NS")
    assert version == "95138f428631"
    assert version != STALE_ACTIVE_DATASET_VERSIONS["ETERNAL.NS"]

    path = resolve_training_dataset_path("ETERNAL.NS", features_dir=Path("saved_features"))
    assert path.name == "dataset_ETERNAL.NS_95138f428631.parquet"
    assert path.exists()


def test_jiofin_resolves_full_dataset():
    """Verify JIOFIN.NS resolves to full dataset version 0d2db96d5965 and not stale 9bf5c9ecc22f."""
    version = resolve_candidate_dataset_version("JIOFIN.NS")
    assert version == "0d2db96d5965"
    assert version != STALE_ACTIVE_DATASET_VERSIONS["JIOFIN.NS"]

    path = resolve_training_dataset_path("JIOFIN.NS", features_dir=Path("saved_features"))
    assert path.name == "dataset_JIOFIN.NS_0d2db96d5965.parquet"
    assert path.exists()


def test_maxhealth_resolves_full_dataset():
    """Verify MAXHEALTH.NS resolves to full dataset version 6687bf1b01c5 and not stale ce15b79a513d."""
    version = resolve_candidate_dataset_version("MAXHEALTH.NS")
    assert version == "6687bf1b01c5"
    assert version != STALE_ACTIVE_DATASET_VERSIONS["MAXHEALTH.NS"]

    path = resolve_training_dataset_path("MAXHEALTH.NS", features_dir=Path("saved_features"))
    assert path.name == "dataset_MAXHEALTH.NS_6687bf1b01c5.parquet"
    assert path.exists()


def test_stale_datasets_not_selected():
    """Verify none of the 3 affected tickers resolve to the stale active version."""
    for ticker, stale_version in STALE_ACTIVE_DATASET_VERSIONS.items():
        resolved_version = resolve_candidate_dataset_version(ticker)
        assert resolved_version != stale_version
        assert resolved_version == V2_CANDIDATE_DATASET_OVERRIDES[ticker]


def test_standard_ticker_resolves_via_registry():
    """Verify standard tickers fall back to model registry when no override is present."""
    mock_db = MagicMock()
    mock_db.__getitem__.return_value.find_one.return_value = {
        "ticker": "INFY.NS",
        "version": "cfaba47c9bb5",
        "status": "ACTIVE",
    }

    resolved = resolve_candidate_dataset_version("INFY.NS", db=mock_db)
    assert resolved == "cfaba47c9bb5"


def test_validate_dataset_schema_detects_55_vs_57_features():
    """
    Verify schema validator correctly identifies that the older full datasets
    have 55 features (missing stock PCR), while active datasets have 57 features.
    """
    path_eternal_full = Path("saved_features/dataset_ETERNAL.NS_95138f428631.parquet")
    path_eternal_stale = Path("saved_features/dataset_ETERNAL.NS_34153fbfa3c3.parquet")

    report_full = validate_dataset_schema(path_eternal_full)
    assert report_full["feature_count"] == 55
    assert not report_full["has_stock_pcr"]
    assert not report_full["is_canonical_57"]
    assert report_full["sufficient_rows"]  # 1155 >= 400

    report_stale = validate_dataset_schema(path_eternal_stale)
    assert report_stale["feature_count"] == 57
    assert report_stale["has_stock_pcr"]
    assert report_stale["is_canonical_57"]
    assert not report_stale["sufficient_rows"]  # 311 < 400
