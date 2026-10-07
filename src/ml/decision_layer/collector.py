"""
Research Decision Layer Probability Collector (Phase 7.0).
Loads frozen V2 candidate model and calibrator, computes raw and calibrated probabilities,
and constructs immutable ResearchDecisionObservation records.
"""

from pathlib import Path
import json
import hashlib
from typing import Dict, Any, Optional, Tuple
import joblib
import numpy as np

from src.ml.training.calibration import TemperatureScalingCalibrator
from src.ml.decision_layer.schema import (
    ResearchDecisionObservation,
    create_observation_id,
    FROZEN_CANDIDATE_CONFIG_HASH,
    FROZEN_HORIZON_SESSIONS,
    CALIBRATION_METHOD,
    CALIBRATION_WINDOW_SESSIONS,
)
from src.features.router import CANONICAL_V1_HASH
from src.universe import PROJECT_UNIVERSE_V1_ID, PROJECT_UNIVERSE_V1_HASH

DEFAULT_CANDIDATE_ROOT = Path("saved_models_v2_candidates")
CLASS_MAP = {0: "SELL", 1: "HOLD", 2: "BUY"}


class FrozenCandidateModelLoader:
    """Loads and caches frozen candidate models strictly in read-only mode."""

    def __init__(self, candidate_root: Optional[Path] = None):
        self.candidate_root = Path(candidate_root) if candidate_root else DEFAULT_CANDIDATE_ROOT
        self._cache: Dict[str, Dict[str, Any]] = {}

    def get_candidate(self, ticker: str) -> Dict[str, Any]:
        """Load frozen candidate pipeline, calibrator, manifest, and artifact hash."""
        if ticker in self._cache:
            return self._cache[ticker]

        t_dir = self.candidate_root / ticker
        if not t_dir.exists():
            raise FileNotFoundError(f"Candidate directory for ticker {ticker} not found in {self.candidate_root}")

        joblib_files = list(t_dir.glob("model_*.joblib"))
        calib_files = list(t_dir.glob("calibrator_*.json"))
        manifest_files = list(t_dir.glob("manifest_*.json"))

        if len(joblib_files) != 1:
            raise FileNotFoundError(f"Expected exactly 1 joblib in {t_dir}, found {len(joblib_files)}")
        if len(calib_files) != 1:
            raise FileNotFoundError(f"Expected exactly 1 calibrator json in {t_dir}, found {len(calib_files)}")
        if len(manifest_files) != 1:
            raise FileNotFoundError(f"Expected exactly 1 manifest json in {t_dir}, found {len(manifest_files)}")

        jf = joblib_files[0]
        cf = calib_files[0]
        mf = manifest_files[0]

        # Artifact SHA-256
        artifact_hash = hashlib.sha256(jf.read_bytes()).hexdigest()

        # Load model
        model = joblib.load(jf)

        # Load calibrator
        with open(cf, "r", encoding="utf-8") as f:
            c_data = json.load(f)
        calibrator = TemperatureScalingCalibrator()
        calibrator.temperature = float(c_data["temperature"])
        calibrator._fitted = True

        # Load manifest
        with open(mf, "r", encoding="utf-8") as f:
            manifest = json.load(f)

        # Enforce freeze invariants
        if manifest.get("config_hash") != FROZEN_CANDIDATE_CONFIG_HASH:
            raise ValueError(
                f"Candidate {ticker} config_hash {manifest.get('config_hash')} != expected {FROZEN_CANDIDATE_CONFIG_HASH}"
            )

        entry = {
            "ticker": ticker,
            "model": model,
            "calibrator": calibrator,
            "temperature": float(c_data["temperature"]),
            "manifest": manifest,
            "artifact_hash": artifact_hash,
            "version": manifest.get("version", "v2_candidate_frozen"),
            "artifact_path": str(jf),
        }
        self._cache[ticker] = entry
        return entry


class ResearchObservationCollector:
    """Collects probabilities from frozen V2 models and formats research observations."""

    def __init__(self, model_loader: Optional[FrozenCandidateModelLoader] = None):
        self.loader = model_loader if model_loader else FrozenCandidateModelLoader()

    def collect(
        self,
        ticker: str,
        session_date: str,
        target_date: str,
        features_57: np.ndarray,
        session_close: Optional[float] = None,
        incumbent_v1_rec: Optional[str] = None,
        incumbent_v1_conf: Optional[float] = None,
    ) -> ResearchDecisionObservation:
        """
        Compute probabilities and return a validated, immutable ResearchDecisionObservation.
        """
        candidate_info = self.loader.get_candidate(ticker)
        model = candidate_info["model"]
        calibrator = candidate_info["calibrator"]

        # Ensure features shape (1, 57)
        x = np.asarray(features_57, dtype=float).reshape(1, -1)
        if x.shape[1] != 57:
            raise ValueError(f"Features must have exactly 57 columns, got {x.shape[1]}")

        # Compute raw probabilities
        raw_prob_arr = model.predict_proba(x)[0]
        raw_p_sell = float(raw_prob_arr[0])
        raw_p_hold = float(raw_prob_arr[1])
        raw_p_buy = float(raw_prob_arr[2])

        # Compute calibrated probabilities
        cal_prob_arr = calibrator.calibrate(raw_prob_arr.reshape(1, -1))[0]
        cal_p_sell = float(cal_prob_arr[0])
        cal_p_hold = float(cal_prob_arr[1])
        cal_p_buy = float(cal_prob_arr[2])

        # Argmax on calibrated probabilities
        argmax_idx = int(np.argmax(cal_prob_arr))
        frozen_v2_argmax = CLASS_MAP[argmax_idx]
        frozen_v2_argmax_conf = float(cal_prob_arr[argmax_idx])

        # Legacy 0.40 gate recommendation
        frozen_v2_0_40 = frozen_v2_argmax if frozen_v2_argmax_conf >= 0.40 else "HOLD"

        obs_id = create_observation_id(ticker, session_date, candidate_info["artifact_hash"])

        obs = ResearchDecisionObservation(
            observation_id=obs_id,
            ticker=ticker,
            session_date=session_date,
            target_date=target_date,
            universe_id=PROJECT_UNIVERSE_V1_ID,
            universe_snapshot_id=PROJECT_UNIVERSE_V1_HASH,
            model_version=candidate_info["version"],
            model_artifact_hash=candidate_info["artifact_hash"],
            feature_pipeline_hash=CANONICAL_V1_HASH,
            candidate_config_hash=FROZEN_CANDIDATE_CONFIG_HASH,
            calibration_version=CALIBRATION_METHOD,
            calibration_temperature=candidate_info["temperature"],
            calibration_window=CALIBRATION_WINDOW_SESSIONS,
            raw_p_sell=raw_p_sell,
            raw_p_hold=raw_p_hold,
            raw_p_buy=raw_p_buy,
            calibrated_p_sell=cal_p_sell,
            calibrated_p_hold=cal_p_hold,
            calibrated_p_buy=cal_p_buy,
            incumbent_v1_recommendation=incumbent_v1_rec,
            incumbent_v1_confidence=incumbent_v1_conf,
            frozen_v2_argmax=frozen_v2_argmax,
            frozen_v2_argmax_confidence=frozen_v2_argmax_conf,
            frozen_v2_0_40_recommendation=frozen_v2_0_40,
            session_close=session_close,
            settlement_status="PENDING",
            is_immutable=True,
        )

        obs.record_hash = obs.compute_record_hash()
        obs.validate()
        return obs
