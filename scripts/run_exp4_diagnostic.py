"""
scripts.run_exp4_diagnostic
Execution script for EXP-4: Regime-Aware & Anti-Dip Feature Ablation.
Compares BASE vs REGIME vs ANTIDIP vs COMBINED under locked H=10, SQRT weighting, and TEMP calibration.
Strictly isolated from production.
"""

import argparse
import logging
import os
import sys
from pathlib import Path
from dotenv import load_dotenv

project_root = Path(__file__).resolve().parent.parent
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.ml.training.diagnostics_exp4 import (
    Exp4DiagnosticEngine,
    SCOPE_TICKERS,
    ADDITIONAL_OVERRIDE_TICKERS,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("exp4_runner")


def main():
    parser = argparse.ArgumentParser(description="Execute EXP-4 Regime & Anti-Dip Feature Ablation")
    parser.add_argument(
        "--output-dir",
        type=str,
        default="saved_experiments/exp_4",
        help="Directory to save experiment outputs",
    )
    parser.add_argument(
        "--scope-only",
        action="store_true",
        help="Run only the primary 7 scope tickers",
    )
    args = parser.parse_args()

    load_dotenv()
    mongo_uri = os.getenv("MONGO_URI")

    tickers = SCOPE_TICKERS if args.scope_only else (SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS)
    logger.info(f"Starting EXP-4 diagnostic run for {len(tickers)} tickers...")

    engine = Exp4DiagnosticEngine(
        mongo_uri=mongo_uri,
        output_dir=Path(args.output_dir),
        random_seed=42,
    )

    results = engine.execute(tickers=tickers)
    logger.info(f"EXP-4 diagnostic run finished successfully. Artifacts in {args.output_dir}")
    return results


if __name__ == "__main__":
    main()
