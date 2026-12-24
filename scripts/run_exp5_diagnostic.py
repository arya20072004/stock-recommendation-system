"""
scripts.run_exp5_diagnostic
Execution script for EXP-5: Hyperparameter & Regularization Optimization.
Compares EXP-5-BASE vs EXP-5-OPT under locked H=10, canonical 57 features,
SQRT weighting, and TEMP calibration.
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

os.environ["OMP_NUM_THREADS"] = "1"

from src.ml.training.diagnostics_exp5 import (
    Exp5DiagnosticEngine,
    SCOPE_TICKERS,
    ADDITIONAL_OVERRIDE_TICKERS,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("exp5_runner")


def main():
    parser = argparse.ArgumentParser(description="Execute EXP-5 Hyperparameter & Regularization Optimization")
    parser.add_argument(
        "--output-dir",
        type=str,
        default="saved_experiments/exp_5",
        help="Directory to save experiment outputs",
    )
    parser.add_argument(
        "--scope-only",
        action="store_true",
        help="Run only the primary 7 scope tickers",
    )
    parser.add_argument(
        "--trials",
        type=int,
        default=50,
        help="Number of Optuna trials per ticker (default: 50)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Number of parallel worker processes for tickers (default: 4)",
    )
    parser.add_argument(
        "--tickers",
        type=str,
        default=None,
        help="Comma-separated list of specific tickers to run (optional)",
    )
    args = parser.parse_args()

    load_dotenv()
    mongo_uri = os.getenv("MONGO_URI")

    if args.tickers:
        tickers = [t.strip() for t in args.tickers.split(",") if t.strip()]
    elif args.scope_only:
        tickers = SCOPE_TICKERS
    else:
        tickers = SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS

    logger.info(f"Starting EXP-5 diagnostic run for {len(tickers)} tickers with {args.trials} trials per ticker (workers={args.workers})...")

    engine = Exp5DiagnosticEngine(
        mongo_uri=mongo_uri,
        output_dir=Path(args.output_dir),
        random_seed=42,
        optuna_seed=42,
        n_trials=args.trials,
        max_workers=args.workers,
    )

    results = engine.execute(tickers=tickers)
    logger.info(f"EXP-5 diagnostic run finished successfully. Artifacts in {args.output_dir}")
    return results


if __name__ == "__main__":
    main()
