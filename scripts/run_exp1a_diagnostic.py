"""
scripts.run_exp1a_diagnostic
Execution script for EXP-1A: Horizon Unification Diagnostic.
Executes EXP-1A across the diagnostic ticker universe and generates summary reports.
Strictly isolated from production.
"""

import argparse
import logging
import os
from pathlib import Path
from dotenv import load_dotenv

from src.ml.training.diagnostics_exp1a import Exp1aDiagnosticEngine, SCOPE_TICKERS, ADDITIONAL_OVERRIDE_TICKERS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("exp1a_runner")


def main():
    parser = argparse.ArgumentParser(description="Execute EXP-1A Horizon Unification Diagnostic")
    parser.add_argument(
        "--output-dir",
        type=str,
        default="saved_experiments/exp_1a",
        help="Directory to save experiment outputs",
    )
    parser.add_argument(
        "--scope-only",
        action="store_true",
        help="Run only the primary 7 scope tickers",
    )
    args = parser.parse_args()

    load_dotenv()
    mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017/")

    tickers = SCOPE_TICKERS if args.scope_only else (SCOPE_TICKERS + ADDITIONAL_OVERRIDE_TICKERS)
    logger.info(f"Starting EXP-1A diagnostic run for {len(tickers)} tickers...")

    engine = Exp1aDiagnosticEngine(
        mongo_uri=mongo_uri,
        output_dir=Path(args.output_dir),
        theta_min=0.0100,
        random_seed=42,
    )

    results = engine.execute(tickers=tickers)
    logger.info(f"EXP-1A diagnostic run finished successfully. Artifacts in {args.output_dir}")
    return results


if __name__ == "__main__":
    main()
