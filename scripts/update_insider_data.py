"""
Download / refresh the raw NSE disclosures for the insider & shareholding research family.

    python scripts/update_insider_data.py            # missing PIT months + shareholding for every symbol
                                                     # ever in the wide top-500 universe
    python scripts/update_insider_data.py --pit-only
"""

import argparse
import logging
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from src.scorecard import insider_data as d  # noqa: E402


def universe_symbols() -> list:
    import pyarrow.parquet as pq

    path = os.path.join(PROJECT_ROOT, "artifacts", "scorecard", "panels", "wide500_trades.parquet")
    return sorted(set(pq.read_table(path, columns=["ticker"]).column("ticker").to_pylist()))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--pit-only", action="store_true")
    p.add_argument("--shp-only", action="store_true")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    if not args.shp_only:
        logging.info("PIT months fetched: %d", d.update_pit_cache())
        pit = d.load_pit()
        logging.info("PIT rows: %d, %s .. %s", len(pit), pit["broadcast"].min(), pit["broadcast"].max())
    if not args.pit_only:
        shp = d.update_shareholding_cache(universe_symbols())
        logging.info("shareholding rows: %d, symbols %d", len(shp), shp["symbol"].nunique())
    return 0


if __name__ == "__main__":
    sys.exit(main())
