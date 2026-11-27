"""
src.market
Site-wide market data for the web app: the stock universe (Nifty 500 + every
stock with an Investor call), per-stock price files, NSE index closes,
fundamentals, a nightly market snapshot and market-wide news.

Everything here is built from public sources (NSE public archives, publisher RSS
feeds, Yahoo Finance) and stored under artifacts/market/. Nothing in this package
feeds the research models or the production Nifty 50 pipeline.
"""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MARKET_DIR = PROJECT_ROOT / "artifacts" / "market"
