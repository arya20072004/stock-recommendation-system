# PHASE 6.3U — SURVIVORSHIP BIAS FORENSIC ANALYSIS

**Audit Identifier:** `AUDIT-PHASE-6-3U-UNIVERSE-CONSTITUENCY`  
**Target:** Stock Recommendation System V1 / V2 Historical Training Pipeline  
**Classification:** **CONFIRMED SURVIVORSHIP BIAS**  
**Date:** October 7, 2026  

---

## 1. Executive Summary

This forensic analysis investigates whether historical training datasets in the Stock Recommendation System are subject to survivorship bias.

The audit confirms **CONFIRMED SURVIVORSHIP BIAS** in the historical training dataset construction path.

The production system operates on a hardcoded 51-ticker list in [src/data/nifty50.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/data/nifty50.py). When training datasets are generated (via `create_dataset()` in [src/ml/trainer.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/trainer.py)), the pipeline fetches historical market data going back 5 years unconditionally for whichever tickers exist in the static list today.

This architectural implementation introduces two symmetrical survivorship distortions:
1. **Inclusion of Non-Constituent Winners Backward in Time**: Companies that earned entry into Nifty 50 due to stellar historical market-cap expansion (e.g., `TRENT.NS`, `BEL.NS`, `SHRIRAMFIN.NS`, `ETERNAL.NS`, `MAXHEALTH.NS`) are modeled back to 2021 as though they were blue-chip Nifty 50 benchmark constituents throughout that entire period.
2. **Total Erasure of Historical Index Losers**: Companies that deteriorated in fundamentals, liquidity, or market capitalization and were subsequently ejected from the Nifty 50 (e.g., `UPL.NS`, `DIVISLAB.NS`, `LTIM.NS`, `BPCL.NS`, `INDUSINDBK.NS`) are excluded from historical training datasets entirely.

---

## 2. Mechanistic Trace of the Survivorship Bias Path

The survivorship bias originates from the tight architectural coupling between three modules:

```
[src/data/nifty50.py]
      │  (Static TICKERS list: 51 tickers)
      ▼
[src/data/collector.py]
      │  Line 108: for ticker in TICKERS:
      │  Line 112:     data = yf.download(ticker, period="5y", interval="1d")
      │  (Fetches 5 years of equity data exclusively for today's tickers)
      ▼
[MongoDB: historical_data]
      │  (Stores 5-year OHLCV for current tickers; older removed tickers left as orphans)
      ▼
[src/ml/trainer.py]
      │  Line 117: cutoff_date = now - timedelta(days=365 * 5)
      │  Line 120: db.historical_data.find({"ticker": ticker, "date": {"$gte": cutoff_date}})
      ▼
[saved_features/dataset_{ticker}_{version}.parquet]
         (Full training matrix constructed ignoring historical membership dates)
```

### Key Mechanistic Findings:
1. **Zero Point-in-Time Membership Awareness**: Neither [collector.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/data/collector.py) nor [trainer.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/trainer.py) consults an index constituent calendar. The system has no temporal table indicating when a ticker entered or exited the Nifty 50.
2. **Lookahead Selection of Training Candidates**: A model training run executed on 2021 or 2022 historical data is effectively selecting stocks using information from 2024–2026 (i.e. whether they survived and grew large enough to be in the index in 2026).
3. **Sector Momentum Contamination**: In [src/features/v1/engineering.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/features/v1/engineering.py), sector return features rely on `SECTOR_MAP`. Tickers like `TRENT.NS` and `ETERNAL.NS` are treated as sector peers back to 2021, artificially distorting historical sector returns with backfilled outperformer data.

---

## 3. Quantitative Evidence of Bias

### 3.1 Historical Entrants Modeled Prematurely
The following current constituents were trained across 2021–2025 despite NOT being Nifty 50 constituents:

| Ticker | Company | Nifty 50 Inclusion Date | Historical Equity Data in Repo | Pre-Membership Days Modeled |
| :--- | :--- | :--- | :--- | :--- |
| `SHRIRAMFIN.NS` | Shriram Finance Ltd. | 2024-03-28 | 2021-05-17 to Present | ~700 trading days |
| `TRENT.NS` | Trent Ltd. | 2024-09-30 | 2021-05-17 to Present | ~820 trading days |
| `BEL.NS` | Bharat Electronics Ltd. | 2024-09-30 | 2021-05-17 to Present | ~820 trading days |
| `JIOFIN.NS` | Jio Financial Services | 2025-03-28 | 2023-08-21 to Present | ~380 trading days |
| `ETERNAL.NS` | Eternal Ltd. (Zomato) | 2025-03-28 | 2021-07-23 to Present | ~918 trading days |
| `INDIGO.NS` | InterGlobe Aviation | 2025-09-30 | 2021-05-17 to Present | ~1,070 trading days |
| `MAXHEALTH.NS` | Max Healthcare Inst. | 2025-09-30 | 2021-05-17 to Present | ~1,070 trading days |

**Total Impact**: Over 5,700 ticker-day observations of non-index equity returns were incorporated into models as if they represented official Nifty 50 dynamics.

### 3.2 Historical Constituents Excluded From Training
Conversely, the following historical Nifty 50 constituents were eliminated from training when they were removed from `nifty50.py`:

| Ticker | Company | Removal Date | Status in Repo | Training Status |
| :--- | :--- | :--- | :--- | :--- |
| `UPL.NS` | UPL Ltd. | 2024-03-28 | Removed from code in May 2026 | **EXCLUDED** from training |
| `DIVISLAB.NS` | Divi's Laboratories | 2024-09-30 | Removed from code in May 2026 | **EXCLUDED** from training |
| `LTIM.NS` | LTIMindtree Ltd. | 2024-09-30 | Removed from code in May 2026 | **EXCLUDED** from training |
| `BPCL.NS` | Bharat Petroleum Corp | 2025-03-28 | Removed from code in May 2026 | **EXCLUDED** from training |
| `INDUSINDBK.NS`| IndusInd Bank Ltd. | 2025-09-30 | Removed from code in May 2026 | **EXCLUDED** from training |
| `TATAMOTORS.NS`| Tata Motors Ltd. | 2025-10-01 | Commented out (`# 'TMPV.NS'`) | **EXCLUDED** from training |

**Archaeological Database Finding**: Forensic inspection of MongoDB `historical_data` revealed that `historical_data` contains **58 distinct tickers**, including `BPCL.NS`, `DIVISLAB.NS`, `INDUSINDBK.NS`, `LTIM.NS`, `LTM.NS`, `TMPV.NS`, and `UPL.NS`. These 7 tickers remain in the database as orphaned records from earlier code versions, but are completely inaccessible to `trainer.py` because `trainer.py` loops strictly over `TICKERS` imported from `src/data/nifty50.py`.

---

## 4. Methodological Impact on ML Models

1. **Inflated Optimism in Long-Horizon Features**: Momentum, relative volume, and outperformance indicators for stocks like Trent and Bharat Electronics show persistent upward trends during 2021–2024. Training an ML model on these stocks without including failing stocks like UPL or IndusInd Bank biases the model toward assuming momentum persists without mean-reverting crashes.
2. **Purged Walk-Forward Degradation**: Walk-forward cross-validation splits (EXP-1 through EXP-5) covering 2021–2024 evaluated models on a survivor universe. The model was trained on past data of tomorrow's winners, which exaggerates backtest hit rates.
3. **Macro and Regime Disconnection**: During market drawdown regimes (e.g., early 2022 rate hike cycles), actual Nifty 50 constituents suffered sharp drops. By substituting mid-cap growth stocks that outperformed during that period into the historical training universe, the system artificially softens historical market stress regimes.

---

## 5. Architectural Distinction: Strict Index vs Project Universe

The system faces a critical architectural fork:

| Architecture | Description | Survivorship Bias Status | Operational Requirements |
| :--- | :--- | :--- | :--- |
| **Strict Nifty 50 Index Universe** | Model only official constituents during their exact tenure as members. | **ELIMINATED**: Entrants modeled only post-inclusion; former constituents included during their tenure. | Requires point-in-time universe registry (`effective_from`, `effective_to`). Entrants lack sufficient history for V2 (e.g., Max Healthcare has only ~250 post-inclusion rows). |
| **Fixed Project Universe** | System intentionally tracks a curated universe of 51 liquid large-cap stocks. | **KNOWN METHODOLOGICAL ASSUMPTION**: Models individual company dynamics over time rather than the index itself. | Requires formal decoupling from "Nifty 50" naming. Must be designated as `PROJECT_UNIVERSE_V1`. Ticker lifecycle managed by governance, not external index rebalancings. |

---

## 6. Conclusion and Finding

The system does NOT currently maintain point-in-time index constituency. If the system claims to represent a dynamic Nifty 50 model, the current architecture suffers from **CONFIRMED SURVIVORSHIP BIAS**.

If the system is intended as a **Fixed Project Universe of 51 Liquid Stocks**, then applying 5-year history backward is methodologically consistent for single-stock modeling, but the system must cease claiming to be a dynamically synchronized Nifty 50 system.
