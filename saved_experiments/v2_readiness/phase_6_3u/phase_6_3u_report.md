# PHASE 6.3U — NIFTY 50 UNIVERSE & HISTORICAL CONSTITUENCY AUDIT REPORT

**Audit Identifier:** `AUDIT-PHASE-6-3U-UNIVERSE-CONSTITUENCY`  
**Parent Phase:** `PHASE-6.3S`  
**Parent Status:** `RECONSTRUCTION_POLICY_NOT_VALIDATED`  
**Target System:** Stock Recommendation System V1 / V2  
**Mode:** STRICT READ-ONLY FORENSIC ARCHITECTURE AUDIT  
**Scope:** Nifty 50 universe definition, current membership, historical constituency, ticker/model lifecycle, training universe, inference universe, and evaluation universe  
**Audit Timestamp:** 2026-10-07T08:05:00Z  

---

## 1. Executive Verdict

```text
==============================================================
FINAL EXECUTIVE VERDICT:
UNIVERSE_ARCHITECTURE_REQUIRES_REMEDIATION
==============================================================
```

### Rationale:
The repository's universe architecture is fundamentally compromised by treating a static, hardcoded list of 51 tickers as though it represents both the live and historical Nifty 50 benchmark:
1. **The Current List is Arithmetically and Temporally Stale**: The system tracks 51 stocks (violating the 50-stock definition of Nifty 50), retains removed constituents (`HEROMOTOCO.NS` excluded Sep 2025; `WIPRO.NS` excluded Sep 30, 2026), omits new constituents (`BSE.NS` added Sep 30, 2026), and completely excludes Tata Motors (`TMPV.NS` commented out on line 49 of [src/data/nifty50.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/data/nifty50.py)).
2. **No Point-in-Time Historical Constituency Exists**: The repository, database, and configuration have zero temporal awareness of when stocks joined or left the Nifty 50.
3. **Confirmed Survivorship Bias**: Training datasets unconditionally apply today's tickers backward across 5 years of historical data. Stocks that recently entered the index (`TRENT.NS`, `BEL.NS`, `ETERNAL.NS`, `MAXHEALTH.NS`, `SHRIRAMFIN.NS`) are modeled back to 2021 when they were not index members; stocks that left the index (`UPL.NS`, `DIVISLAB.NS`, `LTIM.NS`, `BPCL.NS`, `INDUSINDBK.NS`) have been wiped from training.
4. **Lifecycle Brittleness**: Live inference fails closed if a new constituent is added without an existing trained model. If a constituent is removed, pending predictions risk permanent settlement starvation because market data collection stops.

---

## 2. Current Universe

The production system currently operates on the following **51 canonical tickers** defined in [src/data/nifty50.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/data/nifty50.py) and mapped in [saved_experiments/v2_readiness/phase_6_3u/current_production_universe.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/current_production_universe.csv):

| Ticker | Company Name | Registry Status | Active Model Version | Candidate Dataset Version |
| :--- | :--- | :--- | :--- | :--- |
| `ADANIENT.NS` | Adani Enterprises Ltd. | ACTIVE | `1be7345ec2e4` | `1be7345ec2e4` |
| `ADANIPORTS.NS` | Adani Ports & SEZ Ltd. | ACTIVE | `b49141f1737e` | `b49141f1737e` |
| `APOLLOHOSP.NS` | Apollo Hospitals Enterprise Ltd. | ACTIVE | `6253cf9d9b4b` | `6253cf9d9b4b` |
| `ASIANPAINT.NS` | Asian Paints Ltd. | ACTIVE | `5c73298faef4` | `5c73298faef4` |
| `AXISBANK.NS` | Axis Bank Ltd. | ACTIVE | `001c3bf252ff` | `001c3bf252ff` |
| `BAJAJ-AUTO.NS` | Bajaj Auto Ltd. | ACTIVE | `bc8e7dd9275b` | `bc8e7dd9275b` |
| `BAJFINANCE.NS` | Bajaj Finance Ltd. | ACTIVE | `786e680a373d` | `786e680a373d` |
| `BAJAJFINSV.NS` | Bajaj Finserv Ltd. | ACTIVE | `d72e79faecf0` | `d72e79faecf0` |
| `BEL.NS` | Bharat Electronics Ltd. | ACTIVE | `47f0e9f29a03` | `47f0e9f29a03` |
| `BHARTIARTL.NS` | Bharti Airtel Ltd. | ACTIVE | `0d306b3bc57a` | `0d306b3bc57a` |
| `BRITANNIA.NS` | Britannia Industries Ltd. | ACTIVE | `d60155a02d64` | `d60155a02d64` |
| `CIPLA.NS` | Cipla Ltd. | ACTIVE | `303fa169f4ea` | `303fa169f4ea` |
| `COALINDIA.NS` | Coal India Ltd. | ACTIVE | `bfaaf860c4ff` | `bfaaf860c4ff` |
| `DRREDDY.NS` | Dr. Reddy's Laboratories Ltd. | ACTIVE | `41da4c568ec9` | `41da4c568ec9` |
| `EICHERMOT.NS` | Eicher Motors Ltd. | ACTIVE | `e47c1ea66a33` | `e47c1ea66a33` |
| `ETERNAL.NS` | Eternal Ltd. (Zomato) | ACTIVE | `34153fbfa3c3` | `95138f428631` (Override) |
| `GRASIM.NS` | Grasim Industries Ltd. | ACTIVE | `f9c148ceba10` | `f9c148ceba10` |
| `HCLTECH.NS` | HCL Technologies Ltd. | ACTIVE | `c4860144c4fa` | `c4860144c4fa` |
| `HDFCBANK.NS` | HDFC Bank Ltd. | ACTIVE | `aff9573e41eb` | `aff9573e41eb` |
| `HDFCLIFE.NS` | HDFC Life Insurance Co. Ltd. | ACTIVE | `cbdd4a94689b` | `cbdd4a94689b` |
| `HEROMOTOCO.NS` | Hero MotoCorp Ltd. | ACTIVE | `1ae7fef1c4e7` | `1ae7fef1c4e7` |
| `HINDALCO.NS` | Hindalco Industries Ltd. | ACTIVE | `6256f08149e0` | `6256f08149e0` |
| `HINDUNILVR.NS` | Hindustan Unilever Ltd. | ACTIVE | `be4571060934` | `be4571060934` |
| `ICICIBANK.NS` | ICICI Bank Ltd. | ACTIVE | `432d431c4f45` | `432d431c4f45` |
| `INDIGO.NS` | InterGlobe Aviation Ltd. | ACTIVE | `c830d179dc17` | `c830d179dc17` |
| `INFY.NS` | Infosys Ltd. | ACTIVE | `cfaba47c9bb5` | `cfaba47c9bb5` |
| `ITC.NS` | ITC Ltd. | ACTIVE | `ca0cb567e997` | `ca0cb567e997` |
| `JIOFIN.NS` | Jio Financial Services Ltd. | ACTIVE | `9bf5c9ecc22f` | `0d2db96d5965` (Override) |
| `JSWSTEEL.NS` | JSW Steel Ltd. | ACTIVE | `a3fe2843bb29` | `a3fe2843bb29` |
| `KOTAKBANK.NS` | Kotak Mahindra Bank Ltd. | ACTIVE | `55ffc66bc2df` | `55ffc66bc2df` |
| `LT.NS` | Larsen & Toubro Ltd. | ACTIVE | `2467d1fc0d1d` | `2467d1fc0d1d` |
| `M&M.NS` | Mahindra & Mahindra Ltd. | ACTIVE | `30a6c6d2c4be` | `30a6c6d2c4be` |
| `MARUTI.NS` | Maruti Suzuki India Ltd. | ACTIVE | `5b07221aa90a` | `5b07221aa90a` |
| `MAXHEALTH.NS` | Max Healthcare Institute Ltd. | ACTIVE | `ce15b79a513d` | `6687bf1b01c5` (Override) |
| `NESTLEIND.NS` | Nestle India Ltd. | ACTIVE | `e43bf1e626e2` | `e43bf1e626e2` |
| `NTPC.NS` | NTPC Ltd. | ACTIVE | `8ff2e1189311` | `8ff2e1189311` |
| `ONGC.NS` | Oil & Natural Gas Corp. Ltd. | ACTIVE | `ffea952d7ee6` | `ffea952d7ee6` |
| `POWERGRID.NS` | Power Grid Corp. of India Ltd. | ACTIVE | `dbe949d8636e` | `dbe949d8636e` |
| `RELIANCE.NS` | Reliance Industries Ltd. | ACTIVE | `d8b1972c8a6e` | `d8b1972c8a6e` |
| `SBILIFE.NS` | SBI Life Insurance Co. Ltd. | ACTIVE | `e463a5628542` | `e463a5628542` |
| `SBIN.NS` | State Bank of India | ACTIVE | `3da95b77e8a3` | `3da95b77e8a3` |
| `SHRIRAMFIN.NS` | Shriram Finance Ltd. | ACTIVE | `d2c7b5b5469f` | `d2c7b5b5469f` |
| `SUNPHARMA.NS` | Sun Pharma Industries Ltd. | ACTIVE | `ea5fceabda56` | `ea5fceabda56` |
| `TATACONSUM.NS` | Tata Consumer Products Ltd. | ACTIVE | `47345b1b423f` | `47345b1b423f` |
| `TATASTEEL.NS` | Tata Steel Ltd. | ACTIVE | `1be8e9cfec57` | `1be8e9cfec57` |
| `TCS.NS` | Tata Consultancy Services Ltd. | ACTIVE | `71108313884b` | `71108313884b` |
| `TECHM.NS` | Tech Mahindra Ltd. | ACTIVE | `93425cb062a4` | `93425cb062a4` |
| `TITAN.NS` | Titan Company Ltd. | ACTIVE | `510006322883` | `510006322883` |
| `TRENT.NS` | Trent Ltd. | ACTIVE | `eec33575cf15` | `eec33575cf15` |
| `ULTRACEMCO.NS` | UltraTech Cement Ltd. | ACTIVE | `102049d59048` | `102049d59048` |
| `WIPRO.NS` | Wipro Ltd. | ACTIVE | `4581177b94b0` | `4581177b94b0` |

---

## 3. Current List Status

```text
==============================================================
CURRENT_LIST_STATUS: STALE
==============================================================
```

### Forensic Evidence:
1. **Arithmetic Violation**: Nifty 50 is an index composed of exactly 50 companies. The system contains **51** active tickers.
2. **Commented Out Tata Motors**: In commit `60d66e29` (June 18, 2026), `#'TMPV.NS': 'Tata Motors Ltd.'` was commented out on line 49 of `nifty50.py`. Tata Motors is an active constituent of Nifty 50, but is completely absent from the system's active models and daily pipeline.
3. **Ghost Constituent (`HEROMOTOCO.NS`)**: Hero MotoCorp was excluded from the official Nifty 50 index in the September 2025 semi-annual rebalancing. The repository author added Max Healthcare and IndiGo in May 2026, but failed to remove Hero MotoCorp, causing the count to inflate to 51.
4. **Stale Relative to September 30, 2026 Rebalancing**: Effective September 30, 2026, NSE Indices replaced `WIPRO.NS` with `BSE.NS`. The repository has not been updated: it retains Wipro and omits BSE.

Comparison results are documented in [saved_experiments/v2_readiness/phase_6_3u/current_universe_comparison.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/current_universe_comparison.csv).

---

## 4. Universe Source Inventory

A repository-wide inventory identified 14 distinct universe sources and consumers across 68 files (cataloged in [saved_experiments/v2_readiness/phase_6_3u/universe_source_inventory.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/universe_source_inventory.csv)):

| File / Component | Variable / Location | Stored Count | Classification | Role |
| :--- | :--- | :--- | :--- | :--- |
| `src/data/nifty50.py` | `NIFTY50_TICKER_MAP`, `TICKERS` | 51 tickers | `CURRENT` | Canonical repo definition |
| `src/features/v1/engineering.py` | `SECTOR_MAP` | 52 tickers | `CURRENT` | Includes 51 + `TMPV.NS` |
| `src/features/v1/engineering.py` | `MACRO_TICKERS` | 8 tickers | `TRAINING` | Macro proxy instruments |
| `src/data/news_collector.py` | `SEARCH_TERMS` | 51 tickers | `CURRENT` | News RSS keyword map |
| `src/data/sector_index_builder.py`| `NIFTY500_SECTOR_MAP` | 485 tickers | `DATASET` | Nifty 500 peer calculation |
| `audit.py` | `PCR_TICKERS`, `EXCLUDED_TICKERS` | 47 + 4 tickers | `TEST/SYNTHETIC`| Audit feature partition |
| `src/ml/trainer.py` | `TICKER_SMOTE_FLOOR_OVERRIDES` | 8 tickers | `TRAINING` | Hyperparameter tuning |
| `src/ml/training/dataset_resolver.py`| `V2_CANDIDATE_DATASET_OVERRIDES` | 3 tickers | `DATASET` | Truncation isolation |
| `src/pipeline/daily.py` | `validate_ohlcv_integrity` | 51 tickers | `INFERENCE` | Stage 4 gate (fails closed) |
| `src/ml/history.py` | `generate_and_persist_predictions`| 51 tickers | `INFERENCE` | Daily prediction loop |
| `src/ml/settlement.py` | `evaluate_predictions` | Dynamic | `EVALUATION` | Evaluates pending records |
| `MongoDB: model_registry` | `{"status": "ACTIVE"}` | 51 documents | `REGISTRY` | Model lifecycle approval |
| `MongoDB: historical_data` | `distinct('ticker')` | 58 tickers | `DATASET` | 51 active + 7 retired orphans |
| `MongoDB: prediction_history` | `distinct('symbol')` | 52 symbols | `COHORT` | 51 tickers + `AUDIT_TEST` |

---

## 5. Historical Constituency Availability

```text
==============================================================
STATUS: NO POINT-IN-TIME NIFTY 50 CONSTITUENCY DATASET FOUND
==============================================================
```

### Forensic Evidence:
- **No Database Collections**: MongoDB contains collections for `historical_data`, `pcr_data`, `model_registry`, and `prediction_history`, but ZERO collections for index membership, constituent intervals, or index rebalancings.
- **No Filesystem Artifacts**: No JSON, CSV, or YAML snapshot files exist representing historical constituency at prior dates.
- **Git Commit History**: Git history confirms that `nifty50.py` was directly edited in-place with hardcoded modifications, deleting prior constituents without retaining temporal validity metadata.

Saved in [saved_experiments/v2_readiness/phase_6_3u/historical_constituency_availability.json](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/historical_constituency_availability.json).

---

## 6. Constituent Changes Summary (2024–2026)

Reconstruction from official NSE index announcements (cataloged in [saved_experiments/v2_readiness/phase_6_3u/constituent_changes.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/constituent_changes.csv) and [historical_constituency_checkpoints.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/historical_constituency_checkpoints.csv)):

| Effective Date | Excluded Ticker | Included Ticker | Rebalancing Catalyst |
| :--- | :--- | :--- | :--- |
| **2024-03-28** | `UPL.NS` | `SHRIRAMFIN.NS` | Semi-annual review (Market-cap rank) |
| **2024-09-30** | `DIVISLAB.NS` | `BEL.NS` | Semi-annual review (Capital Goods inclusion) |
| **2024-09-30** | `LTIM.NS` | `TRENT.NS` | Semi-annual review (Retail outperformance) |
| **2025-03-28** | `BPCL.NS` | `JIOFIN.NS` | Semi-annual review (Financial Services) |
| **2025-03-28** | `TATAMOTORS.NS` (Pre-split) | `ETERNAL.NS` (Zomato) | Semi-annual review (Tech platform inclusion) |
| **2025-09-30** | `INDUSINDBK.NS` | `INDIGO.NS` | Semi-annual review (Aviation outperformance) |
| **2025-09-30** | `HEROMOTOCO.NS` | `MAXHEALTH.NS` | Semi-annual review (Healthcare expansion) |
| **2025-10-01** | `TATAMOTORS.NS` | `TMPV.NS` | Corporate demerger (Split into TMPV and TMCV) |
| **2026-09-30** | `WIPRO.NS` | `BSE.NS` | Semi-annual review (Exchange operator inclusion) |

**Total Turnover**: 9 inclusions, 9 exclusions across 2.5 years. More than 60 unique companies belonged to Nifty 50 between 2021 and 2026.

---

## 7. Training Universe Assessment

### Question: Does training apply today's universe backward through history?
**YES, 100% UNCONDITIONALLY.**

In [src/data/collector.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/data/collector.py):
```python
for ticker in TICKERS:
    data = yf.download(ticker, period="5y", interval="1d", progress=False)
```
And in [src/ml/trainer.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/trainer.py):
```python
cutoff_date = datetime.now() - timedelta(days=365 * 5 + 10)
prices_df = pd.DataFrame(list(db.historical_data.find({"ticker": ticker, "date": {"$gte": cutoff_date}})))
```
Training pulls whatever 5-year history exists for each ticker in `TICKERS`. A stock included in Nifty 50 in March 2025 (`ETERNAL.NS`, `JIOFIN.NS`) is modeled as if it were a Nifty 50 stock in 2021, 2022, 2023, and 2024.

---

## 8. Live Inference Assessment

In [src/pipeline/daily.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/pipeline/daily.py):
- Daily inference loops strictly over `from src.data.nifty50 import TICKERS`.
- The list is **static and hardcoded**. It is not resolved dynamically from MongoDB or exchange APIs.
- **Gate Behavior**: Stage 4 (`validate_ohlcv_integrity`) requires exactly 51 rows matching `TICKERS`. If one ticker fails download, the entire pipeline crashes.
- **Prediction Generation**: [src/ml/history.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/history.py) requires an active model manifest `saved_models/{ticker}_active.json` for every ticker in `TICKERS`. Adding a new constituent to code without training and promoting a model first will crash the daily pipeline.

---

## 9. Cohort Immutability Assessment

### Question: Does each prediction cohort preserve the universe that existed when that cohort was generated?
**YES, HISTORICAL COHORTS ARE IMMUTABLE.**

- Historical predictions in MongoDB `prediction_history` are keyed by `market_date` and sealed with a `provenance_hash`.
- In August 2026, daily cohorts contained **48 predictions** (missing HDFCBANK, INFY, RELIANCE due to pipeline data gaps).
- In September 2026, daily cohorts contained **51 predictions**.
- Changing `TICKERS` in code today does NOT mutate past prediction documents in `prediction_history`.
- **Architectural Weakness**: The cohort grouping is implicit (all records sharing `market_date`). The system lacks an explicit `cohort_universe_id` or `universe_snapshot_id`.

---

## 10. Evaluation and Settlement Assessment

### Question: Does settlement/evaluation depend on the current universe or the original prediction universe?
**Settlement depends on the original prediction, BUT is vulnerable to collector coupling.**

In [src/ml/settlement.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/settlement.py):
- Settlement queries `db.prediction_history.find({"status": "PENDING"})`. It does NOT filter by `TICKERS` or `model_registry` status.
- However, settlement requires 10 subsequent trading sessions in `historical_data` for that ticker.
- If a stock is removed from `nifty50.py`, [collector.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/data/collector.py) ceases fetching its daily OHLCV prices. Consequently, pending predictions for that stock can never mature, and are stranded as `MISSING_MARKET_DATA`.

---

## 11. Model Registry Semantics

### Question: Does `ACTIVE` mean current Nifty 50 constituent or production model lifecycle?
**`ACTIVE` represents PRODUCTION MODEL LIFECYCLE, NOT index membership.**

In [src/ml/model_registry.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/model_registry.py):
- `ACTIVE`: The model artifact version approved and deployed to production for that ticker (matching `{ticker}_active.json`). Exactly 1 active model per ticker is enforced by a partial index.
- `CANDIDATE`: An unpromoted experimental model.
- `RETIRED`: A previous production model superseded by a new candidate promotion.
- `model_registry` has 51 `ACTIVE` models purely because previous training scripts looped over `TICKERS`. A stock leaving Nifty 50 remains `ACTIVE` in `model_registry` unless explicitly modified.

---

## 12. Dataset Resolver Semantics

In [src/ml/training/dataset_resolver.py](file:///c:/Users/aryab/Coding/stock_recommendations/src/ml/training/dataset_resolver.py):
- Developed in Phase 6.3R to isolate candidate training from active production model pointers for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS` (`V2_CANDIDATE_DATASET_OVERRIDES`).
- For the other 48 tickers, it queries `db.model_registry.find_one({"ticker": ticker, "status": "ACTIVE"})` to identify the dataset version.
- **Limitation**: The resolver is static. It resolves a single Parquet file per ticker without index membership intervals or temporal filtering.

---

## 13. Survivorship Bias Assessment

```text
==============================================================
CLASSIFICATION: CONFIRMED SURVIVORSHIP BIAS
==============================================================
```

### Forensic Proof:
1. **Selection Bias**: Stocks included in historical training sets were selected based on their 2026 status rather than their status at the historical observation dates.
2. **Missing Losers**: The historical datasets contain zero observations from former Nifty 50 constituents (`UPL.NS`, `DIVISLAB.NS`, `LTIM.NS`, `BPCL.NS`, `INDUSINDBK.NS`) during their multi-year decline phases.
3. **Premature Winners**: The historical datasets contain over 5,700 ticker-day observations of recent entrants before they joined the index.
4. Detailed analysis provided in [saved_experiments/v2_readiness/phase_6_3u/survivorship_bias_analysis.md](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/survivorship_bias_analysis.md).

---

## 14. Ticker Lifecycle Assessment

Current lifecycle handling across ticker events:
1. **New Entrant**: Fully manual. Requires adding ticker to `nifty50.py`, running collector, engineering features, training model, promoting to registry. If code is updated before training, daily pipeline fails closed.
2. **Removed Constituent**: If deleted from `nifty50.py`, prediction generation stops, but pending predictions fail settlement due to missing post-removal prices. Orphaned models remain in `model_registry`.
3. **Demergers / Corporate Restructurings**: Handled via ad-hoc commenting (`# 'TMPV.NS'`), resulting in silent benchmark abandonment.
4. **Ticker Renames**: Old exchange derivative data is severed (e.g., ZOMATO options history disconnected from ETERNAL).

Cataloged in [saved_experiments/v2_readiness/phase_6_3u/ticker_lifecycle_audit.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/ticker_lifecycle_audit.csv).

---

## 15. PCR Interaction Analysis

Forensic cross-analysis between Phase 6.3S (PCR absence) and Phase 6.3U (Universe entry dates):

| Ticker | Nifty 50 Inclusion Date | F&O Introduction Date | Pre-F&O Index Days | Pre-Index Equity Days | Interaction Finding |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `ETERNAL.NS` | 2025-03-28 | 2025-04-09 | 8 days | 918 days | Pre-F&O gap during index membership was only 8 trading days! The 918 missing days occurred while Zomato was NOT in Nifty 50. |
| `JIOFIN.NS` | 2025-03-28 | 2024-11-29 | **0 days** | 313 days | F&O was listed 4 months BEFORE Nifty 50 entry! JIOFIN had 100% PCR availability during its entire Nifty 50 tenure! |
| `MAXHEALTH.NS` | 2025-09-30 | 2024-11-29 | **0 days** | 876 days | F&O was listed 10 months BEFORE Nifty 50 entry! MAXHEALTH had 100% PCR availability during its entire Nifty 50 tenure! |

### Crucial Finding:
The PCR missingness problem for `JIOFIN.NS` and `MAXHEALTH.NS` is **entirely an artifact of applying today's universe backward into their pre-index equity history (2021–2024)**!
Throughout their actual tenure as Nifty 50 constituents, both tickers had 100% complete exchange-traded PCR data.

However, enforcing a strict point-in-time universe would leave `MAXHEALTH.NS` with only ~250 trading days and `JIOFIN.NS` with ~380 trading days, which fails the V2 trainer's 400-row minimum threshold.

Cataloged in [saved_experiments/v2_readiness/phase_6_3u/pcr_interaction_analysis.csv](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/pcr_interaction_analysis.csv).

---

## 16. Architecture Recommendation

We recommend the **Minimum Correct Universe Architecture** (detailed in [saved_experiments/v2_readiness/phase_6_3u/universe_architecture_assessment.md](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/universe_architecture_assessment.md)):
1. Create a MongoDB `universe_constituents` collection tracking `effective_from` and `effective_to`.
2. Decouple `InferenceUniverse` from `src/data/nifty50.py`.
3. Add `prediction_cohorts` collection to record `universe_snapshot_id` for immutable daily cohorts.
4. Decouple settlement market data collection from active universe membership.

---

## 17. Governance Recommendation

Before candidate model generation can proceed, project leadership must make a single explicit architectural choice:

### Choice 1: Formalize "Fixed Project Universe" (Recommended for V2 candidate execution)
- Formally declare that the system trains models on a **Curated Fixed Universe of 51 Liquid Large-Cap Stocks** rather than dynamically mirroring the Nifty 50 index.
- Retain full historical equity and available F&O data.
- Adopt **Option 1 (F&O-Aligned Historical Truncation)** from Phase 6.3S for the three blocked tickers.
- Unblocks Phase 6.4 candidate training immediately without restructuring the entire index pipeline.

### Choice 2: Full Point-in-Time Nifty 50 Index Engineering
- Authorize **PHASE 6.3V — UNIVERSE ARCHITECTURE REMEDIATION DESIGN**.
- Implement dynamic universe registries, temporal date slicing, and adjust minimum row gates for recent entrants.
- Defer Phase 6.4 candidate training until universe infrastructure is rebuilt.

---

## 18. Final Decision Matrix

| Question | Result | Authoritative Notes |
| :--- | :--- | :--- |
| **Current 51 list authoritative?** | **NO** | Contains 51 stocks; missing BSE, includes Wipro & Hero MotoCorp |
| **Current list stale?** | **YES** | Frozen since June 18, 2026; unaligned with official index |
| **Historical membership available?** | **NO** | No point-in-time constituent dataset found in repo or DB |
| **Point-in-time training possible?** | **NO** | Entrants lack required tenure (<400 rows post-inclusion) |
| **Current membership applied backward?** | **YES** | 5-year history unconditionally downloaded for current list |
| **Survivorship bias risk?** | **CONFIRMED** | Non-index winners modeled back to 2021; losers erased |
| **Live universe dynamically resolved?** | **NO** | Static hardcoded Python list imported across modules |
| **Cohort universe immutable?** | **YES** | Historical prediction records sealed with provenance hashes |
| **Evaluation uses historical cohort universe?** | **YES** | Evaluates original predictions regardless of subsequent membership |
| **Model registry == universe?** | **NO** | ACTIVE denotes model deployment approval, not index membership |
| **Dataset resolver == universe-aware?** | **NO** | Static ticker resolver lacking temporal or membership filters |
| **Universe redesign required?** | **YES** | Architecture requires remediation or explicit governance freeze |

---

## 19. Production Immutability Verification

| Metric | Before Audit | After Audit | Matched |
| :--- | :--- | :--- | :--- |
| `model_registry_total` | 303 | 303 | **YES** |
| `model_registry_active` | 51 | 51 | **YES** |
| `prediction_history_total` | 1691 | 1691 | **YES** |
| `prediction_history_evaluated`| 1083 | 1083 | **YES** |
| `prediction_history_pending` | 604 | 604 | **YES** |
| `saved_models_file_count` | 759 | 759 | **YES** |
| `saved_models_sha256` | `ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b` | `ebcf0db3703ab7e28e4b35ac909dadd3e7a3334d6df3852c507fdb2bd87d730b` | **YES** |
| `feature_pipeline_hash` | `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862` | `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862` | **YES** |
| `frozen_replay_sha256` | `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee` | `23cdfcfe6bb9aa36f5d54cd864d6ac9e71a1105ed0f35700e2e88ac9f40eedee` | **YES** |

Verified mutation-free in [saved_experiments/v2_readiness/phase_6_3u/production_integrity_comparison.json](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/production_integrity_comparison.json).
Testing verified: 80/80 V2 tests passed; 377/377 repository tests passed (documented in [test_results.json](file:///c:/Users/aryab/Coding/stock_recommendations/saved_experiments/v2_readiness/phase_6_3u/test_results.json)).
