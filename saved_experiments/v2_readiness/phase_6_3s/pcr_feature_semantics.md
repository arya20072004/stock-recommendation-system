# Canonical Stock PCR Feature Semantics

**Document Identifier**: `DOC-PHASE-6-3S-PCR-SEMANTICS`  
**Feature Pipeline**: `canonical_v1`  
**Feature Pipeline Hash**: `f0fa3983b0114cc63635a51f26ef954bd4f64b151ed81673aadadc857717d862`

---

## 1. Feature Specifications

### 1.1 `stock_pcr_oi` (Feature #56, Index 55)
- **Conceptual Definition**: The Open Interest Put-Call Ratio for a specific underlying stock equity across all listed derivative option contracts.
- **Mathematical Formula**:
  $$\text{stock\_pcr\_oi}(t) = \frac{\sum_{k \in \text{PE}} \text{OpenInterest}_k(t)}{\sum_{j \in \text{CE}} \text{OpenInterest}_j(t)}$$
  where $\text{PE}$ and $\text{CE}$ denote all active Put and Call options for the underlying equity across all strikes and unexpired monthly/weekly expiration cycles.
- **Data Ingestion**: Extracted daily from official National Stock Exchange of India (NSE) Derivatives Bhavcopy files (`fo<dd><MON><YYYY>bhav.csv.zip` or `BhavCopy_NSE_FO_...zip`) by `src/data/pcr_builder.py::_compute_daily_stock_pcr()`.
- **Database Storage**: Stored in MongoDB collection `stock_market_db.pcr_data` with schema:
  - `underlying`: string (e.g. `INFY`, `MAXHEALTH`, `JIOFIN`, `ETERNAL`)
  - `ticker`: string (e.g. `INFY.NS`, `MAXHEALTH.NS`, `JIOFIN.NS`, `ETERNAL.NS`)
  - `date`: datetime (session close timestamp)
  - `call_oi`: float
  - `put_oi`: float
  - `pcr_oi`: float ($= \text{put\_oi} / \text{call\_oi}$)
- **Leakage Prevention Shift**:
  $$\text{FeatureValue}(t) = \text{pcr\_oi}(t-1)$$
  In `src/features/v1/engineering.py::_prepare_stock_pcr_data()`, line 697 strictly applies `result = result.shift(1)`. For model inference or target prediction on session $t$, the feature only consumes EOD data available after session $t-1$ close.

### 1.2 `stock_pcr_chg_5d` (Feature #57, Index 56)
- **Conceptual Definition**: The 5-trading-session difference of the underlying stock's Put-Call Ratio, capturing recent institutional sentiment momentum in options positioning.
- **Mathematical Formula**:
  $$\text{stock\_pcr\_chg\_5d}(t) = \left( \text{pcr\_oi}(t) - \text{pcr\_oi}(t-5) \right).\text{shift}(1)$$
- **Lookback Structure**: Exactly 5 completed trading sessions of recorded PCR observations.
- **Boundary Semantics**: The first 5 chronological sessions of available PCR observations produce `NaN` differences. Following the 1-session shift, the first 6 trading sessions after derivative contract introduction are mathematically undefined (`NaN`).

---

## 2. Missing Data & Fallback Mechanics in Canonical V1

A forensic inspection of `src/features/v1/engineering.py` reveals two conflicting behaviors depending on whether a ticker has partial or zero data:

### Case 1: Ticker Completely Absent from `pcr_data` (Lines 1079–1080)
If `db.pcr_data` contains **zero** records for the ticker (e.g. non-F&O stocks):
```python
if not stock_pcr_df.empty:
    df = df.join(stock_pcr_df, how="left")
else:
    df["stock_pcr_oi"] = 0.0
    df["stock_pcr_chg_5d"] = 0.0
```
Here, `stock_pcr_df.empty` evaluates to `True`, assigning `0.0` across the entire dataframe without dropping historical sessions.

### Case 2: Ticker Partially Present in `pcr_data` (Lines 1075–1077)
If `db.pcr_data` contains **at least one** record for the ticker (as is the case for `ETERNAL.NS`, `JIOFIN.NS`, and `MAXHEALTH.NS`):
```python
stock_pcr_df = _prepare_stock_pcr_data(ticker, client, df.index.min(), df.index.max())
if not stock_pcr_df.empty:
    df = df.join(stock_pcr_df, how="left")
```
Here, `stock_pcr_df` is left-joined to the multi-year equity dataframe. Because `pcr_data` only starts in late 2024 / early 2025, every session prior to the first F&O observation becomes `NaN`.
Subsequently, legacy `src/ml/trainer.py` executes:
```python
required_columns = [ ... "stock_pcr_oi", "stock_pcr_chg_5d" ]
df = df.dropna(subset=required_columns)
```
which discards all pre-F&O history (800+ sessions), causing the observed 311/395-row dataset truncation.

---

## 3. Semantic Analysis of Zero-Imputation

The proposition to fill $0.0$ for dates before options listing violates core financial econometrics:

1. **Mathematical Meaning**: In an options market, a Put-Call Ratio of $0.0$ means $\text{Put OI} = 0$ while $\text{Call OI} > 0$. It represents total, 100% unilateral call demand.
2. **Economic Reality**: Prior to exchange inclusion, there were no calls and no puts. Equating *"contracts do not exist on the exchange"* to *"traders bought infinite calls relative to puts"* injects false market sentiment.
3. **Regime Artifact**: Populating 800+ historical sessions with $0.0$ creates an artificial cluster that an tree-based model (such as XGBoost) immediately isolates with splits like `stock_pcr_oi <= 0.05`, creating a synthetic proxy for the calendar epoch.
4. **Transition Spike**: On the listing date, `pcr_oi` jumps from $0.0$ to empirical listing values ($0.75$ for ETERNAL, $0.76$ for JIOFIN, $3.12$ for MAXHEALTH). If `diff(5)` is computed over the imputed series, it generates a massive artificial positive spike in `stock_pcr_chg_5d`.
