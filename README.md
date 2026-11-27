# Stock Recommendation System

## Overview
An ML-powered stock recommendation and analysis system that provides BUY/HOLD/SELL predictions for a universe of 51 Nifty 50 stocks. The system uses a strictly governed, canonical 57-feature pipeline, dynamic artifact hashing, and an independent 10-session settlement observation process to validate prediction performance against live market data.

## Current System Status
- **Current Production Universe**: 51 active tickers.
- **Canonical Feature Pipeline**: `v1` (57 features)
- **Active Model Bundles**: 51 dynamically verified bundles matching the canonical pipeline.
- **Settlement Process**: Actively observing cohorts (e.g., 2026-08-20 is at 3/10 valid sessions). Mature evaluation requires 10 valid future market sessions.
- **Latest Legitimate Commit**: `9123f6e9 fix: harden production candidate validation and add regression tests`

## Architecture
The system separates prediction generation from performance settlement. Predictions are generated using a rigorously governed feature pipeline, stored in MongoDB, and independently evaluated as future market data arrives.

The conceptual lifecycle flow is:
1. **Market data**
2. **Feature generation**
3. **Canonical feature pipeline**
4. **Active production model**
5. **Prediction**
6. **Prediction history**
7. **Future market observations**
8. **Settlement evaluation**
9. **10 valid future sessions**
10. **Mature evaluation**

## Production Pipeline
The daily production workflow currently uses:
```bash
python src/pipeline/daily.py
```
This pipeline performs:
1. Data acquisition and processing
2. Prediction generation
3. Prediction validation
4. API health check
5. Pipeline completion

**Note**: A successful pipeline execution (e.g. `daily.py` completing without errors) generates predictions but is *not* equivalent to a complete post-run verification. Persistence and settlement audits are separate verification layers.

## Feature Engineering and Canonical Pipeline
The system enforces a strict **canonical 57-feature schema** (`v1`). 
The canonical pipeline hash is dynamically resolved through:
```python
get_feature_pipeline_hash("v1")
```
The old 55-feature pipeline is explicitly rejected and is no longer accepted for active production use. 

## Model / Bundle Governance
Production model artifacts are not accepted merely because they exist. The production candidate-validation system enforces strict governance before a model is promoted to active status.

The preflight validation verifies:
- Model identity and artifact hashes
- Feature hashes
- Canonical feature pipeline identity (enforcing the expected schema)
- Cryptographic provenance
- Explicit rejection of obsolete pipeline bundles

Candidates must match the canonical, verified feature/model contract before being accepted. The system uses dynamic artifact verification rather than relying on hard-coded flags.

## Prediction Lifecycle
A daily production run generates predictions for the active 51-ticker universe. These predictions are then persisted and wait for future market data to be evaluated.

## Settlement and Maturity
Predictions are evaluated independently through an authoritative settlement implementation (`src/ml/settlement.py`).

**Maturity Horizon:** 10 valid future trading sessions.

A prediction's own `market_date` does NOT count as a settlement session. A valid settlement observation is a future observation satisfying the repository's settlement rules, specifically:
- `historical_data.date > prediction.market_date`
- `close > 0`

Settlement maturity is evaluated independently per ticker. The system is actively tracking live observation cohorts which advance as valid future market sessions are persisted. The cohorts are still being observed and are not yet mature.

## Production Preflight and Validation
The repository uses a production preflight to ensure the active universe matches the expected state. It validates:
- Active MongoDB records
- Active filesystem manifests
- Absence of unexpected hashes or old pipelines
- Manifest read errors and identity mismatches
- Pipeline version mismatches
- Stale model counts

## Model Scorecard
Every model change should be judged with the scorecard, not with a single test split:
```powershell
python scripts/run_scorecard.py --rebuild-panel   # first run / after feature-code changes
python scripts/run_scorecard.py                   # reuse the cached panel
python scripts/run_scorecard.py --live-only       # score the stored production predictions
```
It builds a pooled (date × ticker) panel with the production feature pipeline, runs every model
through the same purged expanding walk-forward folds, and compares it with trivial baselines
(per-ticker majority class, momentum/reversal rules). Besides accuracy it reports daily rank IC and
the long-short spread versus the Nifty, with t-stats on non-overlapping windows. Reports are
written to `artifacts/scorecard/runs/<timestamp>/report.md`.

### Wide research universe
`--universe wide` evaluates a point-in-time top-200 liquidity universe built from NSE's own daily
archives (prices, delivery and F&O open interest for every listed stock since 2016), so the
back-test includes stocks that later delisted and is free of survivorship bias:
```powershell
python -c "from src.scorecard.nse_archive import update_archive; update_archive('2016-01-01', '2099-01-01')"
python scripts/run_scorecard.py --universe wide --rebuild-panel --suite wide --feature-ic --test-sessions 126
```

## Shadow Tracking
Research candidates that pass the scorecard are tracked forward before they may go anywhere near
production. Run once per trading day after `daily.py`:
```powershell
python scripts/run_shadow.py            # refresh data, settle matured predictions, predict newest session
python scripts/run_shadow.py --report-only
```
Candidates are frozen in `src/shadow/candidates.py` (any change needs a new candidate id);
predictions are appended to `saved_experiments/shadow/shadow_predictions.db`, isolated from production.

## Trade Calls (Investor mode)
BUY / HOLD / SELL calls for the point-in-time top-500 NSE stocks, each with a reference price,
stop-loss (3×ATR), target (2× the stop distance) and a review date 60 sessions out. The recipe is the
one validated by the trade scorecard (`scripts/run_trade_scorecard.py`); it is frozen in
`src/calls/spec.py` and stored per spec hash, so a changed recipe starts a new track record.
```powershell
python scripts/calls.py run                 # nightly: make + store the next session's calls, settle old ones
python scripts/calls.py show                # latest call sheet
python scripts/calls.py stock TATAMOTORS    # one stock: call, plan, reasons
python scripts/calls.py advise TATAMOTORS --price 950 --date 2026-09-12 [--profile patient]
python scripts/calls.py record              # forward track record
```
Calls are written to `saved_experiments/calls/calls.db` (append-only) and `artifacts/calls/<date>/`.

Web app (`frontend/`, React), recommendation-first:
- **Dashboard** (`/dashboard`): index strip and Nifty 500 breadth, My Positions alerts, top BUY calls with their plans,
  what changed since the previous call sheet, sector board, movers, watchlist and news on the stocks you hold or watch.
- **Calls** (`/calls`; replaces the old Recommendations page, `/recommendations` redirects here): the call sheet joined
  with market data, filters, the change list, the full call card and the forward track record.
- **Screener** (`/screener`): every stock on the site with ready-made screens, call / sector / market-cap / technical /
  fundamental filters, five column views, sorting and CSV export; the filters live in the URL so a screen can be shared.
- **My Positions** (`/positions`) and **Position Advisor** (`/advisor`), see below.
- **Stock page** (`/stocks/<SYMBOL>`): candlestick chart (TradingView Lightweight Charts, our NSE data) with the BUY plan's
  entry/stop-loss/target lines (your own levels when you hold the stock) and call-change markers, the Investor call, and
  tabs for Overview, Financials (quarterly, annual P&L, balance sheet, cash flow), Technicals (incl. F&O open interest and
  put-call ratio), Peers, News and Call history. The original Nifty 50 model pages live under Research
  (`/research/signals`, `/research/stocks/<TICKER>.NS`, `/predictions/history`, `/model`).

Call endpoints (read-only, `src/calls/api.py`): `GET /api/calls`, `GET /api/calls/changes`, `GET /api/calls/stock/<symbol>`,
`GET /api/calls/stock/<symbol>/history`, `GET /api/calls/track-record`, `POST /api/calls/advise`.
Run `python app.py` and `npm run dev` in `frontend/`.

## My Positions
Holdings are stored server-side in `data/user/positions.db` (`POSITIONS_DB` overrides the path; there are no accounts,
so do not expose the API publicly). Each open position gets the Position Advisor's plan built from your own buy price
(stop 3x ATR at entry, target 2x that distance, review after 60 sessions) and one action: HOLD, BOOK PROFIT, EXIT,
CONSIDER SELLING, SELL (TIME'S UP) or HOLD (RENEW PLAN). Advice is computed on request; the nightly market step stores
each action so the site can flag the ones that changed since the previous session.
```powershell
python scripts/market.py positions     # review every open position now (also part of `market.py nightly`)
```
Endpoints (`src/positions/api.py`): `GET /api/positions`, `POST /api/positions`, `PATCH /api/positions/<id>`,
`POST /api/positions/<id>/close`, `POST /api/positions/<id>/reopen`, `DELETE /api/positions/<id>`.

## Market Data (web app, Nifty 500)
Every page of the web app covers the Nifty 500 plus every stock with an Investor call (~616 stocks),
built from public sources into `artifacts/market/` (`src/market/`):
```powershell
python scripts/market.py nightly          # all of the below (~3 min; run by the scheduled task)
python scripts/market.py prices           # one split-adjusted price file per stock from the NSE archive
python scripts/market.py indices          # NSE index closes (Nifty 50/500/Bank/sectors, India VIX)
python scripts/market.py fundamentals --all   # Yahoo Finance fundamentals (~30 min for all; nightly does 120)
python scripts/market.py snapshot         # the one-file market snapshot the site loads (~65 KB gzipped)
python scripts/market.py news             # publisher RSS -> MongoDB `market_news` + FinBERT sentiment + story groups
python scripts/market.py intraday         # news, and the results calendar if over 3 h old (daytime task)
python scripts/market.py news --retag     # re-tag every stored article after the event rules change
python scripts/market.py calendar         # NSE board-meeting calendar (results dates) + price reactions (~30 s)
python scripts/market.py positions        # nightly review of My Positions (stores each action)
python scripts/market.py status
```
Endpoints (`src/market/api.py`): `GET /api/market/snapshot` (gzipped, ETag), `/api/market/stock/<symbol>`,
`/api/market/stock/<symbol>/prices?range=1M..MAX`, `/api/market/stock/<symbol>/fundamentals`,
`/api/market/indices`, `/api/market/news`, `/api/market/status`. Market news is kept in its own collection so the
legacy Nifty 50 model's sentiment inputs (`news_articles`) are unchanged. The position advisor reads the per-stock
price files when they are current (same bars as the archive, ~25x faster).

News intelligence (`/news`, `/calendar`, the stock page's News tab):
- **Event tags** (results, order win, broker view, deal/stake, IPO, fund raising, dividend/bonus/split, management,
  regulatory/legal, expansion) come from the headline only; the RSS summary produced mostly wrong tags.
- **Same-story grouping**: headlines within 36 h that share enough rare words (IDF-weighted, with a rule that keeps
  "Rupee falls 20 paise to 92.40" apart from "Rupee jumps 23 paise to 92.62") share a `story` id.
  `GET /api/market/news?group=story` returns one entry per story with the other coverage and facet counts;
  `?symbol=A,B` is the holdings / watchlist filter, `?q=` searches headlines.
- **Article reader** (`src/market/article_reader.py`, `GET /api/market/news/<id>/read`): reads the publisher's page
  when the user opens an article, keeps it 15 min in memory only, and always credits and links the source.
  Paywalled articles (`isAccessibleForFree: false`) and pages that fail (NDTV Profit returns 403) show the RSS
  summary and a link. Only the six feed publishers' hosts are fetched, and only URLs from our own database.
  **Set `NEWS_READER=summary` on a public deployment** so the site never republishes article text.
- **Results calendar** (`src/market/events_calendar.py`, `artifacts/market/event_calendar.json`,
  `GET /api/market/calendar`): NSE's event calendar for the site's stocks, one event per stock per day, meetings
  NSE marks as re-scheduled dropped. Past results store the move from the close before the meeting to the close
  after it, next to the Nifty 500. Stocks without an announced date get an estimate (last results + 91 days,
  capped at the SEBI LODR deadline: 45 days after the quarter, 60 for March). The snapshot carries each stock's
  `res_date` / `res_est`, shown in the Calls (BUY) and Screener (Calls view) tables.

## Scheduled Task
Windows Task Scheduler task "StockRecs Shadow Tracking" runs `scripts/run_shadow_task.cmd` on weekdays
at 21:30: `daily.py`, `scripts/calls.py run`, `scripts/run_shadow.py`, then `scripts/market.py nightly`,
logging to `logs/shadow/`. Task result 0 = fine; 1/2 = daily failed/degraded; 20+N = calls step;
10+N = shadow step; 30+N = market step (1 = prices/snapshot failed, 5 = an optional step failed: indices,
calendar, fundamentals, positions review or news).
Do not edit the `.cmd` file while the task is running: cmd.exe reads batch files as it executes them.

A second task, "StockRecs Daytime News", runs `scripts/run_news_task.cmd` every 30 minutes on weekdays from
08:00 to 17:30 IST (20-minute limit, never two at once): `scripts/market.py intraday` collects publisher news
with FinBERT tone and story groups, and refreshes the NSE results calendar when it is over 3 hours old.
It logs to `logs/news/news_<date>.log`; result 0 = fine, 5 = news or calendar failed.

## Testing
The targeted safety/acceptance suite for the corrective pipeline enforcement can be run via:
```powershell
$env:PYTHONPATH = (Get-Location).Path
pytest -q tests/test_canonical_schema.py tests/test_old_pipeline_rejection.py tests/test_phase14.py
```
This targeted safety suite currently passes (`15 passed, 1 warning` for pandas Copy-on-Write deprecation).

Web app (from `frontend/`): `npm run lint` (oxlint) and `npm run budget`, which builds and checks gzipped sizes
against `scripts/check-budget.mjs`: entry JS 110 KB, entry CSS 12 KB, stock page 80 KB, the legacy Recharts
chunk 110 KB, any other chunk 15 KB. On 2026-11-27 they were 92.5, 7.7, 68.3 and 95.6 KB.

## Daily Operations
The standard daily operational workflow is:
1. Wait for completed market session/data availability.
2. Run `daily.py` after the operational data window.
3. Confirm pipeline execution success.
4. Verify prediction persistence.
5. Verify active model/bundle identity.
6. Verify settlement observation advancement.
7. Confirm maturity state.
8. Continue observation until cohorts reach 10 valid sessions.

## Current Production State
The most recent production run successfully generated and persisted predictions for the active 51-ticker universe.

Current verified settlement state for recent prediction cohorts (as they march towards 10 valid sessions):
- `2026-08-20` → 3 / 10
- `2026-08-21` → 2 / 10
- `2026-08-24` → 1 / 10
- `2026-08-25` → 0 / 10

Currently, 0 tickers are mature. The cohorts are live and will mature dynamically.

## Repository Structure
```text
stock-recommendations/
├── src/
│   ├── data/                  # Market data collection
│   ├── features/              # Canonical feature pipeline and routing
│   ├── ml/                    # Training, settlement, evaluation, and registry
│   ├── pipeline/              # daily.py production workflow
│   └── ...
├── tests/                     # Acceptance and regression tests
├── scripts/                   # Validation and diagnostics
├── saved_models/              # Trained ML models (do not commit)
├── saved_features/            # Feature lists for each stock (do not commit)
└── ...
```

## Development Guidelines
- **Artifacts**: Do NOT commit `saved_models/*`, `saved_features/*`, `saved_evaluations/*`, `scratch/*`, `*.joblib` generated artifacts, `*.parquet` datasets, audit JSON files, temporary reports, or test output files.
- **Validation**: Any changes to feature pipelines or model generation must pass the production candidate validation tests to ensure the canonical pipeline is not broken.

## Known Limitations / Operational Notes
- The settlement observation system requires forward-looking market data and deliberately delays mature evaluations by 10 valid sessions.
- Ensure that the `.env` file correctly defines `MONGO_URI` before executing validation scripts or `daily.py`.
