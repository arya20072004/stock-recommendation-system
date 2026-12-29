# Stock Recommendation System

## Overview
BUY / HOLD / SELL calls for the 500 most-traded NSE stocks, for a holding period of about 3 months. Every BUY
comes with an entry reference price, a stop-loss, a target and a review date. A position advisor rebuilds that plan
from your own buy price, and a React web app shows the calls with market data, financials and news for ~616 stocks
(Nifty 500 + every stock with a call).

What the calls are built on, and how they are judged:
- **Measured, not assumed.** The recipe is the one that held up in walk-forward testing on a point-in-time top-500
  universe (2019–2026, after costs): the BUY list averaged +2.3% per 60-session plan against +1.8% for buying every
  stock. That edge is small and not statistically proven, and the app says so.
- **Frozen and versioned.** A call recipe (a *spec*) is frozen in `src/calls/spec.py`, and its calls are stored
  append-only under its hash. A changed recipe starts a new track record instead of mixing with the old one.
- **Pre-registered review.** The live track record is judged against bands frozen before any call settled
  (`docs/calls/forward-review-plan.md`). The first review is on 26 Feb 2027.

## Current state (Dec 2026)
- **Published spec:** `investor_v2`, which adds a hysteresis buffer to v1: a stock enters BUY in the best 10% and
  stays while in the best 20% (SELL: weakest 10% / 20%). In replay the buffer cut daily turnover from ~21% to ~9%
  and lengthened an average BUY from 4.8 to 11.6 sessions, with the same quality per call.
- **Comparison spec:** `investor_v1` (no buffer) is scored every night from the same model and stored as its own
  track record.
- **First results:** calls settle 60 sessions after they are made. The first v2 sheet (30 Nov 2026) settles on
  22 Feb 2027. Until then the **Open calls** view marks every BUY to the latest close.
- **Retired:** the original Nifty 50 10-day classifier, on 28 Nov 2026. Its live accuracy was 27.8% over 2,472
  settled predictions, worse than guessing (see "Legacy Nifty 50 model").

## Architecture
```text
NSE daily archives (prices, delivery, F&O OI) + earnings
        │
        ▼
point-in-time top-500 panel  ──►  pooled logistic model  ──►  expected R per stock (after its own costs)
 (src/scorecard/wide_universe.py)    (refit nightly on every settled trade)
        │                                                        │
        │                                                        ▼
        │                                     call rule (spec): BUY / HOLD / SELL + plan
        │                                                        │
        ▼                                                        ▼
trade-plan replay (3×ATR stop, 2× target, 60 sessions)   calls.db (append-only, per spec hash)
        │                                                        │
        └──────────────► settlement after 60 sessions ◄─────────┘
                                   │
                                   ▼
             forward track record ──► pre-registered reviews (R1–R4)
```

## Trade calls (Investor mode)
Each call is for the next session. The plan for a BUY: buy near the reference price (tonight's close), stop-loss
3× the 14-day ATR below, target 2× the stop distance above, and review after 60 sessions. The plan is tested with
entry at the next open, the stop checked before the target within a bar, and gaps through a level filled at the open.
```powershell
python scripts/calls.py run                 # nightly: make + store the next session's calls (published + companion specs), settle old ones
python scripts/calls.py run --preview       # compute without storing
python scripts/calls.py show [--all]        # latest call sheet; new BUYs are marked *new*
python scripts/calls.py stock TATAMOTORS    # one stock: call, plan, reasons, "BUY since"
python scripts/calls.py advise TATAMOTORS --price 950 --date 2026-09-12 [--profile patient]
python scripts/calls.py open                # open BUY entries marked to the latest close
python scripts/calls.py record              # settled track record
python scripts/calls.py --spec investor_v1 open   # any command for the comparison spec
```
- **Store:** `saved_experiments/calls/calls.db` (append-only) and `artifacts/calls/<date>/` (CSV + call sheet).
- **`call_since`:** each call records the date its current BUY or SELL run started.
- **`assign_calls`** (`src/calls/engine.py`) is the single call-rule function, shared by the live engine and the
  replays, so a backtest cannot drift from the live rule.

### Open calls (live view)
One open call is one **entry**: a stock's first day on the BUY list. With the buffer a BUY stays listed for weeks,
so a follower buys once, on the entry day, and follows that plan for 60 sessions even if the stock leaves the list.
`src/calls/live.py` replays each entry with the tested plan; a test checks it against the scorecard's trade engine
(`src/scorecard/trades.simulate`) on random prices.
- **Each entry shows:** the result before costs, the Nifty 500 over the same dates, distance to stop and target,
  sessions used, and the stock's call today.
- **"Live" means as of the latest close.** There is no intraday price feed (see "Known limitations").
- **Where:** the Open calls section of `/calls` (`?open=investor_v1` shows the comparison spec),
  `GET /api/calls/open`, and `python scripts/calls.py open`.

### Forward review (pre-registered)
`src/calls/review.py` replays the published rule over the 2019–2026 walk-forward scores. For every run of K
consecutive call days (K = 5 / 20 / 60 / 120 / 250) it computes the metrics the live track record will produce. Their
percentiles are frozen in `docs/calls/forward_criteria_<spec>.json`, and `freeze` refuses to overwrite them.
```powershell
python scripts/run_forward_review.py review                      # live results vs the frozen bands + integrity checks
python scripts/run_forward_review.py --spec investor_v1 review
```
- **Primary metric:** BUY plan result after costs minus the average stock's, per call day.
- **Verdicts:** PASS at or above the 10th percentile of the band, WATCH between the 2.5th and 10th, FAIL below the
  2.5th. A FAIL, or WATCH twice in a row, stops BUYs being presented as calls.
- **Integrity checks:** a stored sheet for every NSE session, and settled outcomes that agree with the live replay.
- **Caveat:** even over 250 call days, testing beat the average stock in only ~66% of windows. A PASS means
  "consistent with testing", not proof of an edge.

| Review | Date | Purpose |
|---|---|---|
| R1 | 26 Feb 2027 | Integrity and list stability (~5 settled call days) |
| R2 | 21 May 2027 | First performance check (60-day bands) |
| R3 | 20 Aug 2027 | Second performance check (120-day bands) |
| R4 | 26 Nov 2027 | Decision: continue, change or stop |

Each review date has a one-off Windows task, "StockRecs Forward Review R1" … "R4" (09:00; it runs at the next
logon if the PC was off). It calls `scripts/run_forward_review_task.cmd <id>`, which saves the report to
`logs/reviews/`, opens it in Notepad and shows a message box.

### Call endpoints (read-only, `src/calls/api.py`)
`GET /api/calls`, `GET /api/calls/changes`, `GET /api/calls/open`, `GET /api/calls/stock/<symbol>`,
`GET /api/calls/stock/<symbol>/history`, `GET /api/calls/track-record`, `POST /api/calls/advise`.

### Red-flag checks (beside the calls)
Seven number checks on profit, debt, cash flow and promoter pledges, run nightly for every stock on the call sheet and
shown on the Calls and stock pages, plus an AI news review of the BUYs: a model on Groq reads stored headlines and
summaries, and code shows a flag only if its exact quote is in the article. They never change a call. A stock is
"Caution", "No red flags found" or "Not reviewed". Needs `GROQ_API_KEY` in `.env`; without it news stays "Not reviewed".
Rules and limits: `docs/flags/red-flag-rules.md`.
```powershell
python scripts/flags.py run               # check and record the latest call sheet (step 5 of the 21:30 task)
python scripts/flags.py run --preview     # number checks only, without storing
python scripts/flags.py news              # news review only; sends only articles not read before
python scripts/flags.py stock TCS         # every check for one stock
```
Endpoints (`src/flags/api.py`): `GET /api/flags`, `GET /api/flags/<symbol>` (both accept `?date=`).

**Shortlist and sizing** (`src/shortlist/`, `src/sizing/`, rules and limits in `docs/shortlist/shortlist-and-sizing.md`):
up to five BUYs with no red flags, one per sector, recorded each night before the market opens. The selection has no
measured results yet. Each BUY also shows how many shares fit the user's capital and risk per trade.
```powershell
python scripts/shortlist.py run             # record the latest sheet's list (step 6 of the 21:30 task)
python scripts/shortlist.py run --preview   # show it, with the reason each other BUY was left out
```
Endpoints: `GET /api/shortlist` (`?date=`), `GET`/`PUT /api/sizing`.

**Telegram alerts** (`src/alerts/`, setup, limits and privacy in `docs/alerts/telegram-alerts.md`): a message when a stock
someone owns needs a look, and a summary every Friday. Needs `TELEGRAM_BOT_TOKEN` in `.env`; off for each account until
its owner connects Telegram on the Account page.
```powershell
python scripts/alerts.py run                  # send what is new (step 7 of the 21:30 task)
python scripts/alerts.py preview              # print every account's message without sending
python scripts/alerts.py preview --weekly     # the Friday summary
```
Endpoints: `GET`/`DELETE /api/alerts`, `POST /api/alerts/link`, `POST /api/alerts/check`.

**Blind test of the news review** (`src/evaluation/`, plan in `docs/evaluation/flag-test-protocol.md`): two readers label
articles published 30 Dec 2026 to 26 Jan 2027 without seeing the AI's answers, and the AI is compared with them and with a
keyword search. There are no results yet.
```powershell
python scripts/flag_test.py status            # how far the test is
python scripts/flag_test.py draw              # after 26 Jan: draw the articles and make the readers' pages
python scripts/flag_test.py score             # results, once every answer is in
```

## Web app
**For the team:** `python scripts/serve.py` runs the built web app and the API on `http://127.0.0.1:8080` (add `--build` after
changing `frontend/`). It listens on this PC only; teammates get in through Tailscale, see `docs/deploy/team-server.md`.

**For development:** `python app.py` (Flask, port 5000) and `npm run dev` in `frontend/` (Vite proxies `/api` to Flask). This is
a debug server: never share it.

**Login:** every page and endpoint needs an account. There is no sign-up; whoever runs the PC creates accounts and types
the password (`src/accounts/`, stored as a scrypt hash in `data/user/accounts.db`; `ACCOUNTS_DB` overrides it).
```powershell
python scripts/users.py add asha --name "Asha R"   # asks for a password
python scripts/users.py password asha              # forgotten password: set a new one, sign out everywhere
python scripts/users.py disable asha               # block an account, keep its data
```
Sessions last 30 days. Five wrong passwords in 15 minutes block that username until the window passes. Endpoints
(`src/accounts/api.py`): `POST /api/auth/login`, `/logout`, `/password`, `GET /api/auth/me`, and `GET`/`POST
/api/watchlist`, `DELETE /api/watchlist/<ticker>`.

- **Dashboard** (`/dashboard`): opens with "X of your Y stocks need attention" if you hold any, otherwise with the
  shortlist. Then the index strip and Nifty 500 breadth, what changed since the previous call sheet, sector board,
  movers, watchlist, and news on the stocks you hold or watch.
- **Calls** (`/calls`): the call sheet joined with market data, filters, "New" / "BUY since" markers, the change list,
  the full call card, the **Open calls** live view and the forward track record.
- **Screener** (`/screener`): every stock on the site with ready-made screens; call, sector, market-cap, technical and
  fundamental filters; five column views; sorting and CSV export. Filters live in the URL, so a screen can be shared.
- **My Positions** (`/positions`): your holdings with the advisor's plan (see below). `/advisor` redirects here.
- **Stock page** (`/stocks/<SYMBOL>`):
  - a candlestick chart (TradingView Lightweight Charts, our NSE data) with the BUY plan's entry, stop and target
    lines (your own levels when you hold the stock) and call-change markers;
  - the Investor call;
  - a **promoter pledge** card when there was pledge activity in the last 90 sessions;
  - tabs for Overview, Financials, Technicals (incl. F&O open interest and put-call ratio), Peers, News and Call history.
- **News** (`/news`) and **Results calendar** (`/calendar`), see "Market data".
- **Research · legacy** (`/research/signals`, `/predictions/history`, `/model`, `/research/stocks/<TICKER>.NS`):
  the retired Nifty 50 model's archived record, each page marked as retired.

## My Positions
Holdings are stored server-side in `data/user/positions.db` (`POSITIONS_DB` overrides the path). Each account sees only
its own; the nightly review covers everyone's.
- **The plan:** each open position gets one built from your own buy price: stop 3× ATR at entry, target 2× that
  distance, review after 60 sessions.
- **One action:** HOLD, BOOK PROFIT, EXIT, CONSIDER SELLING, SELL (TIME'S UP) or HOLD (RENEW PLAN).
- **Profiles:** Protect (fixed stop and target, the tested default) and Patient (no price levels, sell at the review
  date; higher average result in testing but much larger bad cases).
- **Changes flagged:** advice is computed on request. The nightly market step stores each action, so the site can
  flag the ones that changed since the previous session.
```powershell
python scripts/market.py positions     # review every open position now (also part of `market.py nightly`)
```
Endpoints (`src/positions/api.py`): `GET /api/positions`, `POST /api/positions`, `PATCH /api/positions/<id>`,
`POST /api/positions/<id>/close`, `POST /api/positions/<id>/reopen`, `DELETE /api/positions/<id>`.

## Market data (web app)
Built from public sources into `artifacts/market/` (`src/market/`):
```powershell
python scripts/market.py nightly          # all of the below (~3 min; run by the 21:30 task)
python scripts/market.py prices           # one split-adjusted price file per stock from the NSE archive
python scripts/market.py indices          # NSE index closes (Nifty 50/500/Bank/sectors, India VIX)
python scripts/market.py fundamentals --all   # Yahoo Finance fundamentals (~30 min for all; nightly does 120)
python scripts/market.py snapshot         # the one-file market snapshot the site loads (~65 KB gzipped)
python scripts/market.py calendar         # NSE board-meeting calendar (results dates) + price reactions
python scripts/market.py pledges          # promoter pledge disclosures (SEBI SAST Reg. 31), last 400 days
python scripts/market.py news             # publisher RSS -> MongoDB `market_news` + FinBERT sentiment + story groups
python scripts/market.py news --retag     # re-tag every stored article after the event rules change
python scripts/market.py intraday         # news, plus the results calendar if over 3 h old (daytime task)
python scripts/market.py positions        # review of My Positions (stores each action)
python scripts/market.py status
```
Endpoints (`src/market/api.py`): `GET /api/market/snapshot` (gzipped, ETag), `/api/market/stock/<symbol>`
(includes `meta.pledges` and `meta.fo`), `/api/market/stock/<symbol>/prices?range=1M..MAX`,
`/api/market/stock/<symbol>/fundamentals`, `/api/market/indices`, `/api/market/news`, `/api/market/calendar`,
`/api/market/status`. The position advisor reads the per-stock price files when they are current (same bars as the
archive, ~25× faster).

**Promoter pledges** (`src/market/pledges.py`, `artifacts/market/pledges.json`):
- **Source:** NSE's SAST Regulation 31 disclosures (creation, release or invocation of a pledge on promoter shares),
  refreshed nightly. Only encumbrances of type "Pledge" count.
- **Rule:** the stock page shows a warning when, in the last 90 sessions, promoters pledged more than they released
  or a lender invoked a pledge. Variants of promoter names are merged.
- **Not part of the call.** It is shown because the insider research found it to be the one real signal (see
  "Research").

**News** (`/news`, `/calendar`, the stock page's News tab):
- **Event tags** come from the headline only: results, order win, broker view, deal/stake, IPO, fund raising,
  dividend/bonus/split, management, regulatory/legal, expansion. The RSS summary produced mostly wrong tags.
- **Same-story grouping:** headlines within 36 h that share enough rare words (IDF-weighted) share a `story` id.
  A rule keeps "Rupee falls 20 paise to 92.40" apart from "Rupee jumps 23 paise to 92.62".
  - `GET /api/market/news?group=story` returns one entry per story, with the other coverage and facet counts;
  - `?symbol=A,B` filters to holdings or a watchlist, and `?q=` searches headlines.
- **Article reader** (`src/market/article_reader.py`, `GET /api/market/news/<id>/read`):
  - reads the publisher's page when you open an article, keeps it 15 min in memory only, and always credits and
    links the source;
  - for paywalled articles and pages that fail, shows the RSS summary and a link instead;
  - only fetches the six feed publishers' hosts, and only URLs from our own database;
  - **Set `NEWS_READER=summary` on a public deployment** so the site never republishes article text.
- **Results calendar** (`src/market/events_calendar.py`):
  - NSE's event calendar for the site's stocks, with each past result's price reaction next to the Nifty 500;
  - an estimated date where none is announced (last results + 91 days, capped at the SEBI LODR deadline).
- **News is not a model input.** It feeds the News page and stock pages. The calls use price/volume, F&O open
  interest, delivery % and earnings surprises only. News is stored with timestamps so a proper test of news tone
  can be pre-registered once about a year of history exists.

## Research
Every model idea goes through the same walk-forward tests before it can reach the calls, judged on trade outcomes
(target-hit rate, mean R, net return after costs) and rank IC, against trivial baselines.
```powershell
python scripts/run_scorecard.py [--universe wide --rebuild-panel --suite wide --feature-ic]   # ranking scorecard
python scripts/run_trade_scorecard.py [--rebuild-panel]          # trade-plan scorecard (swing / positional, long / short)
python scripts/run_call_buffer_replay.py                         # call rules (v1 vs v2) replayed on walk-forward scores
```
- **Universe:** point-in-time top-200/500 by liquidity, built from NSE's own daily archives since 2016
  (`src/scorecard/nse_archive.py`), so delisted stocks are included and the backtest has no survivorship bias.
- **Results so far:**
  - **No edge** on Nifty 50 stocks at a 10-day horizon.
  - **A small ranking edge** in the wider universe (rank IC ~0.04).
  - **Swing trades** don't survive costs.
  - **Positional longs:** the model's top decile was +0.21R vs +0.12R for taking every trade (t ~1.3).
- **Insider trades and promoter shareholding** (Nov 2026): pre-registered in
  `docs/research/insider-shareholding-preregistration.md`, results in `docs/research/insider-shareholding-results.md`.
  - **Not adopted:** the model's top-decile uplift was +0.010R against a +0.03R bar.
  - **Insider buying** (promoter, management, breadth) and **promoter stake changes** showed no signal.
  - **Promoter pledging** was the one real signal (IC −0.022, t −3.1, both eras); it is shown on the stock page
    instead.
  - **Code:** `src/scorecard/insider_data.py` (download and cache; refresh with `scripts/update_insider_data.py`),
    `src/scorecard/insider_features.py`, `scripts/run_insider_research.py`.
- **Shadow tracking** (`scripts/run_shadow.py`, `src/shadow/`): research candidates that pass are tracked forward,
  isolated from the calls, in `saved_experiments/shadow/shadow_predictions.db`.

## Scheduled tasks (Windows Task Scheduler)
| Task | When | What |
|---|---|---|
| StockRecs Shadow Tracking | Weekdays 21:30 | `scripts/run_shadow_task.cmd`: `daily.py` → `calls.py run` → `run_shadow.py` → `market.py nightly` → `flags.py run` → `shortlist.py run` → `alerts.py run` → `flag_test.py read`, logging to `logs/shadow/` |
| StockRecs Web Server | At sign-in | `scripts/serve.py` on port 8080, set up by `scripts/server_task.ps1`, logging to `logs/server/` |
| StockRecs Daytime News | Weekdays every 30 min, 08:00–17:30 | `scripts/run_news_task.cmd` → `market.py intraday`, logging to `logs/news/` |
| StockRecs Forward Review R1–R4 | 26 Feb, 21 May, 20 Aug, 26 Nov 2027 at 09:00 | `scripts/run_forward_review_task.cmd <id>` (see "Forward review") |

The nightly task's result codes:

| Code | Meaning |
|---|---|
| 0 | Fine (a holiday block counts as fine) |
| 1 / 2 | `daily.py` failed / degraded |
| 20+N | Calls step returned N (4 = NSE data not yet published) |
| 10+N | Shadow step returned N |
| 30+N | Market step returned N (1 = prices or snapshot failed; 5 = an optional step failed: indices, calendar, pledges, fundamentals, positions review or news) |
| 40+N | Red-flag step returned N (4 = no call sheet; 5 = some numbers could not be checked or the news review stopped early; the calls are not affected) |

Do not edit a task's `.cmd` file while it is running: cmd.exe reads batch files as it executes them.

## Legacy Nifty 50 model (retired 28 Nov 2026)
The original system was a per-ticker 10-day BUY/HOLD/SELL classifier for 51 Nifty 50 stocks: a governed 57-feature
pipeline (`v1`), hashed model bundles in `saved_models/`, predictions in MongoDB `prediction_history`, and a 10-session
settlement (`src/ml/settlement.py`).
- **Why it was retired:** the Nov 2026 audit measured 27.8% live accuracy over 2,472 settled predictions (below a
  uniform guess), and no walk-forward variant beat the majority-class baseline.
- **What `src/pipeline/daily.py` still does:** collects market data and settles the predictions already made (the
  last cohort is 2026-11-30).
- **What it skips by default:** prediction generation, validation and the API health check, logged as SKIPPED.
  `python -m src.pipeline.daily --legacy-predictions` runs them again.
- **Where its record lives:** the legacy web pages, as an archive.

## Testing
```powershell
pytest -q tests --ignore=tests/test_ohlv.py --ignore=tests/test_decision_layer --ignore=tests/test_price_evidence
```
- **Last full run:** 548 passed (24 Dec 2026).
- **`tests/test_ohlv.py`** is an ad-hoc script that queries the live database, not a test.
- **`tests/conftest.py`** stops tests from touching the real `saved_models/*_active.json`.
- **Key suites:**
  - calls and engine: `test_calls.py`, `test_calls_api.py`;
  - open-calls replay vs the trade engine: `test_calls_live.py`;
  - forward review: `test_calls_review.py`;
  - insider features: `test_insider_features.py`;
  - pledges: `test_pledges.py`;
  - pipeline: `test_daily_pipeline.py`.

Web app (from `frontend/`): `npm run lint` (oxlint) and `npm run budget`, which builds and checks gzipped sizes
against `scripts/check-budget.mjs`. The limits, and the sizes on 29 Nov 2026:

| Bundle | Limit | 29 Nov 2026 |
|---|---|---|
| Entry JS | 110 KB | 92.0 KB |
| Entry CSS | 12 KB | 7.7 KB |
| Stock page | 80 KB | 69.2 KB |
| Any other chunk | 15 KB | |

## Repository structure
```text
stock_recommendations/
├── app.py                     # Flask app: /api/calls, /api/market, /api/positions (+ legacy endpoints)
├── src/
│   ├── accounts/              # login, sessions, watchlists and the gate in front of every route
│   ├── calls/                 # call specs, nightly engine, store, advisor, open-calls replay, forward review, API
│   ├── market/                # web-app market data: prices, indices, fundamentals, snapshot, news, calendar, pledges
│   ├── positions/             # My Positions store, review and API
│   ├── scorecard/             # walk-forward research: NSE archive, wide universe, trade engine, models, insider data
│   ├── shadow/                # forward tracking of research candidates
│   ├── pipeline/daily.py      # nightly data collection + legacy settlement
│   ├── data/                  # market data collection, NSE session calendar
│   ├── features/, ml/         # legacy Nifty 50 feature pipeline, training and settlement
│   └── ...
├── frontend/                  # React web app (Vite)
├── scripts/                   # CLIs and scheduled-task entry points
├── docs/
│   ├── calls/                 # forward review plan + frozen criteria
│   └── research/              # pre-registrations and results
├── tests/
├── artifacts/                 # generated: panels, research runs, market data, call sheets (not committed)
└── saved_experiments/         # calls.db and shadow predictions (not committed); the legacy v2 research
                               # evidence (exp_*, v2_*) is committed and frozen
```

## Development guidelines
- **Do not commit generated artifacts:** `saved_models/*`, `saved_features/*`, `saved_evaluations/*`, `scratch/*`,
  `artifacts/*`, `*.joblib`, `*.parquet` datasets, audit JSON files, temporary reports, or test output files.
- **Never edit a published spec.** A different call rule or model is a new spec in `src/calls/spec.py`, with its
  own frozen forward criteria (`scripts/run_forward_review.py freeze`).
- **Pre-register research.** Write down the features, expected signs and pass rules (`docs/research/`) and commit
  them before computing anything. If a test fails, record the negative result rather than re-specifying until
  something passes.
- **Use `__file__`-relative paths.** The project moved drives once (`PROJECT_ROOT`).

## Known limitations
- **No intraday prices.** Prices update after the close; "live" views are as of the latest close. Live stop/target
  alerts would need a broker data API:
  - Zerodha Kite Connect is ₹500/month per API key (its free Personal plan has no market data);
  - Dhan's Data API is ₹499 + GST/month.
  - Data from a personal broker API must not be shown to other people (exchange data vending rules).
- **The insider feed is frozen for live use.** NSE's structured insider-trading feed ends in May 2026; newer
  filings are per-filing XBRL, for which there is no reader yet. Pledges come from the still-structured SAST
  Reg. 31 feed.
- **The forward record is thin.** It holds only about four independent 60-session bets a year, so it will take
  years, not months, to confirm or rule out an edge.
- **`.env` must define `MONGO_URI`** for `daily.py` and the news steps.
