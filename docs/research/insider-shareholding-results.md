# Results: insider trades and promoter shareholding (families `ins`, `shp`)

Run `20261129_091347` (`artifacts/scorecard/insider_runs/`), judged by the rules in
`insider-shareholding-preregistration.md` (committed 28 Nov 2026, `39bf5fed`, before any feature was computed).

**Verdict: NOT ADOPTED.** The published model stays as it is.

## Data

- **334,914 insider transactions**, broadcast 1 Jan 2016 – 2 May 2026. Of these, 99,955 were open-market
  equity trades (20,070 by promoters / promoter group).
- **47,287 quarterly shareholding patterns** for 1,291 of the 1,414 symbols ever in the top-500 universe.
  The rest are renamed or delisted symbols that the API no longer knows.
- **Filings per year fell** from ~57k (2017) to ~14k (2025). That is most likely SEBI's move to
  system-driven disclosures, which takes many routine filings out of this feed, so the later years carry
  less insider information.

## A. Univariate (daily rank IC vs the 60-session plan's realised R; t over non-overlapping 60-session steps)

| Feature | Expected | IC | t | Early IC (t) | Late IC (t) | Pass |
|---|---|---|---|---|---|---|
| ins_promoter_net_90d | + | −0.0055 | +0.74 | −0.0004 (+1.00) | −0.0103 (−0.75) | no |
| ins_mgmt_net_90d | + | −0.0092 | −0.61 | −0.0278 (−1.34) | +0.0083 (−0.07) | no |
| ins_breadth_90d | + | −0.0163 | −0.86 | −0.0338 (−1.28) | +0.0003 (+0.09) | no |
| **ins_pledge_net_90d** | **−** | **−0.0222** | **−3.08** | **−0.0267 (−2.70)** | **−0.0179 (−3.59)** | **PASS** |
| shp_promoter_chg_1q | + | −0.0036 | +0.07 | −0.0202 (−0.39) | +0.0121 (+0.59) | no |
| shp_promoter_chg_4q | + | +0.0039 | −0.36 | −0.0104 (−0.67) | +0.0171 (+1.26) | no |

(Mean IC and t can disagree in sign: the t uses one day in every 60, so that its observations don't overlap.)

- **Insider buying and promoter stake changes:** no usable signal over a 60-session horizon in this universe.
  Promoter and management net buying, if anything, leaned the wrong way.
- **Promoter pledging is real:** more pledges than releases over the last 90 sessions came before weaker plan
  results, significant in both eras and in the expected direction.

## B. Walk-forward model (positional long, 7 folds, test entries 6 Mar 2019 – 30 Apr 2026)

| Model | Top-decile mean R | Early | Late | Net per trade | t | Rank IC |
|---|---|---|---|---|---|---|
| baseline (published families) | +0.230 | +0.443 | +0.128 | +2.38% | 1.54 | +0.0252 |
| candidate (+ six features) | +0.240 | +0.469 | +0.131 | +2.53% | 1.45 | +0.0309 |

| Rule | Needed | Got | |
|---|---|---|---|
| Top-decile uplift | ≥ +0.03R | +0.010R | **fail** |
| Uplift positive in both eras | yes | +0.026 / +0.003 | pass |
| Rank IC uplift | ≥ +0.005 | +0.0057 | pass |

The features nudge ranking quality up, but the gain where the calls are made (the top decile) is a third of
the bar set in advance, and well within noise (t falls from 1.54 to 1.45).

## What follows

- **No change to `investor_v2`, and no re-specification.** As pre-registered, these six features are not
  tweaked (other windows, scalings or subsets) to look for a version that passes.
- **Pledging stands out on its own,** and could be used outside the model without a new test: as a visible
  warning on a stock ("promoters pledged more shares in the last 3 months"), since that fact is true and
  relevant whatever the model says. Putting it inside the model, or using it to drive SELL / AVOID, would be
  a new idea for a new pre-registration.
- **No live data plumbing:** the NSE `corporates-pit-gg` XBRL reader is not built, since nothing was adopted.
- **Data kept:** the raw data stays cached in `artifacts/scorecard/raw/` (`pit/`, `shareholding.parquet`);
  `scripts/update_insider_data.py` refreshes it.
