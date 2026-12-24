# Pre-registration: insider trades and promoter shareholding (families `ins`, `shp`)

Written on 28 Nov 2026, before any of these features had been computed or looked at.
Results go in `insider-shareholding-results.md`, and they are judged only by the rules below.

## Hypotheses (signs fixed in advance)

1. **Promoters buying their own stock in the open market is good news; selling is bad news.** Promoters
   know the business best and usually trade for reasons tied to value. In India they are also the largest
   holders, so their trades are the most informative.
2. **Open-market trades by directors, key managers and designated employees carry the same signal, more
   weakly.**
3. **More distinct insiders buying than selling is good news.** This counts people, not rupees, so one large
   trade can't dominate.
4. **Promoters pledging shares is bad news; releasing pledges is good news** (pledged stakes can be force-sold).
5. **A rising promoter stake, quarter on quarter or over a year, is good news.**

## Data

- **Insider trades:** NSE `corporates-pit` (SEBI PIT Reg. 7(2) disclosures), Jan 2016 – early May 2026,
  one row per transaction (`did`).
  - Only **equity shares** traded in the **open market** (`Market Purchase`, `Market Sale`), plus pledge
    events for hypothesis 4.
  - ESOP exercises, gifts, inheritances, off-market transfers and preferential allotments are excluded: they
    are not decisions to trade at the market price.
- **Shareholding:** NSE `corporate-share-holdings-master`, quarterly promoter and promoter-group %, per symbol.
- **Point in time:** a disclosure counts from `usable_from`, the first session after it was broadcast (one
  session later if broadcast at or after 21:00 IST).

## Features (six, defined before looking)

| Column | Definition (as of each session) | Expected sign |
|---|---|---|
| `ins_promoter_net_90d` | Promoter + promoter-group market buys − sells (₹) over the last 90 sessions, ÷ 20-day average daily traded value, then sign × log(1 + abs) | + |
| `ins_mgmt_net_90d` | The same, for directors, KMP and designated employees | + |
| `ins_breadth_90d` | Distinct insiders who were net buyers − distinct net sellers in the market, last 90 sessions | + |
| `ins_pledge_net_90d` | Promoter pledge creations − revocations/releases (count), last 90 sessions | − |
| `shp_promoter_chg_1q` | Latest promoter % − the previous quarter's (percentage points) | + |
| `shp_promoter_chg_4q` | Latest promoter % − the one four quarters earlier | + |

A stock with no disclosure in the window gets 0 for the `ins_` features, since "no insider traded" is
information. A stock with fewer quarters of data than needed gets NaN for the `shp_` features.

## Test window

The panel and walk-forward setup of the published calls: the point-in-time top-500 NSE universe, the
positional long plan (60 sessions, 3×ATR stop, 2× target, after costs), and walk-forward folds of 252
sessions. **Evaluation stops at entries on 30 Apr 2026**: insider data after early May 2026 is not in
the structured feed, so later rows would look like "no insider activity".

## Tests and pass rules

**A. Univariate.** For each feature: daily rank IC against the plan's realised R. The t-statistic uses
non-overlapping 60-session steps, computed for the full period and for two eras (before / from 2021-07-01).
A feature **passes** only if:

- |t| ≥ 2.0 over the full period, and
- its sign matches the expected sign above, and
- the sign is the same in both eras.

**B. Model.** Walk-forward trade scorecard, positional long:

- **baseline:** pooled logistic on the current families (pv, oi, dlv, earn), i.e. the published model;
- **candidate:** the same model plus the six features.

The family is **adopted** (as a new spec, which then needs its own forward record) only if every one of
these holds:

1. the candidate's top-decile mean R (net) beats the baseline's by at least **+0.03R**;
2. that improvement is positive in both eras;
3. the candidate's mean daily rank IC of expected R vs realised R is at least **+0.005** above the baseline's.

A family with no passing feature in test A is not adopted, even if B looks good: one lucky model fit is
not evidence.

**No tuning loop.** If both tests fail, the result is recorded as negative and these features are not
re-specified (other windows, scalings or subsets) to find a version that passes. A clearly new idea goes in a
new pre-registration.

## Known limitations, stated in advance

- **No current insider data:** the structured insider feed ends in May 2026. If the family is adopted, live
  use needs an XBRL reader for NSE's new filing feed (`corporates-pit-gg`) before any spec can use it.
- **Shareholding revisions:** the API gives one record per quarter. If a company revised a pattern, the
  values may be the revised ones, so a small look-ahead risk remains.
- **Survivorship:** shareholding is fetched by today's symbols, so renamed or merged companies can miss
  history. Their features are NaN, which the model ranks as median.
