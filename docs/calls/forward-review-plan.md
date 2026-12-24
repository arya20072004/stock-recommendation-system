# Forward review plan: Investor calls (`investor_v2`)

Frozen on 28 Nov 2026, before any v2 call had settled. The bands, rules and dates below live in
`forward_criteria_investor_v2.json` (and `_investor_v1.json` for the comparison spec). They are derived by
`scripts/run_forward_review.py freeze`, which refuses to overwrite them. Run a review at any time with:

```
python scripts/run_forward_review.py review                      # published spec
python scripts/run_forward_review.py --spec investor_v1 review   # comparison spec
```

Nothing here, and nothing in the spec, may be changed to improve a result. A changed recipe is a new spec
with its own frozen criteria.

## What is being tested

The question is narrow: **are the live calls consistent with how the same recipe did in walk-forward
testing (Mar 2019 – Nov 2026)?** The forward record cannot prove an edge in its first year (see
"What a year can and cannot show"). What it can do is catch a recipe that is broken, or worse than testing
said, early enough to stop presenting it as advice.

Each day's call sheet is one observation. A call settles when its 60-session plan window ends, so the
first sheet (30 Nov 2026) settles on 22 Feb 2027.

## Metrics

Each call day counts once. A day's value is the mean over its calls, and plan results are after costs.

| Metric | Meaning | Testing, full period |
|---|---|---|
| **buy_excess** (primary) | BUY plan result minus the average stock's plan result that day | +0.51% |
| buy_net | BUY plan result | +2.27% |
| buy_minus_sell | BUY minus SELL / AVOID plan result | +1.90% |
| buy_target / buy_stop | Share of BUY plans that hit the target first / the stop first | 31% / 45% |
| calib_gap | BUY target-first rate minus the model's average predicted chance | −1.2 pts |
| new_buy_share | Share of the day's BUY list that is new (list stability, needs no outcomes) | 8.8% |

## Bands (from testing, over every run of K consecutive call days)

buy_excess, the primary metric:

| Call days | p2.5 (FAIL below) | p10 (WATCH below) | Median | p90 | Share of windows above 0 |
|---|---|---|---|---|---|
| 5 | −5.85% | −3.30% | +0.80% | +4.11% | 63% |
| 60 | −3.68% | −2.09% | +0.66% | +2.49% | 66% |
| 120 | −2.43% | −1.70% | +0.66% | +1.74% | 63% |
| 250 | −1.85% | −0.93% | +0.35% | +1.29% | 66% |

The JSON files hold the full percentile tables for every metric and window. The review uses the largest
window that the live sample covers.

## Review dates

| Review | Date | Covers | Purpose |
|---|---|---|---|
| R1 | 26 Feb 2027 | ~5 settled call days (made 30 Nov – 4 Dec 2026) | Integrity and list stability. Outcome metrics are reported, but only a FAIL at the 5-day band counts. |
| R2 | 21 May 2027 | ~60 settled call days (made to 22 Feb 2027) | First performance check, 60-day bands |
| R3 | 20 Aug 2027 | ~120 settled call days | Second performance check, 120-day bands |
| R4 | 26 Nov 2027 | ~180 settled call days | Decision: continue, change or stop |

## Decision rules

1. **PASS** if buy_excess is at or above the 10th percentile of its band. **WATCH** between the 2.5th and
   10th. **FAIL** below the 2.5th.
2. **FAIL at any review, or WATCH at two reviews in a row:**
   - stop presenting BUY calls as calls (label them research);
   - investigate;
   - resume only under a new spec with its own frozen criteria.
3. **FLAGs** for buy_target, buy_stop, calib_gap and new_buy_share outside the 2.5th–97.5th band. A FLAG
   points to a data or implementation problem (or broken calibration). It is investigated, but does not
   stop the calls on its own.
4. **Integrity, checked at every review:**
   - a stored sheet for every NSE session since the first call (at most 2 misses, each explained);
   - for at least 99% of BUY entries, the settled plan outcome agrees with the live replay (`src/calls/live.py`).
5. **A PASS means "consistent with testing", not "proven edge".**

Before any review is settled, list stability can already be checked: new_buy_share for v2 should stay
within 6.5–11.2% (60-day band). v1, scored alongside as the comparison, should stay within 17.7–25.3%.

## What a year can and cannot show

In testing, buy_excess was negative in **about a third of all windows, even 250 call days long**. A recipe
that works exactly as tested will therefore look like it is losing for months at a time. The reasons:

- 60-session plans overlap heavily, so a year of daily sheets holds only about four independent bets;
- market swings dominate short windows. Over 60 call days the target-hit rate alone ranged from 10% to 60%.

So:

- A **FAIL** is strong evidence that something is wrong. Testing produced a result that bad less than 2.5% of the time.
- A **PASS** is weak evidence of anything. Claiming an edge needs either several years of calls or more
  independent bets (a broader universe, or shorter horizons that settle more often).
- The testing period (2019–2026) was mostly a rising market for Indian mid-caps. In a long bear market,
  live results can fall outside these bands for reasons the bands never saw. The review reports the Nifty 500
  over the same dates so that can be judged.
