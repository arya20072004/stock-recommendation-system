# Red-flag checks (`flags_v1`)

Facts shown beside each call that a careful buyer would want to know. They never change a call, its spec,
`calls.db` or the forward review. Rules frozen on 28 Dec 2026, before the first review was recorded (rules hash
`bbf8218382f10227`, pinned in `tests/test_flags.py`). A changed rule is a new rule set with its own record.

The thresholds are judgement, not fitted to returns, and were not backtested: Yahoo fundamentals have no
point-in-time history. Whether the flags mean anything is measured forward only.

## Checks

| Check | Fires when | Data | Applies to |
|---|---|---|---|
| Loss-making | Latest quarter's net profit is below 0 | Yahoo, quarterly | All |
| Profit falling | Net profit is down more than 30% on the year-ago quarter | Yahoo, quarterly | All |
| Margin falling | Operating margin is down more than 5 points on the year-ago quarter | Yahoo, quarterly | Non-financial |
| Weak interest cover | Operating profit / interest is below 1.5 | Yahoo, annual | Non-financial |
| Heavy debt | Net debt / EBITDA is above 4, or there is net debt and no positive EBITDA | Yahoo, annual | Non-financial |
| Cash burn | Operating cash flow is below 0 | Yahoo, annual | Non-financial |
| Promoter pledging | More pledges than releases in 90 sessions, or any invocation | NSE SAST Reg. 31 | All |

- **Financial companies** (Yahoo sector "Financial Services") skip the four non-financial checks, and the page says
  asset quality is not checked.
- **Exceptions:** TVSMOTOR, M&M, ASHOKLEY, BAJAJ-AUTO, GRASIM and LT skip interest cover, debt and cash flow because
  their accounts include a lender. INDIGO skips the debt check because of aircraft leases.
- **Pledging** covers new disclosures only. Shares pledged earlier are not checked.

## States

- **flag**, **ok**, **unknown** or **not_applicable**, each with the date and source of its data.
- Missing data is `unknown`, never `ok`. So is a latest quarter over 200 days old, an annual statement over 550 days
  old, a pledge download over 7 days old, or a missing year-ago quarter (neighbouring quarters are never compared).
- A stock is **Caution** if any flag fires, otherwise **Not reviewed**. Number checks alone cannot give a clear result:
  that needs the news review, which is not built yet.

## Record

`saved_experiments/flags/flags.db` (append-only, not committed). Every stock on the published sheet is checked, not only
BUYs, so there is a comparison group.
- `reviews` gets a new row only when a stock's result changes.
- `sheet_reviews` links each call to the review that stood beside it that night, and is never rewritten.
- Only the latest sheet can be reviewed. There is no backfill, because today's data says nothing honest about an older call.
