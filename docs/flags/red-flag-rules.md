# Red-flag checks (`flags_v1` numbers, `news_v1` news)

Facts shown beside each call that a careful buyer would want to know. They never change a call, its spec,
`calls.db` or the forward review. Rules frozen on 28 Dec 2026, before the first review was recorded (rules hash
`bbf8218382f10227`, pinned in `tests/test_flags.py`). A changed rule is a new rule set with its own record.

The thresholds are judgement, not fitted to returns, and were not backtested: Yahoo fundamentals have no
point-in-time history. Whether the flags mean anything is measured forward only.

## Number checks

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
- **Caution:** any number flag or verified news flag.
- **No red flags found:** nothing fired, every news article was read, and the profit, debt and cash-flow checks had data
  (or do not suit the company). It does not mean the stock is safe.
- **Not reviewed:** everything else, including a stock with no news in the last 30 days.

## News review (BUYs only)

A language model (Groq, `openai/gpt-oss-120b`, medium effort) reads the headline and publisher summary of every article
tagged to the stock in the last 30 days. We store no full text, so trouble mentioned only in the body is missed. Prompt,
model and answer format are frozen together (news hash `a0722795ba60e347`).

| Flag | Meaning |
|---|---|
| Fraud or regulator action | Raid, probe, charge, ban or large penalty involving the company, its promoters or senior managers |
| Auditor or accounts | Auditor resigns, qualified opinion, restatement, irregularities |
| Default or credit downgrade | Missed payment, insolvency, credit rating cut (a broker's downgrade does not count) |
| Sudden leadership change | Unplanned exit of the CEO, CFO, MD or chair, or a control fight |
| Business shock | Shutdown, accident, cyberattack, lost contract or licence, recall, adverse drug or food regulator finding |

Code, not the model, decides what is shown:
- The exact quote must be in that article. Otherwise the flag is dropped and logged, the article is asked about once more
  on a later run, and the stock is not called reviewed.
- A number in the model's sentence that is not in the article replaces the sentence with a fixed one.
- An article the model says is about another company gives no flag.
- Each article is sent once per stock and remembered. A flag leaves when its article is 30 days old.
- The run stays under Groq's free daily limits. If it stops early, fails or has no key, the unread stocks stay "Not
  reviewed" and the calls and number checks are unaffected.
- If no article newer than 3 days exists, the collector is assumed broken and nothing is marked reviewed.

What the quote check does not prove: that the model judged the article correctly, or noticed everything. On the
development set (30 articles, `news_dev_set.json`, one labeller) the frozen prompt got 26 right, with 1 missed and 3
false alarms. The prompt was tuned on that set, so this is not an accuracy figure. A proper test needs fresh articles and
two independent labellers.

## Record

`saved_experiments/flags/flags.db` (append-only, not committed). Every stock on the published sheet is checked, not only
BUYs, so there is a comparison group.
- `reviews` gets a new row only when a stock's result changes.
- `sheet_reviews` links each call to the review that stood beside it that night, and is never rewritten.
- `llm_runs`, `article_reviews` and `sheet_news` hold every request, raw answer, dropped claim and the news result beside
  each call. A later run the same night adds a row and keeps the old one.
- Only the latest sheet can be reviewed. There is no backfill, because today's data says nothing honest about an older call.

## First live run (28 Dec 2026, call sheet of 29 Dec)

71 of 72 BUYs were covered in 66 requests and 157,102 tokens: 20 Caution, 34 No red flags found, 18 Not reviewed. The
news review raised 14 flags on 11 stocks. On one reader's check, two are wrong and stay in the record as they were made:
- DCBBANK "Default": its gold-loan customers were behind on payments, not the bank.
- KOTAKBANK "Sudden leadership change": the news was two appointments.

Three are debatable (CIPLA is only considering a plant closure, DRREDDY's legal flag is a patent case, TVSMOTOR's is a
family property dispute). A keyword search of the unflagged articles found one clear miss: the IATA probe of INDIGO's CEO.
