# Shortlist (`shortlist_v1`) and position sizing

## Shortlist

Up to five BUYs to look at first. Rules frozen on 29 Dec 2026, before the first list was recorded (rules hash pinned in
`tests/test_shortlist.py`). A changed rule is a new rule set with its own record.

1. Take the latest `investor_v2` BUYs in rank order.
2. Keep only those with "No red flags found". Caution and Not reviewed are left out.
3. Leave out stocks whose sector is not known: spread cannot be checked.
4. Take the best-ranked stock of each sector until there are five. If fewer qualify, the list is shorter.

**It is untested.** The walk-forward evidence and the forward review (`investor_v2`) judge the whole BUY list, not these
five. One-per-sector and the red-flag filter are judgement. The site says the selection has no measured results.

`saved_experiments/shortlist/shortlist.db` keeps every list with the verdict on every BUY. A list can only be written
before 09:15 IST on its call date, so each one is a forward record. A rerun the same night may add a newer list (for
example after a flag is found); once the market opens the list for that day is fixed, and the site marks a pick that is
flagged later. Results can be read later by joining the picks to the call outcomes in `calls.db`, against the BUYs that
were left out. The picks repeat from night to night and overlap in time, so they are far fewer independent
observations than the row count suggests.

## Position sizing

`src/sizing/calc.py`, from the user's capital and the most they would lose on one trade (1% unless changed, 0.1% to 5%):

    shares = the smaller of  capital x risk % / (call price - stop-loss)
                             capital x 20% / call price          rounded down

- 20% is a fixed ceiling per stock, because a very close stop-loss would otherwise allow a huge position.
- Charges, taxes and existing holdings are not counted. There is no limit on total risk across several trades.
- The real loss can be larger. AGIIL on 23 to 28 Dec 2026 traded at one price a day at its lower limit: a stop-loss
  order could have found no buyer.
- Capital is stored per account in `accounts.db`, never logged, and can be removed from the same form.
