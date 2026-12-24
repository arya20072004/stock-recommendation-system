import './common.css'

/**
 * Shown on the legacy Nifty 50 pages. The 10-day BUY/HOLD/SELL classifier stopped making
 * predictions on 28 Nov 2026; what these pages show is its archived record.
 * (A plain <a>, not a router Link: importing the router here made Rollup move router code
 * out of the entry chunk into a shared lazy chunk.)
 */
export function RetiredModelNotice() {
  return (
    <aside className="retired-notice" role="note">
      <p>
        <strong>Retired model, archived record.</strong> This Nifty 50 10-day model stopped making new predictions
        on 28 Nov 2026. Its live calls were right 27.8% of the time, worse than guessing.
        Use <a href="/calls">Calls</a> for current BUY / HOLD / SELL calls.
      </p>
    </aside>
  )
}
