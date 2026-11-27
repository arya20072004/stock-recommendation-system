import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { Card } from '../common/Card'
import { fetchCallSheet } from '../../api/calls'
import { CallBadge, LevelValue } from '../calls/CallParts'
import { formatChance, formatDate } from '../../utils/callFormat'
import { formatCurrency } from '../../utils/formatters'
import '../calls/calls.css'

/** Top BUY calls from the latest Investor call sheet. Renders nothing if calls are unavailable. */
export function InvestorCallsPreview({ limit = 5 }) {
  const [sheet, setSheet] = useState(null)

  useEffect(() => {
    fetchCallSheet().then(setSheet).catch(() => setSheet(null))
  }, [])

  if (!sheet?.meta?.available) return null
  const buys = sheet.data.filter(r => r.call === 'BUY').slice(0, limit)
  const { counts, call_date: callDate } = sheet.meta

  return (
    <section aria-labelledby="investor-calls-heading" className="dashboard-section">
      <div className="section-heading">
        <div>
          <h2 id="investor-calls-heading">Top Investor BUYs</h2>
          <p>For {formatDate(callDate)} · {counts.BUY} BUY · {counts.HOLD} HOLD · {counts.SELL} SELL / AVOID · about 3-month plans</p>
        </div>
        <Link to="/calls" className="section-link">All calls</Link>
      </div>
      <Card className="investor-preview">
        <ul className="investor-preview__list">
          {buys.map(r => (
            <li key={r.symbol}>
              <Link to={`/calls?call=BUY`} className="investor-preview__stock">
                <strong>{r.symbol}</strong><span>{r.sector}</span>
              </Link>
              <span className="mono">{formatCurrency(r.ref_price)}</span>
              <LevelValue price={r.stop_price} pct={-r.stop_pct} tone="negative" />
              <LevelValue price={r.target_price} pct={r.target_pct} tone="positive" />
              <span className="investor-preview__chance">Target first <strong className="mono">{formatChance(r.p_target)}</strong></span>
              <CallBadge call={r.call} />
            </li>
          ))}
        </ul>
      </Card>
    </section>
  )
}
