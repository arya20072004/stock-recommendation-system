import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { useShortlist, useSizing } from '../../hooks/useShortlist'
import { formatCurrency } from '../../utils/formatters'
import { formatPct } from '../../utils/callFormat'
import './shortlist.css'

/**
 * Up to five BUYs without red flags, one per sector, recorded each night. `rows` are the sheet's stocks by symbol
 * (for the plan and today's flag status); `date` is the sheet on screen.
 */
export function Shortlist({ date, rows, onSelect }) {
  const { data } = useShortlist(date)
  const sizing = useSizing()
  if (!data?.meta?.available || data.meta.call_date !== date) return null
  const { meta } = data
  const sizes = sizing.data?.meta?.call_date === date ? sizing.data.data : {}
  return (
    <Card className="panel shortlist" aria-labelledby="shortlist-heading">
      <div className="panel-head">
        <div>
          <h2 id="shortlist-heading">{data.data.length === 1 ? '1 stock' : `${data.data.length} stocks`} worth looking at</h2>
          <p>The best-ranked BUYs with no red flags found, one per sector. This selection is new and has no measured results yet.</p>
        </div>
      </div>
      {data.data.length === 0 ? <p className="shortlist__empty">No BUY passed every check for this day.</p> : (
        <ul className="shortlist__items">
          {data.data.map(({ symbol, sector }) => {
            const row = rows.get(symbol)
            const size = sizes[symbol]
            return (
              <li key={symbol}>
                <button type="button" onClick={() => onSelect(symbol)}>
                  <span className="shortlist__name"><strong>{symbol}</strong>{row?.flags?.status === 'caution' && <Badge tone="warning">Now flagged</Badge>}</span>
                  <span className="shortlist__sector">{sector}</span>
                  {row && <span className="mono">{formatCurrency(row.ref_price)}</span>}
                  {row && <span className="shortlist__plan">Stop-loss {formatPct(-row.stop_pct)} · target {formatPct(row.target_pct)}</span>}
                  {size && <span className="shortlist__plan">{size.shares ? `Up to ${size.shares.toLocaleString('en-IN')} share${size.shares === 1 ? '' : 's'} · ${formatCurrency(size.amount)}` : 'One share is over your limits'}</span>}
                </button>
              </li>
            )
          })}
        </ul>
      )}
      <details className="shortlist__details">
        <summary>Why not the other {meta.buys - data.data.length} BUYs?</summary>
        <ul>{meta.left_out.map(x => <li key={x.reason}><strong>{x.count}</strong> {x.text.charAt(0).toLowerCase() + x.text.slice(1)}</li>)}</ul>
      </details>
    </Card>
  )
}
