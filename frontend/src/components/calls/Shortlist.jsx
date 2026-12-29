import { Link } from 'react-router-dom'
import { ArrowRight } from 'lucide-react'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { useShortlist, useSizing } from '../../hooks/useShortlist'
import { formatCurrency } from '../../utils/formatters'
import { formatDate, formatPct } from '../../utils/callFormat'
import './shortlist.css'

/**
 * Up to five BUYs without red flags, one per sector, recorded each night. `date` is the call sheet on screen.
 * With `onSelect` a pick is chosen on this page (Calls); without it, it opens the stock page (home).
 */
export function Shortlist({ date, onSelect }) {
  const { data } = useShortlist(onSelect ? date : undefined)
  const sizing = useSizing()
  if (!data?.meta?.available || data.meta.call_date !== date) return null
  const { meta, data: picks } = data
  const sizes = sizing.data?.meta?.call_date === date ? sizing.data.data : {}
  return (
    <Card className="panel shortlist" aria-labelledby="shortlist-heading">
      <div className="panel-head">
        <div>
          <h2 id="shortlist-heading">{picks.length ? `${picks.length} stock${picks.length === 1 ? '' : 's'} worth looking at` : 'No stock passed every check'}{!onSelect && ' today'}</h2>
          <p>For {formatDate(date)}. The best-ranked BUYs with no red flags found, one per sector. This selection is new and has no measured results yet.</p>
        </div>
        {!onSelect && <Link to="/calls" className="section-link">All {meta.buys} BUYs<ArrowRight size={14} aria-hidden="true" /></Link>}
      </div>
      {picks.length > 0 && (
        <ul className="shortlist__items">
          {picks.map(p => (
            <li key={p.symbol}>
              {onSelect
                ? <button type="button" onClick={() => onSelect(p.symbol)}><Pick pick={p} size={sizes[p.symbol]} /></button>
                : <Link to={`/stocks/${encodeURIComponent(p.symbol)}`}><Pick pick={p} size={sizes[p.symbol]} /></Link>}
            </li>
          ))}
        </ul>
      )}
      <details className="shortlist__details">
        <summary>Why not the other {meta.buys - picks.length} BUYs?</summary>
        <ul>{meta.left_out.map(x => <li key={x.reason}><strong>{x.count}</strong> {x.text.charAt(0).toLowerCase() + x.text.slice(1)}</li>)}</ul>
      </details>
    </Card>
  )
}

function Pick({ pick: p, size }) {
  return (
    <>
      <span className="shortlist__name"><strong>{p.symbol}</strong>{p.status_now === 'caution' && <Badge tone="warning">Now flagged</Badge>}</span>
      <span className="shortlist__sector">{p.sector}</span>
      <span className="mono">{formatCurrency(p.ref_price)}</span>
      <span className="shortlist__plan">Stop-loss {formatPct(-p.stop_pct)} · target {formatPct(p.target_pct)}</span>
      {size && <span className="shortlist__plan">{size.shares ? `Up to ${size.shares.toLocaleString('en-IN')} share${size.shares === 1 ? '' : 's'} · ${formatCurrency(size.amount)}` : 'One share is over your limits'}</span>}
    </>
  )
}
