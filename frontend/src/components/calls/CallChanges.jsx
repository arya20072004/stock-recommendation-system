import { Link } from 'react-router-dom'
import { ArrowRight } from 'lucide-react'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { formatDate } from '../../utils/callFormat'
import '../market/market.css'
import './calls.css'

const CHANGE_GROUPS = [
  { kind: 'new_buy', label: 'New BUY calls', tone: 'positive' },
  { kind: 'dropped_buy', label: 'No longer BUY', tone: 'warning' },
  { kind: 'new_sell', label: 'New SELL / AVOID', tone: 'negative' },
  { kind: 'left_sell', label: 'Out of SELL / AVOID', tone: 'neutral' },
]

/** "What changed since the previous call sheet": the part of the sheet a returning reader needs first. */
export function CallChanges({ changes, onSelect, limitPerGroup }) {
  if (!changes?.meta?.available) return null
  const groups = CHANGE_GROUPS.map(g => ({ ...g, items: changes.data.filter(r => r.kind === g.kind) })).filter(g => g.items.length)
  if (!groups.length) {
    return <p className="calls-changes__none">No call changed since {formatDate(changes.meta.prev_date)}.</p>
  }
  return (
    <Card className="calls-changes" aria-labelledby="calls-changes-heading">
      <h2 id="calls-changes-heading" className="calls-changes__title">
        Changes since the {formatDate(changes.meta.prev_date)} calls
      </h2>
      <div className="calls-changes__groups">
        {groups.map(g => {
          const shown = limitPerGroup ? g.items.slice(0, limitPerGroup) : g.items
          return (
            <div key={g.kind} className="calls-changes__group">
              <h3><Badge tone={g.tone}>{g.items.length}</Badge>{g.label}</h3>
              <ul>
                {shown.map(r => (
                  <li key={r.symbol}>
                    {onSelect && r.call ? (
                      <button type="button" className="chip" onClick={() => onSelect(r.symbol, r.call)}
                        title={`${r.prev_call ?? '—'} → ${r.call ?? '—'}`}>{r.symbol}</button>
                    ) : (
                      <Link className="chip" to={`/stocks/${encodeURIComponent(r.symbol)}`} title={`${r.prev_call ?? '—'} → ${r.call ?? '—'}`}>{r.symbol}</Link>
                    )}
                  </li>
                ))}
                {shown.length < g.items.length && (
                  <li><Link className="chip chip--more" to={`/calls?call=${g.kind.includes('sell') ? 'SELL' : g.kind === 'new_buy' ? 'BUY' : 'HOLD'}`}>
                    +{g.items.length - shown.length} more<ArrowRight size={12} aria-hidden="true" /></Link></li>
                )}
              </ul>
            </div>
          )
        })}
      </div>
    </Card>
  )
}
