import { ShieldQuestion, TriangleAlert } from 'lucide-react'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { useStockFlags } from '../../hooks/useFlags'
import { formatDate } from '../../utils/callFormat'
import './red-flags.css'

const STATE_TEXT = { flag: 'Flag', ok: 'No flag', unknown: 'Unknown', not_applicable: 'Not checked' }

/** List cell. A stock without a flag is "Not reviewed", never "clean": its news has not been read. */
export function FlagBadge({ flags }) {
  if (!flags) return <span className="cell-muted">—</span>
  if (flags.status === 'caution') {
    return <Badge tone="warning" title={flags.flags.join(', ')}><TriangleAlert size={12} aria-hidden="true" />Caution</Badge>
  }
  const missing = flags.counts.unknown ? ` ${flags.counts.unknown} check(s) had no data.` : ''
  return <span className="cell-muted" title={`Numbers checked, news not reviewed.${missing}`}>Not reviewed</span>
}

/** One stock's red-flag checks, stored nightly. Facts shown next to the call, not part of it. */
export function RedFlagCard({ symbol, date }) {
  const { data, isError } = useStockFlags(symbol, date)
  if (isError) return <Card className="red-flags"><p className="red-flags__note">Red-flag checks could not be loaded.</p></Card>
  if (!data) return null
  const { findings, status, counts, checked_at: checkedAt } = data.data
  const flagged = findings.filter(f => f.state === 'flag')
  const caution = status === 'caution'
  const nothingChecked = counts.flag + counts.ok === 0
  const Icon = caution ? TriangleAlert : ShieldQuestion
  return (
    <Card className={`red-flags ${caution ? 'red-flags--caution' : ''}`.trim()}>
      <h3 className="red-flags__title">
        <Icon size={15} aria-hidden="true" />
        {caution ? `Caution: ${flagged.map(f => f.title.toLowerCase()).join(', ')}`
          : nothingChecked ? 'Not reviewed' : 'Numbers checked, news not reviewed'}
      </h3>
      {caution ? (
        <ul className="red-flags__reasons">
          {flagged.map(f => <li key={f.check}>{f.text}</li>)}
        </ul>
      ) : (
        <p className="red-flags__summary">
          {nothingChecked ? 'None of the checks had usable data.' : 'No flag in the numbers we could check. This does not mean the stock is safe.'}
        </p>
      )}
      <details className="red-flags__details">
        <summary>
          All {findings.length} checks{counts.unknown > 0 && ` · ${counts.unknown} unknown`}
        </summary>
        <ul>
          {findings.map(f => (
            <li key={f.check}>
              <span className="red-flags__check"><strong>{f.title}</strong>
                <span className={`red-flags__state red-flags__state--${f.state}`}>{STATE_TEXT[f.state]}</span></span>
              <span>{f.text}</span>
              {f.data_date && <span className="red-flags__source">{f.source} · data of {formatDate(f.data_date)}</span>}
            </li>
          ))}
        </ul>
      </details>
      <p className="red-flags__note">
        Not part of the call. {caution && 'News not reviewed. '}Checked {formatDate(checkedAt.slice(0, 10))}. We have not yet
        measured whether these flags predict returns.
      </p>
    </Card>
  )
}
