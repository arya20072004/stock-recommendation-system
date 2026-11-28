import { ArrowDownRight, ArrowUpRight, Minus } from 'lucide-react'
import { Badge } from '../common/Badge'
import { formatCurrency } from '../../utils/formatters'
import { CALL_TONES, callLabel, formatChance, formatDate, formatPct } from '../../utils/callFormat'
import './calls.css'

const CALL_ICONS = { BUY: ArrowUpRight, HOLD: Minus, SELL: ArrowDownRight }

/** BUY / HOLD / SELL-AVOID with an arrow, so the call is readable without relying on colour. */
export function CallBadge({ call, className = '' }) {
  if (!call) return <Badge tone="neutral" className={className}>NO CALL</Badge>
  const Icon = CALL_ICONS[call]
  return (
    <Badge tone={CALL_TONES[call] ?? 'neutral'} className={`badge--signal ${className}`.trim()}>
      {Icon && <Icon size={13} strokeWidth={2.5} aria-hidden="true" />}
      {callLabel(call)}
    </Badge>
  )
}

/** A price with its distance from the reference, e.g. "₹2,069.71  −9.1%". */
export function LevelValue({ price, pct, tone, stacked = false }) {
  return (
    <span className={`level-value level-value--${tone} ${stacked ? 'level-value--stacked' : ''}`.trim()}>
      <span className="mono">{formatCurrency(price)}</span>
      <span className="level-value__pct mono">{formatPct(pct)}</span>
    </span>
  )
}

/** Reasons as a compact list; `limit` keeps tables readable (the rest stay in the tooltip). */
export function ReasonList({ reasons, limit, tone = 'neutral', empty = '—' }) {
  if (!reasons || reasons.length === 0) return <span className="text-muted">{empty}</span>
  const shown = limit ? reasons.slice(0, limit) : reasons
  return (
    <ul className={`reason-list reason-list--${tone}`} title={reasons.join('\n')}>
      {shown.map(r => <li key={r}>{r}</li>)}
      {limit && reasons.length > limit && <li className="reason-list__more">+{reasons.length - limit} more</li>}
    </ul>
  )
}

/** Probability split of the three ways a 60-session plan can end. */
export function OutcomeBar({ pTarget, pTimeout, pStop }) {
  const parts = [
    { key: 'target', value: pTarget, label: 'Target first' },
    { key: 'timeout', value: pTimeout, label: 'Neither (review date)' },
    { key: 'stop', value: pStop, label: 'Stop-loss first' },
  ]
  return (
    <div className="outcome-bar">
      <div className="outcome-bar__track" role="img"
        aria-label={parts.map(p => `${p.label} ${formatChance(p.value)}`).join(', ')}>
        {parts.map(p => <span key={p.key} className={`outcome-bar__seg outcome-bar__seg--${p.key}`}
          style={{ width: `${Math.max((p.value || 0) * 100, 0)}%` }} />)}
      </div>
      <div className="outcome-bar__legend">
        {parts.map(p => (
          <span key={p.key}><i className={`outcome-dot outcome-dot--${p.key}`} aria-hidden="true" />{p.label} <strong className="mono">{formatChance(p.value)}</strong></span>
        ))}
      </div>
    </div>
  )
}

/**
 * How long a BUY or SELL has been on the list (calls keep their call while they stay
 * inside a wider band, so most BUYs carry over from earlier sheets). Nothing for HOLD.
 */
export function CallSince({ call, short = false }) {
  if (!call?.call_since || (call.call !== 'BUY' && call.call !== 'SELL')) return null
  if (call.call_since === call.call_date) {
    return <Badge tone="accent" title={`New ${callLabel(call.call)} on this call sheet`}>New</Badge>
  }
  if (short) return null
  return <span className="call-since text-muted">{callLabel(call.call)} since {formatDate(call.call_since)}</span>
}
