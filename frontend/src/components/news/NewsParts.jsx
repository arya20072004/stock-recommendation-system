import { ArrowDownRight, ArrowUpRight, BriefcaseBusiness, Star } from 'lucide-react'
import { Link } from 'react-router-dom'
import { EVENTS } from '../../utils/newsFormat'
import { formatRelativeTime } from '../../utils/marketFormat'
import './news.css'

/** "Results", "Order win"... with the event's icon. */
export function EventTag({ event, short = true }) {
  const meta = EVENTS[event]
  if (!meta) return null
  const Icon = meta.icon
  return (
    <span className="event-tag" title={meta.label}>
      <Icon size={12} strokeWidth={2.25} aria-hidden="true" />
      {short ? meta.short ?? meta.label : meta.label}
    </span>
  )
}

const CALL_ICON = { BUY: ArrowUpRight, SELL: ArrowDownRight }

/**
 * A stock named in an article: symbol, today's BUY / SELL call (HOLD shows nothing) and whether
 * the user holds or watches it. Links to the stock page.
 */
export function SymbolChip({ symbol, row, held = false, watched = false, onNavigate }) {
  const call = row?.call
  const CallIcon = CALL_ICON[call]
  const parts = [row?.name ?? symbol, call && `${call === 'SELL' ? 'SELL / AVOID' : call} call`, held && 'you hold it', !held && watched && 'on your watchlist']
  return (
    <Link to={`/stocks/${encodeURIComponent(symbol)}`} onClick={onNavigate}
      className={`symbol-chip ${held ? 'symbol-chip--held' : ''} ${call ? `symbol-chip--${call.toLowerCase()}` : ''}`.trim()}
      title={parts.filter(Boolean).join(' · ')}>
      {held && <BriefcaseBusiness size={11} strokeWidth={2.5} aria-hidden="true" />}
      {!held && watched && <Star size={11} strokeWidth={2.5} aria-hidden="true" />}
      <span>{symbol}</span>
      {CallIcon && <CallIcon className="symbol-chip__call" size={12} strokeWidth={2.75} aria-hidden="true" />}
      <span className="sr-only">{parts.slice(1).filter(Boolean).join(', ')}</span>
    </Link>
  )
}

/** "Mint · 3h ago" */
export function SourceTime({ source, at, extra }) {
  return (
    <span className="source-time">
      <span className="source-time__source">{source}</span>
      {at && <time dateTime={at} title={new Date(at).toLocaleString('en-IN')}>{formatRelativeTime(at)}</time>}
      {extra}
    </span>
  )
}
