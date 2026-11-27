import { Link } from 'react-router-dom'
import { AlertTriangle } from 'lucide-react'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { LevelValue } from './CallParts'
import { formatDate, formatPct } from '../../utils/callFormat'
import { formatCurrency } from '../../utils/formatters'
import './advice-card.css'

export const ACTION_TONES = {
  'HOLD': 'positive',
  'HOLD (RENEW PLAN)': 'positive',
  'BOOK PROFIT': 'positive',
  'CONSIDER SELLING': 'warning',
  "SELL (TIME'S UP)": 'negative',
  'EXIT': 'negative',
}

/** The advisor's action as a badge (EXIT, BOOK PROFIT, HOLD...). */
export function ActionBadge({ action, className = '' }) {
  return <Badge tone={ACTION_TONES[action] ?? 'neutral'} className={className}>{action}</Badge>
}

export function AdviceCard({ advice: a, stale, children }) {
  const used = Math.min(a.sessions_used, 60)
  const protect = a.profile === 'protect'
  return (
    <Card className={`advice-card ${stale ? 'advice-card--stale' : ''}`}>
      <div className="advice-card__head">
        <div>
          <span className="advice-card__symbol">{a.symbol}</span>
          <span className="advice-card__sub">Bought {formatDate(a.buy_date)} at {formatCurrency(a.buy_price)}</span>
        </div>
        <ActionBadge action={a.action} className="advice-card__action" />
      </div>

      <p className="advice-card__why">{a.why}</p>

      <div className="advice-metrics">
        <div><span>Price now</span><strong className="mono">{formatCurrency(a.last_price)}</strong><small>{formatDate(a.last_date)}</small></div>
        <div><span>Gain / loss</span>
          <strong className={`mono ${a.pnl >= 0 ? 'metric-positive' : 'metric-negative'}`}>{formatPct(a.pnl)}</strong>
          <small>{a.r_progress >= 0 ? '+' : ''}{a.r_progress}× the stop distance</small></div>
        <div><span>Stop-loss</span>
          {protect ? <LevelValue price={a.stop} pct={-a.stop_pct} tone="negative" /> : <strong>None (Patient)</strong>}
          {!protect && <small>Protect plan would use {formatCurrency(a.stop)}</small>}</div>
        <div><span>Target</span>
          {protect ? <LevelValue price={a.target} pct={a.target_pct} tone="positive" /> : <strong>None (Patient)</strong>}</div>
        <div><span>Review by</span><strong className="mono">{formatDate(a.review_date)}</strong>
          <small>{a.sessions_left ? `${a.sessions_left} trading sessions left` : 'Holding period over'}</small></div>
        {a.entry_adjusted !== a.buy_price && (
          <div><span>Your price, adjusted</span><strong className="mono">{formatCurrency(a.entry_adjusted)}</strong><small>after split / bonus</small></div>
        )}
      </div>

      <div className="advice-progress" aria-label={`${used} of 60 sessions used`}>
        <div className="advice-progress__track"><span style={{ width: `${(used / 60) * 100}%` }} /></div>
        <span className="advice-progress__label">{used} of 60 sessions</span>
      </div>

      <div className="advice-card__model">
        <span className="section-label">Model today</span>
        <p>{a.model_view}</p>
        <Link to={`/stocks/${encodeURIComponent(a.symbol)}`} className="section-link">Open {a.symbol}: chart, call &amp; news</Link>
      </div>

      {a.warnings?.length > 0 && (
        <ul className="advice-warnings">
          {a.warnings.map(w => <li key={w}><AlertTriangle size={16} aria-hidden="true" />{w}</li>)}
        </ul>
      )}

      {children}
      <p className="advice-card__evidence">{a.profile_evidence} Not investment advice.</p>
    </Card>
  )
}
