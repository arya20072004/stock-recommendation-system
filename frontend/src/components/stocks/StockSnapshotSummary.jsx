import { ArrowDownRight, ArrowUpRight, Minus } from 'lucide-react'
import { Card } from '../common/Card'
import { CallBadge } from '../calls/CallParts'
import { formatMarketNumber } from '../../utils/formatters'
import { formatDate, formatPct } from '../../utils/callFormat'
import { formatCrore } from '../../utils/marketFormat'
import './stock-snapshot.css'

const dirClass = (v) => (v > 0 ? 'text-up' : v < 0 ? 'text-down' : 'text-flat')

/** Header for any stock on the site, built from the nightly market snapshot row. */
export function StockSnapshotHeader({ row }) {
  const Move = row.chg_pct > 0 ? ArrowUpRight : row.chg_pct < 0 ? ArrowDownRight : Minus
  return (
    <header className="snapshot-header">
      <div className="snapshot-header__identity">
        <p className="eyebrow">{row.sector}{row.n500 ? ' · Nifty 500' : ''}{row.fo ? ' · F&O' : ''}</p>
        <h1>{row.name} <span className="snapshot-header__symbol">NSE: {row.symbol}</span></h1>
      </div>
      <div className="snapshot-header__quote">
        <span className="snapshot-header__price mono">{row.close != null ? `₹${formatMarketNumber(row.close)}` : '—'}</span>
        <span className={`snapshot-header__change ${dirClass(row.chg_pct)}`}>
          <Move size={16} aria-hidden="true" />
          <span className="mono">{row.chg != null ? formatMarketNumber(row.chg) : '—'} ({formatPct(row.chg_pct, 2)})</span>
        </span>
        <span className="snapshot-header__date">NSE close {formatDate(row.date)}{row.stale ? ' · not traded recently' : ''}</span>
        {row.call && <CallBadge call={row.call} />}
      </div>
    </header>
  )
}

function Stat({ label, children, tone }) {
  return (
    <div className="snapshot-stat">
      <dt>{label}</dt>
      <dd className={`mono ${tone ?? ''}`.trim()}>{children}</dd>
    </div>
  )
}

/** Key numbers a trader or investor checks first: range, returns, liquidity, trend, valuation. */
export function StockKeyStats({ row }) {
  const range = row.hi52 && row.lo52 ? (row.close - row.lo52) / (row.hi52 - row.lo52) : null
  return (
    <Card className="snapshot-stats">
      <div className="snapshot-range" aria-label="52-week range">
        <span className="mono">{formatMarketNumber(row.lo52)}</span>
        <span className="snapshot-range__track">
          {range != null && <span className="snapshot-range__marker" style={{ left: `${Math.min(100, Math.max(0, range * 100))}%` }} />}
        </span>
        <span className="mono">{formatMarketNumber(row.hi52)}</span>
        <span className="snapshot-range__label">52-week range · {formatPct(row.from_hi52)} from high</span>
      </div>
      <dl className="snapshot-stats__grid">
        <Stat label="1 week" tone={dirClass(row.r1w)}>{formatPct(row.r1w)}</Stat>
        <Stat label="1 month" tone={dirClass(row.r1m)}>{formatPct(row.r1m)}</Stat>
        <Stat label="3 months" tone={dirClass(row.r3m)}>{formatPct(row.r3m)}</Stat>
        <Stat label="1 year" tone={dirClass(row.r1y)}>{formatPct(row.r1y)}</Stat>
        <Stat label="Market cap">{formatCrore(row.mcap_cr)}</Stat>
        <Stat label="P/E">{row.pe != null ? row.pe.toFixed(1) : '—'}</Stat>
        <Stat label="P/B">{row.pb != null ? row.pb.toFixed(2) : '—'}</Stat>
        <Stat label="ROE">{formatPct(row.roe, 1, false)}</Stat>
        <Stat label="Avg turnover (20d)">{row.turnover_cr != null ? `₹${formatMarketNumber(row.turnover_cr)} Cr` : '—'}</Stat>
        <Stat label="Delivery (20d avg)">{formatPct(row.deliv20, 0, false)}</Stat>
        <Stat label="RSI (14)">{row.rsi14 ?? '—'}</Stat>
        <Stat label="vs 200-day average">{row.above200 == null ? '—' : row.above200 ? 'Above' : 'Below'}</Stat>
      </dl>
    </Card>
  )
}
