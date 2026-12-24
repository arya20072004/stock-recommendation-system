import { useState } from 'react'
import { ExternalLink } from 'lucide-react'
import { Card } from '../common/Card'
import { StockKeyStats } from '../stocks/StockSnapshotSummary'
import { formatCrore, formatNumber, formatRatioPct } from '../../utils/marketFormat'
import { formatPct } from '../../utils/callFormat'

const crore = (rupees) => (rupees == null ? null : rupees / 1e7)
const times = (v, d = 1) => (v == null ? '—' : `${formatNumber(v, d)}`)

function RatioGroup({ title, items }) {
  const shown = items.filter(([, value]) => value !== '—')
  if (!shown.length) return null
  return (
    <section className="ratio-group">
      <h3>{title}</h3>
      <dl>
        {shown.map(([label, value, hint]) => (
          <div key={label} title={hint}>
            <dt>{label}</dt>
            <dd className="mono">{value}</dd>
          </div>
        ))}
      </dl>
    </section>
  )
}

function About({ profile, row }) {
  const [open, setOpen] = useState(false)
  const summary = profile?.summary
  if (!summary && !profile?.website) return null
  const long = summary && summary.length > 420
  const website = profile?.website?.startsWith('http') ? profile.website : profile?.website ? `https://${profile.website}` : null
  return (
    <Card className="about-card">
      <h3>About {profile?.name || row.name}</h3>
      {summary && <p>{open || !long ? summary : `${summary.slice(0, 420).replace(/\s+\S*$/, '')}…`}</p>}
      {long && <button type="button" className="link-button" onClick={() => setOpen(o => !o)}>{open ? 'Show less' : 'Show more'}</button>}
      <dl className="about-card__facts">
        <div><dt>NSE industry</dt><dd>{row.sector}</dd></div>
        {profile?.industry && <div><dt>Business</dt><dd>{profile.industry}</dd></div>}
        {profile?.employees && <div><dt>Employees</dt><dd className="mono">{formatNumber(profile.employees, 0)}</dd></div>}
        {profile?.city && <div><dt>Headquarters</dt><dd>{profile.city}</dd></div>}
        {website && <div><dt>Website</dt><dd><a href={website} target="_blank" rel="noopener noreferrer" className="text-link">{profile.website.replace(/^https?:\/\/(www\.)?/, '')} <ExternalLink size={12} aria-hidden="true" /></a></dd></div>}
      </dl>
    </Card>
  )
}

export function OverviewTab({ row, fundamentals }) {
  const s = fundamentals?.stats ?? {}
  return (
    <div className="overview-tab">
      <div className="overview-tab__col">
        <StockKeyStats row={row} />
        <About profile={fundamentals?.profile} row={row} />
      </div>
      {fundamentals && (
        <Card className="ratios-card">
          <RatioGroup title="Valuation" items={[
            ['Market cap', formatCrore(crore(s.market_cap))],
            ['Enterprise value', formatCrore(crore(s.enterprise_value))],
            ['P/E (trailing)', times(s.pe), 'Price divided by the last 12 months of earnings per share'],
            ['P/E (forward)', times(s.forward_pe), "Price divided by analysts' expected earnings"],
            ['Price / book', times(s.pb, 2)],
            ['Price / sales', times(s.ps, 2)],
            ['EV / EBITDA', times(s.ev_ebitda)],
            ['Dividend yield', formatRatioPct(s.dividend_yield, 2)],
          ]} />
          <RatioGroup title="Profitability" items={[
            ['Return on equity', formatRatioPct(s.roe)],
            ['Return on assets', formatRatioPct(s.roa)],
            ['Gross margin', formatRatioPct(s.gross_margin)],
            ['Operating margin', formatRatioPct(s.operating_margin)],
            ['Net margin', formatRatioPct(s.net_margin)],
          ]} />
          <RatioGroup title="Growth (latest quarter, year on year)" items={[
            ['Revenue growth', formatPct(s.revenue_growth)],
            ['Earnings growth', formatPct(s.earnings_growth)],
          ]} />
          <RatioGroup title="Balance sheet" items={[
            ['Debt / equity', times(s.debt_to_equity, 2)],
            ['Current ratio', times(s.current_ratio, 2)],
            ['Total debt', formatCrore(crore(s.total_debt))],
            ['Total cash', formatCrore(crore(s.total_cash))],
            ['Free cash flow (TTM)', formatCrore(crore(s.free_cash_flow_ttm))],
          ]} />
          <RatioGroup title="Per share & ownership" items={[
            ['EPS (TTM)', s.eps_ttm == null ? '—' : `₹${formatNumber(s.eps_ttm)}`],
            ['Book value / share', s.book_value == null ? '—' : `₹${formatNumber(s.book_value)}`],
            ['Payout ratio', formatRatioPct(s.payout_ratio)],
            ['Beta', times(s.beta, 2), 'How much the stock has moved relative to the market'],
            ['Held by insiders', formatRatioPct(s.insiders_pct), 'Promoters and other insiders (Yahoo Finance estimate)'],
            ['Held by institutions', formatRatioPct(s.institutions_pct)],
          ]} />
        </Card>
      )}
    </div>
  )
}
