import { useMemo, useState } from 'react'
import { Card } from '../common/Card'
import { EmptyState } from '../common/EmptyState'
import { formatNumber, formatPeriod, formatStatementCrore } from '../../utils/marketFormat'

const VIEWS = [
  { key: 'quarterly', label: 'Quarterly results', kind: 'quarter' },
  { key: 'annual', label: 'Annual P&L', kind: 'year' },
  { key: 'balance', label: 'Balance sheet', kind: 'year' },
  { key: 'cashflow', label: 'Cash flow', kind: 'year' },
]

const ratio = (a, b) => (a != null && b ? a / b : null)

/** Row definitions: value rows read the statement; derived rows compute from it. */
const ROWS = {
  income: [
    { key: 'revenue', label: 'Revenue', strong: true },
    { key: 'revenue_growth', label: 'Revenue growth (YoY)', derived: 'growth', of: 'revenue', pct: true },
    { key: 'ebitda', label: 'EBITDA' },
    { key: 'operating_income', label: 'Operating profit' },
    { key: 'operating_margin', label: 'Operating margin', derived: (r, i) => ratio(r.operating_income?.[i], r.revenue?.[i]), pct: true },
    { key: 'interest_expense', label: 'Interest' },
    { key: 'pretax_income', label: 'Profit before tax' },
    { key: 'net_income', label: 'Net profit', strong: true, signed: true },
    { key: 'profit_growth', label: 'Net profit growth (YoY)', derived: 'growth', of: 'net_income', pct: true },
    { key: 'net_margin', label: 'Net margin', derived: (r, i) => ratio(r.net_income?.[i], r.revenue?.[i]), pct: true },
    { key: 'eps', label: 'EPS (₹)', rupees: true },
  ],
  balance: [
    { key: 'total_assets', label: 'Total assets', strong: true },
    { key: 'current_assets', label: 'Current assets' },
    { key: 'cash', label: 'Cash & equivalents' },
    { key: 'total_liabilities', label: 'Total liabilities' },
    { key: 'current_liabilities', label: 'Current liabilities' },
    { key: 'total_debt', label: 'Total debt' },
    { key: 'net_debt', label: 'Net debt' },
    { key: 'equity', label: "Shareholders' equity", strong: true },
    { key: 'de', label: 'Debt / equity', derived: (r, i) => ratio(r.total_debt?.[i], r.equity?.[i]), times: true },
    { key: 'cr', label: 'Current ratio', derived: (r, i) => ratio(r.current_assets?.[i], r.current_liabilities?.[i]), times: true },
  ],
  cashflow: [
    { key: 'operating_cf', label: 'Cash from operations', strong: true, signed: true },
    { key: 'investing_cf', label: 'Cash from investing', signed: true },
    { key: 'financing_cf', label: 'Cash from financing', signed: true },
    { key: 'capex', label: 'Capital expenditure', signed: true },
    { key: 'free_cf', label: 'Free cash flow', strong: true, signed: true },
    { key: 'dividends_paid', label: 'Dividends paid', signed: true },
  ],
}

/** Index of the period one year before `i` (same quarter last year, or the previous year). */
function yearAgoIndex(periods, i) {
  const [y, m] = periods[i].split('-').map(Number)
  return periods.findIndex(p => { const [py, pm] = p.split('-').map(Number); return py === y - 1 && pm === m })
}

function buildTable(statement, rows) {
  const { periods = [], rows: values = {} } = statement ?? {}
  const out = []
  for (const row of rows) {
    let cells
    if (row.derived === 'growth') {
      cells = periods.map((_, i) => {
        const j = yearAgoIndex(periods, i)
        const now = values[row.of]?.[i]
        const then = j >= 0 ? values[row.of]?.[j] : null
        return now != null && then ? (now - then) / Math.abs(then) : null
      })
    } else if (typeof row.derived === 'function') {
      cells = periods.map((_, i) => row.derived(values, i))
    } else {
      cells = values[row.key]
      if (!cells) continue
    }
    if (cells.every(v => v == null)) continue
    out.push({ ...row, cells })
  }
  return { periods, rows: out }
}

function formatCell(row, value) {
  if (value == null) return '—'
  if (row.pct) return `${row.derived === 'growth' && value > 0 ? '+' : ''}${(value * 100).toFixed(1)}%`
  if (row.times) return `${formatNumber(value, 2)}×`
  if (row.rupees) return formatNumber(value, 2)
  return formatStatementCrore(value)
}

/** Grouped bars: revenue and net profit per period (SVG, no chart library). */
function ResultBars({ periods, revenue, profit, kind }) {
  const values = [...(revenue ?? []), ...(profit ?? [])].filter(v => v != null)
  if (!values.length) return null
  const max = Math.max(...values, 0)
  const min = Math.min(...values, 0)
  const span = max - min || 1
  const height = 120
  const zero = (max / span) * height
  const groupW = 100 / periods.length
  const barH = (v) => (Math.abs(v) / span) * height
  return (
    <figure className="result-bars">
      <svg viewBox={`0 0 100 ${height + 18}`} preserveAspectRatio="none" role="img"
        aria-label="Revenue and net profit by period">
        <line x1="0" x2="100" y1={zero} y2={zero} className="result-bars__axis" />
        {periods.map((p, i) => {
          const x = i * groupW + groupW * 0.2
          const w = groupW * 0.28
          const r = revenue?.[i]
          const n = profit?.[i]
          return (
            <g key={p}>
              {r != null && (
                <rect x={x} width={w} y={r >= 0 ? zero - barH(r) : zero} height={barH(r)} className="result-bars__revenue">
                  <title>{`${formatPeriod(p, kind)} revenue: ₹${formatStatementCrore(r)} Cr`}</title>
                </rect>
              )}
              {n != null && (
                <rect x={x + w + groupW * 0.04} width={w} y={n >= 0 ? zero - barH(n) : zero} height={barH(n)} className={n >= 0 ? 'result-bars__profit' : 'result-bars__loss'}>
                  <title>{`${formatPeriod(p, kind)} net profit: ₹${formatStatementCrore(n)} Cr`}</title>
                </rect>
              )}
            </g>
          )
        })}
      </svg>
      <div className="result-bars__labels" style={{ gridTemplateColumns: `repeat(${periods.length}, 1fr)` }}>
        {periods.map(p => <span key={p}>{formatPeriod(p, kind)}</span>)}
      </div>
      <figcaption><i className="key key--revenue" />Revenue <i className="key key--profit" />Net profit</figcaption>
    </figure>
  )
}

export function FinancialsTab({ fundamentals, isLoading }) {
  const [view, setView] = useState('quarterly')
  const active = VIEWS.find(v => v.key === view)
  const table = useMemo(() => {
    if (!fundamentals) return null
    const rows = view === 'balance' ? ROWS.balance : view === 'cashflow' ? ROWS.cashflow : ROWS.income
    return buildTable(fundamentals[view], rows)
  }, [fundamentals, view])

  if (isLoading) return <Card><p className="tab-note">Loading financials…</p></Card>
  if (!fundamentals) {
    return <EmptyState title="No financials yet" description="Financial statements for this stock have not been downloaded yet. They refresh every night." />
  }

  const statement = fundamentals[view] ?? {}
  const fetched = fundamentals.fetched_at ? new Date(fundamentals.fetched_at).toLocaleDateString('en-IN', { day: 'numeric', month: 'short', year: 'numeric' }) : '—'

  return (
    <div className="financials">
      <div className="financials__head">
        <div className="segmented" role="tablist" aria-label="Statement">
          {VIEWS.map(v => (
            <button key={v.key} type="button" role="tab" aria-selected={view === v.key} onClick={() => setView(v.key)}>{v.label}</button>
          ))}
        </div>
        <span className="tab-note">Figures in ₹ crore unless stated · consolidated where available</span>
      </div>

      {(view === 'quarterly' || view === 'annual') && table?.periods.length > 0 && (
        <Card className="financials__chart">
          <ResultBars periods={statement.periods} revenue={statement.rows?.revenue} profit={statement.rows?.net_income} kind={active.kind} />
        </Card>
      )}

      {table?.periods.length ? (
        <Card className="financials__table-card">
          <div className="table-scroll">
            <table className="fin-table">
              <thead>
                <tr>
                  <th scope="col">{active.label}</th>
                  {table.periods.map(p => <th key={p} scope="col" className="num">{formatPeriod(p, active.kind)}</th>)}
                </tr>
              </thead>
              <tbody>
                {table.rows.map(row => (
                  <tr key={row.key} className={`${row.strong ? 'is-strong' : ''} ${row.derived ? 'is-derived' : ''}`.trim()}>
                    <th scope="row">{row.label}</th>
                    {row.cells.map((v, i) => (
                      <td key={table.periods[i]} className={`num mono ${(row.signed || row.derived === 'growth') && v < 0 ? 'text-down' : ''}`.trim()}>
                        {formatCell(row, v)}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      ) : (
        <EmptyState title="Not reported" description={`Yahoo Finance has no ${active.label.toLowerCase()} for this company.`} />
      )}

      <p className="tab-note">
        Source: Yahoo Finance, updated {fetched}. Some periods can be missing; check the company&apos;s filings on NSE before
        acting on a single number. Margins and growth are calculated here from the reported figures.
        {view === 'quarterly' && ' Year-on-year growth needs the same quarter a year earlier, so the oldest quarters show —.'}
      </p>
    </div>
  )
}
