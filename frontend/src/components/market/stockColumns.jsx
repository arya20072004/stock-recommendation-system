import { ArrowDown, ArrowUp } from 'lucide-react'
import { CallBadge } from '../calls/CallParts'
import { formatChance, formatPct } from '../../utils/callFormat'
import { formatCrore, formatNumber, formatRatioPct } from '../../utils/marketFormat'
import { daysFromToday, formatDay } from '../../utils/newsFormat'
import { Pct } from './Pct'
import { Sparkline } from './Sparkline'
import { StockLink } from './StockLink'

const CALL_SORT = { BUY: 3, HOLD: 2, SELL: 1 }
const num = (key) => (row) => row[key]
const money = (v) => (v == null ? '—' : formatNumber(v, v >= 1000 ? 1 : 2))

/**
 * Every column a stock table can show, built from the snapshot row (one object per stock).
 * `value` is what sorting uses (null/undefined always sorts last); `desc` sorts high-to-low first.
 */
export const STOCK_COLUMNS = {
  stock: {
    label: 'Stock', sticky: true, value: (r) => r.symbol, desc: false,
    render: (r) => <StockLink row={r} />,
  },
  sector: { label: 'Sector', value: (r) => r.sector, desc: false, render: (r) => <span className="cell-muted">{r.sector ?? '—'}</span> },
  call: {
    label: 'Call', title: 'Investor call for the next session (BUY / HOLD / SELL-AVOID)',
    value: (r) => (r.call ? CALL_SORT[r.call] * 1000 - (r.call_rank ?? 999) : null),
    render: (r) => (r.call ? <CallBadge call={r.call} /> : <span className="cell-muted">No call</span>),
  },
  call_rank: { label: 'Rank', title: 'Rank among the ~500 stocks with a call (1 = strongest)', align: 'right', desc: false,
    value: num('call_rank'), render: (r) => <span className="mono">{r.call_rank ?? '—'}</span> },
  p_target: { label: 'Target first', title: 'Modelled chance the BUY target is reached before the stop-loss', align: 'right',
    value: num('p_target'), render: (r) => <span className="mono">{r.call === 'BUY' ? formatChance(r.p_target) : '—'}</span> },
  stop: { label: 'Stop-loss', align: 'right', value: (r) => (r.stop && r.close ? r.stop / r.close - 1 : null),
    render: (r) => (r.stop ? <span className="level-cell"><span className="mono">{money(r.stop)}</span><Pct value={r.stop / r.close - 1} /></span> : <span className="cell-muted">—</span>) },
  target: { label: 'Target', align: 'right', value: (r) => (r.target && r.close ? r.target / r.close - 1 : null),
    render: (r) => (r.target ? <span className="level-cell"><span className="mono">{money(r.target)}</span><Pct value={r.target / r.close - 1} /></span> : <span className="cell-muted">—</span>) },
  close: { label: 'Price', title: 'Last NSE close (₹)', align: 'right', value: num('close'), render: (r) => <span className="mono">{money(r.close)}</span> },
  chg_pct: { label: 'Day', title: 'Change on the last session', align: 'right', value: num('chg_pct'), render: (r) => <Pct value={r.chg_pct} digits={2} /> },
  spark: { label: '6 months', value: num('r6m'), render: (r) => <Sparkline spark={r.spark} width={72} label={`Six months: ${formatPct(r.r6m)}`} /> },
  r1w: { label: '1W', align: 'right', value: num('r1w'), render: (r) => <Pct value={r.r1w} /> },
  r1m: { label: '1M', align: 'right', value: num('r1m'), render: (r) => <Pct value={r.r1m} /> },
  r3m: { label: '3M', align: 'right', value: num('r3m'), render: (r) => <Pct value={r.r3m} /> },
  r6m: { label: '6M', align: 'right', value: num('r6m'), render: (r) => <Pct value={r.r6m} /> },
  r1y: { label: '1Y', align: 'right', value: num('r1y'), render: (r) => <Pct value={r.r1y} /> },
  ytd: { label: 'YTD', align: 'right', value: num('ytd'), render: (r) => <Pct value={r.ytd} /> },
  from_hi52: { label: 'From 52W high', align: 'right', value: num('from_hi52'), render: (r) => <Pct value={r.from_hi52} /> },
  mcap_cr: { label: 'Market cap', align: 'right', value: num('mcap_cr'), render: (r) => <span className="mono">{formatCrore(r.mcap_cr)}</span> },
  pe: { label: 'P/E', align: 'right', desc: false, value: (r) => (r.pe > 0 ? r.pe : null), render: (r) => <span className="mono">{r.pe > 0 ? formatNumber(r.pe, 1) : '—'}</span> },
  pb: { label: 'P/B', align: 'right', desc: false, value: (r) => (r.pb > 0 ? r.pb : null), render: (r) => <span className="mono">{r.pb > 0 ? formatNumber(r.pb, 1) : '—'}</span> },
  roe: { label: 'ROE', title: 'Return on equity', align: 'right', value: num('roe'), render: (r) => <span className="mono">{formatRatioPct(r.roe)}</span> },
  div_yield: { label: 'Div. yield', align: 'right', value: num('div_yield'), render: (r) => <span className="mono">{formatRatioPct(r.div_yield, 2)}</span> },
  de: { label: 'Debt/Equity', align: 'right', desc: false, value: num('de'), render: (r) => <span className="mono">{r.de == null ? '—' : formatNumber(r.de, 2)}</span> },
  rsi14: { label: 'RSI 14', title: 'Relative strength index (14 sessions): above 70 stretched, below 30 oversold', align: 'right',
    value: num('rsi14'), render: (r) => <span className={`mono ${r.rsi14 >= 70 || r.rsi14 <= 30 ? 'cell-strong' : ''}`}>{r.rsi14 == null ? '—' : Math.round(r.rsi14)}</span> },
  atr_pct: { label: 'Daily range', title: 'Average true range (14 sessions) as a share of price: how much it usually moves in a day', align: 'right',
    desc: false, value: num('atr_pct'), render: (r) => <span className="mono">{formatRatioPct(r.atr_pct)}</span> },
  vol_x20: { label: 'Volume ×', title: 'Last session volume vs the 20-session average', align: 'right', value: num('vol_x20'),
    render: (r) => <span className={`mono ${r.vol_x20 >= 2 ? 'cell-strong' : ''}`}>{r.vol_x20 == null ? '—' : `${formatNumber(r.vol_x20, 1)}×`}</span> },
  turnover_cr: { label: 'Turnover', title: 'Average daily traded value, last 20 sessions', align: 'right', value: num('turnover_cr'),
    render: (r) => <span className="mono">{formatCrore(r.turnover_cr)}</span> },
  deliv: { label: 'Delivery', title: 'Share of traded quantity taken for delivery (last session)', align: 'right', value: num('deliv'),
    render: (r) => <span className="mono">{formatRatioPct(r.deliv, 0)}</span> },
  res_date: { label: 'Results', title: 'Next results: announced to NSE, or ≈ an estimate from the last results date',
    desc: false, value: (r) => (r.res_date && daysFromToday(r.res_date) >= 0 ? r.res_date : null), render: (r) => <ResultsCell row={r} /> },
  trend: { label: 'Trend', title: 'Price vs its 50- and 200-day averages', value: (r) => (r.above50 ? 1 : 0) + (r.above200 ? 2 : 0),
    render: (r) => <TrendCell row={r} /> },
}

function ResultsCell({ row }) {
  const days = daysFromToday(row.res_date)
  if (!row.res_date || days < 0) return <span className="cell-muted">—</span>
  return (
    <span className={`results-cell ${!row.res_est && days <= 7 ? 'cell-strong' : ''}`.trim()}
      title={row.res_est ? 'Estimate' : `Announced to NSE: ${days === 0 ? 'today' : `in ${days} day${days === 1 ? '' : 's'}`}`}>
      {row.res_est ? '≈ ' : ''}{formatDay(row.res_date, { weekday: false })}
    </span>
  )
}

function TrendCell({ row }) {
  if (row.above50 == null && row.above200 == null) return <span className="cell-muted">—</span>
  const mark = (on, label) => {
    const Icon = on ? ArrowUp : ArrowDown
    return (
      <span className={`trend-pill ${on ? 'trend-pill--on' : ''}`} title={`${on ? 'Above' : 'Below'} its ${label}-day average`}>
        <Icon size={11} strokeWidth={2.5} aria-hidden="true" />{label}<span className="sr-only">{on ? ' above' : ' below'}</span>
      </span>
    )
  }
  return <span className="trend-cell">{mark(row.above50, '50')}{mark(row.above200, '200')}</span>
}

/** Named column sets for the screener's views. */
export const COLUMN_SETS = {
  overview: { label: 'Overview', columns: ['stock', 'call', 'close', 'chg_pct', 'spark', 'r1m', 'mcap_cr', 'pe'] },
  calls: { label: 'Calls', columns: ['stock', 'call', 'call_rank', 'close', 'stop', 'target', 'p_target', 'res_date', 'chg_pct'] },
  returns: { label: 'Returns', columns: ['stock', 'call', 'close', 'chg_pct', 'r1w', 'r1m', 'r3m', 'r6m', 'r1y', 'ytd'] },
  technicals: { label: 'Technicals', columns: ['stock', 'call', 'close', 'rsi14', 'trend', 'from_hi52', 'atr_pct', 'vol_x20', 'deliv', 'turnover_cr'] },
  fundamentals: { label: 'Fundamentals', columns: ['stock', 'call', 'close', 'mcap_cr', 'pe', 'pb', 'roe', 'div_yield', 'de', 'sector'] },
}
