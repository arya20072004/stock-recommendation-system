import { useMemo, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { Badge } from '../common/Badge'
import { Button } from '../common/Button'
import { Card } from '../common/Card'
import { DataTable } from '../common/DataTable'
import { Select } from '../common/Select'
import { Pct } from '../market/Pct'
import { useOpenCalls } from '../../hooks/useCalls'
import { formatDate, formatPct } from '../../utils/callFormat'
import { formatNumber } from '../../utils/marketFormat'
import './calls.css'

const STATUS = {
  WAITING: { label: 'Enters next open', tone: 'neutral' },
  OPEN: { label: 'Open', tone: 'info' },
  TARGET: { label: 'Target hit', tone: 'positive' },
  STOP: { label: 'Stopped', tone: 'negative' },
  DONE: { label: 'Window over', tone: 'neutral' },
  NO_DATA: { label: 'No price', tone: 'warning' },
}
const FILTERS = [
  { value: 'ALL', label: 'All entries' },
  { value: 'OPEN', label: 'Open' },
  { value: 'TARGET', label: 'Target hit' },
  { value: 'STOP', label: 'Stopped' },
  { value: 'WAITING', label: 'Entering next' },
]
const SPECS = [
  { value: '', label: 'Published calls (with buffer)' },
  { value: 'investor_v1', label: 'Comparison: v1 (no buffer)' },
]
const PAGE = 30
const price = (v) => (v == null ? '—' : formatNumber(v, v >= 1000 ? 1 : 2))

const columns = [
  { key: 'call_date', header: 'Entered', render: (v) => <span className="mono open-calls__date">{formatDate(v)}</span> },
  { key: 'symbol', header: 'Stock', render: (v, r) => (
    <span className="open-calls__stock">
      <Link to={`/stocks/${encodeURIComponent(v)}`} className="stock-link__symbol">{v}</Link>
      <span className="text-muted">{r.call_now === 'BUY' ? 'still BUY' : r.call_now ? `now ${r.call_now}` : 'left the list'}</span>
    </span>
  ) },
  { key: 'return', header: 'Result', align: 'right', render: (v) => <Pct value={v} /> },
  { key: 'benchmark_return', header: 'vs Nifty 500', align: 'right',
    render: (v, r) => <Pct value={v == null || r.return == null ? null : r.return - v} /> },
  { key: 'status', header: 'Status', render: (v, r) => (
    <span className="open-calls__status">
      <Badge tone={STATUS[v]?.tone ?? 'neutral'}>{STATUS[v]?.label ?? v}</Badge>
      {r.exit_date && <span className="text-muted">{formatDate(r.exit_date)}</span>}
    </span>
  ) },
  { key: 'entry_price', header: 'Entry', align: 'right', render: (v) => <span className="mono">{price(v)}</span> },
  { key: 'last_close', header: 'Now / exit', align: 'right',
    render: (v, r) => <span className="mono">{price(r.exit_price ?? v)}</span> },
  { key: 'to_target', header: 'To target', align: 'right', render: (v) => <Pct value={v} /> },
  { key: 'to_stop', header: 'To stop', align: 'right', render: (v) => <Pct value={v} /> },
  { key: 'sessions_used', header: 'Sessions', align: 'right',
    render: (v) => <span className="mono text-muted">{v == null ? '—' : `${v}/60`}</span> },
]

function Tile({ label, value, sub }) {
  return (
    <div className="stat-tile">
      <span className="stat-tile__label">{label}</span>
      <span className="stat-tile__value mono">{value}</span>
      {sub && <span className="stat-tile__sub">{sub}</span>}
    </div>
  )
}

/**
 * Live view of open calls: every new BUY, followed with the tested plan (entry at the
 * call day's open, ATR stop and target) and marked to the latest close. Graded calls
 * move to the track record after their 60-session window.
 */
export function OpenCalls() {
  const [params, setParams] = useSearchParams()
  const spec = SPECS.some(o => o.value === params.get('open')) ? params.get('open') : ''
  const setSpec = (value) => setParams(prev => {
    const next = new URLSearchParams(prev)
    if (value) next.set('open', value)
    else next.delete('open')
    return next
  }, { replace: true })
  const [filter, setFilter] = useState('ALL')
  const [showAll, setShowAll] = useState(false)
  const query = useOpenCalls(spec)
  const rows = useMemo(() => query.data?.data ?? [], [query.data])
  const meta = query.data?.meta
  const s = meta?.summary
  const shown = filter === 'ALL' ? rows : rows.filter(r => r.status === filter)
  const visible = showAll ? shown : shown.slice(0, PAGE)
  const traded = s ? s.entries - s.waiting - (s.no_data ?? 0) : 0

  return (
    <section aria-labelledby="open-calls-heading" className="open-calls">
      <div className="section-heading">
        <div>
          <h2 id="open-calls-heading">Open calls</h2>
          <p>
            Every new BUY, followed as if bought at the next open with its stop-loss and target, until the
            60-session window ends. Marked to the close of {meta?.as_of ? formatDate(meta.as_of) : 'the latest session'};
            before costs. Results only become a track record once the window is over.
          </p>
        </div>
        <Select label="Which calls" value={spec} onChange={v => { setSpec(v); setShowAll(false) }} options={SPECS} />
      </div>

      {query.isError && <Card><p className="calls-record-empty">Couldn&apos;t load the open calls: {query.error.message}</p></Card>}
      {s && s.entries === 0 && <Card><p className="calls-record-empty">No BUY entries yet.</p></Card>}
      {s && s.entries > 0 && (
        <>
          <div className="stat-tiles">
            <Tile label="Entries tracked" value={s.entries}
              sub={`${s.entry_days} call day${s.entry_days === 1 ? '' : 's'}${s.waiting ? ` · ${s.waiting} enter at the next open` : ''}`} />
            <Tile label="Open · target · stopped" value={`${s.open} · ${s.target_hit} · ${s.stop_hit}`}
              sub={s.window_over ? `${s.window_over} window over` : 'Stop-loss and target as tested'} />
            <Tile label="Average result" value={traded ? formatPct(s.mean_return) : '—'}
              sub={traded ? `median ${formatPct(s.median_return)} · ${Math.round(s.share_up * 100)}% up` : 'Prices after the first session'} />
            <Tile label={`vs ${meta.benchmark}`} value={s.mean_excess == null ? '—' : formatPct(s.mean_excess)}
              sub={s.mean_benchmark == null ? 'Same dates as each entry' : `index ${formatPct(s.mean_benchmark)} over the same dates`} />
          </div>
          {traded > 0 && traded < 100 && (
            <p className="calls-footnote">
              Early days: {traded} entr{traded === 1 ? 'y' : 'ies'} over a few sessions say little either way.
              {meta.evidence?.mean_net != null && <> In testing the average BUY made {formatPct(meta.evidence.mean_net)} over its
                whole plan after costs, and {Math.round(meta.evidence.stop_rate * 100)}% of trades were stopped out.</>}
            </p>
          )}
          <Card className="open-calls__table">
            <div className="open-calls__filters" role="group" aria-label="Filter open calls by status">
              {FILTERS.map(f => (
                <Button key={f.value} variant={filter === f.value ? 'secondary' : 'ghost'} onClick={() => { setFilter(f.value); setShowAll(false) }}>
                  {f.label}
                </Button>
              ))}
            </div>
            {visible.length ? (
              <DataTable keyField="key" data={visible.map(r => ({ ...r, key: `${r.call_date}-${r.symbol}` }))} columns={columns} />
            ) : <p className="calls-record-empty">No entries with this status.</p>}
            {shown.length > visible.length && (
              <Button variant="ghost" onClick={() => setShowAll(true)}>Show all {shown.length}</Button>
            )}
          </Card>
          <p className="calls-footnote">
            Levels here are set from the entry open, as in testing, so they can differ slightly from the call sheet
            (set from the previous close). Within a day the stop-loss is assumed to be hit before the target; a gap
            through a level fills at the open.
          </p>
        </>
      )}
    </section>
  )
}
