import { useMemo, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { BriefcaseBusiness, LineChart } from 'lucide-react'
import { Badge } from '../components/common/Badge'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { DataTable } from '../components/common/DataTable'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { LoadingState } from '../components/common/LoadingState'
import { SearchInput } from '../components/common/SearchInput'
import { Select } from '../components/common/Select'
import { PageHeader } from '../components/layout/PageHeader'
import { InvestorCallCard } from '../components/calls/InvestorCallCard'
import { CallChanges } from '../components/calls/CallChanges'
import { OpenCalls } from '../components/calls/OpenCalls'
import { CallBadge, CallSince, ReasonList } from '../components/calls/CallParts'
import { FlagBadge, RedFlagCard } from '../components/calls/RedFlags'
import { Shortlist } from '../components/calls/Shortlist'
import { SizeCard } from '../components/calls/SizeCard'
import { StockTable } from '../components/market/StockTable'
import { STOCK_COLUMNS } from '../components/market/stockColumns'
import { Pct } from '../components/market/Pct'
import { useCallChanges, useCallSheet, useTrackRecord } from '../hooks/useCalls'
import { useFlagSheet } from '../hooks/useFlags'
import { useMarketSnapshot } from '../hooks/useMarket'
import { useHoldingsBySymbol } from '../hooks/usePositions'
import { callLabel, formatChance, formatDate, formatPct } from '../utils/callFormat'
import { formatNumber } from '../utils/marketFormat'
import '../components/market/market.css'
import './trade-calls.css'

const CALL_FILTERS = ['BUY', 'SELL', 'HOLD', 'ALL']
const PAGE = 50
const price = (v) => (v == null ? '—' : formatNumber(v, v >= 1000 ? 1 : 2))

/** Columns specific to a call sheet (the plan is anchored on the call's reference price). */
const CALL_COLUMNS = {
  rank: { key: 'rank', label: '#', title: 'Rank among the stocks with a call (1 = strongest)', align: 'right', desc: false,
    value: (r) => r.rank, render: (r) => <span className="mono text-muted">{r.rank}</span> },
  stock: { ...STOCK_COLUMNS.stock, key: 'stock', render: (r) => <CallStockCell row={r} /> },
  call: { key: 'call', label: 'Call', value: (r) => r.call, render: (r) => <CallBadge call={r.call} /> },
  ref: { key: 'ref', label: 'Call price', title: 'Close the call is based on', align: 'right', value: (r) => r.ref_price,
    render: (r) => <span className="mono">{price(r.ref_price)}</span> },
  now: { key: 'now', label: 'Since call', title: 'Latest close vs the call price', align: 'right',
    value: (r) => (r.close && r.ref_price ? r.close / r.ref_price - 1 : null),
    render: (r) => (r.close && r.ref_price && r.date > r.data_through ? <Pct value={r.close / r.ref_price - 1} /> : <span className="cell-muted">—</span>) },
  stop: { key: 'stop', label: 'Stop-loss', align: 'right', value: (r) => r.stop_pct,
    render: (r) => <span className="level-cell"><span className="mono">{price(r.stop_price)}</span><Pct value={-r.stop_pct} /></span> },
  target: { key: 'target', label: 'Target', align: 'right', value: (r) => r.target_pct,
    render: (r) => <span className="level-cell"><span className="mono">{price(r.target_price)}</span><Pct value={r.target_pct} /></span> },
  p_target: { key: 'p_target', label: 'Target first', title: 'Modelled chance the target is reached before the stop-loss', align: 'right',
    value: (r) => r.p_target, render: (r) => <span className="mono">{formatChance(r.p_target)}</span> },
  flags: { key: 'flags', label: 'Red flags', title: 'Checks on profit, debt, cash flow, promoter pledges and recent news. Not part of the call.',
    value: (r) => (r.flags ? r.flags.flags.length : null), render: (r) => <FlagBadge flags={r.flags} /> },
  reasons: { key: 'reasons', label: 'Main reasons', render: (r) => (r.call === 'SELL'
    ? <ReasonList reasons={r.reasons_against} limit={2} tone="negative" />
    : <ReasonList reasons={r.reasons_for} limit={2} tone="positive" />) },
}

function CallStockCell({ row }) {
  return (
    <span className="call-stock-cell">
      <Link to={`/stocks/${encodeURIComponent(row.symbol)}`} className="stock-link">
        <span className="stock-link__symbol">{row.symbol}</span>
        <span className="stock-link__name">{row.name || row.sector}</span>
      </Link>
      <CallSince call={row} short />
      {row.held && <Badge tone="info" title="You hold this stock (My Positions)">Held</Badge>}
    </span>
  )
}

export function TradeCalls() {
  const [params, setParams] = useSearchParams()
  const callFilter = CALL_FILTERS.includes(params.get('call')) ? params.get('call') : 'BUY'
  const date = params.get('date') || ''
  const sheetQuery = useCallSheet(date)
  const changes = useCallChanges(date)
  const record = useTrackRecord()
  const flagSheet = useFlagSheet(date)
  const snapshot = useMarketSnapshot()
  const holdings = useHoldingsBySymbol()
  const [search, setSearch] = useState('')
  const [sector, setSector] = useState('ALL')
  const [nifty500Only, setNifty500Only] = useState(false)
  const [limit, setLimit] = useState(PAGE)
  const [selected, setSelected] = useState(null)
  const [sort, setSort] = useState(null)

  const sheet = sheetQuery.data
  const setParam = (key, value) => {
    const next = new URLSearchParams(params)
    if (value) next.set(key, value)
    else next.delete(key)
    setParams(next, { replace: true })
    setLimit(PAGE)
    setSelected(null)
    setSort(null)
  }

  // One row per stock: the stored call plus today's market data for it.
  const rows = useMemo(() => {
    if (!sheet?.data) return []
    const bySymbol = snapshot.data?.bySymbol
    return sheet.data.map(c => {
      const m = bySymbol?.get(c.symbol)
      return { ...(m ?? {}), ...c, name: m?.name, close: m?.close, date: m?.date, held: holdings.has(c.symbol),
        flags: flagSheet.data?.meta?.call_date === c.call_date ? flagSheet.data.data[c.symbol] : undefined }
    })
  }, [sheet, snapshot.data, holdings, flagSheet.data])

  const bySymbol = useMemo(() => new Map(rows.map(r => [r.symbol, r])), [rows])

  const filtered = useMemo(() => {
    let out = rows
    if (callFilter !== 'ALL') out = out.filter(r => r.call === callFilter)
    if (sector !== 'ALL') out = out.filter(r => r.sector === sector)
    if (nifty500Only) out = out.filter(r => r.in_nifty500)
    const q = search.trim().toLowerCase()
    if (q) out = out.filter(r => r.symbol.toLowerCase().includes(q) || (r.name || '').toLowerCase().includes(q))
    // SELL view: weakest first.
    if (callFilter === 'SELL' && !sort) out = [...out].sort((a, b) => b.rank - a.rank)
    return out
  }, [rows, callFilter, sector, nifty500Only, search, sort])

  const header = (
    <PageHeader
      title="Calls"
      description="BUY / HOLD / SELL calls for the 500 most-traded NSE stocks, for a holding period of about 3 months. Every BUY comes with a stop-loss, a target and a review date."
      actions={sheet?.meta?.available && (
        <>
          <a className="calls-jump" href="#open-calls-heading">How open calls are doing ↓</a>
          <Badge tone="neutral">For {formatDate(sheet.meta.call_date)}</Badge>
          <Badge tone={sheet.meta.latest ? 'positive' : 'warning'}>
            {sheet.meta.latest ? 'Latest' : 'Earlier call sheet'} · prices of {formatDate(sheet.meta.data_through)}
          </Badge>
        </>
      )}
    />
  )

  if (sheetQuery.isLoading) return <div className="calls-workspace">{header}<LoadingState label="Loading calls..." /></div>
  if (sheetQuery.isError) return <div className="calls-workspace">{header}<ErrorState title="Calls unavailable" description={sheetQuery.error.message} /></div>
  if (!sheet?.meta?.available) {
    return (
      <div className="calls-workspace">{header}
        <EmptyState title="No calls yet" description={sheet?.meta?.message || 'Calls are generated every trading evening.'} />
      </div>
    )
  }

  const { meta } = sheet
  const spec = meta.spec
  const ev = spec.evidence
  const text = callFilter !== 'ALL' ? spec.call_text[callFilter] : null
  // "Since call" only means something once a session after the call's data is in.
  const hasNewer = rows.some(r => r.date && r.date > r.data_through)
  const since = hasNewer ? [CALL_COLUMNS.now] : [{ ...STOCK_COLUMNS.chg_pct, key: 'chg_pct', label: 'Day' }]
  const columns = callFilter === 'BUY'
    ? [CALL_COLUMNS.rank, CALL_COLUMNS.stock, CALL_COLUMNS.ref, CALL_COLUMNS.stop, CALL_COLUMNS.target, CALL_COLUMNS.p_target, CALL_COLUMNS.flags,
      ...since, { ...STOCK_COLUMNS.res_date, key: 'res_date' }, { ...STOCK_COLUMNS.spark, key: 'spark' }]
    : [CALL_COLUMNS.rank, CALL_COLUMNS.stock, CALL_COLUMNS.call, CALL_COLUMNS.ref, ...since,
      { ...STOCK_COLUMNS.r1m, key: 'r1m' }, CALL_COLUMNS.reasons]
  const active = (selected && rows.find(r => r.symbol === selected)) || filtered[0]

  const select = (symbol) => {
    setSelected(symbol)
    if (window.matchMedia('(max-width: 1279px)').matches) {
      setTimeout(() => document.getElementById('calls-detail')?.scrollIntoView({ behavior: 'smooth', block: 'start' }), 0)
    }
  }

  return (
    <div className="calls-workspace">
      {header}

      <div className="calls-filters">
        <div className="calls-filters__calls" role="group" aria-label="Filter by call">
          {CALL_FILTERS.map(f => (
            <Button key={f} variant={callFilter === f ? 'primary' : 'ghost'}
              className={`calls-filter ${f !== 'ALL' ? `calls-filter--${f.toLowerCase()}` : ''}`}
              aria-pressed={callFilter === f} onClick={() => setParam('call', f === 'BUY' ? null : f)}>
              {f === 'ALL' ? 'All stocks' : callLabel(f)} <span className="calls-filter__n">{f === 'ALL' ? meta.universe_size : meta.counts[f]}</span>
            </Button>
          ))}
        </div>
        <div className="calls-filters__secondary">
          <SearchInput label="Search calls" placeholder="Symbol or company…" value={search} onChange={e => { setSearch(e.target.value); setLimit(PAGE) }} />
          <Select label="Sector" value={sector} onChange={v => { setSector(v); setLimit(PAGE) }}
            options={[{ value: 'ALL', label: 'All sectors' }, ...meta.sectors.map(s => ({ value: s, label: s }))]} />
          {meta.available_dates.length > 1 && (
            <Select label="Call date" value={date || meta.call_date} onChange={v => setParam('date', v === meta.available_dates[0] ? null : v)}
              options={meta.available_dates.map(d => ({ value: d, label: `Calls for ${formatDate(d)}` }))} />
          )}
          <label className="calls-checkbox">
            <input type="checkbox" checked={nifty500Only} onChange={e => { setNifty500Only(e.target.checked); setLimit(PAGE) }} />
            <span>Nifty 500 only</span>
          </label>
        </div>
      </div>

      {text && (
        <p className="calls-guidance">
          <strong>{callLabel(callFilter)}:</strong> If you hold it: {text.holder} If you don&apos;t: {text.new}
        </p>
      )}

      {callFilter === 'BUY' && <Shortlist date={meta.call_date} rows={bySymbol} onSelect={select} />}

      <CallChanges changes={changes.data} onSelect={(symbol, call) => { setParam('call', call === 'BUY' ? null : call); setSelected(symbol) }} />

      {filtered.length === 0 ? (
        <EmptyState title="No stocks match" description="Try another call type, sector or search." />
      ) : (
        <div className="calls-layout">
          <div className="calls-list">
            <Card className="panel">
              <StockTable rows={filtered} columns={columns} caption={`${callLabel(callFilter)} calls`}
                sort={sort} onSortChange={setSort} selected={active?.symbol} onSelect={select} />
              {filtered.length > limit && (
                <div className="panel-foot screener-more">
                  <span>Showing {limit} of {filtered.length}</span>
                  <Button variant="secondary" onClick={() => setLimit(l => l + PAGE)}>Show more</Button>
                </div>
              )}
            </Card>
            <p className="calls-footnote">Click a row for the full plan and reasons. Sparklines show the last six months.</p>
          </div>

          {active && (
            <aside id="calls-detail" className="calls-detail" aria-label={`Call details for ${active.symbol}`}>
              <div className="calls-detail__head">
                <h2 className="section-label">{active.symbol} · {active.name || active.sector}</h2>
              </div>
              <InvestorCallCard call={active} spec={spec} />
              <SizeCard call={active} />
              <RedFlagCard symbol={active.symbol} date={active.call_date} />
              <div className="calls-detail__actions">
                <Button as={Link} variant="secondary" to={`/stocks/${encodeURIComponent(active.symbol)}`}>
                  <LineChart size={16} aria-hidden="true" />Chart, financials &amp; news
                </Button>
                {active.call === 'BUY' && (
                  <Button as={Link} variant="ghost" to={`/positions?add=${encodeURIComponent(active.symbol)}&price=${active.ref_price}`}>
                    <BriefcaseBusiness size={16} aria-hidden="true" />I bought this
                  </Button>
                )}
              </div>
            </aside>
          )}
        </div>
      )}

      <Card className="calls-explainer">
        <details className="calls-explainer__details">
          <summary>How to use these calls, and how they did in testing</summary>
          <div className="calls-explainer__body">
            <p><strong>BUY</strong> ({spec.buy_rule.toLowerCase()}): buy near the call price, set the stop-loss and target,
              and sell at whichever is hit first, or on the review date ({spec.holding}). The stop-loss is {spec.stop_atr_mult}× the
              stock&apos;s normal daily range below the price; the target is {spec.reward_ratio}× that distance above.
              If you buy at a different price, add it to <Link to="/positions">My Positions</Link> and the plan is rebuilt from your price.</p>
            <p><strong>SELL / AVOID</strong> ({spec.sell_rule.toLowerCase()}): expected to lag the market. If you hold it,
              consider selling for now; if you don&apos;t, don&apos;t buy it now.
              Short (F&amp;O) calls are not offered: shorting these stocks did not pay after costs in testing.</p>
            <p><strong>Testing</strong> ({ev.period}): BUY calls hit the target first {formatChance(ev.BUY?.target_rate)} of
              the time and the stop-loss first {formatChance(ev.BUY?.stop_rate)}, averaging {formatPct(ev.BUY?.mean_net)} per trade after
              costs (profit factor {ev.BUY?.profit_factor}) against {formatPct(ev.ALL?.mean_net)} for buying every stock.
              SELL / AVOID stocks returned {formatPct(ev.SELL?.mean_60d)} over the next 3 months versus {formatPct(ev.ALL?.mean_60d)} for
              the average stock. Many individual calls fail; the edge is an average over many calls.</p>
          </div>
        </details>
      </Card>

      <OpenCalls />

      <section aria-labelledby="calls-record-heading" className="calls-record">
        <div className="section-heading">
          <div>
            <h2 id="calls-record-heading">Forward track record</h2>
            <p>Every call is stored when it is made and graded after its 60-session window. Calls are never edited afterwards.</p>
          </div>
        </div>
        <Card>
          {record.data?.data?.length ? (
            <DataTable keyField="call" data={record.data.data} columns={[
              { key: 'call', header: 'Call', render: v => <CallBadge call={v} /> },
              { key: 'settled', header: 'Settled calls', align: 'right' },
              { key: 'target_rate', header: 'Target hit', align: 'right', render: v => formatChance(v) },
              { key: 'stop_rate', header: 'Stopped', align: 'right', render: v => formatChance(v) },
              { key: 'mean_plan_net', header: 'Avg result (after costs)', align: 'right', render: v => formatPct(v) },
              { key: 'mean_ret_60_excess', header: 'vs average stock (3 mo)', align: 'right', render: v => formatPct(v) },
            ]} />
          ) : (
            <p className="calls-record-empty">
              {record.data?.meta?.call_days_stored ?? 0} call day(s) stored since {formatDate(record.data?.meta?.first_call_date)}.
              Calls are graded 60 sessions after they are made, so the first results are expected around{' '}
              <strong>{formatDate(record.data?.meta?.first_results_expected)}</strong>.
            </p>
          )}
        </Card>
        <p className="calls-footnote">
          Model trained on {meta.train_rows?.toLocaleString('en-IN')} past trades through {formatDate(meta.train_through)} ·
          generated {meta.generated_at ? new Date(meta.generated_at).toLocaleString('en-IN') : '—'} ·
          recipe {spec.name} ({spec.spec_hash}). Not investment advice.
        </p>
      </section>
    </div>
  )
}
