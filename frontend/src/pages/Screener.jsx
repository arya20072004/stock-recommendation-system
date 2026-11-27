import { useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { Download, RotateCcw, SlidersHorizontal, X } from 'lucide-react'
import { Badge } from '../components/common/Badge'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { ErrorState } from '../components/common/ErrorState'
import { SearchInput } from '../components/common/SearchInput'
import { Skeleton } from '../components/common/Skeleton'
import { PageHeader } from '../components/layout/PageHeader'
import { StockTable, sortRows } from '../components/market/StockTable'
import { COLUMN_SETS } from '../components/market/stockColumns'
import { useMarketSnapshot } from '../hooks/useMarket'
import { useWatchlist } from '../context/WatchlistContext'
import { useHoldingsBySymbol } from '../hooks/usePositions'
import { formatDate } from '../utils/callFormat'
import '../components/market/market.css'
import './screener-page.css'

/** Numeric filters. `pct` fields are fractions in the data and percentages in the inputs and the URL. */
const RANGES = [
  { group: 'Price action', field: 'chg_pct', label: 'Day change', pct: true },
  { group: 'Price action', field: 'r1m', label: '1-month return', pct: true },
  { group: 'Price action', field: 'r1y', label: '1-year return', pct: true },
  { group: 'Price action', field: 'from_hi52', label: 'From 52-week high', pct: true, hint: '−5 = within 5% of the high' },
  { group: 'Technicals', field: 'rsi14', label: 'RSI (14)' },
  { group: 'Technicals', field: 'vol_x20', label: 'Volume vs 20-day average', unit: '×' },
  { group: 'Technicals', field: 'deliv', label: 'Delivery share', pct: true },
  { group: 'Technicals', field: 'atr_pct', label: 'Daily range (ATR)', pct: true },
  { group: 'Technicals', field: 'turnover_cr', label: 'Daily turnover', unit: '₹ Cr' },
  { group: 'Fundamentals', field: 'mcap_cr', label: 'Market cap', unit: '₹ Cr' },
  { group: 'Fundamentals', field: 'pe', label: 'P/E', positiveOnly: true },
  { group: 'Fundamentals', field: 'pb', label: 'P/B', positiveOnly: true },
  { group: 'Fundamentals', field: 'roe', label: 'Return on equity', pct: true },
  { group: 'Fundamentals', field: 'div_yield', label: 'Dividend yield', pct: true },
  { group: 'Fundamentals', field: 'de', label: 'Debt / equity' },
]
const CALLS = ['BUY', 'HOLD', 'SELL']
const CAPS = [
  { value: 'large', label: 'Large cap', hint: 'Top 100 by market cap' },
  { value: 'mid', label: 'Mid cap', hint: 'Next 150' },
  { value: 'small', label: 'Small cap', hint: 'The rest' },
]
const FLAGS = [
  { key: 'n500', label: 'Nifty 500 only' },
  { key: 'fo', label: 'F&O stocks only' },
  { key: 'above50', label: 'Above 50-day average' },
  { key: 'above200', label: 'Above 200-day average' },
  { key: 'watch', label: 'In my watchlist' },
  { key: 'held', label: 'Stocks I hold' },
]

/** One-click screens. Each is just a set of URL filters, so it can be adjusted afterwards. */
const PRESETS = [
  { id: 'buy', label: 'BUY calls', params: { call: 'BUY', sort: 'call_rank', dir: 'asc', view: 'calls' } },
  { id: 'buy-pullback', label: 'BUY calls below their high', params: { call: 'BUY', from_hi52_max: '-5', sort: 'call_rank', dir: 'asc', view: 'calls' } },
  { id: 'avoid', label: 'SELL / AVOID', params: { call: 'SELL', sort: 'call_rank', dir: 'desc', view: 'calls' } },
  { id: 'near-high', label: 'Near 52-week high', params: { from_hi52_min: '-3', sort: 'from_hi52', dir: 'desc', view: 'technicals' } },
  { id: 'uptrend', label: 'Uptrend', params: { above50: '1', above200: '1', sort: 'r3m', dir: 'desc', view: 'returns' } },
  { id: 'oversold', label: 'Oversold (RSI < 30)', params: { rsi14_max: '30', sort: 'rsi14', dir: 'asc', view: 'technicals' } },
  { id: 'volume', label: 'Volume surge', params: { vol_x20_min: '2', sort: 'vol_x20', dir: 'desc', view: 'technicals' } },
  { id: 'value', label: 'Value', params: { pe_max: '20', roe_min: '15', sort: 'pe', dir: 'asc', view: 'fundamentals' } },
  { id: 'quality', label: 'Quality, low debt', params: { roe_min: '18', de_max: '0.5', sort: 'roe', dir: 'desc', view: 'fundamentals' } },
  { id: 'dividend', label: 'High dividend', params: { div_yield_min: '2', sort: 'div_yield', dir: 'desc', view: 'fundamentals' } },
]
const PAGE = 100
const CSV_FIELDS = ['symbol', 'name', 'sector', 'call', 'call_rank', 'close', 'chg_pct', 'stop', 'target', 'p_target', 'r1w', 'r1m',
  'r3m', 'r6m', 'r1y', 'ytd', 'from_hi52', 'rsi14', 'atr_pct', 'vol_x20', 'deliv', 'turnover_cr', 'mcap_cr', 'pe', 'pb', 'roe',
  'div_yield', 'de', 'n500', 'fo', 'above50', 'above200']

const toNumber = (text) => (text === null || text === '' || text === undefined ? null : Number(text))

/** Reads the filters out of the URL. */
function readFilters(params) {
  const ranges = []
  for (const r of RANGES) {
    const min = toNumber(params.get(`${r.field}_min`))
    const max = toNumber(params.get(`${r.field}_max`))
    if ((min !== null && !Number.isNaN(min)) || (max !== null && !Number.isNaN(max))) {
      const scale = r.pct ? 100 : 1
      ranges.push({ ...r, min: Number.isNaN(min) || min === null ? null : min / scale, max: Number.isNaN(max) || max === null ? null : max / scale })
    }
  }
  return {
    q: params.get('q') || '',
    calls: (params.get('call') || '').split(',').filter(c => CALLS.includes(c)),
    sector: params.get('sector') || '',
    caps: (params.get('cap') || '').split(',').filter(Boolean),
    flags: FLAGS.filter(f => params.get(f.key) === '1').map(f => f.key),
    ranges,
  }
}

function applyFilters(stocks, f, ctx) {
  const q = f.q.trim().toLowerCase()
  return stocks.filter(row => {
    if (q && !row.symbol.toLowerCase().includes(q) && !(row.name || '').toLowerCase().includes(q)) return false
    if (f.calls.length && !f.calls.includes(row.call)) return false
    if (f.sector && row.sector !== f.sector) return false
    if (f.caps.length && !f.caps.includes(ctx.capOf.get(row.symbol))) return false
    for (const flag of f.flags) {
      if (flag === 'watch' ? !ctx.watch.has(row.symbol) : flag === 'held' ? !ctx.held.has(row.symbol) : !row[flag]) return false
    }
    for (const r of f.ranges) {
      const v = row[r.field]
      if (v === null || v === undefined || Number.isNaN(v)) return false
      if (r.positiveOnly && v <= 0) return false
      if (r.min !== null && v < r.min) return false
      if (r.max !== null && v > r.max) return false
    }
    return true
  })
}

/** SEBI-style buckets by market-cap rank among the stocks on the site. */
function capBuckets(stocks) {
  const ranked = stocks.filter(s => s.mcap_cr > 0).sort((a, b) => b.mcap_cr - a.mcap_cr)
  return new Map(ranked.map((s, i) => [s.symbol, i < 100 ? 'large' : i < 250 ? 'mid' : 'small']))
}

function downloadCsv(rows, dataDate) {
  const escape = (v) => {
    if (v === null || v === undefined) return ''
    const text = String(v)
    return /[",\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text
  }
  const lines = [CSV_FIELDS.join(','), ...rows.map(r => CSV_FIELDS.map(k => escape(r[k])).join(','))]
  const url = URL.createObjectURL(new Blob([lines.join('\n')], { type: 'text/csv' }))
  const a = document.createElement('a')
  a.href = url
  a.download = `screener-${dataDate || 'latest'}.csv`
  a.click()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

export function Screener() {
  const { data, isLoading, isError, error } = useMarketSnapshot()
  const [params, setParams] = useSearchParams()
  const [limit, setLimit] = useState(PAGE)
  const [filtersOpen, setFiltersOpen] = useState(false)
  const { tickers } = useWatchlist()
  const holdings = useHoldingsBySymbol()

  const filters = useMemo(() => readFilters(params), [params])
  const view = COLUMN_SETS[params.get('view')] ? params.get('view') : 'overview'
  const sort = params.get('sort') ? { key: params.get('sort'), dir: params.get('dir') === 'asc' ? 'asc' : 'desc' } : { key: 'mcap_cr', dir: 'desc' }
  const activePreset = PRESETS.find(p => Object.entries(p.params).every(([k, v]) => params.get(k) === v)
    && [...params.keys()].every(k => k in p.params))?.id

  const ctx = useMemo(() => ({
    capOf: data ? capBuckets(data.stocks) : new Map(),
    watch: new Set(tickers.map(t => t.replace(/\.NS$/, ''))),
    held: new Set(holdings.keys()),
  }), [data, tickers, holdings])
  const results = useMemo(() => (data ? applyFilters(data.stocks, filters, ctx) : []), [data, filters, ctx])
  const sectors = useMemo(() => (data ? [...new Set(data.stocks.map(s => s.sector).filter(Boolean))].sort() : []), [data])

  const update = (changes, { resetPage = true } = {}) => {
    const next = new URLSearchParams(params)
    for (const [k, v] of Object.entries(changes)) {
      if (v === null || v === undefined || v === '' || (Array.isArray(v) && !v.length)) next.delete(k)
      else next.set(k, Array.isArray(v) ? v.join(',') : String(v))
    }
    setParams(next, { replace: true })
    if (resetPage) setLimit(PAGE)
  }
  const applyPreset = (preset) => { setParams(new URLSearchParams(preset.params), { replace: true }); setLimit(PAGE) }
  const reset = () => { setParams(new URLSearchParams(), { replace: true }); setLimit(PAGE) }
  const toggleIn = (key, list, value) => update({ [key]: list.includes(value) ? list.filter(v => v !== value) : [...list, value] })

  const activeChips = [
    ...filters.calls.map(c => ({ id: `call-${c}`, label: c === 'SELL' ? 'SELL / AVOID' : c, clear: () => toggleIn('call', filters.calls, c) })),
    ...(filters.sector ? [{ id: 'sector', label: filters.sector, clear: () => update({ sector: null }) }] : []),
    ...filters.caps.map(c => ({ id: `cap-${c}`, label: CAPS.find(x => x.value === c)?.label ?? c, clear: () => toggleIn('cap', filters.caps, c) })),
    ...filters.flags.map(k => ({ id: k, label: FLAGS.find(f => f.key === k).label, clear: () => update({ [k]: null }) })),
    ...filters.ranges.map(r => ({ id: r.field, label: rangeLabel(r), clear: () => update({ [`${r.field}_min`]: null, [`${r.field}_max`]: null }) })),
  ]

  const header = (
    <PageHeader title="Screener"
      description="Filter every stock on the site (Nifty 500 plus every stock with a call) by call, price action, technicals and fundamentals."
      actions={data && <Badge tone="neutral">Prices of {formatDate(data.meta.data_through)}</Badge>} />
  )
  if (isError) return <div className="screener-page">{header}<ErrorState title="Screener unavailable" description={error.message} /></div>

  const filterPanel = (
    <div className="screener-panel">
      <div className="screener-panel__head">
        <h2>Filters</h2>
        <Button variant="ghost" className="screener-panel__close" onClick={() => setFiltersOpen(false)} aria-label="Close filters"><X size={18} /></Button>
      </div>
      <fieldset className="sf-group">
        <legend>Call</legend>
        <div className="chip-row">
          {CALLS.map(c => (
            <button key={c} type="button" className="chip" aria-pressed={filters.calls.includes(c)} onClick={() => toggleIn('call', filters.calls, c)}>
              {c === 'SELL' ? 'SELL / AVOID' : c}
            </button>
          ))}
        </div>
      </fieldset>
      <fieldset className="sf-group">
        <legend>Universe</legend>
        <label className="sf-select">
          <span>Sector</span>
          <select value={filters.sector} onChange={e => update({ sector: e.target.value })}>
            <option value="">All sectors</option>
            {sectors.map(s => <option key={s} value={s}>{s}</option>)}
          </select>
        </label>
        <div className="chip-row">
          {CAPS.map(c => (
            <button key={c.value} type="button" className="chip" title={c.hint} aria-pressed={filters.caps.includes(c.value)}
              onClick={() => toggleIn('cap', filters.caps, c.value)}>{c.label}</button>
          ))}
        </div>
        {FLAGS.map(f => (
          <label key={f.key} className="sf-check">
            <input type="checkbox" checked={filters.flags.includes(f.key)} onChange={e => update({ [f.key]: e.target.checked ? '1' : null })} />
            <span>{f.label}</span>
          </label>
        ))}
      </fieldset>
      {['Price action', 'Technicals', 'Fundamentals'].map(group => (
        <fieldset className="sf-group" key={group}>
          <legend>{group}</legend>
          {RANGES.filter(r => r.group === group).map(r => (
            <RangeInput key={r.field} range={r} params={params} onChange={update} />
          ))}
        </fieldset>
      ))}
      <p className="sf-note">Percentages are typed as numbers (15 = 15%). Market-cap buckets rank the stocks on this site: top 100 large, next 150 mid.</p>
    </div>
  )

  return (
    <div className="screener-page">
      {header}

      <div className="screener-presets" role="group" aria-label="Ready-made screens">
        {PRESETS.map(p => (
          <button key={p.id} type="button" className="chip" aria-pressed={activePreset === p.id} onClick={() => applyPreset(p)}>{p.label}</button>
        ))}
      </div>

      <div className="screener-layout">
        <aside className={`screener-filters ${filtersOpen ? 'screener-filters--open' : ''}`} aria-label="Screener filters">
          <Card className="screener-filters__card">{filterPanel}</Card>
        </aside>
        {filtersOpen && <button type="button" className="screener-scrim" aria-label="Close filters" onClick={() => setFiltersOpen(false)} />}

        <div className="screener-main">
          <div className="screener-toolbar">
            <SearchInput label="Search stocks" placeholder="Symbol or company…" value={filters.q}
              onChange={e => update({ q: e.target.value })} className="screener-search" />
            <Button variant="secondary" className="screener-filters-toggle" onClick={() => setFiltersOpen(true)}>
              <SlidersHorizontal size={16} aria-hidden="true" />Filters{activeChips.length ? ` (${activeChips.length})` : ''}
            </Button>
            <div className="segmented" role="tablist" aria-label="Columns">
              {Object.entries(COLUMN_SETS).map(([key, set]) => (
                <button key={key} type="button" role="tab" aria-selected={view === key} onClick={() => update({ view: key }, { resetPage: false })}>{set.label}</button>
              ))}
            </div>
          </div>

          <div className="screener-summary">
            <span><strong className="mono">{data ? results.length : '…'}</strong> of {data?.stocks.length ?? '…'} stocks</span>
            {activeChips.map(c => (
              <button key={c.id} type="button" className="chip chip--removable" onClick={c.clear} aria-label={`Remove filter ${c.label}`}>
                {c.label}<X size={12} aria-hidden="true" />
              </button>
            ))}
            {(activeChips.length > 0 || filters.q) && (
              <button type="button" className="link-button screener-reset" onClick={reset}><RotateCcw size={13} aria-hidden="true" />Reset</button>
            )}
            <Button variant="ghost" className="screener-export" disabled={!results.length}
              onClick={() => downloadCsv(results, data?.meta.data_through)}>
              <Download size={15} aria-hidden="true" />CSV
            </Button>
          </div>

          <Card className="panel">
            {isLoading ? (
              <div className="screener-skeleton">{Array.from({ length: 10 }, (_, i) => <Skeleton key={i} className="screener-skeleton__row" />)}</div>
            ) : (
              <StockTable rows={sortedSlice(results, sort, limit)} columns={COLUMN_SETS[view].columns} caption="Screener results"
                sort={sort} onSortChange={s => update({ sort: s.key, dir: s.dir })}
                emptyText="No stock passes every filter. Remove one of the filters above." />
            )}
            {results.length > limit && (
              <div className="panel-foot screener-more">
                <span>Showing {limit} of {results.length}</span>
                <Button variant="secondary" onClick={() => setLimit(l => l + PAGE)}>Show {Math.min(PAGE, results.length - limit)} more</Button>
              </div>
            )}
          </Card>
          <p className="sf-note">Fundamentals come from Yahoo Finance and can lag the latest results by a few weeks; a stock without a figure is left out by any filter on that figure.</p>
        </div>
      </div>
    </div>
  )
}


/** Sort the whole result set first, then cut the page: "show more" never reshuffles what is on screen. */
function sortedSlice(rows, sort, limit) {
  return sortRows(rows, sort.key, sort.dir).slice(0, limit)
}

function rangeLabel(r) {
  const scale = r.pct ? 100 : 1
  const fmt = (v) => `${+(v * scale).toFixed(2)}${r.pct ? '%' : r.unit === '×' ? '×' : ''}`
  if (r.min !== null && r.max !== null) return `${r.label} ${fmt(r.min)} to ${fmt(r.max)}`
  if (r.min !== null) return `${r.label} ≥ ${fmt(r.min)}`
  return `${r.label} ≤ ${fmt(r.max)}`
}

function RangeInput({ range, params, onChange }) {
  const minKey = `${range.field}_min`
  const maxKey = `${range.field}_max`
  const unit = range.pct ? '%' : range.unit
  return (
    <div className="sf-range">
      <span className="sf-range__label" title={range.hint}>{range.label}{unit ? <small> ({unit})</small> : null}</span>
      <div className="sf-range__inputs">
        <input type="number" inputMode="decimal" placeholder="Min" aria-label={`${range.label} minimum`} value={params.get(minKey) ?? ''}
          onChange={e => onChange({ [minKey]: e.target.value })} />
        <span aria-hidden="true">–</span>
        <input type="number" inputMode="decimal" placeholder="Max" aria-label={`${range.label} maximum`} value={params.get(maxKey) ?? ''}
          onChange={e => onChange({ [maxKey]: e.target.value })} />
      </div>
    </div>
  )
}
