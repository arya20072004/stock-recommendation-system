import { useMemo, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { BriefcaseBusiness, Info, Newspaper } from 'lucide-react'
import { Badge } from '../components/common/Badge'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { SearchInput } from '../components/common/SearchInput'
import { Skeleton } from '../components/common/Skeleton'
import { CallBadge } from '../components/calls/CallParts'
import { PageHeader } from '../components/layout/PageHeader'
import { Pct } from '../components/market/Pct'
import { StockLink } from '../components/market/StockLink'
import { StockTable } from '../components/market/StockTable'
import { useMarketSnapshot } from '../hooks/useMarket'
import { useCallSymbols, useMySymbols, useResultsCalendar } from '../hooks/useNews'
import { formatRelativeTime } from '../utils/marketFormat'
import { MEETING_KINDS, addDays, formatDay, relativeDays, todayIST, weekStart } from '../utils/newsFormat'
import '../components/market/market.css'
import './news-page.css'

const SCOPES = [
  { id: 'all', label: 'All stocks' },
  { id: 'mine', label: 'My stocks', hint: 'Stocks you hold or watch' },
  { id: 'calls', label: 'BUY / SELL calls', hint: "Stocks with a BUY or SELL call today" },
]
const KINDS = [{ id: 'results', label: 'Results' }, { id: 'all', label: 'All board meetings' }]
const ESTIMATE_ROWS = 40
const ANNOUNCED_DAYS = 14

/**
 * Results calendar: board meetings companies have announced to NSE (results first), estimates for the
 * rest of the season, and how each stock moved on the results it reported in the last month.
 */
export function ResultsCalendar() {
  const [params, setParams] = useSearchParams()
  const scope = SCOPES.some(s => s.id === params.get('scope')) ? params.get('scope') : 'all'
  const kind = params.get('kind') === 'all' ? 'all' : 'results'
  const [search, setSearch] = useState('')
  const [estimateLimit, setEstimateLimit] = useState(ESTIMATE_ROWS)
  const [announcedDays, setAnnouncedDays] = useState(ANNOUNCED_DAYS)

  const calendar = useResultsCalendar()
  const snapshot = useMarketSnapshot()
  const mine = useMySymbols()
  const callSymbols = useCallSymbols()
  const bySymbol = snapshot.data?.bySymbol
  const held = useMemo(() => new Set(mine.held), [mine.held])
  const today = calendar.data?.meta?.today ?? todayIST()

  const setParam = (key, value) => setParams(prev => {
    const next = new URLSearchParams(prev)
    if (value) next.set(key, value)
    else next.delete(key)
    return next
  }, { replace: true })

  const inScope = useMemo(() => {
    const set = scope === 'mine' ? new Set(mine.all) : scope === 'calls' ? new Set(callSymbols) : null
    const needle = search.trim().toLowerCase()
    return (symbol) => {
      if (set && !set.has(symbol)) return false
      if (!needle) return true
      const name = bySymbol?.get(symbol)?.name ?? ''
      return symbol.toLowerCase().includes(needle) || name.toLowerCase().includes(needle)
    }
  }, [scope, mine.all, callSymbols, search, bySymbol])

  const data = calendar.data
  const { announced, estimates, reported, season } = useMemo(() => {
    if (!data) return { announced: [], estimates: [], reported: [], season: null }
    const kindOk = (e) => kind === 'all' || e.kinds.includes('results')
    // Upcoming meetings, one line per stock per day (NSE lists results and fund raising separately).
    const merged = new Map()
    for (const e of data.data) {
      if (e.date < today || !kindOk(e) || !inScope(e.symbol)) continue
      const key = `${e.date}|${e.symbol}`
      const prev = merged.get(key)
      merged.set(key, prev
        ? { ...prev, kinds: [...new Set([...prev.kinds, ...e.kinds])], desc: [prev.desc, e.desc].filter(Boolean).join(' · ') }
        : { ...e })
    }
    const upcoming = [...merged.values()].sort((a, b) => a.date.localeCompare(b.date) || a.symbol.localeCompare(b.symbol))
    const days = []
    for (const e of upcoming) {
      if (days.at(-1)?.date !== e.date) days.push({ date: e.date, events: [] })
      days.at(-1).events.push(e)
    }
    const next = Object.values(data.next)
    const est = next.filter(n => !n.confirmed && n.date >= today && inScope(n.symbol))
      .sort((a, b) => a.date.localeCompare(b.date) || a.symbol.localeCompare(b.symbol))
    const past = data.data
      .filter(e => e.kinds.includes('results') && e.date < today && inScope(e.symbol))
      .map(e => ({ ...(bySymbol?.get(e.symbol) ?? { symbol: e.symbol }), ev: e }))
    // The season everyone is waiting for: the most common upcoming quarter and its deadline.
    const quarters = {}
    for (const n of next) if (n.quarter) quarters[n.quarter] = { deadline: n.deadline, end: n.quarter_end }
    const quarter = Object.keys(quarters).sort((a, b) => quarters[a].deadline.localeCompare(quarters[b].deadline))
      .find(q => quarters[q].deadline >= today)
    const confirmedSoon = upcoming.filter(e => e.kinds.includes('results') && e.date <= addDays(today, 21)).length
    return { announced: days, estimates: est, reported: past,
      season: quarter ? { quarter, ...quarters[quarter], confirmedSoon } : null }
  }, [data, today, kind, inScope, bySymbol])

  const reportedColumns = useMemo(() => [
    'stock',
    { key: 'res_on', label: 'Results', value: r => r.ev.date, desc: true,
      render: r => <span className="cell-muted">{formatDay(r.ev.date)}</span> },
    { key: 'move', label: 'Move', align: 'right', title: 'Close of the session before the board meeting to the close of the session after it',
      value: r => r.ev.reaction?.move, render: r => <Pct value={r.ev.reaction?.move} /> },
    { key: 'excess', label: 'vs Nifty 500', align: 'right', title: 'The move minus the Nifty 500 over the same sessions',
      value: r => r.ev.reaction?.excess, render: r => <Pct value={r.ev.reaction?.excess} /> },
    'call',
    { key: 'held', label: '', render: r => (held.has(r.symbol) ? <span className="cal-held"><BriefcaseBusiness size={12} aria-hidden="true" />Held</span> : null) },
  ], [held])

  const counts = { mine: mine.all.length, calls: callSymbols.length }
  const header = (
    <PageHeader title="Results calendar"
      description="Board meetings companies have announced to NSE, estimates for the rest of the season, and how stocks moved on their latest results."
      actions={data?.meta?.fetched_at && <Badge tone="neutral">NSE calendar, updated {formatRelativeTime(data.meta.fetched_at)}</Badge>} />
  )

  if (calendar.isError) {
    return <div className="calendar-page">{header}<ErrorState title="Calendar unavailable" description={calendar.error.status === 404 ? 'Run: python scripts/market.py calendar' : calendar.error.message} /></div>
  }

  const shownDays = announced.slice(0, announcedDays)
  return (
    <div className="calendar-page">
      {header}
      <Card className="cal-controls">
        <div className="cal-controls__group">
          <div className="segmented" role="group" aria-label="Which stocks">
            {SCOPES.map(s => (
              <button key={s.id} type="button" aria-pressed={scope === s.id} title={s.hint} onClick={() => setParam('scope', s.id === 'all' ? '' : s.id)}>
                {s.label}{counts[s.id] > 0 && <span className="news-views__count">{counts[s.id]}</span>}
              </button>
            ))}
          </div>
          <div className="segmented" role="group" aria-label="Meeting type">
            {KINDS.map(k => (
              <button key={k.id} type="button" aria-pressed={kind === k.id} onClick={() => setParam('kind', k.id === 'results' ? '' : k.id)}>{k.label}</button>
            ))}
          </div>
        </div>
        <SearchInput label="Find a stock" placeholder="Find a stock" value={search} onChange={e => setSearch(e.target.value)} className="cal-search" />
      </Card>

      {calendar.isLoading ? (
        <Card className="cal-section">{Array.from({ length: 6 }, (_, i) => <div key={i} className="cal-est"><Skeleton /><Skeleton /><Skeleton /></div>)}</Card>
      ) : scope === 'mine' && !mine.all.length ? (
        <EmptyState title="No stocks yet" description="Add positions in My Positions or star stocks on their pages to see their results dates here." />
      ) : (
        <>
          {season && kind === 'results' && season.confirmedSoon === 0 && (
            <Card className="cal-season">
              <Info size={18} aria-hidden="true" />
              <p>
                <strong>Between results seasons.</strong> No company{scope === 'all' ? '' : ' in this list'} has announced
                a results date for the next three weeks. {season.quarter} results (the quarter to {formatDay(season.end, { weekday: false })})
                are due by <strong>{formatDay(season.deadline, { weekday: false })}</strong> under SEBI's listing rules; companies tell NSE
                one to three weeks ahead. Until they do, the dates further down are estimates from each company's last results.
              </p>
            </Card>
          )}

          <Card className="cal-section">
            <div className="panel-head">
              <div>
                <h2>Announced</h2>
                <p>{kind === 'results' ? 'Results meetings' : 'Board meetings'} companies have announced to NSE</p>
              </div>
            </div>
            {shownDays.length ? (
              <ul className="cal-days">
                {shownDays.map(day => (
                  <li key={day.date} className={`cal-day ${day.date === today ? 'cal-day--today' : ''}`.trim()}>
                    <div className="cal-day__date"><strong>{formatDay(day.date)}</strong><span>{relativeDays(day.date)}</span></div>
                    <ul className="cal-day__events">
                      {day.events.map(e => <AnnouncedRow key={e.symbol} event={e} row={bySymbol?.get(e.symbol)} held={held.has(e.symbol)} />)}
                    </ul>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="panel-foot">Nothing announced{search ? ' for this search' : ''} in the next three months yet.</p>
            )}
            {announced.length > shownDays.length && (
              <div className="cal-more"><Button variant="secondary" onClick={() => setAnnouncedDays(n => n + 30)}>Show later dates ({announced.length - shownDays.length} more days)</Button></div>
            )}
          </Card>

          {kind === 'results' && (
            <Card className="cal-section">
              <div className="panel-head">
                <div>
                  <h2>Expected</h2>
                  <p>Estimates: about one quarter after each company's last results, never later than the SEBI deadline</p>
                </div>
              </div>
              {estimates.length ? <EstimateList rows={estimates.slice(0, estimateLimit)} bySymbol={bySymbol} held={held} /> : (
                <p className="panel-foot">No estimates{search ? ' for this search' : ''}.</p>
              )}
              {estimates.length > estimateLimit && (
                <div className="cal-more"><Button variant="secondary" onClick={() => setEstimateLimit(n => n + 80)}>Show more ({estimates.length - estimateLimit} left)</Button></div>
              )}
            </Card>
          )}

          <Card className="cal-section">
            <div className="panel-head">
              <div>
                <h2>Recently reported</h2>
                <p>Results in the last 30 days and the stock's move across them (close before to close after the meeting)</p>
              </div>
            </div>
            <StockTable rows={reported} columns={reportedColumns} defaultSort={{ key: 'res_on', dir: 'desc' }} dense
              rowKey={r => `${r.symbol}|${r.ev.date}`} caption="Results reported in the last 30 days"
              emptyText="No results reported in the last 30 days for these stocks." />
          </Card>

          <p className="cal-foot">
            Source: NSE's corporate event calendar, refreshed each evening. A meeting date is when the board meets; results usually
            follow the same day, during market hours or after the close, which is why the move runs to the close of the next session.
            Moves use prices adjusted for splits and bonuses.
          </p>
        </>
      )}
    </div>
  )
}

function AnnouncedRow({ event, row, held }) {
  return (
    <li className="cal-event">
      <StockLink row={row} symbol={event.symbol} />
      <span className="cal-event__desc" title={event.desc}>
        <span className="cal-event__kinds">
          {event.kinds.map(k => <span key={k} className={`cal-kind ${k === 'results' ? 'cal-kind--results' : ''}`.trim()}>{MEETING_KINDS[k] ?? k}</span>)}
        </span>
        {event.desc}
      </span>
      <span className="cal-event__right">
        {held && <span className="cal-held"><BriefcaseBusiness size={12} aria-hidden="true" />Held</span>}
        <Link to={`/stocks/${encodeURIComponent(event.symbol)}?tab=news`} className="icon-link" title={`News on ${event.symbol}`} aria-label={`News on ${event.symbol}`}>
          <Newspaper size={15} aria-hidden="true" />
        </Link>
        <CallBadge call={row?.call} />
      </span>
    </li>
  )
}

function EstimateList({ rows, bySymbol, held }) {
  const weeks = []
  for (const r of rows) {
    const wk = weekStart(r.date)
    if (weeks.at(-1)?.week !== wk) weeks.push({ week: wk, rows: [] })
    weeks.at(-1).rows.push(r)
  }
  return (
    <div>
      {weeks.map(w => (
        <section key={w.week} aria-label={`Week of ${formatDay(w.week, { weekday: false })}`}>
          <div className="cal-week-head"><span>Week of {formatDay(w.week, { weekday: false })}</span><span>{w.rows.length} stock{w.rows.length > 1 ? 's' : ''}</span></div>
          {w.rows.map(n => {
            const row = bySymbol?.get(n.symbol)
            return (
              <div key={n.symbol} className="cal-est">
                <StockLink row={row} symbol={n.symbol} />
                <span className="cal-est__date" title={`Deadline ${formatDay(n.deadline, { weekday: false })}`}>≈ {formatDay(n.date, { year: false })}</span>
                <span className="cal-est__muted">{n.quarter} · due {formatDay(n.deadline, { weekday: false, year: false })}</span>
                <span className="cal-est__muted">
                  {n.last ? <>Last {formatDay(n.last, { weekday: false, year: false })} <Pct value={n.last_reaction?.move} /></> : '—'}
                </span>
                <span className="cal-event__right">
                  {held.has(n.symbol) && <span className="cal-held"><BriefcaseBusiness size={12} aria-hidden="true" />Held</span>}
                  <CallBadge call={row?.call} />
                </span>
              </div>
            )
          })}
        </section>
      ))}
    </div>
  )
}
