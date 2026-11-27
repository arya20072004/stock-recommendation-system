import { useEffect, useMemo, useState } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { ArrowRight, CalendarDays, RotateCcw } from 'lucide-react'
import { Badge } from '../components/common/Badge'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { SearchInput } from '../components/common/SearchInput'
import { Skeleton } from '../components/common/Skeleton'
import { CallBadge } from '../components/calls/CallParts'
import { PageHeader } from '../components/layout/PageHeader'
import { StoryCard } from '../components/news/StoryCard'
import { useMarketSnapshot } from '../hooks/useMarket'
import { useCallSymbols, useMySymbols, useNewsStories } from '../hooks/useNews'
import { formatRelativeTime } from '../utils/marketFormat'
import { EVENTS, EVENT_KEYS, daysFromToday, formatDay, relativeDays } from '../utils/newsFormat'
import '../components/market/market.css'
import '../components/news/news.css'
import './news-page.css'

const VIEWS = [
  { id: 'all', label: 'All news' },
  { id: 'mine', label: 'My stocks', hint: 'Stocks you hold or watch' },
  { id: 'holdings', label: 'Holdings', hint: 'Only stocks in My Positions' },
  { id: 'calls', label: 'BUY / SELL calls', hint: "Stocks with a BUY or SELL call today" },
  { id: 'market', label: 'Market-wide', hint: 'Economy, policy and market news that names no single stock' },
]
const TONES = [{ id: '', label: 'Any tone' }, { id: 'positive', label: 'Positive' }, { id: 'negative', label: 'Negative' }]

/**
 * News: publisher coverage grouped into stories, filtered by the user's holdings, today's calls and event
 * type. Articles open in the reader panel (?article=) so the list keeps its place.
 */
export function NewsPage() {
  const [params, setParams] = useSearchParams()
  const view = VIEWS.some(v => v.id === params.get('view')) ? params.get('view') : 'all'
  const event = EVENTS[params.get('event')] ? params.get('event') : ''
  const tone = params.get('tone') === 'positive' || params.get('tone') === 'negative' ? params.get('tone') : ''
  const q = params.get('q') ?? ''

  const snapshot = useMarketSnapshot()
  const mine = useMySymbols()
  const callSymbols = useCallSymbols()
  const bySymbol = snapshot.data?.bySymbol
  const held = useMemo(() => new Set(mine.held), [mine.held])
  const watched = useMemo(() => new Set(mine.watched), [mine.watched])

  const viewSymbols = { mine: mine.all, holdings: mine.held, calls: callSymbols }[view]
  const needsSymbols = view === 'mine' || view === 'holdings' || view === 'calls'
  const noSymbols = needsSymbols && !viewSymbols?.length
  const apiParams = useMemo(() => {
    const p = {}
    if (needsSymbols) p.symbol = (viewSymbols ?? []).join(',')
    if (view === 'market') p.scope = 'market'
    if (event) p.event = event
    if (tone) p.sentiment = tone
    if (q.trim()) p.q = q.trim()
    return p
  }, [needsSymbols, viewSymbols, view, event, tone, q])
  const waiting = (view === 'calls' && snapshot.isLoading) || ((view === 'mine' || view === 'holdings') && mine.isLoading)
  const stories = useNewsStories(apiParams, { enabled: !noSymbols && !waiting })

  const setParam = (key, value) => setParams(prev => {
    const next = new URLSearchParams(prev)
    if (value) next.set(key, value)
    else next.delete(key)
    return next
  }, { replace: true, preventScrollReset: true })

  // Search: type freely, the URL (and the request) follows 300 ms after the last key.
  const [draft, setDraft] = useState(q)
  useEffect(() => { setDraft(q) }, [q])
  useEffect(() => {
    if (draft === q) return undefined
    const timer = setTimeout(() => setParam('q', draft.trim()), 300)
    return () => clearTimeout(timer)
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [draft])

  const pages = stories.data?.pages ?? []
  const first = pages[0]?.meta
  const items = pages.flatMap(p => p.data)
  const facets = first?.facets?.events ?? {}
  const filtered = !!(event || tone || q || view !== 'all')

  const counts = { mine: mine.all.length, holdings: mine.held.length, calls: callSymbols.length }
  const newest = items[0]?.updated_at ?? items[0]?.published_at

  return (
    <div className="news-page">
      <PageHeader
        title="News"
        description="Coverage from six Indian business publishers, grouped by story and tied to today's calls. Open a headline to read it here."
        actions={(
          <>
            {newest && view === 'all' && !filtered && <Badge tone="neutral">Latest article {formatRelativeTime(newest)}</Badge>}
            <Link to="/calendar" className="section-link"><CalendarDays size={15} aria-hidden="true" />Results calendar</Link>
          </>
        )}
      />

      <div className="news-layout">
        <div className="news-main">
          <Card className="news-filters">
            <div className="news-filters__row">
              <div className="segmented news-views" role="group" aria-label="Which news">
                {VIEWS.map(v => (
                  <button key={v.id} type="button" aria-pressed={view === v.id} title={v.hint}
                    onClick={() => setParam('view', v.id === 'all' ? '' : v.id)}>
                    {v.label}
                    {counts[v.id] > 0 && <span className="news-views__count">{counts[v.id]}</span>}
                  </button>
                ))}
              </div>
              <SearchInput label="Search headlines" placeholder="Search headlines" value={draft}
                onChange={(e) => setDraft(e.target.value)} className="news-search" />
            </div>
            <div className="news-filters__row">
              <div className="chip-row news-events" role="group" aria-label="Event type">
                <button type="button" className="chip" aria-pressed={!event} onClick={() => setParam('event', '')}>All events</button>
                {EVENT_KEYS.map(key => {
                  const Icon = EVENTS[key].icon
                  const n = facets[key] ?? 0
                  return (
                    <button key={key} type="button" className="chip" aria-pressed={event === key} disabled={!n && event !== key}
                      onClick={() => setParam('event', event === key ? '' : key)} title={EVENTS[key].label}>
                      <Icon size={13} aria-hidden="true" />{EVENTS[key].short ?? EVENTS[key].label}
                      {first && <span className="chip__count">{n}</span>}
                    </button>
                  )
                })}
              </div>
              <div className="segmented" role="group" aria-label="Tone">
                {TONES.map(t => (
                  <button key={t.id || 'any'} type="button" aria-pressed={tone === t.id} onClick={() => setParam('tone', t.id)}>{t.label}</button>
                ))}
              </div>
            </div>
          </Card>

          {noSymbols ? (
            <NoSymbols view={view} />
          ) : stories.isError ? (
            <ErrorState title="News unavailable" description={stories.error.message} />
          ) : stories.isLoading || waiting ? (
            <Card className="news-feed"><StorySkeleton /></Card>
          ) : !items.length ? (
            <EmptyState title="No stories match" description="Try another event type, clear the search, or widen the view."
              action={filtered ? { label: 'Clear filters', onClick: () => setParams({}, { replace: true }) } : undefined} icon={RotateCcw} />
          ) : (
            <>
              <p className="news-count" aria-live="polite">
                <strong>{first.total}</strong> {first.total === 1 ? 'story' : 'stories'} from {first.articles} articles in the last three weeks
                {view === 'holdings' && ` on your ${mine.held.length} holding${mine.held.length === 1 ? '' : 's'}`}
                {stories.isFetching && !stories.isFetchingNextPage && <span className="news-count__busy"> · updating…</span>}
              </p>
              <Card className="news-feed">
                <ul className="story-list">
                  {items.map(s => (
                    <li key={s.id}><StoryCard story={s} bySymbol={bySymbol} held={held} watched={watched} /></li>
                  ))}
                </ul>
                {stories.hasNextPage && (
                  <div className="news-more">
                    <Button variant="secondary" onClick={() => stories.fetchNextPage()} disabled={stories.isFetchingNextPage}>
                      {stories.isFetchingNextPage ? 'Loading…' : `Show more (${first.total - items.length} left)`}
                    </Button>
                  </div>
                )}
              </Card>
              <p className="news-note">
                Headlines and summaries come from the publishers' RSS feeds (Economic Times, Business Standard, Mint, BusinessLine,
                Business Today, NDTV Profit), collected every 30 minutes on weekdays from 8:00 to 17:30 and again each evening. Stocks are matched by company name and event tags by headline,
                both automatically, so the odd one is wrong.
              </p>
            </>
          )}
        </div>

        <aside className="news-rail" aria-label="Upcoming results">
          <ResultsRail symbols={mine.all.length ? mine.all : callSymbols.slice(0, 40)} personal={mine.all.length > 0}
            bySymbol={bySymbol} held={held} />
        </aside>
      </div>
    </div>
  )
}

function NoSymbols({ view }) {
  const navigate = useNavigate()
  if (view === 'calls') return <EmptyState title="No calls today" description="There are no BUY or SELL calls in today's snapshot." />
  return (
    <EmptyState
      title={view === 'holdings' ? 'No holdings yet' : 'No stocks yet'}
      description={view === 'holdings'
        ? 'Add what you own in My Positions and this view shows only news about those stocks.'
        : 'Add positions or star stocks on their pages, and this view shows only news about them.'}
      action={{ label: 'Open My Positions', onClick: () => navigate('/positions') }}
    />
  )
}

function StorySkeleton() {
  return (
    <ul className="story-list" aria-busy="true" aria-label="Loading stories">
      {Array.from({ length: 6 }, (_, i) => (
        <li key={i} className="story">
          <Skeleton style={{ width: '30%' }} />
          <Skeleton style={{ width: '85%', height: '1.1rem' }} />
          <Skeleton style={{ width: '60%' }} />
        </li>
      ))}
    </ul>
  )
}

/** The next results dates for the user's stocks (or today's call stocks), from the snapshot. */
function ResultsRail({ symbols, personal, bySymbol, held }) {
  const rows = useMemo(() => (bySymbol ? symbols.map(s => bySymbol.get(s)).filter(r => r?.res_date && daysFromToday(r.res_date) >= 0) : [])
    .sort((a, b) => a.res_date.localeCompare(b.res_date)).slice(0, 8), [symbols, bySymbol])
  return (
    <Card className="panel news-rail__card">
      <div className="panel-head">
        <div>
          <h2>Results ahead</h2>
          <p>{personal ? 'Your holdings and watchlist' : "Today's BUY and SELL calls"}</p>
        </div>
      </div>
      {rows.length ? (
        <ul className="rail-results">
          {rows.map(r => (
            <li key={r.symbol}>
              <Link to={`/stocks/${encodeURIComponent(r.symbol)}?tab=news`} className="rail-results__stock">
                <strong>{r.symbol}</strong>
                {held.has(r.symbol) && <span className="rail-results__held">held</span>}
              </Link>
              <span className="rail-results__date" title={r.res_est ? 'Estimate: about a quarter after the last results, capped at the SEBI deadline' : 'Board meeting announced to NSE'}>
                {r.res_est ? '≈ ' : ''}{formatDay(r.res_date, { weekday: false })}
                <span>{r.res_est ? 'estimate' : relativeDays(r.res_date)}</span>
              </span>
              <CallBadge call={r.call} />
            </li>
          ))}
        </ul>
      ) : (
        <p className="panel-foot">No results dates on file for these stocks.</p>
      )}
      <Link to="/calendar" className="rail-results__all section-link">Full results calendar<ArrowRight size={14} aria-hidden="true" /></Link>
    </Card>
  )
}
