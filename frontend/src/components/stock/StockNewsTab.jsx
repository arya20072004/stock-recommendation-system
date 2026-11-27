import { useMemo, useState } from 'react'
import { Link } from 'react-router-dom'
import { CalendarClock } from 'lucide-react'
import { Card } from '../common/Card'
import { EmptyState } from '../common/EmptyState'
import { Pct } from '../market/Pct'
import { StoryCard } from '../news/StoryCard'
import { useMarketSnapshot } from '../../hooks/useMarket'
import { useMySymbols, useResultsCalendar } from '../../hooks/useNews'
import { EVENTS, EVENT_KEYS, MEETING_KINDS, addDays, formatDay, relativeDays, todayIST } from '../../utils/newsFormat'
import '../news/news.css'

/** News on one stock, grouped by story, with its results dates and how it moved on past results. */
export function StockNewsTab({ news, isLoading, isError, row }) {
  const snapshot = useMarketSnapshot()
  const mine = useMySymbols()
  const held = useMemo(() => new Set(mine.held), [mine.held])
  const watched = useMemo(() => new Set(mine.watched), [mine.watched])
  const [event, setEvent] = useState('')

  const stories = useMemo(() => news?.data ?? [], [news])
  const counts = useMemo(() => {
    const c = {}
    for (const s of stories) for (const e of s.events) c[e] = (c[e] ?? 0) + 1
    return c
  }, [stories])
  const shown = event ? stories.filter(s => s.events.includes(event)) : stories

  return (
    <div className="stock-news">
      <ResultsStrip row={row} />
      {isLoading ? (
        <Card><p className="tab-note">Loading news…</p></Card>
      ) : isError ? (
        <EmptyState title="News unavailable" description="The news database could not be reached." />
      ) : !stories.length ? (
        <EmptyState title="No recent news" description={`No article in the last three weeks mentioned ${row.name} in the publisher feeds we follow.`} />
      ) : (
        <>
          {Object.keys(counts).length > 0 && (
            <div className="chip-row" role="group" aria-label="Event type">
              <button type="button" className="chip" aria-pressed={!event} onClick={() => setEvent('')}>
                All<span className="chip__count">{stories.length}</span>
              </button>
              {EVENT_KEYS.filter(k => counts[k]).map(k => {
                const Icon = EVENTS[k].icon
                return (
                  <button key={k} type="button" className="chip" aria-pressed={event === k} onClick={() => setEvent(event === k ? '' : k)}>
                    <Icon size={13} aria-hidden="true" />{EVENTS[k].short ?? EVENTS[k].label}<span className="chip__count">{counts[k]}</span>
                  </button>
                )
              })}
            </div>
          )}
          <Card className="news-feed">
            <ul className="story-list">
              {shown.map(s => (
                <li key={s.id}>
                  <StoryCard story={s} bySymbol={snapshot.data?.bySymbol} held={held} watched={watched} focusSymbol={row.symbol} />
                </li>
              ))}
            </ul>
          </Card>
          <p className="tab-note">
            Stories from the last three weeks; coverage of the same news by several publishers is grouped. Open a headline to read it
            here. Tone is FinBERT's reading of the headline and summary and describes the article, not the stock.{' '}
            <Link to={`/news?q=${encodeURIComponent(row.symbol)}`} className="text-link">More on the news page</Link>
          </p>
        </>
      )}
    </div>
  )
}

/** Next results (announced or estimated) and the stock's move across its recent results. */
function ResultsStrip({ row }) {
  const today = todayIST()
  const calendar = useResultsCalendar({ symbols: row.symbol, from: addDays(today, -400), to: addDays(today, 120) })
  const next = calendar.data?.next?.[row.symbol]
  const events = calendar.data?.data ?? []
  const past = events.filter(e => e.kinds.includes('results') && e.date < today).sort((a, b) => b.date.localeCompare(a.date)).slice(0, 4)
  const otherUpcoming = events.filter(e => e.date >= today && !e.kinds.includes('results')).slice(0, 3)
  if (calendar.isLoading || (!next && !past.length && !otherUpcoming.length)) return null

  return (
    <Card className="results-strip">
      <div className="results-strip__next">
        <CalendarClock size={18} aria-hidden="true" />
        <div>
          <span className="results-strip__label">Next results{next?.quarter ? ` · ${next.quarter}` : ''}</span>
          {next?.date ? (
            <strong>
              {next.confirmed ? formatDay(next.date) : `≈ ${formatDay(next.date)}`}
              <span> {next.confirmed ? `· ${relativeDays(next.date)}, announced to NSE` : `· estimate, due by ${formatDay(next.deadline, { weekday: false })}`}</span>
            </strong>
          ) : <strong>Not known yet</strong>}
        </div>
      </div>
      {past.length > 0 && (
        <div className="results-strip__past">
          <span className="results-strip__label" title="Close of the session before the board meeting to the close of the session after it">Move on recent results</span>
          <ul>
            {past.map(e => (
              <li key={e.date}>
                <span>{formatDay(e.date, { weekday: false })}</span>
                <Pct value={e.reaction?.move} />
                {e.reaction?.excess != null && <span className="results-strip__vs">vs Nifty 500 <Pct value={e.reaction.excess} /></span>}
              </li>
            ))}
          </ul>
        </div>
      )}
      {otherUpcoming.length > 0 && (
        <div className="results-strip__past">
          <span className="results-strip__label">Other board meetings</span>
          <ul>
            {otherUpcoming.map(e => (
              <li key={`${e.date}${e.purpose}`}><span>{formatDay(e.date, { weekday: false })}</span><span>{e.kinds.map(k => MEETING_KINDS[k] ?? k).join(', ')}</span></li>
            ))}
          </ul>
        </div>
      )}
    </Card>
  )
}
