import { useEffect, useRef } from 'react'
import { Link } from 'react-router-dom'
import { BriefcaseBusiness, CalendarClock, ExternalLink, Info, Lock, X } from 'lucide-react'
import { CallBadge } from '../calls/CallParts'
import { Pct } from '../market/Pct'
import { Skeleton } from '../common/Skeleton'
import { useArticleReader, useArticleText, useNewsArticle } from '../../hooks/useNews'
import { useMarketSnapshot } from '../../hooks/useMarket'
import { useHoldingsBySymbol } from '../../hooks/usePositions'
import { useWatchlist } from '../../context/WatchlistContext'
import { formatNumber, formatRelativeTime } from '../../utils/marketFormat'
import { formatDay, hostOf, readingMinutes, relativeDays } from '../../utils/newsFormat'
import { EventTag, SymbolChip } from './NewsParts'
import './news.css'

/** The article reader. Mounted once in the app layout; opens whenever the URL has ?article=<id>. */
export function ArticleReader() {
  const { current } = useArticleReader()
  if (!current) return null
  return <ReaderPanel key={current} id={current} />
}

const FOCUSABLE = 'a[href], button:not([disabled]), [tabindex]:not([tabindex="-1"])'

function ReaderPanel({ id }) {
  const { close, open } = useArticleReader()
  const article = useNewsArticle(id)
  const text = useArticleText(id)
  const snapshot = useMarketSnapshot()
  const holdings = useHoldingsBySymbol()
  const { tickers } = useWatchlist()
  const panelRef = useRef(null)
  const closeRef = useRef(null)

  // Esc closes, Tab stays inside the panel, the page underneath does not scroll, focus goes back on close.
  useEffect(() => {
    const before = document.activeElement
    const overflow = document.body.style.overflow
    document.body.style.overflow = 'hidden'
    closeRef.current?.focus()
    const onKey = (e) => {
      if (e.key === 'Escape') { e.preventDefault(); close() }
      if (e.key !== 'Tab' || !panelRef.current) return
      const items = [...panelRef.current.querySelectorAll(FOCUSABLE)]
      if (!items.length) return
      const first = items[0]
      const last = items[items.length - 1]
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus() }
      else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus() }
    }
    document.addEventListener('keydown', onKey)
    return () => {
      document.removeEventListener('keydown', onKey)
      document.body.style.overflow = overflow
      if (before && typeof before.focus === 'function') before.focus({ preventScroll: true })
    }
  }, [close])

  const meta = article.data?.data
  const body = text.data?.data
  const source = meta?.source ?? body?.source
  const url = meta?.url ?? body?.url
  const title = meta?.title ?? body?.title
  const summary = meta?.summary ?? body?.summary
  const bySymbol = snapshot.data?.bySymbol
  const watched = new Set(tickers)

  return (
    <div className="reader-layer">
      <button type="button" className="reader-backdrop" aria-label="Close article" tabIndex={-1} onClick={close} />
      <aside ref={panelRef} className="reader" role="dialog" aria-modal="true" aria-labelledby="reader-title">
        <header className="reader__bar">
          <span className="reader__source">{source ?? 'Article'}</span>
          <div className="reader__actions">
            {url && (
              <a className="reader__original" href={url} target="_blank" rel="noopener noreferrer">
                Original<ExternalLink size={14} aria-hidden="true" />
              </a>
            )}
            <button ref={closeRef} type="button" className="reader__close" onClick={close} aria-label="Close article">
              <X size={18} aria-hidden="true" />
            </button>
          </div>
        </header>

        <div className="reader__scroll">
          {article.isError ? (
            <div className="reader__notice">
              <Info size={16} aria-hidden="true" />
              <p>{article.error.status === 404 ? 'This article is no longer available. Articles are kept for three weeks.' : article.error.message}</p>
            </div>
          ) : (
            <>
              <div className="reader__meta">
                {meta?.published_at && <time dateTime={meta.published_at}>{new Date(meta.published_at).toLocaleString('en-IN', { dateStyle: 'medium', timeStyle: 'short' })}</time>}
                {body?.author && <span>By {body.author}</span>}
                {body?.status === 'ok' && <span>{readingMinutes(body.words)} min read</span>}
              </div>
              {title ? <h2 id="reader-title" className="reader__title">{title}</h2> : <Skeleton className="reader__skeleton" style={{ height: '2rem', width: '80%' }} />}
              {meta && (meta.symbols.length > 0 || meta.events.length > 0) && (
                <div className="reader__tags">
                  {meta.symbols.map(s => <SymbolChip key={s} symbol={s} row={bySymbol?.get(s)} held={holdings.has(s)} watched={watched.has(s)} />)}
                  {meta.events.map(e => <EventTag key={e} event={e} short={false} />)}
                </div>
              )}

              <ArticleBody text={text} body={body} summary={summary} source={source} url={url} />

              {meta?.symbols?.length > 0 && bySymbol && (
                <StocksInStory symbols={meta.symbols} bySymbol={bySymbol} holdings={holdings} />
              )}

              {meta?.coverage?.length > 0 && (
                <section className="reader__section">
                  <h3>Also reported by</h3>
                  <ul className="reader__coverage">
                    {meta.coverage.map(c => (
                      <li key={c.id}>
                        <button type="button" onClick={() => open(c.id)}>
                          <span className="reader__coverage-source">{c.source} · {formatRelativeTime(c.published_at)}</span>
                          <span>{c.title}</span>
                        </button>
                      </li>
                    ))}
                  </ul>
                </section>
              )}

              {source && (
                <p className="reader__credit">
                  Article © {source}. {body?.status === 'ok'
                    ? <>The text was read from {hostOf(url)} when you opened it; StockIntel does not store articles. </>
                    : null}
                  Open the original for images, tables and any later corrections.
                  {meta?.sentiment && meta.sentiment !== 'UNSCORED' && (
                    <> Tone (FinBERT, headline and summary): {meta.sentiment.toLowerCase()}; it describes the article, not the stock.</>
                  )}
                </p>
              )}
            </>
          )}
        </div>
      </aside>
    </div>
  )
}

function ArticleBody({ text, body, summary, source, url }) {
  if (text.isLoading) {
    return (
      <div className="reader__body" aria-busy="true">
        {summary && <p className="reader__standfirst">{summary}</p>}
        <p className="reader__loading">Fetching the article from {source ?? 'the publisher'}…</p>
        {[92, 100, 85, 97, 60].map((w, i) => <Skeleton key={i} className="reader__skeleton" style={{ width: `${w}%` }} />)}
      </div>
    )
  }
  if (body?.status === 'ok') {
    const headings = new Set(body.headings ?? [])
    return (
      <div className="reader__body">
        {body.paragraphs.map((p, i) => (headings.has(i) ? <h3 key={i}>{p}</h3> : <p key={i}>{p}</p>))}
      </div>
    )
  }
  const notice = {
    paywalled: { icon: Lock, text: `This is a subscriber article on ${source}. Here is the publisher's summary; the full story is on their site.` },
    summary_only: { icon: Info, text: 'Full articles are switched off on this site. Here is the publisher\'s summary.' },
  }[body?.status] ?? {
    icon: Info,
    text: `The full text could not be loaded${body?.reason ? ` (${body.reason})` : text.isError ? ` (${text.error.message})` : ''}. Here is the publisher's summary.`,
  }
  const Icon = notice.icon
  return (
    <div className="reader__body">
      <div className="reader__notice"><Icon size={16} aria-hidden="true" /><p>{notice.text}</p></div>
      {summary ? <p className="reader__standfirst">{summary}</p> : <p className="reader__loading">The publisher gave no summary for this article.</p>}
      {url && (
        <a className="reader__cta" href={url} target="_blank" rel="noopener noreferrer">
          Read the full article on {source}<ExternalLink size={14} aria-hidden="true" />
        </a>
      )}
    </div>
  )
}

/** The calls on the stocks the article names: news attaches to calls. */
function StocksInStory({ symbols, bySymbol, holdings }) {
  const rows = symbols.map(s => bySymbol.get(s)).filter(Boolean).slice(0, 5)
  if (!rows.length) return null
  return (
    <section className="reader__section">
      <h3>Stocks in this story</h3>
      <ul className="reader__stocks">
        {rows.map(r => {
          const lots = holdings.get(r.symbol)
          return (
            <li key={r.symbol}>
              <Link to={`/stocks/${encodeURIComponent(r.symbol)}`} className="reader__stock-name">
                <strong>{r.symbol}</strong><span>{r.name}</span>
              </Link>
              <span className="reader__stock-price">
                <span className="mono">{r.close != null ? `₹${formatNumber(r.close, r.close >= 1000 ? 1 : 2)}` : '—'}</span>
                <Pct value={r.chg_pct} digits={2} />
              </span>
              <CallBadge call={r.call} />
              <span className="reader__stock-notes">
                {lots && <span><BriefcaseBusiness size={12} aria-hidden="true" />You hold {lots.length > 1 ? `${lots.length} lots` : 'it'}</span>}
                {r.res_date && (
                  <span title={r.res_est ? 'Estimated from the last results date and the SEBI deadline' : 'Board meeting announced to NSE'}>
                    <CalendarClock size={12} aria-hidden="true" />
                    Results {r.res_est ? '≈ ' : ''}{formatDay(r.res_date, { weekday: false })} ({relativeDays(r.res_date)})
                  </span>
                )}
              </span>
            </li>
          )
        })}
      </ul>
    </section>
  )
}
