import { useState } from 'react'
import { ChevronDown, Layers } from 'lucide-react'
import { useArticleReader } from '../../hooks/useNews'
import { formatRelativeTime } from '../../utils/marketFormat'
import { EventTag, SourceTime, SymbolChip } from './NewsParts'
import './news.css'

const SENTIMENT = { POSITIVE: 'Positive', NEGATIVE: 'Negative' }

/**
 * One story: the lead article (opens in the reader), the stocks it names with their calls, its event
 * tags, and the other publishers' coverage of the same news folded underneath.
 *
 * `bySymbol` (snapshot rows), `held` / `watched` (Sets of symbols) mark the stocks.
 */
export function StoryCard({ story, bySymbol, held, watched, focusSymbol, compact = false, maxSymbols = 6 }) {
  const { open } = useArticleReader()
  const [expanded, setExpanded] = useState(false)
  const coverage = story.coverage ?? []
  const others = (story.sources ?? []).filter(s => s !== story.source)
  // The stock this list is about first, then held, then the rest.
  const symbols = [...story.symbols].sort((a, b) => (b === focusSymbol) - (a === focusSymbol) || (held?.has(b) ?? 0) - (held?.has(a) ?? 0))
  const shown = symbols.slice(0, maxSymbols)
  const sentiment = SENTIMENT[story.sentiment]

  return (
    <article className={`story ${compact ? 'story--compact' : ''}`.trim()}>
      <div className="story__meta">
        <SourceTime source={story.source} at={story.published_at} />
        {coverage.length > 0 && (
          <button type="button" className="story__more" aria-expanded={expanded} onClick={() => setExpanded(v => !v)}>
            <Layers size={12} aria-hidden="true" />
            {others.length ? `+${others.length} source${others.length > 1 ? 's' : ''}` : `${coverage.length} more`}
            <ChevronDown size={12} aria-hidden="true" className="story__chevron" />
          </button>
        )}
      </div>
      <h3 className="story__title">
        <button type="button" onClick={() => open(story.id)}>{story.title}</button>
      </h3>
      {!compact && story.summary && <p className="story__summary">{story.summary}</p>}
      {(shown.length > 0 || story.events.length > 0 || sentiment) && (
        <div className="story__foot">
          {shown.map(s => <SymbolChip key={s} symbol={s} row={bySymbol?.get(s)} held={held?.has(s)} watched={watched?.has(s)} />)}
          {symbols.length > shown.length && <span className="story__extra">+{symbols.length - shown.length}</span>}
          {story.events.map(e => <EventTag key={e} event={e} />)}
          {sentiment && !compact && (
            <span className={`story__sentiment story__sentiment--${story.sentiment.toLowerCase()}`} title="FinBERT reading of the headline and summary (describes the article, not the stock)">
              {sentiment}
            </span>
          )}
        </div>
      )}
      {expanded && (
        <ul className="story__coverage">
          {coverage.map(c => (
            <li key={c.id}>
              <button type="button" onClick={() => open(c.id)}>
                <span className="story__coverage-source">{c.source}</span>
                <span className="story__coverage-title">{c.title}</span>
                <time dateTime={c.published_at}>{formatRelativeTime(c.published_at)}</time>
              </button>
            </li>
          ))}
        </ul>
      )}
    </article>
  )
}
