import { ShieldCheck, ShieldQuestion, TriangleAlert } from 'lucide-react'
import { Badge } from '../common/Badge'
import { Card } from '../common/Card'
import { useStockFlags } from '../../hooks/useFlags'
import { formatDate } from '../../utils/callFormat'
import './red-flags.css'

const STATE_TEXT = { flag: 'Flag', ok: 'No flag', unknown: 'Unknown', not_applicable: 'Not checked' }

const count = (n, word) => `${n} ${word}${n === 1 ? '' : 's'}`

/** What the news review did, in one line. No news is stated, never counted as good news. */
function newsLine(news) {
  if (!news) return 'News not reviewed yet.'
  if (news.state === 'no_news') return `No news found in the last 30 days, so there was nothing to review.`
  if (news.state === 'partial') return `${news.read} of ${count(news.articles, 'news report')} reviewed so far.`
  return `${count(news.articles, 'news report')} from the last 30 days reviewed by AI (headlines and summaries only).`
}

/** List cell. "None found" needs both the numbers and the news; anything less is "Not reviewed". */
export function FlagBadge({ flags }) {
  if (!flags) return <span className="cell-muted">—</span>
  if (flags.status === 'caution') {
    return <Badge tone="warning" title={flags.flags.join(', ')}><TriangleAlert size={12} aria-hidden="true" />Caution</Badge>
  }
  const missing = flags.counts.unknown ? ` ${count(flags.counts.unknown, 'check')} had no data.` : ''
  if (flags.status === 'no_flags') {
    return <span title={`Numbers and recent news checked. This does not mean the stock is safe.${missing}`}>None found</span>
  }
  const why = { no_news: 'No recent news to review.', partial: 'News only partly reviewed.', reviewed: 'Key numbers are missing.' }
  return <span className="cell-muted" title={`${why[flags.news_state] ?? 'News not reviewed yet.'}${missing}`}>Not reviewed</span>
}

/** The words the flag rests on, with a link to the report they came from. */
function Evidence({ finding }) {
  const [first] = finding.evidence
  return (
    <span className="red-flags__evidence">
      <q>{first.quote}</q>{' '}
      <a href={first.url} target="_blank" rel="noopener noreferrer">{first.source}</a>, {formatDate(first.published_at.slice(0, 10))}
      {finding.reports > 1 && ` · ${count(finding.reports - 1, 'more report')}`}
    </span>
  )
}

/** One stock's red-flag checks, stored nightly. Facts shown next to the call, not part of it. */
export function RedFlagCard({ symbol, date }) {
  const { data, isError } = useStockFlags(symbol, date)
  if (isError) return <Card className="red-flags"><p className="red-flags__note">Red-flag checks could not be loaded.</p></Card>
  if (!data) return null
  const { findings, news, status, counts, checked_at: checkedAt } = data.data
  const flagged = [...(news?.findings ?? []), ...findings.filter(f => f.state === 'flag')]
  const caution = status === 'caution'
  const nothingChecked = counts.flag + counts.ok === 0
  const clear = status === 'no_flags'
  const Icon = caution ? TriangleAlert : clear ? ShieldCheck : ShieldQuestion
  return (
    <Card className={`red-flags ${caution ? 'red-flags--caution' : ''}`.trim()}>
      <h3 className="red-flags__title">
        <Icon size={15} aria-hidden="true" />
        {caution ? `Caution: ${flagged.map(f => f.title.toLowerCase()).join(', ')}`
          : clear ? 'No red flags found' : nothingChecked ? 'Not reviewed' : 'Not fully reviewed'}
      </h3>
      {caution ? (
        <ul className="red-flags__reasons">
          {flagged.map(f => <li key={f.check}>{f.text}{f.evidence && <Evidence finding={f} />}</li>)}
        </ul>
      ) : (
        <p className="red-flags__summary">
          {nothingChecked ? 'None of the checks had usable data.' : 'No flag in the numbers we could check. This does not mean the stock is safe.'}
        </p>
      )}
      <p className="red-flags__summary">{newsLine(news)}</p>
      <details className="red-flags__details">
        <summary>
          All {findings.length} number checks{counts.unknown > 0 && ` · ${counts.unknown} unknown`}
        </summary>
        <ul>
          {findings.map(f => (
            <li key={f.check}>
              <span className="red-flags__check"><strong>{f.title}</strong>
                <span className={`red-flags__state red-flags__state--${f.state}`}>{STATE_TEXT[f.state]}</span></span>
              <span>{f.text}</span>
              {f.data_date && <span className="red-flags__source">{f.source} · data of {formatDate(f.data_date)}</span>}
            </li>
          ))}
        </ul>
      </details>
      <p className="red-flags__note">
        Not part of the call. {news?.findings?.length > 0 && 'News flags are written by AI and can be wrong; read the source. '}Checked {formatDate(checkedAt.slice(0, 10))}. We have not yet
        measured whether these flags predict returns.
      </p>
    </Card>
  )
}
