import { HandCoins, TriangleAlert } from 'lucide-react'
import { Card } from '../common/Card'
import { formatDate } from '../../utils/callFormat'

const EVENT_TEXT = { Creation: 'pledged', Release: 'released', Invocation: 'invoked by lender' }

/**
 * Promoter pledge activity in the last 90 sessions (SEBI SAST Reg. 31 disclosures).
 * A fact shown next to the call, not part of it. `pledges` is meta.pledges from /api/market/stock.
 */
export function PledgeCard({ pledges }) {
  if (!pledges) return null
  const warn = pledges.status === 'warning'
  const Icon = warn ? TriangleAlert : HandCoins
  const counts = [
    pledges.created && `${pledges.created} new pledge${pledges.created === 1 ? '' : 's'}`,
    pledges.released && `${pledges.released} release${pledges.released === 1 ? '' : 's'}`,
    pledges.invoked && `${pledges.invoked} invoked by a lender`,
  ].filter(Boolean).join(' · ')
  const who = pledges.promoters.length > 2
    ? `${pledges.promoters.slice(0, 2).join(', ')} and ${pledges.promoters.length - 2} more`
    : pledges.promoters.join(' and ')
  return (
    <Card className={`pledge-card ${warn ? 'pledge-card--warning' : ''}`.trim()}>
      <h3 className="pledge-card__title">
        <Icon size={15} aria-hidden="true" />
        {warn
          ? (pledges.invoked ? 'A lender invoked a promoter pledge' : 'Promoters pledged more shares')
          : pledges.status === 'released' ? 'Promoters released pledged shares' : 'Promoter pledge activity'}
      </h3>
      <p className="pledge-card__summary">
        Since {formatDate(pledges.since)} (last {pledges.window_sessions} sessions): {counts}.{who && <> By {who}.</>}
      </p>
      <ul className="pledge-card__events">
        {pledges.latest.slice(0, 3).map(e => (
          <li key={e.id}>
            <span className="mono">{formatDate(e.broadcast.slice(0, 10))}</span>
            <span>{EVENT_TEXT[e.event] ?? e.event}{e.shares ? ` · ${e.shares.toLocaleString('en-IN')} shares` : ''}</span>
            {e.attachment && <a href={e.attachment} target="_blank" rel="noreferrer">filing</a>}
          </li>
        ))}
      </ul>
      <p className="pledge-card__note">
        Not part of the call. In 2016–2026 data, stocks where promoters pledged more than they released over
        3 months did slightly worse over the next 3 months on average; a small but consistent effect.
      </p>
    </Card>
  )
}
