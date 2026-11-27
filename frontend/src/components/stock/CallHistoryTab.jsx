import { Card } from '../common/Card'
import { EmptyState } from '../common/EmptyState'
import { CallBadge } from '../calls/CallParts'
import { formatDate, formatPct } from '../../utils/callFormat'
import { formatNumber } from '../../utils/marketFormat'

const OUTCOMES = { TARGET: 'Target hit', STOP: 'Stop-loss hit', TIMEOUT: 'Closed at review date' }

/** Every Investor call made for this stock, newest first, with the result once the 60 sessions are over. */
export function CallHistoryTab({ history, isLoading }) {
  if (isLoading) return <Card><p className="tab-note">Loading calls…</p></Card>
  const rows = [...(history?.data ?? [])].reverse()
  if (!rows.length) return <EmptyState title="No calls yet" description="This stock has not been on an Investor call sheet yet." />
  return (
    <div className="call-history">
      <p className="tab-note">
        One call per trading day. A BUY plan runs for 60 sessions (about 3 months) and is scored when it ends:
        target hit, stop-loss hit, or closed at the review date. Return vs market compares the stock with the average stock over the same 60 sessions.
      </p>
      <Card className="table-card">
        <div className="table-scroll">
          <table className="data-grid">
            <thead>
              <tr>
                <th scope="col">Call for</th>
                <th scope="col">Call</th>
                <th scope="col" className="num">Rank</th>
                <th scope="col" className="num">Price</th>
                <th scope="col" className="num">Stop-loss</th>
                <th scope="col" className="num">Target</th>
                <th scope="col" className="num">Target first</th>
                <th scope="col">Result</th>
                <th scope="col" className="num">Return vs market</th>
              </tr>
            </thead>
            <tbody>
              {rows.map(c => {
                const isBuy = c.call === 'BUY'
                return (
                  <tr key={c.call_date}>
                    <th scope="row" className="mono">{formatDate(c.call_date)}</th>
                    <td><CallBadge call={c.call} /></td>
                    <td className="num mono">{c.rank ?? '—'}{c.universe_size ? <span className="text-muted"> / {c.universe_size}</span> : null}</td>
                    <td className="num mono">{formatNumber(c.ref_price)}</td>
                    <td className="num mono">{isBuy ? formatNumber(c.stop_price) : '—'}</td>
                    <td className="num mono">{isBuy ? formatNumber(c.target_price) : '—'}</td>
                    <td className="num mono">{c.p_target != null ? `${Math.round(c.p_target * 100)}%` : '—'}</td>
                    <td>{c.plan_outcome ? (OUTCOMES[c.plan_outcome] ?? c.plan_outcome) : <span className="text-muted">Open until {formatDate(c.review_date)}</span>}</td>
                    <td className={`num mono ${c.ret_60_excess > 0 ? 'text-up' : c.ret_60_excess < 0 ? 'text-down' : ''}`}>{formatPct(c.ret_60_excess)}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </Card>
    </div>
  )
}
