import { Card } from '../common/Card'
import { formatCurrency } from '../../utils/formatters'
import { CallBadge, CallSince, LevelValue, OutcomeBar, ReasonList } from './CallParts'
import { formatChance, formatDate } from '../../utils/callFormat'
import './calls.css'

/**
 * One stock's Investor-mode call: what to do (holder / new buyer), the trade
 * plan and why. `call` is a record from /api/calls; `spec` is meta.spec.
 */
export function InvestorCallCard({ call, spec, compact = false }) {
  const text = spec?.call_text?.[call.call] ?? {}
  const isBuy = call.call === 'BUY'
  return (
    <Card className="investor-call-card">
      <div className="investor-call-card__head">
        <span className="investor-call-card__call">
          <CallBadge call={call.call} className="investor-call-card__badge" />
          <CallSince call={call} />
        </span>
        <span className="investor-call-card__rank">
          Rank <strong className="mono">{call.rank}</strong> of {call.universe_size}
        </span>
      </div>

      <dl className="investor-call-card__advice">
        <div><dt>If you hold it</dt><dd>{text.holder}</dd></div>
        <div><dt>If you don&apos;t</dt><dd>{text.new}</dd></div>
      </dl>

      {isBuy ? (
        <>
          <div className="plan-grid">
            <div><span>Reference price</span><strong className="mono">{formatCurrency(call.ref_price)}</strong></div>
            <div><span>Stop-loss</span><LevelValue price={call.stop_price} pct={-call.stop_pct} tone="negative" /></div>
            <div><span>Target</span><LevelValue price={call.target_price} pct={call.target_pct} tone="positive" /></div>
            <div><span>Review by</span><strong className="mono">{formatDate(call.review_date)}</strong></div>
          </div>
          <OutcomeBar pTarget={call.p_target} pTimeout={call.p_timeout} pStop={call.p_stop} />
        </>
      ) : (
        <div className="plan-grid">
          <div><span>Price</span><strong className="mono">{formatCurrency(call.ref_price)}</strong></div>
          <div><span>Chance a 3-month BUY would hit its target first</span><strong className="mono">{formatChance(call.p_target)}</strong></div>
          <p className="investor-call-card__hint">
            Stop-loss and target are given for BUY calls. Already holding it? Add it in My Positions for a plan built from your own buy price.
          </p>
        </div>
      )}

      {!compact && (
        <div className="investor-call-card__reasons">
          <div><h3>In favour</h3><ReasonList reasons={call.reasons_for} tone="positive" /></div>
          <div><h3>Against</h3><ReasonList reasons={call.reasons_against} tone="negative" /></div>
        </div>
      )}

      {call.notes && <p className="investor-call-card__note">{call.notes}</p>}

      <div className="investor-call-card__footer">
        <span className="text-muted">
          {spec?.label} · call for {formatDate(call.call_date)} · prices of {formatDate(call.data_through)}
        </span>
      </div>
    </Card>
  )
}
