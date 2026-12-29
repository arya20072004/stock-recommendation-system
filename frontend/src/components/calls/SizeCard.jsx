import { useState } from 'react'
import { Calculator } from 'lucide-react'
import { Button } from '../common/Button'
import { Card } from '../common/Card'
import { useSaveSizing, useSizing } from '../../hooks/useShortlist'
import { formatCurrency } from '../../utils/formatters'
import './shortlist.css'

/** How many shares of a BUY fit the user's capital and risk. The server does the arithmetic. */
export function SizeCard({ call }) {
  const { data, isError } = useSizing()
  const [editing, setEditing] = useState(false)
  if (call.call !== 'BUY') return null
  if (isError) return <Card className="size-card"><p className="size-card__note">Position size could not be loaded.</p></Card>
  if (!data || data.meta.call_date !== call.call_date) return null      // sizes exist for the latest calls only
  const { settings, max_stock_pct: cap } = data.meta
  const size = data.data[call.symbol]
  return (
    <Card className="size-card">
      <div className="size-card__head">
        <h3><Calculator size={15} aria-hidden="true" />{settings && size ? sizeTitle(size) : 'How much to buy'}</h3>
        {settings && !editing && <button type="button" className="link-button" onClick={() => setEditing(true)}>Change</button>}
      </div>
      {!settings || editing
        ? <SettingsForm meta={data.meta} onDone={() => setEditing(false)} />
        : size && <SizeResult size={size} call={call} settings={settings} cap={cap} />}
    </Card>
  )
}

const sizeTitle = (s) => (s.shares ? `Up to ${s.shares.toLocaleString('en-IN')} share${s.shares === 1 ? '' : 's'}` : 'Too large for your limits')

function SizeResult({ size, call, settings, cap }) {
  const why = size.limited_by === 'risk'
    ? `the stop-loss would cost at most ${settings.risk_pct}% of your ${formatCurrency(settings.capital)}`
    : `no more than ${cap}% of your ${formatCurrency(settings.capital)} goes into one stock`
  return (
    <>
      {size.shares ? (
        <>
          <p>About <strong>{formatCurrency(size.amount)}</strong> ({size.amount_pct}% of your capital). If it is sold at the stop-loss, you lose
            about <strong>{formatCurrency(size.loss_at_stop)}</strong> ({size.loss_pct}%).</p>
          <details>
            <summary>How this is worked out</summary>
            <p>Bought at {formatCurrency(call.ref_price)} with the stop-loss at {formatCurrency(call.stop_price)}, each share risks {formatCurrency(size.loss_per_share)}.
              The number of shares is set so that {why}. Charges, and anything you already hold, are not counted.</p>
          </details>
        </>
      ) : (
        <p>One share costs {formatCurrency(call.ref_price)} and risks {formatCurrency(size.loss_per_share)} at the stop-loss. That is more than your limits allow.</p>
      )}
      <p className="size-card__note">
        You can lose more than this: after a sudden fall, a stop-loss may sell at a lower price or find no buyer. This is a calculation, not advice.
      </p>
    </>
  )
}

function SettingsForm({ meta, onDone }) {
  const save = useSaveSizing()
  const [values, setValues] = useState({ capital: meta.settings?.capital ?? '', risk_pct: meta.settings?.risk_pct ?? meta.default_risk_pct })
  const set = (key) => (e) => setValues(v => ({ ...v, [key]: e.target.value }))
  const submit = (e) => {
    e.preventDefault()
    save.mutate({ capital: Number(values.capital), risk_pct: Number(values.risk_pct) }, { onSuccess: onDone })
  }
  return (
    <form className="size-form" onSubmit={submit}>
      <label><span>Money you plan to invest (₹)</span>
        <input type="number" min="1000" step="any" inputMode="decimal" value={values.capital} onChange={set('capital')} placeholder="e.g. 100000" required /></label>
      <label><span>Most you would lose on one trade (%)</span>
        <input type="number" min="0.1" max="5" step="0.1" inputMode="decimal" value={values.risk_pct} onChange={set('risk_pct')} required /></label>
      {save.isError && <p className="text-down" role="alert">{save.error.message}</p>}
      <div className="size-form__buttons">
        <Button type="submit" disabled={save.isPending}>{save.isPending ? 'Saving…' : 'Show share count'}</Button>
        {meta.settings && <Button variant="ghost" onClick={onDone}>Cancel</Button>}
        {meta.settings && <Button variant="ghost" disabled={save.isPending} onClick={() => save.mutate({ capital: null }, { onSuccess: onDone })}>Remove my details</Button>}
      </div>
      <p className="size-card__note">Saved to your account and used for every BUY.</p>
    </form>
  )
}
