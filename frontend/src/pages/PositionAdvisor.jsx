import { useEffect, useMemo, useState } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { BookmarkPlus } from 'lucide-react'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { ErrorState } from '../components/common/ErrorState'
import { LoadingState } from '../components/common/LoadingState'
import { PageHeader } from '../components/layout/PageHeader'
import { AdviceCard } from '../components/calls/AdviceCard'
import { fetchPositionAdvice } from '../api/calls'
import { useMarketSnapshot } from '../hooks/useMarket'
import { usePositionActions } from '../hooks/usePositions'
import './position-advisor.css'

const PROFILES = [
  { value: 'protect', label: 'Protect', hint: 'Stop-loss and target (recommended). Smaller average gain, much smaller worst cases.' },
  { value: 'patient', label: 'Patient', hint: 'No stop-loss; sell at the review date. Bigger average gain in testing, but much bigger losses on bad trades.' },
]


const today = () => new Date().toISOString().slice(0, 10)

export function PositionAdvisor() {
  const [params] = useSearchParams()
  const [form, setForm] = useState({
    symbol: (params.get('symbol') || '').toUpperCase(),
    buy_price: params.get('price') || '',
    buy_date: params.get('date') || '',
    profile: 'protect',
  })
  const snapshot = useMarketSnapshot()
  const symbols = useMemo(() => (snapshot.data?.stocks ?? []).map(r => r.symbol).sort(), [snapshot.data])
  const { create } = usePositionActions()
  const navigate = useNavigate()
  const [result, setResult] = useState(null)
  const [error, setError] = useState(null)
  const [loading, setLoading] = useState(false)

  const update = (key) => (e) => setForm(f => ({ ...f, [key]: key === 'symbol' ? e.target.value.toUpperCase() : e.target.value }))

  const submit = async (e) => {
    e?.preventDefault()
    setLoading(true)
    setError(null)
    try {
      setResult(await fetchPositionAdvice({ ...form, buy_price: Number(form.buy_price) }))
    } catch (err) {
      setResult(null)
      setError(err.message)
    } finally {
      setLoading(false)
    }
  }

  // Links from the call pages may carry symbol + price + date: check straight away.
  useEffect(() => {
    if (params.get('symbol') && params.get('price') && params.get('date')) submit()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  // Re-run when the profile changes after a result is shown.
  const setProfile = (value) => {
    setForm(f => ({ ...f, profile: value }))
  }
  useEffect(() => {
    if (result) submit()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [form.profile])

  const canSubmit = form.symbol && form.buy_price > 0 && form.buy_date

  return (
    <div className="advisor-workspace">
      <PageHeader title="Position Advisor"
        description="Tell us what you bought, when and at what price. We'll give you a stop-loss, a target and a review date, and tell you whether to hold, book profit or exit." />

      <div className="advisor-layout">
        <Card className="advisor-form-card">
          <form className="advisor-form" onSubmit={submit}>
            <label className="advisor-field">
              <span>Stock symbol (NSE)</span>
              <input list="advisor-symbols" value={form.symbol} onChange={update('symbol')} placeholder="e.g. RELIANCE"
                autoComplete="off" required />
              <datalist id="advisor-symbols">{symbols.map(s => <option key={s} value={s} />)}</datalist>
            </label>
            <label className="advisor-field">
              <span>Your buy price (₹ per share)</span>
              <input type="number" min="0" step="0.05" inputMode="decimal" value={form.buy_price} onChange={update('buy_price')}
                placeholder="e.g. 1235.30" required />
            </label>
            <label className="advisor-field">
              <span>Buy date</span>
              <input type="date" max={today()} value={form.buy_date} onChange={update('buy_date')} required />
            </label>
            <fieldset className="advisor-profiles">
              <legend>How do you want to manage risk?</legend>
              {PROFILES.map(p => (
                <label key={p.value} className={`advisor-profile ${form.profile === p.value ? 'advisor-profile--active' : ''}`}>
                  <input type="radio" name="profile" value={p.value} checked={form.profile === p.value}
                    onChange={() => setProfile(p.value)} />
                  <span><strong>{p.label}</strong><small>{p.hint}</small></span>
                </label>
              ))}
            </fieldset>
            <Button type="submit" disabled={!canSubmit || loading} className="full-width">
              {loading ? 'Checking…' : 'Get advice'}
            </Button>
            <p className="advisor-note">
              Prices are adjusted automatically for splits and bonuses since your purchase. Uses NSE closing data up to the last trading day.
            </p>
          </form>
        </Card>

        <div className="advisor-result">
          {loading && !result && <LoadingState label="Checking your position..." />}
          {error && <ErrorState title="Couldn't check this position" description={error} />}
          {!loading && !error && !result && (
            <Card className="advisor-placeholder">
              <h2>What you&apos;ll get</h2>
              <ul>
                <li><strong>One clear action</strong>: hold, book profit, exit, or review.</li>
                <li><strong>Your plan</strong>: stop-loss, target and review date, based on your price and the stock&apos;s normal daily range.</li>
                <li><strong>Today&apos;s model view</strong> of the stock (BUY / HOLD / SELL).</li>
              </ul>
              <p>Looking for something to buy? See today&apos;s <Link to="/calls">Calls</Link>. Tracking several holdings? Use <Link to="/positions">My Positions</Link>.</p>
            </Card>
          )}
          {result && (
            <AdviceCard advice={result} stale={loading}>
              <div className="advice-card__save">
                <Button variant="secondary" disabled={create.isPending}
                  onClick={() => create.mutate({ symbol: result.symbol, buy_price: result.buy_price, buy_date: result.buy_date, profile: result.profile },
                    { onSuccess: () => navigate('/positions') })}>
                  <BookmarkPlus size={16} aria-hidden="true" />{create.isPending ? 'Saving…' : 'Save to My Positions'}
                </Button>
                <span>Saved positions are checked every evening and flagged when the action changes.</span>
                {create.isError && <span className="text-down">{create.error.message}</span>}
              </div>
            </AdviceCard>
          )}
        </div>
      </div>
    </div>
  )
}
