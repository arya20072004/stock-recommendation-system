import { useEffect, useMemo, useRef, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { BellRing, CircleAlert, Pencil, Plus, RotateCcw, ScanSearch, Trash2, Wallet, X } from 'lucide-react'
import { Badge } from '../components/common/Badge'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { LoadingState } from '../components/common/LoadingState'
import { PageHeader } from '../components/layout/PageHeader'
import { ActionBadge, AdviceCard } from '../components/calls/AdviceCard'
import { CallBadge } from '../components/calls/CallParts'
import { StockTable } from '../components/market/StockTable'
import { Pct } from '../components/market/Pct'
import { useMarketSnapshot } from '../hooks/useMarket'
import { usePositionActions, usePositions } from '../hooks/usePositions'
import { fetchPositionAdvice } from '../api/calls'
import { formatDate } from '../utils/callFormat'
import { formatCurrency } from '../utils/formatters'
import '../components/market/market.css'
import './positions.css'

const today = () => {
  const d = new Date()
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`
}
const rupees = (v) => (v === null || v === undefined ? '—' : formatCurrency(v))
const signedRupees = (v) => (v === null || v === undefined ? '—' : `${v > 0 ? '+' : v < 0 ? '−' : ''}${formatCurrency(Math.abs(v))}`)
const shortDate = (iso) => (iso ? new Date(`${iso}T00:00:00`).toLocaleDateString('en-IN', { day: 'numeric', month: 'short', year: '2-digit' }) : '—')
const toneOf = (v) => (v > 0 ? 'text-up' : v < 0 ? 'text-down' : '')

export function Positions() {
  const { data, isLoading, isError, error } = usePositions()
  const snapshot = useMarketSnapshot()
  const [params, setParams] = useSearchParams()
  const [form, setForm] = useState(null)        // null | { mode: 'add' | 'edit', position? }
  const [selectedId, setSelectedId] = useState(null)

  // The home page links to one position with /positions?show=<id>.
  useEffect(() => {
    if (!params.has('show')) return
    setSelectedId(Number(params.get('show')))
    const next = new URLSearchParams(params)
    next.delete('show')
    setParams(next, { replace: true })
    setTimeout(() => document.getElementById('position-detail')?.scrollIntoView({ block: 'start' }), 300)
  }, [params, setParams])

  // Links like /positions?add=TCS&price=3500 (from Calls and stock pages) open the form pre-filled;
  // &date=...&check=1 (old /advisor links) also checks the position straight away, without saving it.
  useEffect(() => {
    if (params.has('add')) {
      setForm({ mode: 'add', symbol: (params.get('add') || '').toUpperCase(), price: params.get('price') || '',
        date: params.get('date') || '', check: params.get('check') === '1' })
      const next = new URLSearchParams(params)
      for (const key of ['add', 'price', 'date', 'check']) next.delete(key)
      setParams(next, { replace: true })
    }
  }, [params, setParams])

  const items = useMemo(() => data?.data ?? [], [data])
  const open = useMemo(() => items.filter(p => p.status === 'OPEN').map(p => withMarket(p, snapshot.data)), [items, snapshot.data])
  const closed = useMemo(() => items.filter(p => p.status === 'CLOSED'), [items])
  const attention = open.filter(p => p.advice?.attention || p.error)
  const selected = open.find(p => p.id === selectedId) ?? closed.find(p => p.id === selectedId) ?? attention[0] ?? open[0]
  const meta = data?.meta
  const select = (id) => {
    setSelectedId(id)
    if (window.matchMedia('(max-width: 1599px)').matches) {
      setTimeout(() => document.getElementById('position-detail')?.scrollIntoView({ behavior: 'smooth', block: 'start' }), 0)
    }
  }

  const header = (
    <PageHeader title="My Positions"
      description="What you own, each with its own stop-loss, target and review date built from your buy price. Checked every evening after the close."
      actions={<Button onClick={() => setForm({ mode: 'add' })}><Plus size={16} aria-hidden="true" />Add position</Button>} />
  )

  if (isLoading) return <div className="positions-page">{header}<LoadingState label="Checking your positions..." /></div>
  if (isError) return <div className="positions-page">{header}<ErrorState title="Positions unavailable" description={error.message} /></div>

  return (
    <div className="positions-page">
      {header}

      {form && (
        <PositionForm key={form.position?.id ?? `${form.symbol ?? ''}-${form.mode}`} initial={form} snapshot={snapshot.data}
          onClose={() => setForm(null)} onSaved={(saved) => { setForm(null); setSelectedId(saved?.id ?? null) }} />
      )}

      {items.length === 0 ? (
        <EmptyState icon={Wallet} title="No positions yet"
          description="Add a stock you own with your buy price and date. You get a stop-loss, a target and a review date for it, and every evening the site checks whether to hold, book profit or exit."
          action={{ label: 'Add your first position', onClick: () => setForm({ mode: 'add' }) }} />
      ) : (
        <>
          <Totals meta={meta} />

          {attention.length > 0 && (
            <Card className="positions-attention" aria-labelledby="attention-heading">
              <h2 id="attention-heading"><BellRing size={16} aria-hidden="true" />Needs your attention</h2>
              <ul>
                {attention.map(p => (
                  <li key={p.id}>
                    <button type="button" className={`attention-item ${selected?.id === p.id ? 'is-active' : ''}`} onClick={() => select(p.id)}>
                      <span className="attention-item__top">
                        <strong>{p.symbol}</strong>
                        {p.advice ? <ActionBadge action={p.advice.action} /> : <Badge tone="warning">Not checked</Badge>}
                        {p.changed && <Badge tone="info" title={`Was ${p.previous_action.action} on ${formatDate(p.previous_action.as_of)}`}>New</Badge>}
                      </span>
                      <span className="attention-item__why">{p.advice?.why ?? p.error}</span>
                    </button>
                  </li>
                ))}
              </ul>
            </Card>
          )}

          <div className="positions-layout">
            <div className="positions-main">
              {open.length > 0 && (
                <Card className="panel">
                  <div className="panel-head">
                    <div>
                      <h2>Open positions</h2>
                      <p>{meta.as_of ? `Checked against the ${formatDate(meta.as_of)} close` : 'Waiting for prices'}{meta.changed ? ` · ${meta.changed} action${meta.changed > 1 ? 's' : ''} changed since the previous session` : ''}</p>
                    </div>
                  </div>
                  <StockTable rows={open} columns={OPEN_COLUMNS} rowKey={p => p.id} selected={selected?.id} onSelect={select}
                    defaultSort={{ key: 'action', dir: 'desc' }} caption="Open positions" />
                </Card>
              )}
              {closed.length > 0 && (
                <Card className="panel">
                  <div className="panel-head">
                    <div><h2>Closed positions</h2><p>Results use the prices you entered.</p></div>
                    {meta.realised_abs != null && <span className={`mono positions-realised ${toneOf(meta.realised_abs)}`}>Realised {signedRupees(meta.realised_abs)}</span>}
                  </div>
                  <StockTable rows={closed} columns={CLOSED_COLUMNS} rowKey={p => p.id} selected={selected?.id} onSelect={select}
                    defaultSort={{ key: 'sold', dir: 'desc' }} caption="Closed positions" />
                </Card>
              )}
            </div>
            {selected && (
              <aside id="position-detail" className="positions-detail" aria-label={`${selected.symbol} details`}>
                <PositionDetail key={selected.id} position={selected} onEdit={() => setForm({ mode: 'edit', position: selected })}
                  onGone={() => setSelectedId(null)} />
              </aside>
            )}
          </div>
          <p className="positions-footnote">
            Positions are stored on this computer&apos;s server (no account). The plan is the tested Investor plan: stop-loss 3× the
            stock&apos;s normal daily range below your price, target twice that distance above, review after 60 sessions. Not investment advice.
          </p>
        </>
      )}
    </div>
  )
}

function withMarket(position, snapshot) {
  const row = snapshot?.bySymbol.get(position.symbol)
  return { ...position, name: row?.name, sector: row?.sector, call: row?.call, chg_pct: row?.chg_pct }
}

const ACTION_RANK = { EXIT: 6, 'BOOK PROFIT': 5, "SELL (TIME'S UP)": 4, 'CONSIDER SELLING': 3, 'HOLD (RENEW PLAN)': 2, HOLD: 1 }

const OPEN_COLUMNS = [
  { key: 'stock', label: 'Stock', sticky: true, value: p => p.symbol, desc: false, render: p => (
    <Link to={`/stocks/${encodeURIComponent(p.symbol)}`} className="stock-link">
      <span className="stock-link__symbol">{p.symbol}</span>
      <span className="stock-link__name stock-link__name--full">{p.qty ? `${p.qty} sh · ` : ''}{shortDate(p.buy_date)}</span>
    </Link>
  ) },
  { key: 'action', label: 'Action', value: p => (p.error ? 7 : ACTION_RANK[p.advice?.action] ?? 0), render: p => (
    <span className="action-cell">
      {p.advice ? <ActionBadge action={p.advice.action} /> : <Badge tone="warning" title={p.error}><CircleAlert size={12} aria-hidden="true" />Not checked</Badge>}
      {p.changed && <Badge tone="info">New</Badge>}
    </span>
  ) },
  { key: 'buy', label: 'Buy price', align: 'right', value: p => p.buy_price, render: p => <span className="mono">{rupees(p.buy_price)}</span> },
  { key: 'last', label: 'Last close', align: 'right', value: p => p.advice?.last_price, render: p => (
    <span className="level-cell"><span className="mono">{rupees(p.advice?.last_price)}</span><Pct value={p.chg_pct} digits={2} /></span>
  ) },
  { key: 'pnl', label: 'Gain / loss', align: 'right', value: p => p.advice?.pnl, render: p => (
    <span className="level-cell"><Pct value={p.advice?.pnl} /><span className={`mono ${toneOf(p.advice?.pnl_abs)}`}>{p.advice?.pnl_abs != null ? signedRupees(p.advice.pnl_abs) : ''}</span></span>
  ) },
  { key: 'levels', label: 'Stop / target', align: 'right', value: p => p.advice?.stop, render: p => (
    p.advice?.profile === 'patient' ? <span className="cell-muted">Patient: none</span> : (
      <span className="level-cell"><span className="mono text-down">{rupees(p.advice?.stop)}</span><span className="mono text-up">{rupees(p.advice?.target)}</span></span>
    )
  ) },
  { key: 'review', label: 'Review by', value: p => p.advice?.review_date, render: p => (
    <span className="level-cell level-cell--start"><span className="mono">{shortDate(p.advice?.review_date)}</span>
      <span className="cell-muted">{p.advice ? (p.advice.sessions_left ? `${p.advice.sessions_left} left` : 'Period over') : ''}</span></span>
  ) },
  { key: 'call', label: 'Call', value: p => p.call, render: p => (p.call ? <CallBadge call={p.call} /> : <span className="cell-muted">—</span>) },
]

const CLOSED_COLUMNS = [
  { key: 'stock', label: 'Stock', sticky: true, value: p => p.symbol, desc: false, render: p => (
    <Link to={`/stocks/${encodeURIComponent(p.symbol)}`} className="stock-link">
      <span className="stock-link__symbol">{p.symbol}</span>
      <span className="stock-link__name">{p.qty ? `${p.qty} shares` : 'Quantity not given'}</span>
    </Link>
  ) },
  { key: 'bought', label: 'Bought', value: p => p.buy_date, render: p => <span className="level-cell level-cell--start"><span className="mono">{rupees(p.buy_price)}</span><span className="cell-muted">{formatDate(p.buy_date)}</span></span> },
  { key: 'sold', label: 'Sold', value: p => p.sell_date, render: p => <span className="level-cell level-cell--start"><span className="mono">{rupees(p.sell_price)}</span><span className="cell-muted">{formatDate(p.sell_date)}</span></span> },
  { key: 'result', label: 'Result', align: 'right', value: p => p.result?.pnl, render: p => (
    <span className="level-cell"><Pct value={p.result?.pnl} /><span className={`mono ${toneOf(p.result?.pnl_abs)}`}>{p.result?.pnl_abs != null ? signedRupees(p.result.pnl_abs) : ''}</span></span>
  ) },
]

function Totals({ meta }) {
  return (
    <div className="stat-tiles">
      <div className="stat-tile">
        <span className="stat-tile__label">Open positions</span>
        <span className="stat-tile__value mono">{meta.open}</span>
        <span className="stat-tile__sub">{meta.attention ? `${meta.attention} need${meta.attention === 1 ? 's' : ''} attention` : 'All on plan'}</span>
      </div>
      <div className="stat-tile">
        <span className="stat-tile__label">Invested</span>
        <span className="stat-tile__value mono">{rupees(meta.invested)}</span>
        <span className="stat-tile__sub">{meta.valued_positions < meta.open ? `${meta.valued_positions} of ${meta.open} have a quantity` : 'At your buy prices'}</span>
      </div>
      <div className="stat-tile">
        <span className="stat-tile__label">Current value</span>
        <span className="stat-tile__value mono">{rupees(meta.value)}</span>
        <span className="stat-tile__sub">{meta.as_of ? `At the ${formatDate(meta.as_of)} close` : '—'}</span>
      </div>
      <div className="stat-tile">
        <span className="stat-tile__label">Unrealised gain / loss</span>
        <span className={`stat-tile__value mono ${toneOf(meta.pnl_abs)}`}>{signedRupees(meta.pnl_abs)}</span>
        <span className="stat-tile__sub"><Pct value={meta.pnl} /></span>
      </div>
    </div>
  )
}

function PositionDetail({ position: p, onEdit, onGone }) {
  const { close, reopen, remove } = usePositionActions()
  const [mode, setMode] = useState(null)   // 'sell' | 'delete'
  const [sale, setSale] = useState({ sell_price: p.advice?.last_price ?? '', sell_date: today() })
  const busy = close.isPending || reopen.isPending || remove.isPending
  const failure = close.error || reopen.error || remove.error

  const actions = (
    <div className="position-actions">
      {mode === null && (
        <>
          {p.status === 'OPEN' && <Button variant="secondary" onClick={() => setMode('sell')}><Wallet size={15} aria-hidden="true" />I sold it</Button>}
          {p.status === 'CLOSED' && <Button variant="secondary" disabled={busy} onClick={() => reopen.mutate(p.id)}><RotateCcw size={15} aria-hidden="true" />Reopen</Button>}
          <Button variant="ghost" onClick={onEdit}><Pencil size={15} aria-hidden="true" />Edit</Button>
          <Button variant="ghost" className="position-actions__delete" onClick={() => setMode('delete')}><Trash2 size={15} aria-hidden="true" />Delete</Button>
        </>
      )}
      {mode === 'sell' && (
        <form className="position-sell" onSubmit={e => { e.preventDefault(); close.mutate({ id: p.id, sell_price: Number(sale.sell_price), sell_date: sale.sell_date }, { onSuccess: () => setMode(null) }) }}>
          <label><span>Sell price (₹)</span>
            <input type="number" min="0" step="0.05" inputMode="decimal" required value={sale.sell_price} onChange={e => setSale(s => ({ ...s, sell_price: e.target.value }))} /></label>
          <label><span>Sell date</span>
            <input type="date" required min={p.buy_date} max={today()} value={sale.sell_date} onChange={e => setSale(s => ({ ...s, sell_date: e.target.value }))} /></label>
          <div className="position-sell__buttons">
            <Button type="submit" disabled={busy}>{close.isPending ? 'Saving…' : 'Mark as sold'}</Button>
            <Button variant="ghost" onClick={() => setMode(null)}>Cancel</Button>
          </div>
        </form>
      )}
      {mode === 'delete' && (
        <div className="position-confirm" role="alert">
          <span>Delete {p.symbol} bought {formatDate(p.buy_date)}? Its history is removed too and this can&apos;t be undone. Use &ldquo;I sold it&rdquo; to keep a record instead.</span>
          <div className="position-sell__buttons">
            <Button className="button--danger" disabled={busy} onClick={() => remove.mutate(p.id, { onSuccess: onGone })}>{remove.isPending ? 'Deleting…' : 'Delete'}</Button>
            <Button variant="ghost" onClick={() => setMode(null)}>Cancel</Button>
          </div>
        </div>
      )}
      {failure && <p className="text-down position-error">{failure.message}</p>}
    </div>
  )

  if (p.status === 'CLOSED') {
    return (
      <Card className="position-closed-card">
        <div className="position-closed-card__head">
          <strong>{p.symbol}</strong><Badge tone="neutral">Closed</Badge>
        </div>
        <dl className="position-closed-card__facts">
          <div><dt>Bought</dt><dd className="mono">{rupees(p.buy_price)} · {formatDate(p.buy_date)}</dd></div>
          <div><dt>Sold</dt><dd className="mono">{rupees(p.sell_price)} · {formatDate(p.sell_date)}</dd></div>
          <div><dt>Result</dt><dd><Pct value={p.result?.pnl} /> {p.result?.pnl_abs != null && <span className={`mono ${toneOf(p.result.pnl_abs)}`}>{signedRupees(p.result.pnl_abs)}</span>}</dd></div>
        </dl>
        {p.note && <p className="position-note">{p.note}</p>}
        {actions}
      </Card>
    )
  }
  if (!p.advice) {
    return (
      <Card className="position-closed-card">
        <div className="position-closed-card__head"><strong>{p.symbol}</strong><Badge tone="warning">Not checked</Badge></div>
        <p className="position-note">{p.error}</p>
        {actions}
      </Card>
    )
  }
  return (
    <AdviceCard advice={p.advice}>
      {p.changed && (
        <p className="position-changed"><BellRing size={14} aria-hidden="true" />Changed from {p.previous_action.action} (as of {formatDate(p.previous_action.as_of)}).</p>
      )}
      {p.advice.value != null && (
        <dl className="position-value">
          <div><dt>Shares</dt><dd className="mono">{p.advice.shares_now}{p.advice.shares_now !== p.qty ? ` (bought ${p.qty})` : ''}</dd></div>
          <div><dt>Invested</dt><dd className="mono">{rupees(p.advice.invested)}</dd></div>
          <div><dt>Value now</dt><dd className="mono">{rupees(p.advice.value)}</dd></div>
          <div><dt>Gain / loss</dt><dd className={`mono ${toneOf(p.advice.pnl_abs)}`}>{signedRupees(p.advice.pnl_abs)}</dd></div>
        </dl>
      )}
      {p.note && <p className="position-note">{p.note}</p>}
      {actions}
    </AdviceCard>
  )
}

function PositionForm({ initial, snapshot, onClose, onSaved }) {
  const editing = initial.mode === 'edit'
  const p = initial.position
  const { create, update } = usePositionActions()
  const [values, setValues] = useState({
    symbol: p?.symbol ?? initial.symbol ?? '',
    qty: p?.qty ?? '',
    buy_price: p?.buy_price ?? initial.price ?? '',
    buy_date: p?.buy_date ?? initial.date ?? (initial.symbol ? today() : ''),
    profile: p?.profile ?? 'protect',
    note: p?.note ?? '',
  })
  const set = (key) => (e) => setValues(v => ({ ...v, [key]: key === 'symbol' ? e.target.value.toUpperCase() : e.target.value }))
  const row = snapshot?.bySymbol.get(values.symbol.replace(/\.NS$/, '').trim())
  const mutation = editing ? update : create
  const symbols = useMemo(() => (snapshot?.stocks ?? []).map(r => r.symbol).sort(), [snapshot])

  const submit = (e) => {
    e.preventDefault()
    const payload = { ...values, qty: values.qty === '' ? null : Number(values.qty), buy_price: Number(values.buy_price), note: values.note || null }
    const onSuccess = (res) => onSaved(res.data)
    if (editing) update.mutate({ id: p.id, ...payload }, { onSuccess })
    else create.mutate(payload, { onSuccess })
  }

  // "Check without saving" (what the separate Position Advisor page used to do): advice for these
  // numbers, shown under the form; the user can still add the position afterwards.
  const [check, setCheck] = useState({ advice: null, error: null, loading: false, key: null })
  const formRef = useRef(null)
  const checkKey = `${values.symbol}|${values.buy_price}|${values.buy_date}|${values.profile}`
  const canCheck = values.symbol && Number(values.buy_price) > 0 && values.buy_date
  const runCheck = async () => {
    if (!formRef.current?.reportValidity()) return
    setCheck(c => ({ ...c, loading: true, error: null }))
    try {
      const advice = await fetchPositionAdvice({ symbol: values.symbol, buy_price: Number(values.buy_price), buy_date: values.buy_date, profile: values.profile })
      setCheck({ advice, error: null, loading: false, key: checkKey })
    } catch (err) {
      setCheck({ advice: null, error: err.message, loading: false, key: checkKey })
    }
  }
  useEffect(() => {
    if (initial.check && canCheck) runCheck()
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  return (
    <Card className="position-form-card">
      <div className="position-form-card__head">
        <h2>{editing ? `Edit ${p.symbol}` : 'Add a position'}</h2>
        <Button variant="ghost" onClick={onClose} aria-label="Close the form"><X size={18} /></Button>
      </div>
      <form ref={formRef} className="position-form" onSubmit={submit}>
        <label className="pf-field pf-field--symbol">
          <span>Stock (NSE symbol)</span>
          <input list="position-symbols" value={values.symbol} onChange={set('symbol')} placeholder="e.g. RELIANCE" autoComplete="off" required autoFocus={!editing} />
          <datalist id="position-symbols">{symbols.map(s => <option key={s} value={s} />)}</datalist>
          <small>{row ? `${row.name} · last close ${rupees(row.close)}` : values.symbol ? 'Not one of the stocks on this site' : ' '}</small>
        </label>
        <label className="pf-field">
          <span>Buy price (₹ per share)</span>
          <input type="number" min="0" step="0.05" inputMode="decimal" value={values.buy_price} onChange={set('buy_price')} required />
          {row && !values.buy_price && <button type="button" className="link-button pf-fill" onClick={() => setValues(v => ({ ...v, buy_price: row.close }))}>Use last close</button>}
        </label>
        <label className="pf-field">
          <span>Buy date</span>
          <input type="date" max={today()} value={values.buy_date} onChange={set('buy_date')} required />
        </label>
        <label className="pf-field">
          <span>Quantity <small>(optional)</small></span>
          <input type="number" min="0" step="1" inputMode="numeric" value={values.qty ?? ''} onChange={set('qty')} placeholder="Shares" />
        </label>
        <fieldset className="pf-profile">
          <legend>Risk plan</legend>
          <label><input type="radio" name="profile" checked={values.profile === 'protect'} onChange={() => setValues(v => ({ ...v, profile: 'protect' }))} />
            <span><strong>Protect</strong> stop-loss and target (recommended)</span></label>
          <label><input type="radio" name="profile" checked={values.profile === 'patient'} onChange={() => setValues(v => ({ ...v, profile: 'patient' }))} />
            <span><strong>Patient</strong> no stop-loss, sell at the review date</span></label>
        </fieldset>
        <label className="pf-field pf-field--note">
          <span>Note <small>(optional)</small></span>
          <input value={values.note ?? ''} onChange={set('note')} maxLength={500} placeholder="Why you bought it, broker, lot…" />
        </label>
        <div className="pf-buttons">
          <Button type="submit" disabled={mutation.isPending}>{mutation.isPending ? 'Saving…' : editing ? 'Save changes' : 'Add position'}</Button>
          {!editing && (
            <Button type="button" variant="secondary" onClick={runCheck} disabled={check.loading || !canCheck}
              title="See the stop-loss, target, review date and action for these numbers without saving anything">
              <ScanSearch size={16} aria-hidden="true" />{check.loading ? 'Checking…' : 'Check without saving'}
            </Button>
          )}
          <Button variant="ghost" onClick={onClose}>Cancel</Button>
          {mutation.isError && <span className="text-down pf-error" role="alert">{mutation.error.message}</span>}
        </div>
      </form>
      {check.error && <p className="text-down pf-error" role="alert">{check.error}</p>}
      {check.advice && (
        <div className="pf-check" aria-live="polite">
          <AdviceCard advice={check.advice} stale={check.loading || check.key !== checkKey}>
            <p className="pf-check__note">
              {check.key !== checkKey
                ? 'You changed the numbers since this check: press Check without saving again.'
                : 'Not saved. Press Add position to keep it here: saved positions are checked every evening and flagged when the action changes.'}
            </p>
          </AdviceCard>
        </div>
      )}
    </Card>
  )
}
