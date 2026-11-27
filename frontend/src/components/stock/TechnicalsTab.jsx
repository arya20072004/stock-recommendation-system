import { useMemo } from 'react'
import { Card } from '../common/Card'
import { annualVol, atrPct, lastValue, rsi, sma, supportResistance } from '../../utils/indicators'
import { formatNumber, formatRatioPct } from '../../utils/marketFormat'
import { formatPct } from '../../utils/callFormat'

const compact = new Intl.NumberFormat('en-IN', { notation: 'compact', maximumFractionDigits: 2 })

function rsiZone(value) {
  if (value == null) return ''
  if (value >= 70) return 'overbought zone (70+)'
  if (value <= 30) return 'oversold zone (30 or below)'
  return 'neutral zone (30–70)'
}

function Metric({ label, value, note, tone }) {
  return (
    <div className="tech-metric">
      <dt>{label}</dt>
      <dd className={`mono ${tone ?? ''}`.trim()}>{value}</dd>
      {note && <p>{note}</p>}
    </div>
  )
}

export function TechnicalsTab({ bars, row, fo }) {
  const t = useMemo(() => {
    if (!bars?.c?.length) return null
    const close = bars.c.map((v, i) => v ?? bars.c[i - 1] ?? null)
    const high = bars.h.map((v, i) => v ?? close[i])
    const low = bars.l.map((v, i) => v ?? close[i])
    const last = close.at(-1)
    const mas = [20, 50, 100, 200].map(n => ({ n, value: lastValue(sma(close, n)) }))
    const deliv = (bars.d ?? []).filter(v => v != null)
    return {
      last, mas,
      rsi: lastValue(rsi(close)),
      atr: lastValue(atrPct(high, low, close)),
      vol1y: annualVol(close),
      levels: supportResistance(high, low, close),
      deliv5: deliv.length >= 5 ? deliv.slice(-5).reduce((a, b) => a + b, 0) / 5 : null,
      deliv60: deliv.length >= 60 ? deliv.slice(-60).reduce((a, b) => a + b, 0) / 60 : null,
    }
  }, [bars])

  if (!t) return <Card><p className="tab-note">Loading price history…</p></Card>

  const above = t.mas.filter(m => m.value != null && t.last > m.value).map(m => m.n)
  const known = t.mas.filter(m => m.value != null).length
  const trend = above.includes(50) && above.includes(200) ? 'Uptrend: above both the 50- and 200-day averages'
    : !above.includes(50) && !above.includes(200) && known >= 3 ? 'Downtrend: below both the 50- and 200-day averages'
      : 'Mixed trend: between its 50- and 200-day averages'

  return (
    <div className="technicals">
      <Card className="technicals__summary">
        <p>
          <strong>{trend}.</strong> RSI {t.rsi != null ? t.rsi.toFixed(0) : '—'} is in the {rsiZone(t.rsi)}.
          {t.atr != null && <> A typical day moves about ±{(t.atr * 100).toFixed(1)}%.</>}
        </p>
        <p className="tab-note">Descriptions of the price history, not a forecast. The Investor call on the right is the recommendation.</p>
      </Card>

      <div className="technicals__grid">
        <Card>
          <h3 className="card-title">Moving averages</h3>
          <table className="mini-table">
            <thead><tr><th scope="col">Average</th><th scope="col" className="num">Value</th><th scope="col" className="num">Price vs</th></tr></thead>
            <tbody>
              {t.mas.map(m => {
                const diff = m.value ? t.last / m.value - 1 : null
                return (
                  <tr key={m.n}>
                    <th scope="row">{m.n}-day</th>
                    <td className="num mono">{formatNumber(m.value)}</td>
                    <td className={`num mono ${diff > 0 ? 'text-up' : diff < 0 ? 'text-down' : ''}`}>{formatPct(diff)}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </Card>

        <Card>
          <h3 className="card-title">Momentum &amp; volatility</h3>
          <dl className="tech-metrics">
            <Metric label="RSI (14)" value={t.rsi != null ? t.rsi.toFixed(0) : '—'} note={rsiZone(t.rsi)} />
            <Metric label="1-month return" value={formatPct(row.r1m)} tone={row.r1m > 0 ? 'text-up' : row.r1m < 0 ? 'text-down' : ''} />
            <Metric label="Average daily range (ATR 14)" value={formatRatioPct(t.atr)} />
            <Metric label="Volatility (1 year, annualised)" value={formatRatioPct(t.vol1y, 0)} />
          </dl>
        </Card>

        <Card>
          <h3 className="card-title">Price levels</h3>
          <dl className="tech-metrics">
            <Metric label="Nearest resistance (6 months)" value={formatNumber(t.levels.resistance)}
              note={t.levels.resistance ? `${formatPct(t.levels.resistance / t.last - 1)} away` : 'No swing high above the price'} />
            <Metric label="Nearest support (6 months)" value={formatNumber(t.levels.support)}
              note={t.levels.support ? `${formatPct(t.levels.support / t.last - 1)} away` : 'No swing low below the price'} />
            <Metric label="52-week high" value={formatNumber(row.hi52)} note={`${formatPct(row.from_hi52)} from the high`} />
            <Metric label="52-week low" value={formatNumber(row.lo52)} note={row.lo52 ? `${formatPct(row.close / row.lo52 - 1)} above the low` : null} />
          </dl>
        </Card>

        <Card>
          <h3 className="card-title">Volume &amp; delivery</h3>
          <dl className="tech-metrics">
            <Metric label="Volume (last session)" value={row.vol != null ? compact.format(row.vol) : '—'}
              note={row.vol_x20 != null ? `${row.vol_x20.toFixed(1)}× its 20-day average` : null} />
            <Metric label="Average turnover (20 days)" value={row.turnover_cr != null ? `₹${formatNumber(row.turnover_cr, 1)} Cr` : '—'} />
            <Metric label="Delivery % (5-day avg)" value={t.deliv5 != null ? `${t.deliv5.toFixed(0)}%` : '—'}
              note={t.deliv60 != null ? `60-day average ${t.deliv60.toFixed(0)}%` : null} />
            <Metric label="Delivery % (last session)" value={formatRatioPct(row.deliv, 0)}
              note="Share of traded quantity actually delivered: higher means more investors, fewer intraday trades" />
          </dl>
        </Card>

        {fo && (
          <Card>
            <h3 className="card-title">Futures &amp; options</h3>
            <dl className="tech-metrics">
              <Metric label="Futures open interest" value={compact.format(fo.fut_oi)}
                note={fo.fut_oi_chg_5d != null ? `${formatPct(fo.fut_oi_chg_5d)} in 5 sessions` : null} />
              <Metric label="Last 5 sessions" value={fo.reading_5d ?? '—'}
                note={fo.price_chg_5d != null ? `Price ${formatPct(fo.price_chg_5d)}, open interest ${formatPct(fo.fut_oi_chg_5d)}` : null} />
              <Metric label="Put-call ratio (open interest)" value={fo.pcr != null ? fo.pcr.toFixed(2) : '—'}
                note={fo.pcr_5d_ago != null ? `${fo.pcr_5d_ago.toFixed(2)} five sessions ago` : null} />
            </dl>
            <p className="tab-note">All expiries combined, from NSE&apos;s F&amp;O bhavcopy of {fo.date}.</p>
          </Card>
        )}
      </div>
    </div>
  )
}
