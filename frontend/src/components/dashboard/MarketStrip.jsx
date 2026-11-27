import { Card } from '../common/Card'
import { Pct } from '../market/Pct'
import { Sparkline } from '../market/Sparkline'
import { formatNumber } from '../../utils/marketFormat'
import { formatPct } from '../../utils/callFormat'

/** Key indices with six-month sparklines, and market breadth for the Nifty 500. */
export function MarketStrip({ market }) {
  const { indices = [], breadth } = market ?? {}
  return (
    <div className="market-strip" role="region" aria-label="Market overview">
      {indices.map(ix => {
        const isVix = ix.name === 'India VIX'
        return (
          <Card key={ix.name} className="index-tile">
            <span className="index-tile__name">{ix.name}</span>
            <span className="index-tile__close mono">{formatNumber(ix.close, isVix ? 2 : 0)}</span>
            <span className="index-tile__row">
              {/* VIX rising is not "good" or "bad" for a stock buyer in a simple way: no colour. */}
              {isVix ? <span className="mono text-flat">{formatPct(ix.chg_pct, 2)}</span> : <Pct value={ix.chg_pct} digits={2} />}
              <span className="index-tile__sub">1M {formatPct(ix.r1m)}</span>
            </span>
            <Sparkline spark={ix.spark} width={120} height={28} className={`index-tile__spark ${isVix ? 'sparkline--neutral' : ''}`}
              label={`${ix.name}, last six months: 1 year ${formatPct(ix.r1y)}`} />
          </Card>
        )
      })}
      {breadth && <BreadthTile breadth={breadth} />}
    </div>
  )
}

function BreadthTile({ breadth: b }) {
  const total = b.advancers + b.decliners + b.unchanged || 1
  const up = (b.advancers / total) * 100
  const down = (b.decliners / total) * 100
  return (
    <Card className="index-tile breadth-tile">
      <span className="index-tile__name">Nifty 500 breadth</span>
      <span className="breadth-tile__counts">
        <span className="text-up mono">{b.advancers} up</span>
        <span className="text-down mono">{b.decliners} down</span>
      </span>
      <span className="breadth-bar" role="img" aria-label={`${b.advancers} stocks rose, ${b.decliners} fell, ${b.unchanged} unchanged`}>
        <span className="breadth-bar__up" style={{ width: `${up}%` }} title={`${b.advancers} advancers`} />
        <span className="breadth-bar__down" style={{ width: `${down}%` }} title={`${b.decliners} decliners`} />
      </span>
      <span className="index-tile__sub">
        {Math.round(b.above200_pct * 100)}% above 200-day avg · {b.new_highs} new highs · {b.new_lows} new lows
      </span>
    </Card>
  )
}
