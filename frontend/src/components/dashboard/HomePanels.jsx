import { useMemo, useState } from 'react'
import { Link } from 'react-router-dom'
import { ArrowRight, BellRing, BriefcaseBusiness, Plus } from 'lucide-react'
import { Badge } from '../common/Badge'
import { Button } from '../common/Button'
import { Card } from '../common/Card'
import { ActionBadge } from '../calls/AdviceCard'
import { CallBadge } from '../calls/CallParts'
import { Pct } from '../market/Pct'
import { StockTable } from '../market/StockTable'
import { StoryCard } from '../news/StoryCard'
import { useMarketSnapshot } from '../../hooks/useMarket'
import { useMySymbols } from '../../hooks/useNews'
import { formatChance, formatDate, formatPct } from '../../utils/callFormat'
import { formatCurrency } from '../../utils/formatters'

const signedRupees = (v) => (v == null ? '—' : `${v > 0 ? '+' : v < 0 ? '−' : ''}${formatCurrency(Math.abs(v))}`)

/** Today's strongest BUY calls with their plan. */
export function TopBuysPanel({ stocks, meta, limit = 8 }) {
  const buys = useMemo(() => stocks.filter(s => s.call === 'BUY').sort((a, b) => a.call_rank - b.call_rank).slice(0, limit), [stocks, limit])
  const calls = meta?.calls
  return (
    <Card className="panel">
      <div className="panel-head">
        <div>
          <h2>Top BUY calls</h2>
          <p>{calls ? `For ${formatDate(calls.call_date)} · ${calls.counts.BUY} BUY · ${calls.counts.HOLD} HOLD · ${calls.counts.SELL} SELL / AVOID · about 3-month plans` : 'Calls not generated yet'}</p>
        </div>
        <Link to="/calls" className="section-link">All calls<ArrowRight size={14} aria-hidden="true" /></Link>
      </div>
      <StockTable rows={buys} dense caption="Top BUY calls" emptyText="No BUY calls today."
        columns={[
          { key: 'rank', label: '#', align: 'right', render: r => <span className="mono text-muted">{r.call_rank}</span> },
          'stock', 'close', 'stop', 'target',
          { key: 'p_target', label: 'Target first', align: 'right', render: r => <span className="mono">{formatChance(r.p_target)}</span> },
          'chg_pct', 'spark',
        ]} />
    </Card>
  )
}

/** The user's holdings: what needs doing tonight. */
export function PositionsPanel({ positions }) {
  const meta = positions?.meta
  const open = (positions?.data ?? []).filter(p => p.status === 'OPEN')
  if (!positions) return null
  if (!open.length) {
    return (
      <Card className="positions-cta">
        <BriefcaseBusiness size={20} aria-hidden="true" />
        <div>
          <h2>Track what you own</h2>
          <p>Add your holdings with the price you paid. Each gets its own stop-loss, target and review date, checked every evening.</p>
        </div>
        <Button as={Link} variant="secondary" to="/positions?add="><Plus size={15} aria-hidden="true" />Add a position</Button>
      </Card>
    )
  }
  const attention = open.filter(p => p.advice?.attention)
  return (
    <Card className="panel">
      <div className="panel-head">
        <div>
          <h2>My positions</h2>
          <p>
            {open.length} open{meta.as_of ? ` · checked against the ${formatDate(meta.as_of)} close` : ''}
            {meta.pnl_abs != null && <> · <span className={meta.pnl_abs >= 0 ? 'text-up' : 'text-down'}>{signedRupees(meta.pnl_abs)} ({formatPct(meta.pnl)})</span></>}
          </p>
        </div>
        <Link to="/positions" className="section-link">Open My Positions<ArrowRight size={14} aria-hidden="true" /></Link>
      </div>
      {attention.length ? (
        <ul className="home-attention">
          {attention.map(p => (
            <li key={p.id}>
              <Link to="/positions" className="home-attention__item">
                <BellRing size={15} aria-hidden="true" />
                <strong>{p.symbol}</strong>
                <ActionBadge action={p.advice.action} />
                {p.changed && <Badge tone="info">New</Badge>}
                <span className="home-attention__pnl"><Pct value={p.advice.pnl} /></span>
              </Link>
            </li>
          ))}
        </ul>
      ) : (
        <p className="panel-foot home-on-plan">All {open.length} positions are on plan: no stop-loss or target reached, none past the review date.</p>
      )}
    </Card>
  )
}

const SECTOR_SORTS = { chg_pct: 'Day', r1m: '1M', r3m: '3M' }

/** Sector performance as a diverging bar (green right, red left of zero), with the calls in each sector. */
export function SectorBoard({ sectors = [] }) {
  const [key, setKey] = useState('r1m')
  const rows = [...sectors].sort((a, b) => (b[key] ?? -Infinity) - (a[key] ?? -Infinity))
  const max = Math.max(...rows.map(r => Math.abs(r[key] ?? 0)), 0.0001)
  return (
    <Card className="panel">
      <div className="panel-head">
        <div><h2>Sectors</h2><p>Average move of the Nifty 500 stocks in each sector, and how many have a BUY or SELL call.</p></div>
        <div className="segmented" role="tablist" aria-label="Period">
          {Object.entries(SECTOR_SORTS).map(([k, label]) => (
            <button key={k} type="button" role="tab" aria-selected={key === k} onClick={() => setKey(k)}>{label}</button>
          ))}
        </div>
      </div>
      <ul className="sector-board">
        {rows.map(s => {
          const v = s[key] ?? 0
          const width = `${(Math.abs(v) / max) * 50}%`
          return (
            <li key={s.sector}>
              <Link to={`/screener?sector=${encodeURIComponent(s.sector)}&sort=${key === 'chg_pct' ? 'chg_pct' : key}&dir=desc`} className="sector-board__row"
                title={`${s.sector}: ${formatPct(v)} (${SECTOR_SORTS[key]}), ${s.advancers} of ${s.stocks} up today`}>
                <span className="sector-board__name">{s.sector}</span>
                <span className="sector-board__bar" aria-hidden="true">
                  <span className={`sector-board__fill ${v >= 0 ? 'is-up' : 'is-down'}`} style={{ width, [v >= 0 ? 'left' : 'right']: '50%' }} />
                </span>
                <Pct value={v} className="sector-board__value" />
                <span className="sector-board__calls">
                  {s.buy ? <span className="text-up">{s.buy} BUY</span> : null}
                  {s.sell ? <span className="text-down">{s.sell} SELL</span> : null}
                </span>
              </Link>
            </li>
          )
        })}
      </ul>
    </Card>
  )
}

const MOVER_TABS = {
  gainers: { label: 'Gainers', pick: rows => [...rows].sort((a, b) => b.chg_pct - a.chg_pct) },
  losers: { label: 'Losers', pick: rows => [...rows].sort((a, b) => a.chg_pct - b.chg_pct) },
  volume: { label: 'Volume', pick: rows => rows.filter(r => r.vol_x20 != null).sort((a, b) => b.vol_x20 - a.vol_x20) },
}

/** Biggest moves of the last session among Nifty 500 stocks, each with its call. */
export function MoversPanel({ stocks, limit = 7 }) {
  const [tab, setTab] = useState('gainers')
  const rows = useMemo(() => {
    const pool = stocks.filter(s => s.n500 && !s.stale && s.chg_pct != null)
    return MOVER_TABS[tab].pick(pool).slice(0, limit)
  }, [stocks, tab, limit])
  return (
    <Card className="panel">
      <div className="panel-head">
        <div><h2>Movers</h2><p>Nifty 500, last session</p></div>
        <div className="segmented" role="tablist" aria-label="Movers">
          {Object.entries(MOVER_TABS).map(([k, t]) => (
            <button key={k} type="button" role="tab" aria-selected={tab === k} onClick={() => setTab(k)}>{t.label}</button>
          ))}
        </div>
      </div>
      <ul className="compact-list">
        {rows.map(r => (
          <li key={r.symbol}>
            <Link to={`/stocks/${encodeURIComponent(r.symbol)}`} className="compact-list__row">
              <span className="compact-list__id"><strong>{r.symbol}</strong><span>{r.name}</span></span>
              {r.call ? <CallBadge call={r.call} className="badge--compact" /> : <span />}
              <span className="compact-list__nums">
                <Pct value={r.chg_pct} digits={2} />
                {tab === 'volume' && <span className="mono cell-muted">{r.vol_x20.toFixed(1)}× vol</span>}
              </span>
            </Link>
          </li>
        ))}
      </ul>
      <div className="panel-foot"><Link to={`/screener?sort=${tab === 'volume' ? 'vol_x20' : 'chg_pct'}&dir=${tab === 'losers' ? 'asc' : 'desc'}&n500=1&view=overview`} className="section-link">More in the Screener<ArrowRight size={14} aria-hidden="true" /></Link></div>
    </Card>
  )
}

/** Watchlist, compact: price move and call. */
export function WatchlistPanel({ rows }) {
  return (
    <Card className="panel">
      <div className="panel-head">
        <div><h2>Watchlist</h2><p>{rows.length ? `${rows.length} stock${rows.length === 1 ? '' : 's'}` : 'Nothing saved yet'}</p></div>
        <Link to="/watchlist" className="section-link">Open<ArrowRight size={14} aria-hidden="true" /></Link>
      </div>
      {rows.length ? (
        <ul className="compact-list">
          {rows.slice(0, 8).map(r => (
            <li key={r.symbol}>
              <Link to={`/stocks/${encodeURIComponent(r.symbol)}`} className="compact-list__row">
                <span className="compact-list__id"><strong>{r.symbol}</strong><span>{r.name}</span></span>
                {r.call ? <CallBadge call={r.call} className="badge--compact" /> : <span />}
                <span className="compact-list__nums"><Pct value={r.chg_pct} digits={2} /></span>
              </Link>
            </li>
          ))}
        </ul>
      ) : (
        <p className="panel-foot">Press <strong>Watchlist</strong> on any stock page to follow it here.</p>
      )}
    </Card>
  )
}

/** Recent stories (coverage of one piece of news grouped), preferring stocks the user holds or watches. */
export function NewsPanel({ news, personal }) {
  const items = news?.data ?? []
  const snapshot = useMarketSnapshot()
  const mine = useMySymbols()
  const held = useMemo(() => new Set(mine.held), [mine.held])
  const watched = useMemo(() => new Set(mine.watched), [mine.watched])
  return (
    <Card className="panel">
      <div className="panel-head">
        <div><h2>{personal ? 'News on your stocks' : 'Market news'}</h2><p>{personal ? 'Stocks you hold or watch' : 'Latest from the publishers we follow'}</p></div>
        <Link to={personal ? '/news?view=mine' : '/news'} className="section-link">All news<ArrowRight size={14} aria-hidden="true" /></Link>
      </div>
      {items.length ? (
        <ul className="story-list home-stories">
          {items.map(s => (
            <li key={s.id}>
              <StoryCard story={s} bySymbol={snapshot.data?.bySymbol} held={held} watched={watched} compact maxSymbols={3} />
            </li>
          ))}
        </ul>
      ) : (
        <p className="panel-foot">{personal ? 'No recent articles mention the stocks you hold or watch.' : 'No recent articles.'}</p>
      )}
    </Card>
  )
}
