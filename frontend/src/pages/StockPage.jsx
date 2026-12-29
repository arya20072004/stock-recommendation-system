import { useMemo } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { ArrowLeft, ArrowRight, BriefcaseBusiness, ExternalLink, FlaskConical, SearchX, Star } from 'lucide-react'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { EmptyState } from '../components/common/EmptyState'
import { Skeleton } from '../components/common/Skeleton'
import { InvestorCallCard } from '../components/calls/InvestorCallCard'
import { ActionBadge } from '../components/calls/AdviceCard'
import { Pct } from '../components/market/Pct'
import { StockSnapshotHeader } from '../components/stocks/StockSnapshotSummary'
import { TradingChart } from '../components/stock/TradingChart'
import { OverviewTab } from '../components/stock/OverviewTab'
import { FinancialsTab } from '../components/stock/FinancialsTab'
import { TechnicalsTab } from '../components/stock/TechnicalsTab'
import { PeersTab } from '../components/stock/PeersTab'
import { StockNewsTab } from '../components/stock/StockNewsTab'
import { CallHistoryTab } from '../components/stock/CallHistoryTab'
import { useStockRow, toSymbol } from '../hooks/useMarket'
import { useCallHistory, useFundamentals, usePriceHistory, useStockCall, useStockMeta, useStockNews } from '../hooks/useStock'
import { useWatchlist } from '../context/WatchlistContext'
import { useHoldingsBySymbol } from '../hooks/usePositions'
import { fetchAllTickers } from '../api/stocks'
import { toTradingViewUrl } from '../utils/tradingViewSymbols'
import { formatDate, formatPct } from '../utils/callFormat'
import { formatNumber } from '../utils/marketFormat'
import { PledgeCard } from '../components/stock/PledgeCard'
import { SizeCard } from '../components/calls/SizeCard'
import { RedFlagCard } from '../components/calls/RedFlags'
import './stock-page.css'

const TABS = [
  { key: 'overview', label: 'Overview' },
  { key: 'financials', label: 'Financials' },
  { key: 'technicals', label: 'Technicals' },
  { key: 'peers', label: 'Peers' },
  { key: 'news', label: 'News' },
  { key: 'calls', label: 'Call history' },
]

function ChartCaption({ call, mine }) {
  if (mine) {
    return (
      <p className="chart-caption">
        Lines show <strong>your position</strong>: bought at ₹{formatNumber(mine.entry_adjusted)}, stop-loss{' '}
        <span className="text-down">₹{formatNumber(mine.stop)}</span>, target <span className="text-up">₹{formatNumber(mine.target)}</span>,
        review by {formatDate(mine.review_date)}. Arrows mark the days the Investor call changed.
      </p>
    )
  }
  if (!call) return <p className="chart-caption">No Investor call for this stock yet. Prices are adjusted for splits and bonuses.</p>
  if (call.call === 'BUY') {
    return (
      <p className="chart-caption">
        Lines show the current <strong>BUY</strong> plan: entry ₹{formatNumber(call.ref_price)},
        stop-loss <span className="text-down">₹{formatNumber(call.stop_price)} ({formatPct(-call.stop_pct)})</span>,
        target <span className="text-up">₹{formatNumber(call.target_price)} ({formatPct(call.target_pct)})</span>,
        review by {formatDate(call.review_date)}. Arrows mark the days the call changed.
      </p>
    )
  }
  return (
    <p className="chart-caption">
      The current call is <strong>{call.call === 'SELL' ? 'SELL / AVOID' : 'HOLD'}</strong>, so no stop-loss or target is drawn
      (those come with a BUY). Arrows mark the days the call changed. Prices are adjusted for splits and bonuses.
    </p>
  )
}

function HeaderSkeleton() {
  return (
    <div className="stock-page__header-skeleton" aria-hidden="true">
      <Skeleton style={{ width: '9rem' }} />
      <Skeleton style={{ width: '16rem', height: '1.5rem' }} />
    </div>
  )
}

export function StockPage() {
  const { ticker } = useParams()
  const symbol = toSymbol(decodeURIComponent(ticker))
  const navigate = useNavigate()
  const [params, setParams] = useSearchParams()
  const tab = TABS.some(t => t.key === params.get('tab')) ? params.get('tab') : 'overview'

  const { data: row, isLoading: snapshotLoading } = useStockRow(symbol)
  const meta = useStockMeta(symbol)
  const prices = usePriceHistory(symbol)
  const callQuery = useStockCall(symbol)
  const history = useCallHistory(symbol)
  const fundamentals = useFundamentals(symbol)
  const news = useStockNews(symbol)
  const legacy = useQuery({ queryKey: ['legacy', 'tickers'], queryFn: fetchAllTickers, staleTime: Infinity })
  const { isInWatchlist, toggleWatchlist } = useWatchlist()

  const call = callQuery.data?.data
  const spec = callQuery.data?.meta?.spec
  const lots = useHoldingsBySymbol().get(symbol) ?? []
  // A held position on the Protect plan draws the user's own levels; otherwise a BUY call's plan.
  const mine = lots.find(p => p.advice && p.advice.profile === 'protect')?.advice
  const levels = useMemo(() => {
    if (mine) return { entry: mine.entry_adjusted, stop: mine.stop, target: mine.target, mine: true }
    return call?.call === 'BUY' ? { entry: call.ref_price, stop: call.stop_price, target: call.target_price } : null
  }, [call, mine])

  const watchKey = `${symbol}.NS`
  const saved = isInWatchlist(watchKey)
  const hasLegacy = legacy.data?.includes?.(watchKey)
  const setTab = (key) => setParams(p => { const next = new URLSearchParams(p); if (key === 'overview') next.delete('tab'); else next.set('tab', key); return next }, { replace: true })

  const notFound = !snapshotLoading && !row && meta.isFetched && !meta.data
  if (notFound) {
    return (
      <div className="stock-page">
        <EmptyState icon={SearchX} title={`${symbol} is not covered`}
          description="The site covers the Nifty 500 plus every stock with an Investor call. Press Ctrl+K to search by name or symbol."
          action={{ label: 'Back to the dashboard', onClick: () => navigate('/dashboard') }} />
      </div>
    )
  }

  const newsCount = news.data?.meta?.total

  return (
    <div className="stock-page">
      <button type="button" className="back-link" onClick={() => (window.history.length > 1 ? navigate(-1) : navigate('/dashboard'))}>
        <ArrowLeft size={16} aria-hidden="true" /> Back
      </button>

      <div className="stock-page__header">
        {row ? <StockSnapshotHeader row={row} /> : <HeaderSkeleton />}
        <div className="stock-page__actions">
          <Button variant="secondary" onClick={() => toggleWatchlist(watchKey)} aria-pressed={saved}
            className={saved ? 'is-saved' : ''}>
            <Star size={16} aria-hidden="true" fill={saved ? 'currentColor' : 'none'} />{saved ? 'In watchlist' : 'Watchlist'}
          </Button>
          <Button as={Link} variant="secondary" to={`/positions?add=${encodeURIComponent(symbol)}`}>
            <BriefcaseBusiness size={16} aria-hidden="true" />{lots.length ? 'Add another lot' : 'I own this'}
          </Button>
          <Button as="a" variant="ghost" href={toTradingViewUrl(watchKey)} target="_blank" rel="noopener noreferrer">
            TradingView <ExternalLink size={14} aria-hidden="true" />
          </Button>
        </div>
      </div>

      <div className="stock-page__top">
        <section className="stock-page__chart" aria-label="Price chart">
          {prices.data ? (
            <TradingChart bars={prices.data} levels={levels} callHistory={history.data?.data} />
          ) : prices.isError ? (
            <Card><p className="tab-note">No price history is available for {symbol}.</p></Card>
          ) : (
            <Skeleton className="stock-page__chart-skeleton" />
          )}
          <ChartCaption call={call} mine={mine} />
        </section>

        <aside className="stock-page__call" aria-labelledby="call-heading">
          <h2 id="call-heading" className="section-label">Investor call · about 3 months</h2>
          {callQuery.isLoading ? (
            <Skeleton style={{ height: '16rem' }} />
          ) : call ? (
            <InvestorCallCard call={call} spec={spec} />
          ) : (
            <Card><p className="tab-note">No Investor call for this stock today. Calls cover the 500 most liquid stocks.</p></Card>
          )}
          {lots.length > 0 && <HoldingCard lots={lots} />}
          {call && <SizeCard call={call} />}
          <RedFlagCard symbol={symbol} />
          <PledgeCard pledges={meta.data?.meta?.pledges} />
          {hasLegacy && (
            <Link className="legacy-link" to={`/research/stocks/${encodeURIComponent(watchKey)}`}>
              <FlaskConical size={14} aria-hidden="true" /> Retired Nifty 50 model (archive)
            </Link>
          )}
        </aside>
      </div>

      <div className="stock-tabs" role="tablist" aria-label="Stock details">
        {TABS.map(t => (
          <button key={t.key} type="button" role="tab" id={`tab-${t.key}`} aria-selected={tab === t.key}
            aria-controls={`panel-${t.key}`} onClick={() => setTab(t.key)}>
            {t.label}
            {t.key === 'news' && newsCount > 0 && <span className="stock-tabs__count">{newsCount}</span>}
          </button>
        ))}
      </div>

      <div className="stock-tabs__panel" role="tabpanel" id={`panel-${tab}`} aria-labelledby={`tab-${tab}`}>
        {!row ? <Skeleton style={{ height: '12rem' }} /> : (
          <>
            {tab === 'overview' && <OverviewTab row={row} fundamentals={fundamentals.data} />}
            {tab === 'financials' && <FinancialsTab fundamentals={fundamentals.data} isLoading={fundamentals.isLoading} />}
            {tab === 'technicals' && <TechnicalsTab bars={prices.data} row={row} fo={meta.data?.meta?.fo} />}
            {tab === 'peers' && <PeersTab row={row} />}
            {tab === 'news' && <StockNewsTab news={news.data} isLoading={news.isLoading} isError={news.isError} row={row} />}
            {tab === 'calls' && <CallHistoryTab history={history.data} isLoading={history.isLoading} />}
          </>
        )}
      </div>
    </div>
  )
}

/** The user's own lots of this stock, from My Positions. */
function HoldingCard({ lots }) {
  return (
    <Card className="holding-card">
      <h3 className="holding-card__title"><BriefcaseBusiness size={15} aria-hidden="true" />You hold this</h3>
      <ul>
        {lots.map(p => (
          <li key={p.id}>
            <span className="holding-card__lot">
              {p.qty ? `${p.qty} sh` : 'Lot'} at ₹{formatNumber(p.buy_price)} · {formatDate(p.buy_date)}
            </span>
            {p.advice ? (
              <span className="holding-card__state"><ActionBadge action={p.advice.action} /><Pct value={p.advice.pnl} /></span>
            ) : <span className="tab-note">{p.error}</span>}
          </li>
        ))}
      </ul>
      <Link to="/positions" className="section-link">Plan and actions in My Positions<ArrowRight size={14} aria-hidden="true" /></Link>
    </Card>
  )
}
