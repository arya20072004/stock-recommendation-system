import { useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Badge } from '../components/common/Badge'
import { ErrorState } from '../components/common/ErrorState'
import { Skeleton } from '../components/common/Skeleton'
import { PageHeader } from '../components/layout/PageHeader'
import { MarketStrip } from '../components/dashboard/MarketStrip'
import { AddPositionsCard, MoversPanel, NewsPanel, PositionsPanel, SectorBoard, TopBuysPanel, WatchlistPanel } from '../components/dashboard/HomePanels'
import { Shortlist } from '../components/calls/Shortlist'
import { CallChanges } from '../components/calls/CallChanges'
import { useMarketSnapshot, toSymbol } from '../hooks/useMarket'
import { useCallChanges } from '../hooks/useCalls'
import { useShortlist } from '../hooks/useShortlist'
import { usePositions } from '../hooks/usePositions'
import { useWatchlist } from '../context/WatchlistContext'
import { fetchNewsStories } from '../api/market'
import { formatDate } from '../utils/callFormat'
import '../components/market/market.css'
import './dashboard-page.css'

/**
 * Home opens with what to do. Someone with positions sees which of their stocks need attention, then the shortlist;
 * someone without sees the shortlist, then how to add positions. The market around them comes after.
 * Everything except positions, call changes and news comes from the one cached market snapshot.
 */
export function Dashboard() {
  const snapshot = useMarketSnapshot()
  const positions = usePositions()
  const changes = useCallChanges()
  const shortlist = useShortlist()
  const { tickers } = useWatchlist()

  const data = snapshot.data
  const watchRows = useMemo(() => (data ? tickers.map(t => data.bySymbol.get(toSymbol(t))).filter(Boolean) : []), [data, tickers])
  const mySymbols = useMemo(() => {
    const held = (positions.data?.data ?? []).filter(p => p.status === 'OPEN').map(p => p.symbol)
    return [...new Set([...held, ...watchRows.map(r => r.symbol)])].sort()
  }, [positions.data, watchRows])
  const news = useQuery({
    queryKey: ['news', 'home', mySymbols.join(',')],
    queryFn: async () => {
      if (mySymbols.length) {
        const mine = await fetchNewsStories({ symbol: mySymbols.join(','), limit: 6, days: 7 })
        if (mine.data?.length) return { ...mine, personal: true }
      }
      return fetchNewsStories({ limit: 6 })
    },
    enabled: !positions.isLoading,
    staleTime: 5 * 60 * 1000,
  })

  const header = (
    <PageHeader title="Dashboard" description="Today's calls, your positions and the market around them."
      actions={data && (
        <>
          <Badge tone="neutral">Prices of {formatDate(data.meta.data_through)}</Badge>
          {data.meta.calls && <Badge tone="positive">Calls for {formatDate(data.meta.calls.call_date)}</Badge>}
        </>
      )} />
  )

  if (snapshot.isError) return <div className="home">{header}<ErrorState title="Market data unavailable" description={snapshot.error.message} /></div>
  if (snapshot.isLoading) {
    return (
      <div className="home">
        {header}
        <div className="market-strip">{Array.from({ length: 7 }, (_, i) => <Skeleton key={i} className="home-skeleton home-skeleton--tile" />)}</div>
        <div className="home-grid">
          <div className="home-main"><Skeleton className="home-skeleton home-skeleton--panel" /><Skeleton className="home-skeleton home-skeleton--panel" /></div>
          <div className="home-side"><Skeleton className="home-skeleton home-skeleton--panel" /></div>
        </div>
      </div>
    )
  }

  const callDate = data.meta.calls?.call_date
  const holds = positions.data?.meta?.open > 0
  // A list left over from an earlier night is not today's: show the top BUYs instead.
  const picks = shortlist.isLoading ? <Skeleton className="home-skeleton home-skeleton--lead" />
    : callDate && shortlist.data?.meta?.call_date === callDate ? <Shortlist date={callDate} />
      : <TopBuysPanel stocks={data.stocks} meta={data.meta} />

  return (
    <div className="home">
      {header}
      {positions.isLoading ? <Skeleton className="home-skeleton home-skeleton--lead" />
        : positions.isError ? <ErrorState title="Your positions could not be loaded" description={positions.error.message} />
          : holds && <PositionsPanel positions={positions.data} />}
      {picks}
      {positions.isSuccess && !holds && <AddPositionsCard />}
      <MarketStrip market={data.market} />
      <div className="home-grid">
        <div className="home-main">
          <CallChanges changes={changes.data} limitPerGroup={8} />
          <SectorBoard sectors={data.market.sectors} />
        </div>
        <aside className="home-side" aria-label="Market activity">
          <MoversPanel stocks={data.stocks} />
          <WatchlistPanel rows={watchRows} />
          <NewsPanel news={news.data} personal={news.data?.personal} />
        </aside>
      </div>
    </div>
  )
}
