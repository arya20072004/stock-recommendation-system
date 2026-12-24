import { useMemo } from 'react'
import { useNavigate } from 'react-router-dom'
import { Star, Trash2 } from 'lucide-react'
import { Badge } from '../components/common/Badge'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { LoadingState } from '../components/common/LoadingState'
import { PageHeader } from '../components/layout/PageHeader'
import { StockTable } from '../components/market/StockTable'
import { useWatchlist } from '../context/WatchlistContext'
import { toSymbol, useMarketSnapshot } from '../hooks/useMarket'
import { formatDate } from '../utils/callFormat'
import '../components/market/market.css'
import './watchlist-page.css'

const COLUMNS = ['stock', 'call', 'close', 'chg_pct', 'spark', 'r1w', 'r1m', 'from_hi52', 'stop', 'target', 'rsi14']

export function Watchlist() {
  const navigate = useNavigate()
  const { tickers, removeFromWatchlist } = useWatchlist()
  const { data, isLoading, isError, error } = useMarketSnapshot()

  const { rows, missing } = useMemo(() => {
    const found = []
    const notFound = []
    for (const ticker of tickers) {
      const row = data?.bySymbol.get(toSymbol(ticker))
      if (row) found.push({ ...row, ticker })
      else notFound.push(ticker)
    }
    return { rows: found, missing: notFound }
  }, [tickers, data])

  const columns = [...COLUMNS, {
    key: 'remove', label: <span className="sr-only">Remove</span>, render: (r) => (
      <Button variant="ghost" className="wl-remove-button" onClick={() => removeFromWatchlist(r.ticker)} aria-label={`Remove ${r.symbol} from watchlist`}>
        <Trash2 size={15} aria-hidden="true" />
      </Button>
    ),
  }]
  const counts = rows.reduce((acc, r) => ({ ...acc, [r.call ?? 'NONE']: (acc[r.call ?? 'NONE'] ?? 0) + 1 }), {})

  const header = (
    <PageHeader title="Watchlist" description="Stocks you follow, with today's call and plan for each."
      actions={data && <Badge tone="neutral">Prices of {formatDate(data.meta.data_through)}</Badge>} />
  )
  if (isLoading) return <div className="watchlist-page">{header}<LoadingState label="Loading watchlist..." /></div>
  if (isError) return <div className="watchlist-page">{header}<ErrorState title="Watchlist unavailable" description={error.message} /></div>

  return (
    <div className="watchlist-page">
      {header}
      {tickers.length === 0 ? (
        <EmptyState icon={Star} title="Your watchlist is empty"
          description="Open any stock and press Watchlist, or find stocks in the Screener."
          action={{ label: 'Go to Screener', onClick: () => navigate('/screener') }} />
      ) : (
        <>
          <p className="wl-summary">
            {rows.length} stock{rows.length === 1 ? '' : 's'}
            {counts.BUY ? ` · ${counts.BUY} BUY` : ''}{counts.SELL ? ` · ${counts.SELL} SELL / AVOID` : ''}{counts.HOLD ? ` · ${counts.HOLD} HOLD` : ''}
          </p>
          <Card className="panel">
            <StockTable rows={rows} columns={columns} caption="Watchlist" />
          </Card>
          {missing.length > 0 && (
            <p className="wl-missing">
              Not on the site any more: {missing.map(t => (
                <button key={t} type="button" className="link-button" onClick={() => removeFromWatchlist(t)}>{toSymbol(t)} (remove)</button>
              ))}
            </p>
          )}
        </>
      )}
    </div>
  )
}
