import { useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import { fetchMarketSnapshot } from '../api/market'

const FIVE_MINUTES = 5 * 60 * 1000

/** Turns an NSE/Yahoo style ticker ("RELIANCE.NS", "reliance") into the site's symbol ("RELIANCE"). */
export function toSymbol(ticker) {
  if (!ticker) return ''
  const upper = String(ticker).trim().toUpperCase()
  return upper.endsWith('.NS') ? upper.slice(0, -3) : upper
}

/** The API sends stocks as {columns, rows}; pages work with one object per stock. */
function fromColumnar(table) {
  if (Array.isArray(table)) return table
  const { columns, rows } = table
  return rows.map(values => {
    const row = {}
    for (let i = 0; i < columns.length; i++) row[columns[i]] = values[i]
    return row
  })
}

const SPARK_DIGITS = '0123456789abcdefghijklmnopqrstuvwxyz'

/** Sparkline string ("0".."z" per point) -> numbers 0..35. */
export const decodeSpark = (spark) => (spark ? Array.from(spark, ch => SPARK_DIGITS.indexOf(ch)) : [])

function indexSnapshot(snapshot) {
  const stocks = fromColumnar(snapshot.stocks)
  const bySymbol = new Map(stocks.map(row => [row.symbol, row]))
  return { ...snapshot, stocks, bySymbol }
}

/**
 * The nightly market snapshot (~600 stocks). Downloaded once per session and
 * shared by every page; the server answers repeat checks with 304 Not Modified.
 */
export function useMarketSnapshot() {
  return useQuery({
    queryKey: ['market', 'snapshot'],
    queryFn: fetchMarketSnapshot,
    select: indexSnapshot,
    staleTime: FIVE_MINUTES,
    gcTime: Infinity,
  })
}

/** One stock's snapshot row (undefined while loading or if the stock is not on the site). */
export function useStockRow(ticker) {
  const { data, ...rest } = useMarketSnapshot()
  const symbol = toSymbol(ticker)
  return { ...rest, data: data?.bySymbol.get(symbol), meta: data?.meta }
}

const normalise = (text) => text.toLowerCase().replace(/[^a-z0-9&]+/g, ' ').trim()

/** Ranks stocks for a search query: exact symbol, symbol prefix, name word prefix, then anywhere. */
export function searchStocks(stocks, query, limit = 12) {
  const q = normalise(query)
  if (!q) return []
  const qCompact = q.replace(/ /g, '')
  const scored = []
  for (const row of stocks) {
    const symbol = row.symbol.toLowerCase()
    const name = normalise(row.name || '')
    let score = 0
    if (symbol === qCompact) score = 100
    else if (symbol.startsWith(qCompact)) score = 80 - symbol.length / 100
    else if (name.startsWith(q)) score = 70
    else if (name.split(' ').some(word => word.startsWith(q))) score = 60
    else if (name.includes(q)) score = 40
    else if (symbol.includes(qCompact)) score = 30
    if (score) scored.push([score + (row.n500 ? 1 : 0), row])
  }
  return scored.sort((a, b) => b[0] - a[0]).slice(0, limit).map(([, row]) => row)
}

export function useStockSearch(query, limit) {
  const { data } = useMarketSnapshot()
  return useMemo(() => (data ? searchStocks(data.stocks, query, limit) : []), [data, query, limit])
}
