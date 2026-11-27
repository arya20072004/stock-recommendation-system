import { useQuery } from '@tanstack/react-query'
import { fetchFundamentals, fetchMarketStock, fetchNewsStories, fetchPriceHistory } from '../api/market'
import { fetchCallHistory, fetchStockCall } from '../api/calls'

const HOUR = 60 * 60 * 1000
const notFoundIsEmpty = (fn) => async (...args) => {
  try {
    return await fn(...args)
  } catch (error) {
    if (error.status === 404) return null
    throw error
  }
}

/** Profile, corporate actions and F&O summary for one stock. */
export const useStockMeta = (symbol) => useQuery({
  queryKey: ['market', 'stock', symbol],
  queryFn: notFoundIsEmpty(() => fetchMarketStock(symbol)),
  enabled: !!symbol,
  staleTime: HOUR,
})

/** Ten years of daily bars, loaded once; the chart's range buttons only change the visible window. */
export const usePriceHistory = (symbol) => useQuery({
  queryKey: ['market', 'prices', symbol, 'MAX'],
  queryFn: () => fetchPriceHistory(symbol, 'MAX'),
  enabled: !!symbol,
  staleTime: HOUR,
})

export const useFundamentals = (symbol, enabled = true) => useQuery({
  queryKey: ['market', 'fundamentals', symbol],
  queryFn: notFoundIsEmpty(() => fetchFundamentals(symbol)),
  enabled: !!symbol && enabled,
  staleTime: 6 * HOUR,
})

/** Latest Investor call (null when the stock has none). */
export const useStockCall = (symbol) => useQuery({
  queryKey: ['calls', 'stock', symbol],
  queryFn: notFoundIsEmpty(() => fetchStockCall(symbol)),
  enabled: !!symbol,
  staleTime: HOUR,
})

export const useCallHistory = (symbol) => useQuery({
  queryKey: ['calls', 'history', symbol],
  queryFn: () => fetchCallHistory(symbol),
  enabled: !!symbol,
  staleTime: HOUR,
})

export const useStockNews = (symbol, enabled = true) => useQuery({
  queryKey: ['news', 'stock', symbol],
  queryFn: () => fetchNewsStories({ symbol, limit: 40 }),
  enabled: !!symbol && enabled,
  staleTime: 10 * 60 * 1000,
})
