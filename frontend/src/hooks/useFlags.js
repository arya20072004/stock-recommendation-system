import { useQuery } from '@tanstack/react-query'
import { fetchJson } from '../api/client'

const TEN_MINUTES = 10 * 60 * 1000
const query = (date) => (date ? `?date=${encodeURIComponent(date)}` : '')

/** Red-flag status of every stock on a call sheet (latest when `date` is empty): data is keyed by symbol. */
export const useFlagSheet = (date) => useQuery({
  queryKey: ['flags', 'sheet', date || 'latest'],
  queryFn: () => fetchJson(`/api/flags${query(date)}`),
  staleTime: TEN_MINUTES,
})

/** Every check for one stock, or null when none is stored. */
export const useStockFlags = (symbol, date) => useQuery({
  queryKey: ['flags', 'stock', symbol, date || 'latest'],
  queryFn: async () => {
    try {
      return await fetchJson(`/api/flags/${encodeURIComponent(symbol)}${query(date)}`)
    } catch (error) {
      if (error.status === 404) return null
      throw error
    }
  },
  enabled: !!symbol,
  staleTime: TEN_MINUTES,
})
