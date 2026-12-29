import { createContext, useCallback, useContext, useEffect, useMemo } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { addTickers, fetchWatchlist, removeTicker } from '../api/auth'

// Before accounts, the list lived in this browser. It is added to the first account that logs in here, once.
const OLD_KEY = 'stockintel_watchlist'
const WatchlistContext = createContext(null)
const NONE = []

function oldTickers() {
  try {
    const parsed = JSON.parse(localStorage.getItem(OLD_KEY) ?? '[]')
    return Array.isArray(parsed) ? parsed.filter(t => typeof t === 'string' && /^[A-Z0-9&-]{1,20}(\.NS)?$/.test(t)) : []
  } catch {
    return []
  }
}

/** The signed-in account's watchlist, saved on the server. Changes show at once and are undone if saving fails. */
export function WatchlistProvider({ userId, children }) {
  const client = useQueryClient()
  const queryKey = useMemo(() => ['watchlist', userId], [userId])
  const { data: tickers = NONE } = useQuery({ queryKey, queryFn: fetchWatchlist })

  const { mutate } = useMutation({
    mutationFn: ({ add, remove }) => (add ? addTickers(add) : removeTicker(remove)),
    onMutate: async ({ add, remove }) => {
      await client.cancelQueries({ queryKey })
      client.setQueryData(queryKey, (list = NONE) => (add ? [...new Set([...list, ...add])] : list.filter(t => t !== remove)))
    },
    onSettled: () => client.invalidateQueries({ queryKey }),
  })

  useEffect(() => {
    const add = oldTickers()
    if (add.length) mutate({ add }, { onSuccess: () => localStorage.removeItem(OLD_KEY) })
  }, [mutate])

  const addToWatchlist = useCallback((ticker) => mutate({ add: [ticker] }), [mutate])
  const removeFromWatchlist = useCallback((ticker) => mutate({ remove: ticker }), [mutate])
  const isInWatchlist = useCallback((ticker) => tickers.includes(ticker), [tickers])
  const toggleWatchlist = useCallback((ticker) => mutate(tickers.includes(ticker) ? { remove: ticker } : { add: [ticker] }), [mutate, tickers])

  return (
    <WatchlistContext value={{ tickers, addToWatchlist, removeFromWatchlist, isInWatchlist, toggleWatchlist }}>
      {children}
    </WatchlistContext>
  )
}

export function useWatchlist() {
  const ctx = useContext(WatchlistContext)
  if (!ctx) throw new Error('useWatchlist must be used within WatchlistProvider')
  return ctx
}
