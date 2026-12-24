import { useCallback, useMemo } from 'react'
import { keepPreviousData, useInfiniteQuery, useQuery } from '@tanstack/react-query'
import { useLocation, useNavigate, useSearchParams } from 'react-router-dom'
import { fetchCalendar, fetchNewsArticle, fetchNewsStories, readNewsArticle } from '../api/market'
import { useWatchlist } from '../context/WatchlistContext'
import { toSymbol, useMarketSnapshot } from './useMarket'
import { usePositions } from './usePositions'

const MINUTE = 60 * 1000
export const STORY_PAGE = 20

/** Story-grouped news, a page at a time ("Load more"). `params` are the API filters. */
export function useNewsStories(params, { enabled = true } = {}) {
  return useInfiniteQuery({
    queryKey: ['news', 'stories', params],
    queryFn: ({ pageParam }) => fetchNewsStories({ ...params, page: pageParam, limit: params.limit ?? STORY_PAGE }),
    initialPageParam: 1,
    getNextPageParam: (last) => (last.meta.page < last.meta.total_pages ? last.meta.page + 1 : undefined),
    placeholderData: keepPreviousData,
    staleTime: 3 * MINUTE,
    enabled,
  })
}

/** A short list of stories (dashboard, stock page): the first page only. */
export const useStoryList = (params, enabled = true) => useQuery({
  queryKey: ['news', 'list', params],
  queryFn: () => fetchNewsStories(params),
  staleTime: 5 * MINUTE,
  enabled,
})

export const useNewsArticle = (id) => useQuery({
  queryKey: ['news', 'article', id],
  queryFn: () => fetchNewsArticle(id),
  enabled: !!id,
  staleTime: 10 * MINUTE,
  retry: (count, error) => error?.status !== 404 && count < 1,
})

/** The article's text (the server reads the publisher's page; slow the first time, ~1 s). */
export const useArticleText = (id) => useQuery({
  queryKey: ['news', 'read', id],
  queryFn: () => readNewsArticle(id),
  enabled: !!id,
  staleTime: 15 * MINUTE,
  retry: false,
})

/** The NSE board-meeting calendar (default window: 30 days back to 90 ahead) and every stock's next results. */
export const useResultsCalendar = (params = {}) => useQuery({
  queryKey: ['calendar', params],
  queryFn: () => fetchCalendar(params),
  staleTime: 30 * MINUTE,
})

/** Symbols the user holds (open positions) and watches. */
export function useMySymbols() {
  const positions = usePositions()
  const { tickers } = useWatchlist()
  return useMemo(() => {
    const held = [...new Set((positions.data?.data ?? []).filter(p => p.status === 'OPEN').map(p => p.symbol))].sort()
    const watched = [...new Set(tickers.map(toSymbol))].filter(s => !held.includes(s)).sort()
    return { held, watched, all: [...held, ...watched], isLoading: positions.isLoading }
  }, [positions.data, positions.isLoading, tickers])
}

/** Symbols with a BUY or SELL call today, strongest first. */
export function useCallSymbols() {
  const { data } = useMarketSnapshot()
  return useMemo(() => (data?.stocks ?? [])
    .filter(r => r.call === 'BUY' || r.call === 'SELL')
    .sort((a, b) => (a.call_rank ?? 999) - (b.call_rank ?? 999))
    .map(r => r.symbol), [data])
}

/**
 * Opens / closes the article reader, which lives in the URL (?article=<id>) so any page can open it,
 * a link to it can be shared, and Back closes it.
 */
export function useArticleReader() {
  const [params, setParams] = useSearchParams()
  const location = useLocation()
  const navigate = useNavigate()
  const current = params.get('article')

  const open = useCallback((id) => {
    setParams(prev => {
      const next = new URLSearchParams(prev)
      next.set('article', id)
      return next
    }, { replace: !!current, state: { reader: true }, preventScrollReset: true })
  }, [setParams, current])

  const close = useCallback(() => {
    if (location.state?.reader) {
      navigate(-1)
      return
    }
    setParams(prev => {
      const next = new URLSearchParams(prev)
      next.delete('article')
      return next
    }, { replace: true, preventScrollReset: true })
  }, [location.state, navigate, setParams])

  return { current, open, close }
}
