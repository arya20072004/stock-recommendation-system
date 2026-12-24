import { fetchJson } from './client'

/** Every stock on the site + market breadth, indices and sectors (one gzipped download, cached). */
export const fetchMarketSnapshot = () => fetchJson('/api/market/snapshot')

export const fetchMarketStock = (symbol) => fetchJson(`/api/market/stock/${encodeURIComponent(symbol)}`)

/** Columnar daily bars: { t: [dates], o, h, l, c, v, d (delivery %), oi, events } */
export const fetchPriceHistory = (symbol, range = '1Y') =>
  fetchJson(`/api/market/stock/${encodeURIComponent(symbol)}/prices?range=${encodeURIComponent(range)}`)

export const fetchFundamentals = (symbol) => fetchJson(`/api/market/stock/${encodeURIComponent(symbol)}/fundamentals`)

export const fetchIndices = (names = [], range = '1Y') => {
  const params = new URLSearchParams({ range })
  if (names.length) params.set('names', names.join(','))
  return fetchJson(`/api/market/indices?${params}`)
}

export const fetchMarketNews = (params = {}) => {
  const query = new URLSearchParams(Object.entries(params).filter(([, v]) => v !== undefined && v !== null && v !== ''))
  return fetchJson(`/api/market/news?${query}`)
}

/** News grouped into stories (one entry per piece of news, the other coverage attached) + facet counts. */
export const fetchNewsStories = (params = {}) => fetchMarketNews({ ...params, group: 'story' })

/** One article with the other coverage of its story. */
export const fetchNewsArticle = (id) => fetchJson(`/api/market/news/${encodeURIComponent(id)}`)

/** The article text, read live from the publisher's page by the server (never stored). */
export const readNewsArticle = (id) => fetchJson(`/api/market/news/${encodeURIComponent(id)}/read`)

/** NSE board meetings (results, dividends...) in a date range + every stock's next results date. */
export const fetchCalendar = (params = {}) => {
  const query = new URLSearchParams(Object.entries(params).filter(([, v]) => v !== undefined && v !== null && v !== ''))
  return fetchJson(`/api/market/calendar?${query}`)
}
