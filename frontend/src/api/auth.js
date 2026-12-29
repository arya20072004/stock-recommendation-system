import { fetchJson } from './client'

const post = (url, body) => fetchJson(url, { method: 'POST', body: JSON.stringify(body ?? {}) })

/** The signed-in account, or null when signed out. */
export const fetchMe = () => fetchJson('/api/auth/me').then(r => r.data, (error) => {
  if (error.status === 401) return null
  throw error
})
export const login = (details) => post('/api/auth/login', details).then(r => r.data)
export const logout = () => post('/api/auth/logout')
export const changePassword = (passwords) => post('/api/auth/password', passwords)

export const fetchWatchlist = () => fetchJson('/api/watchlist').then(r => r.data)
export const addTickers = (tickers) => post('/api/watchlist', { tickers }).then(r => r.data)
export const removeTicker = (ticker) => fetchJson(`/api/watchlist/${encodeURIComponent(ticker)}`, { method: 'DELETE' }).then(r => r.data)
