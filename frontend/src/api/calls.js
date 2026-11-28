async function getJson(url, fallbackMessage) {
  const response = await fetch(url)
  const body = await response.json().catch(() => ({}))
  if (!response.ok) {
    const error = new Error(body.error || fallbackMessage)
    error.status = response.status
    throw error
  }
  return body
}

/** Investor-mode call sheet. `date` (YYYY-MM-DD) is optional: defaults to the latest. */
export function fetchCallSheet(date) {
  const query = date ? `?date=${encodeURIComponent(date)}` : ''
  return getJson(`/api/calls${query}`, 'Failed to load investor calls')
}

/** Latest call for one stock; rejects with status 404 when the stock has no call. */
export function fetchStockCall(symbol) {
  return getJson(`/api/calls/stock/${encodeURIComponent(symbol)}`, 'Failed to load the investor call')
}

export function fetchCallTrackRecord() {
  return getJson('/api/calls/track-record', 'Failed to load the track record')
}

/** Position advisor: { symbol, buy_price, buy_date, profile } -> advice. */
export async function fetchPositionAdvice(payload) {
  const response = await fetch('/api/calls/advise', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  })
  const body = await response.json().catch(() => ({}))
  if (!response.ok) throw new Error(body.error || 'The advisor could not process this position.')
  return body.data
}

/** Every stored call for one stock (oldest first) with settled results. */
export function fetchCallHistory(symbol) {
  return getJson(`/api/calls/stock/${encodeURIComponent(symbol)}/history`, 'Failed to load the call history')
}

/** Stocks whose call changed since the previous call sheet (new BUYs, dropped BUYs, new SELLs). */
export function fetchCallChanges(date) {
  const query = date ? `?date=${encodeURIComponent(date)}` : ''
  return getJson(`/api/calls/changes${query}`, 'Failed to load call changes')
}

/** How the BUY entries still inside their 60-session window are doing. `spec` is optional (published by default). */
export function fetchOpenCalls(spec) {
  const query = spec ? `?spec=${encodeURIComponent(spec)}` : ''
  return getJson(`/api/calls/open${query}`, 'Failed to load the open calls')
}
