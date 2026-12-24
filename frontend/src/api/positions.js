import { fetchJson } from './client'

const json = (method, body) => ({ method, body: body === undefined ? undefined : JSON.stringify(body) })

/** Every saved position with the advisor's action for the latest session, plus portfolio totals. */
export const fetchPositions = () => fetchJson('/api/positions')
export const createPosition = (position) => fetchJson('/api/positions', json('POST', position))
export const updatePosition = (id, changes) => fetchJson(`/api/positions/${id}`, json('PATCH', changes))
export const closePosition = (id, sale) => fetchJson(`/api/positions/${id}/close`, json('POST', sale))
export const reopenPosition = (id) => fetchJson(`/api/positions/${id}/reopen`, json('POST'))
export const deletePosition = (id) => fetchJson(`/api/positions/${id}`, json('DELETE'))
