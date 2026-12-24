/* Formatting helpers for Investor calls and the position advisor. */

export const CALL_TONES = { BUY: 'positive', HOLD: 'warning', SELL: 'negative' }
const CALL_LABELS = { BUY: 'BUY', HOLD: 'HOLD', SELL: 'SELL / AVOID' }

export const callLabel = (call) => CALL_LABELS[call] ?? call

export const formatPct = (value, digits = 1, signed = true) => {
  if (value === null || value === undefined || Number.isNaN(value)) return '—'
  const pct = value * 100
  return `${signed && pct > 0 ? '+' : ''}${pct.toFixed(digits)}%`
}

export const formatChance = (value) => (value === null || value === undefined ? '—' : `${Math.round(value * 100)}%`)

export const formatDate = (iso) => {
  if (!iso) return '—'
  const d = new Date(`${iso}T00:00:00`)
  if (Number.isNaN(d.getTime())) return iso
  return d.toLocaleDateString('en-IN', { day: '2-digit', month: 'short', year: 'numeric' })
}
