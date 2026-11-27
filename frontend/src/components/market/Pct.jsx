import { formatPct } from '../../utils/callFormat'
import './market.css'

export const toneClass = (v) => (v > 0 ? 'text-up' : v < 0 ? 'text-down' : 'text-flat')

/** A signed percentage (fraction in) coloured up / down. The sign carries the meaning; colour repeats it. */
export function Pct({ value, digits = 1, className = '' }) {
  if (value === null || value === undefined || Number.isNaN(value)) return <span className={`mono text-muted ${className}`.trim()}>—</span>
  return <span className={`mono ${toneClass(value)} ${className}`.trim()}>{formatPct(value, digits)}</span>
}
