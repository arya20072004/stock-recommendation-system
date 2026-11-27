/* Indian market number formats. */

const croreFormatter = new Intl.NumberFormat('en-IN', { maximumFractionDigits: 0 })
const lakhCroreFormatter = new Intl.NumberFormat('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
const isMissing = (v) => v === null || v === undefined || Number.isNaN(v)

/** An amount in crore -> "₹4.19 L Cr" (lakh crore) or "₹16,611 Cr". */
export function formatCrore(crore) {
  if (isMissing(crore)) return '—'
  if (Math.abs(crore) >= 1e5) return `₹${lakhCroreFormatter.format(crore / 1e5)} L Cr`
  return `₹${croreFormatter.format(crore)} Cr`
}

/** Rupees -> crore figure for statement tables: "12,345" / "84.3" / "−2.15" (no unit; the table says "₹ Cr"). */
export function formatStatementCrore(rupees) {
  if (isMissing(rupees)) return '—'
  const crore = rupees / 1e7
  const abs = Math.abs(crore)
  const digits = abs >= 100 ? 0 : abs >= 10 ? 1 : 2
  const text = new Intl.NumberFormat('en-IN', { minimumFractionDigits: digits, maximumFractionDigits: digits }).format(abs)
  return crore < 0 ? `−${text}` : text
}

/** Plain number with Indian grouping. */
export function formatNumber(value, digits = 2) {
  if (isMissing(value)) return '—'
  return new Intl.NumberFormat('en-IN', { minimumFractionDigits: digits, maximumFractionDigits: digits }).format(value)
}

/** Fraction -> "12.3%" (unsigned) */
export function formatRatioPct(value, digits = 1) {
  if (isMissing(value)) return '—'
  return `${(value * 100).toFixed(digits)}%`
}

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']

/** Statement period end -> "Sep '26" (quarter) or "FY26" (a March year end; Indian financial year). */
export function formatPeriod(iso, kind = 'quarter') {
  if (!iso) return '—'
  const [y, m] = iso.split('-').map(Number)
  if (kind === 'year') return m === 3 ? `FY${String(y).slice(2)}` : `${MONTHS[m - 1]} ${y}`
  return `${MONTHS[m - 1]} '${String(y).slice(2)}`
}

/** ISO timestamp -> "3h ago" / "2d ago" / "12 Nov". */
export function formatRelativeTime(iso) {
  if (!iso) return ''
  const then = new Date(iso)
  const minutes = Math.round((Date.now() - then.getTime()) / 60000)
  if (minutes < 60) return `${Math.max(minutes, 1)}m ago`
  if (minutes < 24 * 60) return `${Math.round(minutes / 60)}h ago`
  if (minutes < 7 * 24 * 60) return `${Math.round(minutes / 1440)}d ago`
  return then.toLocaleDateString('en-IN', { day: 'numeric', month: 'short' })
}
