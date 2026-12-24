import { Banknote, ChartColumn, Factory, Gift, Handshake, MessageSquareQuote, PackageCheck, Rocket, Scale, UserRound } from 'lucide-react'

/** Event tags the server puts on headlines (src/market/news_feeds.py EVENT_TYPES), in display order. */
export const EVENTS = {
  results: { label: 'Results', icon: ChartColumn },
  orders: { label: 'Order win', icon: PackageCheck },
  ratings: { label: 'Broker view', icon: MessageSquareQuote },
  deals: { label: 'Deal / stake', icon: Handshake },
  ipo: { label: 'IPO', icon: Rocket },
  fundraise: { label: 'Fund raising', icon: Banknote },
  corporate_action: { label: 'Dividend / bonus / split', short: 'Dividend / split', icon: Gift },
  management: { label: 'Management', icon: UserRound },
  regulatory: { label: 'Regulatory / legal', short: 'Regulatory', icon: Scale },
  expansion: { label: 'Expansion / capex', short: 'Expansion', icon: Factory },
}
export const EVENT_KEYS = Object.keys(EVENTS)

/** Board-meeting kinds from the NSE calendar (src/market/events_calendar.py KIND_LABELS). */
export const MEETING_KINDS = {
  results: 'Results', dividend: 'Dividend', fundraise: 'Fund raising', buyback: 'Buyback', bonus: 'Bonus',
  split: 'Stock split', merger: 'Merger / scheme', other: 'Board meeting',
}

const DAY = 24 * 60 * 60 * 1000

/** Today's date in India as YYYY-MM-DD (the calendar's dates are Indian dates). */
export function todayIST() {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata' }).format(new Date())
}

const toUTC = (iso) => new Date(`${iso}T00:00:00Z`).getTime()

/** Whole days from today (IST) to an ISO date: 0 today, 1 tomorrow, -3 three days ago. */
export const daysFromToday = (iso) => (iso ? Math.round((toUTC(iso) - toUTC(todayIST())) / DAY) : null)

export const addDays = (iso, days) => new Date(toUTC(iso) + days * DAY).toISOString().slice(0, 10)

/** "Thu 7 Jan" (adds the year when it is not this year's, unless `year` is false). */
export function formatDay(iso, { weekday = true, year = true } = {}) {
  if (!iso) return '—'
  const d = new Date(`${iso}T00:00:00Z`)
  const sameYear = !year || iso.slice(0, 4) === todayIST().slice(0, 4)
  return d.toLocaleDateString('en-IN', {
    timeZone: 'UTC', day: 'numeric', month: 'short', ...(weekday ? { weekday: 'short' } : {}), ...(sameYear ? {} : { year: 'numeric' }),
  })
}

/** "today", "tomorrow", "in 5 days", "3 days ago". */
export function relativeDays(iso) {
  const n = daysFromToday(iso)
  if (n === null) return ''
  if (n === 0) return 'today'
  if (n === 1) return 'tomorrow'
  if (n === -1) return 'yesterday'
  return n > 0 ? `in ${n} days` : `${-n} days ago`
}

/** Monday of the ISO date's week. */
export function weekStart(iso) {
  const day = new Date(`${iso}T00:00:00Z`).getUTCDay()
  return addDays(iso, -((day + 6) % 7))
}

/** Reading time at ~220 words a minute. */
export const readingMinutes = (words) => (words ? Math.max(1, Math.round(words / 220)) : null)

export function hostOf(url) {
  try { return new URL(url).hostname.replace(/^www\./, '') } catch { return '' }
}
