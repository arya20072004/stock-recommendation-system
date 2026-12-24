import { ArrowDownRight, ArrowUpRight, Minus } from 'lucide-react'
import { Badge } from './Badge'

const signalTones = {
  'STRONG BUY': 'positive',
  'BUY': 'positive',
  'HOLD': 'warning',
  'SELL': 'negative',
  'STRONG SELL': 'negative',
}
const signalIcons = { positive: ArrowUpRight, warning: Minus, negative: ArrowDownRight }

export function SignalIndicator({ signal, className = '' }) {
  if (!signal) return <Badge tone="neutral" className={className}>UNAVAILABLE</Badge>

  const normalized = signal.toUpperCase()
  const tone = signalTones[normalized] ?? 'neutral'
  const Icon = signalIcons[tone]
  return (
    <Badge tone={tone} className={`badge--signal ${className}`.trim()}>
      {Icon && <Icon size={13} strokeWidth={2.5} aria-hidden="true" />}
      {normalized}
    </Badge>
  )
}
