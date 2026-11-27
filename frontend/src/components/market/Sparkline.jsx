import { decodeSpark } from '../../hooks/useMarket'
import './market.css'

/**
 * Six-month price shape from the snapshot's spark string. Colour follows the direction over the
 * period (first point to last); the label says it in words for screen readers and on hover.
 */
export function Sparkline({ spark, width = 88, height = 24, label, className = '' }) {
  const points = decodeSpark(spark)
  if (points.length < 2) return <span className={`sparkline sparkline--empty ${className}`.trim()} style={{ width, height }} />
  const step = width / (points.length - 1)
  const y = (v) => 2 + (height - 4) * (1 - v / 35)
  const d = points.map((v, i) => `${i ? 'L' : 'M'}${(i * step).toFixed(1)},${y(v).toFixed(1)}`).join('')
  const first = points[0]
  const last = points[points.length - 1]
  const tone = last > first ? 'up' : last < first ? 'down' : 'flat'
  const text = label ?? `Six-month trend: ${tone === 'up' ? 'higher' : tone === 'down' ? 'lower' : 'unchanged'}`
  return (
    <svg className={`sparkline sparkline--${tone} ${className}`.trim()} width={width} height={height}
      viewBox={`0 0 ${width} ${height}`} role="img" aria-label={text}>
      <title>{text}</title>
      <path d={d} fill="none" strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" />
    </svg>
  )
}
