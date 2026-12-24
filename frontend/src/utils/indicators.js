/* Technical indicators on plain arrays (index-aligned with the bars; null where undefined). */

export function sma(values, period) {
  const out = new Array(values.length).fill(null)
  let sum = 0
  let count = 0
  for (let i = 0; i < values.length; i++) {
    const v = values[i]
    if (v != null) { sum += v; count++ }
    if (i >= period) {
      const old = values[i - period]
      if (old != null) { sum -= old; count-- }
    }
    if (i >= period - 1 && count === period) out[i] = sum / period
  }
  return out
}

/** Wilder's RSI. */
export function rsi(close, period = 14) {
  const out = new Array(close.length).fill(null)
  let gain = 0
  let loss = 0
  for (let i = 1; i < close.length; i++) {
    const change = close[i] - close[i - 1]
    const up = Math.max(change, 0)
    const down = Math.max(-change, 0)
    if (i <= period) {
      gain += up / period
      loss += down / period
      if (i === period) out[i] = loss === 0 ? 100 : 100 - 100 / (1 + gain / loss)
    } else {
      gain = (gain * (period - 1) + up) / period
      loss = (loss * (period - 1) + down) / period
      out[i] = loss === 0 ? 100 : 100 - 100 / (1 + gain / loss)
    }
  }
  return out
}

/** Average true range as a fraction of the close (Wilder smoothing). */
export function atrPct(high, low, close, period = 14) {
  const out = new Array(close.length).fill(null)
  let atr = null
  for (let i = 1; i < close.length; i++) {
    const tr = Math.max(high[i] - low[i], Math.abs(high[i] - close[i - 1]), Math.abs(low[i] - close[i - 1]))
    atr = atr == null ? tr : (atr * (period - 1) + tr) / period
    if (i >= period) out[i] = atr / close[i]
  }
  return out
}

/** Annualised volatility of daily returns over the last `n` sessions. */
export function annualVol(close, n = 252) {
  const tail = close.slice(-n - 1)
  const rets = []
  for (let i = 1; i < tail.length; i++) if (tail[i - 1]) rets.push(Math.log(tail[i] / tail[i - 1]))
  if (rets.length < 20) return null
  const mean = rets.reduce((a, b) => a + b, 0) / rets.length
  const variance = rets.reduce((a, b) => a + (b - mean) ** 2, 0) / (rets.length - 1)
  return Math.sqrt(variance * 252)
}

/**
 * Nearest support (highest swing low below the price) and resistance (lowest swing
 * high above it) over the last `lookback` sessions. A swing point is the extreme of
 * the `wing` sessions on each side.
 */
export function supportResistance(high, low, close, lookback = 120, wing = 5) {
  const n = close.length
  const last = close[n - 1]
  const start = Math.max(wing, n - lookback)
  let support = null
  let resistance = null
  for (let i = start; i < n - wing; i++) {
    let isHigh = true
    let isLow = true
    for (let k = i - wing; k <= i + wing; k++) {
      if (high[k] > high[i]) isHigh = false
      if (low[k] < low[i]) isLow = false
    }
    if (isLow && low[i] < last && (support == null || low[i] > support)) support = low[i]
    if (isHigh && high[i] > last && (resistance == null || high[i] < resistance)) resistance = high[i]
  }
  return { support, resistance }
}

export const lastValue = (arr) => {
  for (let i = arr.length - 1; i >= 0; i--) if (arr[i] != null) return arr[i]
  return null
}
