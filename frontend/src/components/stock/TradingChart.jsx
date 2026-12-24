import { memo, useEffect, useMemo, useRef, useState } from 'react'
import { CandlestickSeries, HistogramSeries, LineSeries, LineStyle, createChart, createSeriesMarkers } from 'lightweight-charts'
import { useTheme } from '../../context/ThemeContext'
import { sma } from '../../utils/indicators'
import './trading-chart.css'

const RANGES = [['1M', 1], ['3M', 3], ['6M', 6], ['1Y', 12], ['3Y', 36], ['5Y', 60], ['MAX', null]]
const number = new Intl.NumberFormat('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
const compact = new Intl.NumberFormat('en-IN', { notation: 'compact', maximumFractionDigits: 2 })

const cssVar = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim()

/** '#RRGGBB' + alpha -> 'rgba()' (the chart draws on canvas, so CSS color-mix is not available). */
function alpha(hex, a) {
  const m = /^#?([0-9a-f]{2})([0-9a-f]{2})([0-9a-f]{2})$/i.exec(hex)
  if (!m) return hex
  return `rgba(${parseInt(m[1], 16)}, ${parseInt(m[2], 16)}, ${parseInt(m[3], 16)}, ${a})`
}

function readTheme() {
  return {
    bg: cssVar('--color-surface-default'), text: cssVar('--color-text-muted'), grid: cssVar('--color-chart-grid'),
    border: cssVar('--color-border-default'), up: cssVar('--color-chart-up'), down: cssVar('--color-chart-down'),
    crosshair: cssVar('--color-chart-crosshair'), sma50: cssVar('--color-chart-secondary'),
    sma200: cssVar('--color-chart-tertiary'), deliv: cssVar('--color-chart-primary'),
    stop: cssVar('--color-signal-sell'), target: cssVar('--color-signal-buy'), entry: cssVar('--color-text-secondary'),
    hold: cssVar('--color-signal-hold'), font: cssVar('--font-family-sans') || 'Inter, sans-serif',
  }
}

function monthsBefore(isoDate, months) {
  const d = new Date(`${isoDate}T00:00:00Z`)
  d.setUTCMonth(d.getUTCMonth() - months)
  return d.toISOString().slice(0, 10)
}

function buildMarkers(callHistory, events, times, colors) {
  const known = new Set(times)
  const markers = []
  let previous = null
  for (const c of callHistory ?? []) {
    const time = c.data_through
    if (!known.has(time)) continue
    if (c.call !== previous && !(previous === null && c.call === 'HOLD')) {
      if (c.call === 'BUY') markers.push({ time, position: 'belowBar', shape: 'arrowUp', color: colors.target, text: 'BUY' })
      else if (c.call === 'SELL') markers.push({ time, position: 'aboveBar', shape: 'arrowDown', color: colors.stop, text: 'SELL' })
      else markers.push({ time, position: 'aboveBar', shape: 'circle', color: colors.hold, text: 'HOLD' })
    }
    previous = c.call
  }
  for (const e of events ?? []) {
    if (!known.has(e.date)) continue
    const r = e.applied_ratio
    const text = r < 1 ? `Split/bonus ×${(1 / r).toFixed(r > 0.2 ? 0 : 1)}` : 'Consolidation'
    markers.push({ time: e.date, position: 'aboveBar', shape: 'square', color: colors.text, text })
  }
  return markers.sort((a, b) => (a.time < b.time ? -1 : a.time > b.time ? 1 : 0))
}

/**
 * Candlestick chart (TradingView Lightweight Charts) for one stock.
 * bars: columnar daily bars from /api/market/stock/<sym>/prices (t, o, h, l, c, v, d, events).
 * levels: { entry, stop, target, mine } drawn as price lines: the BUY plan, or the user's own position plan (mine).
 */
function TradingChartInner({ bars, levels, callHistory, initialRange = '1Y' }) {
  const containerRef = useRef(null)
  const api = useRef({})
  const [range, setRange] = useState(initialRange)
  const [show, setShow] = useState({ sma50: true, sma200: true, deliv: false })
  const [legend, setLegend] = useState(null)
  const { resolvedTheme } = useTheme()

  const data = useMemo(() => {
    const { t, o, h, l, c, v, d } = bars
    const candles = []
    const index = new Map()
    for (let i = 0; i < t.length; i++) {
      if (c[i] == null || o[i] == null) continue
      index.set(t[i], candles.length)
      candles.push({ time: t[i], open: o[i], high: h[i] ?? c[i], low: l[i] ?? c[i], close: c[i], volume: v?.[i] ?? null, deliv: d?.[i] ?? null })
    }
    const closes = candles.map(x => x.close)
    const line = (vals) => candles.flatMap((x, i) => (vals[i] == null ? [] : [{ time: x.time, value: vals[i] }]))
    return {
      candles, index,
      sma50: line(sma(closes, 50)),
      sma200: line(sma(closes, 200)),
      deliv: candles.flatMap(x => (x.deliv == null ? [] : [{ time: x.time, value: x.deliv }])),
    }
  }, [bars])

  // Create the chart once.
  useEffect(() => {
    const colors = readTheme()
    const chart = createChart(containerRef.current, {
      autoSize: true,
      layout: { background: { color: colors.bg }, textColor: colors.text, fontFamily: colors.font, fontSize: 11,
        panes: { separatorColor: colors.border, separatorHoverColor: colors.grid } },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      rightPriceScale: { borderColor: colors.border },
      timeScale: { borderColor: colors.border, rightOffset: 10, minBarSpacing: 0.5 },
      crosshair: { vertLine: { color: colors.crosshair, labelBackgroundColor: colors.entry }, horzLine: { color: colors.crosshair, labelBackgroundColor: colors.entry } },
    })
    const candle = chart.addSeries(CandlestickSeries, {
      upColor: colors.up, downColor: colors.down, wickUpColor: colors.up, wickDownColor: colors.down, borderVisible: false,
      priceFormat: { type: 'custom', minMove: 0.05, formatter: (p) => number.format(p) },
    })
    candle.priceScale().applyOptions({ scaleMargins: { top: 0.08, bottom: 0.24 } })
    const volume = chart.addSeries(HistogramSeries, { priceScaleId: 'vol', priceFormat: { type: 'volume' }, lastValueVisible: false, priceLineVisible: false })
    chart.priceScale('vol').applyOptions({ scaleMargins: { top: 0.8, bottom: 0 } })
    const lineOpts = { lineWidth: 1.5, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false,
      priceFormat: { type: 'custom', minMove: 0.01, formatter: (p) => number.format(p) } }
    const sma50 = chart.addSeries(LineSeries, { ...lineOpts, color: colors.sma50 })
    const sma200 = chart.addSeries(LineSeries, { ...lineOpts, color: colors.sma200 })
    const markers = createSeriesMarkers(candle, [])
    api.current = { chart, candle, volume, sma50, sma200, markers, lines: [], deliv: null }

    const onMove = (param) => {
      const bar = param.time ? param.seriesData.get(candle) : null
      setLegend(bar ? { time: param.time } : null)
    }
    chart.subscribeCrosshairMove(onMove)
    return () => {
      chart.unsubscribeCrosshairMove(onMove)
      chart.remove()
      api.current = {}
    }
  }, [])

  // Data.
  useEffect(() => {
    const { candle, volume, sma50, sma200 } = api.current
    if (!candle) return
    const colors = readTheme()
    candle.setData(data.candles.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })))
    volume.setData(data.candles.map(x => ({ time: x.time, value: x.volume ?? 0, color: alpha(x.close >= x.open ? colors.up : colors.down, 0.35) })))
    sma50.setData(data.sma50)
    sma200.setData(data.sma200)
    api.current.deliv?.setData(data.deliv)
  }, [data])

  // Visible range.
  useEffect(() => {
    const { chart } = api.current
    const last = data.candles.at(-1)?.time
    if (!chart || !last) return
    const months = RANGES.find(([key]) => key === range)?.[1]
    if (months == null) chart.timeScale().fitContent()
    else chart.timeScale().setVisibleRange({ from: monthsBefore(last, months), to: last })
  }, [range, data])

  // Overlays.
  useEffect(() => {
    const { chart, sma50, sma200 } = api.current
    if (!chart) return
    sma50.applyOptions({ visible: show.sma50 })
    sma200.applyOptions({ visible: show.sma200 })
    if (show.deliv && !api.current.deliv) {
      const colors = readTheme()
      const deliv = chart.addSeries(LineSeries, { color: colors.deliv, lineWidth: 1.5, priceLineVisible: false,
        priceFormat: { type: 'custom', minMove: 1, formatter: (p) => `${p.toFixed(0)}%` } }, 1)
      deliv.setData(data.deliv)
      chart.panes()[1]?.setStretchFactor(0.4)
      api.current.deliv = deliv
    } else if (!show.deliv && api.current.deliv) {
      chart.removeSeries(api.current.deliv)
      api.current.deliv = null
    }
  }, [show, data])

  // Call levels and markers.
  useEffect(() => {
    const { candle, markers } = api.current
    if (!candle) return
    const colors = readTheme()
    api.current.lines.forEach(line => candle.removePriceLine(line))
    api.current.lines = []
    // Keep the plan's stop-loss and target inside the visible price range even when price is far from them.
    candle.applyOptions({
      autoscaleInfoProvider: (original) => {
        const res = original()
        if (!res || !levels) return res
        const lo = Math.min(res.priceRange.minValue, levels.stop ?? Infinity)
        const hi = Math.max(res.priceRange.maxValue, levels.target ?? -Infinity)
        return { ...res, priceRange: { minValue: lo, maxValue: hi } }
      },
    })
    if (levels) {
      const add = (price, color, title, style) => price != null && api.current.lines.push(candle.createPriceLine({
        price, color, title, lineWidth: 1, lineStyle: style, axisLabelVisible: true,
      }))
      const mine = levels.mine ? 'My ' : ''
      add(levels.target, colors.target, mine ? 'My target' : 'Target', LineStyle.Dashed)
      add(levels.entry, colors.entry, mine ? 'My buy' : 'Entry', LineStyle.Dotted)
      add(levels.stop, colors.stop, `${mine}Stop-loss`.replace('My Stop', 'My stop'), LineStyle.Dashed)
    }
    markers.setMarkers(buildMarkers(callHistory, bars.events, data.candles.map(x => x.time), colors))
  }, [levels, callHistory, bars.events, data, resolvedTheme])

  // Theme.
  useEffect(() => {
    const { chart, candle, sma50, sma200, volume, deliv } = api.current
    if (!chart) return
    const colors = readTheme()
    chart.applyOptions({
      layout: { background: { color: colors.bg }, textColor: colors.text, panes: { separatorColor: colors.border } },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      rightPriceScale: { borderColor: colors.border }, timeScale: { borderColor: colors.border },
      crosshair: { vertLine: { color: colors.crosshair, labelBackgroundColor: colors.entry }, horzLine: { color: colors.crosshair, labelBackgroundColor: colors.entry } },
    })
    candle.applyOptions({ upColor: colors.up, downColor: colors.down, wickUpColor: colors.up, wickDownColor: colors.down })
    sma50.applyOptions({ color: colors.sma50 })
    sma200.applyOptions({ color: colors.sma200 })
    deliv?.applyOptions({ color: colors.deliv })
    volume.setData(data.candles.map(x => ({ time: x.time, value: x.volume ?? 0, color: alpha(x.close >= x.open ? colors.up : colors.down, 0.35) })))
  }, [resolvedTheme, data])

  const at = legend ? data.index.get(legend.time) : data.candles.length - 1
  const bar = data.candles[at]
  const prev = data.candles[at - 1]
  const chg = bar && prev ? bar.close / prev.close - 1 : null
  const toggle = (key) => setShow(s => ({ ...s, [key]: !s[key] }))

  return (
    <div className="trading-chart">
      <div className="trading-chart__toolbar">
        <div className="segmented" role="group" aria-label="Chart range">
          {RANGES.map(([key]) => (
            <button key={key} type="button" aria-pressed={range === key} onClick={() => setRange(key)}>{key}</button>
          ))}
        </div>
        <div className="trading-chart__toggles" role="group" aria-label="Indicators">
          <button type="button" aria-pressed={show.sma50} onClick={() => toggle('sma50')}><i className="swatch swatch--sma50" />50-day avg</button>
          <button type="button" aria-pressed={show.sma200} onClick={() => toggle('sma200')}><i className="swatch swatch--sma200" />200-day avg</button>
          <button type="button" aria-pressed={show.deliv} onClick={() => toggle('deliv')}><i className="swatch swatch--deliv" />Delivery %</button>
        </div>
      </div>
      <div className="trading-chart__frame">
        {bar && (
          <div className="trading-chart__legend mono" aria-live="off">
            <span className="trading-chart__date">{bar.time}</span>
            <span>O <b>{number.format(bar.open)}</b></span>
            <span>H <b>{number.format(bar.high)}</b></span>
            <span>L <b>{number.format(bar.low)}</b></span>
            <span>C <b>{number.format(bar.close)}</b></span>
            {chg != null && <span className={chg > 0 ? 'text-up' : chg < 0 ? 'text-down' : ''}>{chg > 0 ? '+' : ''}{(chg * 100).toFixed(2)}%</span>}
            {bar.volume != null && <span>Vol <b>{compact.format(bar.volume)}</b></span>}
            {bar.deliv != null && <span>Deliv <b>{bar.deliv.toFixed(0)}%</b></span>}
          </div>
        )}
        <div ref={containerRef} className="trading-chart__canvas" />
      </div>
    </div>
  )
}

export const TradingChart = memo(TradingChartInner)
