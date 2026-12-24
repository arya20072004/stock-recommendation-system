import { useMemo } from 'react'
import { useNavigate } from 'react-router-dom'
import { Card } from '../common/Card'
import { CallBadge } from '../calls/CallParts'
import { useMarketSnapshot } from '../../hooks/useMarket'
import { formatCrore, formatNumber, formatRatioPct } from '../../utils/marketFormat'
import { formatPct } from '../../utils/callFormat'

const tone = (v) => (v > 0 ? 'text-up' : v < 0 ? 'text-down' : '')
const MAX_PEERS = 15

/** Same-industry stocks (by market cap) with their returns, valuation and current call. */
export function PeersTab({ row }) {
  const { data } = useMarketSnapshot()
  const navigate = useNavigate()
  const peers = useMemo(() => {
    if (!data) return []
    const same = data.stocks.filter(s => s.sector === row.sector && s.has_prices && !s.stale)
    same.sort((a, b) => (b.mcap_cr ?? -1) - (a.mcap_cr ?? -1))
    const top = same.slice(0, MAX_PEERS)
    if (!top.some(s => s.symbol === row.symbol)) top.push(row)
    return top
  }, [data, row])

  const median = (key) => {
    const vals = peers.map(p => p[key]).filter(v => v != null && v > 0).sort((a, b) => a - b)
    return vals.length ? vals[Math.floor(vals.length / 2)] : null
  }

  return (
    <div className="peers-tab">
      <p className="tab-note">
        {row.sector}: the {Math.min(MAX_PEERS, peers.length)} largest stocks on the site by market cap.
        Median P/E {median('pe')?.toFixed(1) ?? '—'} · median P/B {median('pb')?.toFixed(2) ?? '—'}.
      </p>
      <Card className="table-card">
        <div className="table-scroll">
          <table className="data-grid">
            <thead>
              <tr>
                <th scope="col">Stock</th>
                <th scope="col" className="num">Price</th>
                <th scope="col" className="num">1 day</th>
                <th scope="col" className="num">1 month</th>
                <th scope="col" className="num">1 year</th>
                <th scope="col" className="num">Market cap</th>
                <th scope="col" className="num">P/E</th>
                <th scope="col" className="num">P/B</th>
                <th scope="col" className="num">ROE</th>
                <th scope="col">Call</th>
              </tr>
            </thead>
            <tbody>
              {peers.map(p => (
                <tr key={p.symbol} className={p.symbol === row.symbol ? 'is-current' : ''}
                  onClick={() => p.symbol !== row.symbol && navigate(`/stocks/${encodeURIComponent(p.symbol)}`)}>
                  <th scope="row">
                    <button type="button" className="grid-stock" disabled={p.symbol === row.symbol}
                      onClick={(e) => { e.stopPropagation(); navigate(`/stocks/${encodeURIComponent(p.symbol)}`) }}>
                      <strong>{p.symbol}</strong><span>{p.name}</span>
                    </button>
                  </th>
                  <td className="num mono">{formatNumber(p.close)}</td>
                  <td className={`num mono ${tone(p.chg_pct)}`}>{formatPct(p.chg_pct, 2)}</td>
                  <td className={`num mono ${tone(p.r1m)}`}>{formatPct(p.r1m)}</td>
                  <td className={`num mono ${tone(p.r1y)}`}>{formatPct(p.r1y)}</td>
                  <td className="num mono">{formatCrore(p.mcap_cr)}</td>
                  <td className="num mono">{p.pe != null ? p.pe.toFixed(1) : '—'}</td>
                  <td className="num mono">{p.pb != null ? p.pb.toFixed(2) : '—'}</td>
                  <td className="num mono">{formatRatioPct(p.roe)}</td>
                  <td>{p.call ? <CallBadge call={p.call} /> : <span className="text-muted">—</span>}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </Card>
    </div>
  )
}
