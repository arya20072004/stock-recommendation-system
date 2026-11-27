import { Link } from 'react-router-dom'
import './market.css'

/** Symbol + company name linking to the stock page. */
export function StockLink({ row, symbol, name, sub, compact = false }) {
  const sym = row?.symbol ?? symbol
  const label = row?.name ?? name
  return (
    <Link to={`/stocks/${encodeURIComponent(sym)}`} className={`stock-link ${compact ? 'stock-link--compact' : ''}`.trim()}>
      <span className="stock-link__symbol">{sym}</span>
      {!compact && (label || sub) && <span className="stock-link__name">{sub ?? label}</span>}
    </Link>
  )
}
