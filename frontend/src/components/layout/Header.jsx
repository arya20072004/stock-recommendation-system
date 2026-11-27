import { Menu } from 'lucide-react'
import { Button } from '../common/Button'
import { ThemeToggle } from '../common/ThemeToggle'
import { GlobalSearch } from './GlobalSearch'
import { useMarketSnapshot } from '../../hooks/useMarket'
import { formatDate } from '../../utils/callFormat'
import './layout.css'

function DataFreshness() {
  const { data } = useMarketSnapshot()
  if (!data?.meta?.data_through) return null
  return (
    <span className="data-freshness" title={`Market data built ${data.meta.generated_at}`}>
      <span className="data-freshness__dot" aria-hidden="true" />
      NSE close {formatDate(data.meta.data_through)}
    </span>
  )
}

export function Header({ onMenuToggle }) {
  return (
    <header className="app-header">
      <div className="app-header__content">
        <Button className="menu-button" variant="ghost" onClick={onMenuToggle} aria-label="Open navigation">
          <Menu size={20} aria-hidden="true" />
        </Button>
        <GlobalSearch />
        <div className="header-actions">
          <DataFreshness />
          <ThemeToggle />
        </div>
      </div>
    </header>
  )
}
