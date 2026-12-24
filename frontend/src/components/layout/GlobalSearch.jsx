import { useCallback, useEffect, useId, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { CornerDownLeft, Search, X } from 'lucide-react'
import { useMarketSnapshot, useStockSearch } from '../../hooks/useMarket'
import { CallBadge } from '../calls/CallParts'
import { formatMarketNumber } from '../../utils/formatters'
import { formatPct } from '../../utils/callFormat'

const isTypingTarget = (el) => el && (el.tagName === 'INPUT' || el.tagName === 'TEXTAREA' || el.tagName === 'SELECT' || el.isContentEditable)

/**
 * Header search over every stock on the site. Opens with Ctrl/Cmd+K or "/",
 * arrow keys move, Enter opens the stock page, Escape closes.
 */
export function GlobalSearch() {
  const [open, setOpen] = useState(false)
  const { data } = useMarketSnapshot()
  const count = data?.stocks.length

  useEffect(() => {
    const onKey = (e) => {
      if ((e.key === 'k' || e.key === 'K') && (e.ctrlKey || e.metaKey)) {
        e.preventDefault()
        setOpen(true)
      } else if (e.key === '/' && !isTypingTarget(document.activeElement)) {
        e.preventDefault()
        setOpen(true)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  return (
    <>
      <button type="button" className="global-search-trigger" onClick={() => setOpen(true)} aria-haspopup="dialog">
        <Search size={17} aria-hidden="true" />
        <span className="global-search-trigger__text">{count ? `Search ${count} stocks` : 'Search stocks'}</span>
        <kbd className="global-search-trigger__kbd" aria-hidden="true">Ctrl K</kbd>
      </button>
      {open && <SearchDialog onClose={() => setOpen(false)} />}
    </>
  )
}

function SearchDialog({ onClose }) {
  const [query, setQuery] = useState('')
  const [active, setActive] = useState(0)
  const results = useStockSearch(query, 12)
  const { isLoading, isError } = useMarketSnapshot()
  const navigate = useNavigate()
  const inputRef = useRef(null)
  const listId = useId()

  useEffect(() => { inputRef.current?.focus() }, [])
  useEffect(() => { setActive(0) }, [query])
  useEffect(() => {
    const previous = document.body.style.overflow
    document.body.style.overflow = 'hidden'
    return () => { document.body.style.overflow = previous }
  }, [])

  const choose = useCallback((row) => {
    if (!row) return
    onClose()
    navigate(`/stocks/${encodeURIComponent(row.symbol)}`)
  }, [navigate, onClose])

  const onKeyDown = (e) => {
    if (e.key === 'Escape') { e.preventDefault(); onClose() }
    else if (e.key === 'ArrowDown') { e.preventDefault(); setActive(i => Math.min(i + 1, results.length - 1)) }
    else if (e.key === 'ArrowUp') { e.preventDefault(); setActive(i => Math.max(i - 1, 0)) }
    else if (e.key === 'Enter') { e.preventDefault(); choose(results[active]) }
  }

  return (
    <div className="search-dialog__backdrop" onMouseDown={(e) => { if (e.target === e.currentTarget) onClose() }}>
      <div className="search-dialog" role="dialog" aria-modal="true" aria-label="Search stocks">
        <div className="search-dialog__field">
          <Search size={18} aria-hidden="true" />
          <input
            ref={inputRef}
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={onKeyDown}
            placeholder="Symbol or company name, e.g. TATACHEM or Tata Chemicals"
            role="combobox"
            aria-expanded={results.length > 0}
            aria-controls={listId}
            aria-activedescendant={results[active] ? `${listId}-${results[active].symbol}` : undefined}
            aria-autocomplete="list"
            spellCheck={false}
            autoComplete="off"
          />
          <button type="button" className="search-dialog__close" onClick={onClose} aria-label="Close search"><X size={18} /></button>
        </div>
        {query && results.length > 0 && (
          <ul className="search-dialog__results" id={listId} role="listbox">
            {results.map((row, i) => (
              <li
                key={row.symbol}
                id={`${listId}-${row.symbol}`}
                role="option"
                aria-selected={i === active}
                className="search-result"
                onMouseEnter={() => setActive(i)}
                onMouseDown={(e) => { e.preventDefault(); choose(row) }}
              >
                <span className="search-result__id">
                  <strong>{row.symbol}</strong>
                  <span>{row.name}</span>
                </span>
                <span className="search-result__sector">{row.sector}</span>
                <span className="search-result__price mono">
                  {row.close != null ? formatMarketNumber(row.close) : '—'}
                  <span className={`search-result__chg ${row.chg_pct > 0 ? 'is-up' : row.chg_pct < 0 ? 'is-down' : ''}`}>
                    {formatPct(row.chg_pct, 2)}
                  </span>
                </span>
                <span className="search-result__call">{row.call ? <CallBadge call={row.call} /> : null}</span>
              </li>
            ))}
          </ul>
        )}
        {query && results.length === 0 && (
          <p className="search-dialog__empty">
            {isLoading ? 'Loading the stock list…' : isError ? 'The stock list could not be loaded.' : `No stock matches “${query}”.`}
          </p>
        )}
        {!query && (
          <p className="search-dialog__hint">
            Nifty 500 stocks plus every stock with an Investor call. <span><CornerDownLeft size={13} aria-hidden="true" /> to open</span>
          </p>
        )}
      </div>
    </div>
  )
}
