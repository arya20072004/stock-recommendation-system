import { useMemo, useState } from 'react'
import { ArrowDown, ArrowUp, ChevronsUpDown } from 'lucide-react'
import { STOCK_COLUMNS } from './stockColumns'
import './market.css'

function compare(a, b) {
  if (typeof a === 'string' || typeof b === 'string') return String(a).localeCompare(String(b))
  return a - b
}

/** Sorts rows by a value function; missing values always go last whichever way the sort runs. */
function sortBy(rows, value, dir) {
  const sign = dir === 'asc' ? 1 : -1
  const missing = (v) => v === null || v === undefined || Number.isNaN(v)
  return [...rows].sort((ra, rb) => {
    const a = value(ra)
    const b = value(rb)
    if (missing(a) || missing(b)) return missing(a) === missing(b) ? 0 : missing(a) ? 1 : -1
    return sign * compare(a, b)
  })
}

/** Sorts snapshot rows by a STOCK_COLUMNS key. */
export function sortRows(rows, key, dir) {
  const column = STOCK_COLUMNS[key]
  return column?.value ? sortBy(rows, column.value, dir) : rows
}

/**
 * Sortable table of snapshot rows. Columns come from STOCK_COLUMNS (pass keys) or are custom
 * objects ({ key, label, render, value, align }). The first column stays put when the table
 * scrolls sideways on narrow screens.
 */
export function StockTable({
  rows, columns, sort, onSortChange, defaultSort, selected, onSelect, caption, rowKey = (r) => r.symbol,
  emptyText = 'No stocks match.', dense = false,
}) {
  const [localSort, setLocalSort] = useState(defaultSort ?? null)
  const activeSort = sort ?? localSort
  const setSort = onSortChange ?? setLocalSort
  const cols = useMemo(() => columns.map(c => (typeof c === 'string' ? { key: c, ...STOCK_COLUMNS[c] } : c)), [columns])
  const sorted = useMemo(() => {
    const column = activeSort?.key && cols.find(c => c.key === activeSort.key)
    return column?.value ? sortBy(rows, column.value, activeSort.dir) : rows
  }, [rows, activeSort, cols])

  const toggle = (col) => {
    if (!col.value) return
    const firstDir = col.desc === false ? 'asc' : 'desc'
    if (activeSort?.key !== col.key) setSort({ key: col.key, dir: firstDir })
    else setSort({ key: col.key, dir: activeSort.dir === 'asc' ? 'desc' : 'asc' })
  }

  if (!rows.length) return <p className="stock-table__empty">{emptyText}</p>

  return (
    <div className="stock-table__scroll">
      <table className={`stock-table ${dense ? 'stock-table--dense' : ''}`.trim()}>
        {caption && <caption className="sr-only">{caption}</caption>}
        <thead>
          <tr>
            {cols.map(col => {
              const isSorted = activeSort?.key === col.key
              const Icon = !isSorted ? ChevronsUpDown : activeSort.dir === 'asc' ? ArrowUp : ArrowDown
              return (
                <th key={col.key} scope="col" className={`${col.align === 'right' ? 'num' : ''} ${col.sticky ? 'is-sticky' : ''}`.trim()}
                  aria-sort={isSorted ? (activeSort.dir === 'asc' ? 'ascending' : 'descending') : undefined}>
                  {col.value ? (
                    <button type="button" onClick={() => toggle(col)} title={col.title} className={isSorted ? 'is-sorted' : ''}>
                      {col.label}<Icon size={12} aria-hidden="true" />
                    </button>
                  ) : <span title={col.title}>{col.label}</span>}
                </th>
              )
            })}
          </tr>
        </thead>
        <tbody>
          {sorted.map(row => {
            const key = rowKey(row)
            const isSelected = selected === key
            return (
              <tr key={key} className={`${onSelect ? 'is-selectable' : ''} ${isSelected ? 'is-selected' : ''}`.trim()}
                onClick={onSelect ? (e) => { if (!e.target.closest('a, button')) onSelect(key, row) } : undefined}>
                {cols.map(col => (
                  <td key={col.key} className={`${col.align === 'right' ? 'num' : ''} ${col.sticky ? 'is-sticky' : ''}`.trim()}>
                    {col.render(row)}
                  </td>
                ))}
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}
