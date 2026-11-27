// Performance budget for the production build: run `npm run budget` (builds, then checks).
// Sizes are gzipped bytes, which is what the browser downloads. Raise a limit only on purpose.
import { readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { gzipSync } from 'node:zlib'

const KB = 1024
const ASSETS = new URL('../dist/assets/', import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, '$1')

// The first visit downloads the entry JS + CSS; everything else loads with the page that needs it.
const BUDGETS = [
  { name: 'entry JS (every page)', match: /^index-.*\.js$/, max: 110 * KB },
  { name: 'entry CSS (every page)', match: /^index-.*\.css$/, max: 12 * KB },
  { name: 'stock page (chart library)', match: /^StockPage-.*\.js$/, max: 80 * KB },
  { name: 'legacy research charts (Recharts)', match: /^CartesianChart-.*\.js$/, max: 110 * KB },
]
const OTHER_CHUNK_MAX = 15 * KB   // any other lazy page or component chunk

const files = readdirSync(ASSETS).filter(f => f.endsWith('.js') || f.endsWith('.css'))
const size = (f) => gzipSync(readFileSync(join(ASSETS, f))).length
const fmt = (n) => `${(n / KB).toFixed(1)} KB`
let failed = 0
const rows = []

for (const budget of BUDGETS) {
  const hits = files.filter(f => budget.match.test(f))
  if (!hits.length) { rows.push(['MISSING', budget.name, '-', fmt(budget.max)]); failed++; continue }
  for (const f of hits) {
    const n = size(f)
    const ok = n <= budget.max
    if (!ok) failed++
    rows.push([ok ? 'ok' : 'OVER', `${budget.name}: ${f}`, fmt(n), fmt(budget.max)])
  }
}
for (const f of files.filter(f => !BUDGETS.some(b => b.match.test(f)))) {
  const n = size(f)
  if (n > OTHER_CHUNK_MAX) { failed++; rows.push(['OVER', `chunk ${f}`, fmt(n), fmt(OTHER_CHUNK_MAX)]) }
}

for (const [status, name, actual, limit] of rows) console.log(`${status.padEnd(7)} ${actual.padStart(9)} / ${limit.padStart(9)}  ${name}`)
console.log(failed ? `\n${failed} budget(s) exceeded` : `\nAll budgets met (${files.length} files; other chunks <= ${fmt(OTHER_CHUNK_MAX)})`)
process.exit(failed ? 1 : 0)
