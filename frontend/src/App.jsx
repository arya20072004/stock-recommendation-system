import { lazy, Suspense } from 'react'
import { BrowserRouter, Navigate, Route, Routes, useParams, useSearchParams } from 'react-router-dom'
import { AuthGate } from './components/account/AuthGate'
import { AppLayout } from './components/layout/AppLayout'
import { Dashboard } from './pages/Dashboard'
import { NotFoundPage } from './pages/NotFoundPage'
import { LoadingState } from './components/common/LoadingState'

// Every page except the dashboard loads on demand, so the first visit downloads only what it shows.
const Recommendations = lazy(() => import('./pages/Recommendations').then(m => ({ default: m.Recommendations })))
const Screener = lazy(() => import('./pages/Screener').then(m => ({ default: m.Screener })))
const Watchlist = lazy(() => import('./pages/Watchlist').then(m => ({ default: m.Watchlist })))
const StockPage = lazy(() => import('./pages/StockPage').then(m => ({ default: m.StockPage })))
// The original Nifty 50 model page, kept under Research.
const StockDetails = lazy(() => import('./pages/StockDetails').then(m => ({ default: m.StockDetails })))
const NewsPage = lazy(() => import('./pages/NewsPage').then(m => ({ default: m.NewsPage })))
const ResultsCalendar = lazy(() => import('./pages/ResultsCalendar').then(m => ({ default: m.ResultsCalendar })))
const PredictionHistory = lazy(() => import('./pages/PredictionHistory').then(m => ({ default: m.PredictionHistory })))
const PredictionDetail = lazy(() => import('./pages/PredictionDetail').then(m => ({ default: m.PredictionDetail })))
const TradeCalls = lazy(() => import('./pages/TradeCalls').then(m => ({ default: m.TradeCalls })))
const Positions = lazy(() => import('./pages/Positions').then(m => ({ default: m.Positions })))
const Account = lazy(() => import('./pages/Account').then(m => ({ default: m.Account })))
const ModelIntelligence = lazy(() => import('./pages/ModelIntelligence').then(m => ({ default: m.ModelIntelligence })))

/** The Position Advisor is now part of My Positions ("Check without saving"); old links keep their numbers. */
function AdvisorRedirect() {
  const [params] = useSearchParams()
  const next = new URLSearchParams({ add: (params.get('symbol') || '').toUpperCase() })
  if (params.get('price')) next.set('price', params.get('price'))
  if (params.get('date')) next.set('date', params.get('date'))
  if (params.get('symbol') && params.get('price') && params.get('date')) next.set('check', '1')
  return <Navigate to={`/positions?${next}`} replace />
}

/** Old article links (/news/<id>) open the article in the reader on the news page. */
function NewsArticleRedirect() {
  const { newsId } = useParams()
  return <Navigate to={`/news?article=${encodeURIComponent(newsId)}`} replace />
}

const SuspenseWrapper = ({ children }) => (
  <Suspense fallback={<LoadingState label="Loading..." />}>
    {children}
  </Suspense>
)

export default function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route element={<AuthGate><AppLayout /></AuthGate>}>
          <Route path="/dashboard" element={<Dashboard />} />
          <Route path="/stocks" element={<Navigate to="/screener" replace />} />
          <Route path="/stocks/:ticker" element={<SuspenseWrapper><StockPage /></SuspenseWrapper>} />
          <Route path="/research/stocks/:ticker" element={<SuspenseWrapper><StockDetails /></SuspenseWrapper>} />
          <Route path="/screener" element={<SuspenseWrapper><Screener /></SuspenseWrapper>} />
          <Route path="/watchlist" element={<SuspenseWrapper><Watchlist /></SuspenseWrapper>} />
          {/* Calls replaced the old Recommendations page; the Nifty 50 model's signals live under Research. */}
          <Route path="/recommendations" element={<Navigate to="/calls" replace />} />
          <Route path="/research/signals" element={<SuspenseWrapper><Recommendations /></SuspenseWrapper>} />
          <Route path="/calls" element={<SuspenseWrapper><TradeCalls /></SuspenseWrapper>} />
          <Route path="/positions" element={<SuspenseWrapper><Positions /></SuspenseWrapper>} />
          <Route path="/advisor" element={<AdvisorRedirect />} />
          <Route path="/news" element={<SuspenseWrapper><NewsPage /></SuspenseWrapper>} />
          <Route path="/news/:newsId" element={<NewsArticleRedirect />} />
          <Route path="/calendar" element={<SuspenseWrapper><ResultsCalendar /></SuspenseWrapper>} />
          <Route path="/predictions/history" element={<SuspenseWrapper><PredictionHistory /></SuspenseWrapper>} />
          <Route path="/predictions/:id" element={<SuspenseWrapper><PredictionDetail /></SuspenseWrapper>} />
          <Route path="/model" element={<SuspenseWrapper><ModelIntelligence /></SuspenseWrapper>} />
          <Route path="/account" element={<SuspenseWrapper><Account /></SuspenseWrapper>} />
          <Route path="/portfolio" element={<Navigate to="/positions" replace />} />
          <Route path="/not-found" element={<NotFoundPage />} />
          <Route path="/" element={<Navigate to="/dashboard" replace />} />
          <Route path="*" element={<Navigate to="/not-found" replace />} />
        </Route>
      </Routes>
    </BrowserRouter>
  )
}
