import { lazy, Suspense, useState } from 'react'
import { Outlet, useSearchParams } from 'react-router-dom'
import { Header } from './Header'
import { Sidebar } from './Sidebar'
import './layout.css'

// The article reader opens over any page when the URL has ?article=<id>; its code loads on first use.
const ArticleReader = lazy(() => import('../news/ArticleReader').then(m => ({ default: m.ArticleReader })))

function ReaderSlot() {
  const [params] = useSearchParams()
  if (!params.get('article')) return null
  return <Suspense fallback={null}><ArticleReader /></Suspense>
}

export function AppLayout() {
  const [isSidebarOpen, setSidebarOpen] = useState(false)
  const closeSidebar = () => setSidebarOpen(false)
  return (
    <div className="app-shell">
      <Sidebar isOpen={isSidebarOpen} onClose={closeSidebar} />
      <div className="app-shell__main">
        <Header onMenuToggle={() => setSidebarOpen(true)} />
        {isSidebarOpen && <button className="sidebar-backdrop" onClick={closeSidebar} aria-label="Close navigation" />}
        <main className="app-content"><Outlet /></main>
      </div>
      <ReaderSlot />
    </div>
  )
}
