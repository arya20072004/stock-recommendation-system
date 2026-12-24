import { ArrowLeft } from 'lucide-react'
import { Link } from 'react-router-dom'
import { Card } from '../components/common/Card'
import { PageHeader } from '../components/layout/PageHeader'
import './pages.css'

export function NotFoundPage() {
  return <><PageHeader title="Page not found" description="The address you entered does not match a StockIntel page." /><Card className="placeholder-card"><ArrowLeft aria-hidden="true" size={28} /><div><h2>Return to the workspace</h2><p>Use the navigation or return to your dashboard.</p></div><Link className="button button--secondary" to="/dashboard">Go to dashboard</Link></Card></>
}
