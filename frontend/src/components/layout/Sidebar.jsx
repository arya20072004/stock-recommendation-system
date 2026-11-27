import { BarChart3, BookOpenCheck, BrainCircuit, BriefcaseBusiness, CalendarClock, CalendarDays, ChartNoAxesCombined, Crosshair, LayoutDashboard, ListFilter, Newspaper, Star, X } from 'lucide-react'
import { NavLink } from 'react-router-dom'
import { Button } from '../common/Button'
import './layout.css'

const groups = [
  { label: 'Overview', items: [{ to: '/dashboard', label: 'Dashboard', icon: LayoutDashboard }] },
  { label: 'Trade Calls', items: [
    { to: '/calls', label: 'Calls', icon: Crosshair },
    { to: '/positions', label: 'My Positions', icon: BriefcaseBusiness },
    { to: '/advisor', label: 'Position Advisor', icon: CalendarClock },
  ] },
  { label: 'Discover', items: [
    { to: '/screener', label: 'Screener', icon: ListFilter },
    { to: '/watchlist', label: 'Watchlist', icon: Star },
    { to: '/news', label: 'News', icon: Newspaper },
    { to: '/calendar', label: 'Results Calendar', icon: CalendarDays },
  ] },
  // The original Nifty 50 classifier. Kept for reference; its live accuracy did not beat simple baselines.
  { label: 'Research · legacy', note: 'Nifty 50 model', items: [
    { to: '/research/signals', label: 'Model Signals', icon: BookOpenCheck },
    { to: '/predictions/history', label: 'Prediction History', icon: BarChart3 },
    { to: '/model', label: 'Model Intelligence', icon: BrainCircuit },
  ] },
]

export function Sidebar({ isOpen, onClose }) {
  return (
    <aside className={`sidebar ${isOpen ? 'sidebar--open' : ''}`} aria-label="Primary navigation">
      <div className="sidebar__brand">
        <span className="brand-mark" aria-hidden="true"><ChartNoAxesCombined size={19} /></span>
        <span>StockIntel</span>
        <Button variant="ghost" className="sidebar__close" onClick={onClose} aria-label="Close navigation"><X size={20} /></Button>
      </div>
      <nav className="sidebar__nav">
        {groups.map((group) => (
          <section className="nav-group" key={group.label}>
            <h2 title={group.note}>{group.label}</h2>
            {group.items.map(({ to, label, icon: Icon }) => (
              <NavLink key={to} to={to} end={to === '/dashboard'} onClick={onClose}
                className={({ isActive }) => `nav-item ${isActive ? 'nav-item--active' : ''}`}>
                <Icon size={18} aria-hidden="true" /><span>{label}</span>
              </NavLink>
            ))}
          </section>
        ))}
      </nav>
    </aside>
  )
}
