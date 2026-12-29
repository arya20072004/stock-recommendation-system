import { BarChart3, BookOpenCheck, BrainCircuit, BriefcaseBusiness, CalendarDays, ChartNoAxesCombined, Crosshair, LayoutDashboard, ListFilter, LogOut, Newspaper, Star, UserRound, X } from 'lucide-react'
import { NavLink } from 'react-router-dom'
import { Button } from '../common/Button'
import { useLogout, useMe } from '../../hooks/useAuth'
import './layout.css'

const groups = [
  { label: 'Overview', items: [{ to: '/dashboard', label: 'Dashboard', icon: LayoutDashboard }] },
  { label: 'Trade Calls', items: [
    { to: '/calls', label: 'Calls', icon: Crosshair },
    { to: '/positions', label: 'My Positions', icon: BriefcaseBusiness },
  ] },
  { label: 'Discover', items: [
    { to: '/screener', label: 'Screener', icon: ListFilter },
    { to: '/watchlist', label: 'Watchlist', icon: Star },
    { to: '/news', label: 'News', icon: Newspaper },
    { to: '/calendar', label: 'Results Calendar', icon: CalendarDays },
  ] },
  // The original Nifty 50 classifier, retired 2026-11-28 (live accuracy 27.8%). Archived record only; no new predictions.
  { label: 'Research · legacy', note: 'Nifty 50 model, retired 28 Nov 2026', items: [
    { to: '/research/signals', label: 'Model Signals', icon: BookOpenCheck },
    { to: '/predictions/history', label: 'Prediction History', icon: BarChart3 },
    { to: '/model', label: 'Model Intelligence', icon: BrainCircuit },
  ] },
]

function AccountFooter({ onClose }) {
  const { data: me } = useMe()
  const logout = useLogout()
  return (
    <div className="sidebar__account">
      <NavLink to="/account" onClick={onClose} className={({ isActive }) => `nav-item ${isActive ? 'nav-item--active' : ''}`}>
        <UserRound size={18} aria-hidden="true" /><span>{me?.name}</span>
      </NavLink>
      <Button variant="ghost" onClick={() => logout.mutate()} disabled={logout.isPending} aria-label="Log out" title="Log out">
        <LogOut size={18} aria-hidden="true" />
      </Button>
    </div>
  )
}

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
      <AccountFooter onClose={onClose} />
    </aside>
  )
}
