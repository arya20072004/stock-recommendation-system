import { useState } from 'react'
import { ChartNoAxesCombined } from 'lucide-react'
import { Button } from '../common/Button'
import { Card } from '../common/Card'
import { ErrorState } from '../common/ErrorState'
import { LoadingState } from '../common/LoadingState'
import { WatchlistProvider } from '../../context/WatchlistContext'
import { useLogin, useMe } from '../../hooks/useAuth'
import './account.css'

/** Shows the site to a signed-in account and the login form to anyone else. The URL is kept for after login. */
export function AuthGate({ children }) {
  const { data: me, isPending, isError } = useMe()
  if (isPending) return <LoadingState label="Loading..." />
  if (isError && !me) return <ErrorState title="The site is not responding" description="Check that the server is running, then reload the page." />
  if (!me) return <Login />
  return <WatchlistProvider key={me.id} userId={me.id}>{children}</WatchlistProvider>
}

function Login() {
  const login = useLogin()
  const [values, setValues] = useState({ username: '', password: '' })
  const set = (key) => (e) => setValues(v => ({ ...v, [key]: e.target.value }))
  const submit = (e) => {
    e.preventDefault()
    login.mutate(values)
  }
  return (
    <main className="login-page">
      <Card className="login-card">
        <p className="login-card__brand"><span className="brand-mark" aria-hidden="true"><ChartNoAxesCombined size={19} /></span>StockIntel</p>
        <h1>Log in</h1>
        <form className="account-form" onSubmit={submit}>
          <label><span>Username</span>
            <input name="username" value={values.username} onChange={set('username')} autoComplete="username" autoCapitalize="none" spellCheck="false" required autoFocus /></label>
          <label><span>Password</span>
            <input name="password" type="password" value={values.password} onChange={set('password')} autoComplete="current-password" required /></label>
          {login.isError && <p className="text-down" role="alert">{login.error.message}</p>}
          <Button type="submit" disabled={login.isPending}>{login.isPending ? 'Logging in…' : 'Log in'}</Button>
        </form>
        <p className="account-note">This site is for the project team. For an account or a new password, ask whoever runs it.</p>
      </Card>
    </main>
  )
}
