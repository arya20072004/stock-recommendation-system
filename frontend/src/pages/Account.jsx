import { useState } from 'react'
import { Button } from '../components/common/Button'
import { Card } from '../components/common/Card'
import { AlertsCard } from '../components/account/AlertsCard'
import { PageHeader } from '../components/layout/PageHeader'
import { useChangePassword, useLogout, useMe } from '../hooks/useAuth'

const EMPTY = { current: '', next: '', again: '' }

export function Account() {
  const { data: me } = useMe()
  const change = useChangePassword()
  const logout = useLogout()
  const [values, setValues] = useState(EMPTY)
  const [mismatch, setMismatch] = useState(false)
  const set = (key) => (e) => setValues(v => ({ ...v, [key]: e.target.value }))
  const submit = (e) => {
    e.preventDefault()
    setMismatch(values.next !== values.again)
    if (values.next !== values.again) return
    change.mutate({ current: values.current, new: values.next }, { onSuccess: () => setValues(EMPTY) })
  }
  const field = (key, label, autoComplete, minLength) => (
    <label><span>{label}</span>
      <input type="password" value={values[key]} onChange={set(key)} autoComplete={autoComplete} minLength={minLength} required /></label>
  )
  return (
    <div>
      <PageHeader title="Account" description={`Signed in as ${me.name} (${me.username}). Your positions and watchlist are visible only to this account on the site.`}
        actions={<Button variant="secondary" onClick={() => logout.mutate()} disabled={logout.isPending}>Log out</Button>} />
      <div className="account-cards">
      <AlertsCard />
      <Card className="account-card">
        <h2>Change password</h2>
        <form className="account-form" onSubmit={submit}>
          <input type="text" name="username" value={me.username} autoComplete="username" readOnly hidden />
          {field('current', 'Current password', 'current-password')}
          {field('next', 'New password (at least 10 characters)', 'new-password', 10)}
          {field('again', 'New password again', 'new-password', 10)}
          {mismatch && <p className="text-down" role="alert">The two new passwords are different.</p>}
          {!mismatch && change.isError && <p className="text-down" role="alert">{change.error.message}</p>}
          {!mismatch && change.isSuccess && <p role="status">Password changed. Your other browsers have been signed out.</p>}
          <Button type="submit" disabled={change.isPending}>{change.isPending ? 'Saving…' : 'Change password'}</Button>
        </form>
      </Card>
      </div>
    </div>
  )
}
