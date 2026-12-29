import { Button } from '../common/Button'
import { Card } from '../common/Card'
import { useAlertLink, useAlerts, useCheckAlerts, useStopAlerts } from '../../hooks/useAlerts'

/** Turn Telegram alerts on or off. Nothing is sent until the person presses Start in Telegram. */
export function AlertsCard() {
  const alerts = useAlerts()
  const link = useAlertLink()
  const check = useCheckAlerts()
  const stop = useStopAlerts()
  if (alerts.isLoading) return null
  const { available, connected } = alerts.data ?? {}
  const error = alerts.error ?? link.error ?? check.error ?? stop.error
  const connect = () => { check.reset(); stop.reset(); link.mutate() }
  return (
    <Card className="account-card">
      <h2>Telegram alerts</h2>
      {connected ? (
        <>
          <p role="status" className="account-text"><strong>On.</strong> You get a message when a stock you own needs a look, and a summary every Friday evening.</p>
          <div className="account-actions"><Button variant="secondary" onClick={() => { link.reset(); check.reset(); stop.mutate() }} disabled={stop.isPending}>Turn off</Button></div>
        </>
      ) : link.data ? (
        <>
          <ol className="account-steps">
            <li>In Telegram, on your phone or any device, search for <strong>@{link.data.bot}</strong> and open it. Press <strong>Start</strong> if you see it.</li>
            <li>Send it this code: <code className="account-code">{link.data.code}</code></li>
            <li>Come back here and press <strong>I sent the code</strong>.</li>
          </ol>
          <div className="account-actions">
            <Button onClick={() => check.mutate()} disabled={check.isPending}>{check.isPending ? 'Checking…' : 'I sent the code'}</Button>
            <Button as="a" variant="secondary" href={link.data.url} target="_blank" rel="noreferrer">Open the Telegram app here</Button>
          </div>
          <p className="account-note">The code works once, for {link.data.minutes} minutes. Don't share it: whoever sends it gets your alerts. If this device has the Telegram app, the second button opens the bot and sends the code when you press Start.</p>
          {check.isSuccess && <p role="status" className="account-text">Not connected yet. Send the code to the bot, then try again. If the code has expired, <button type="button" className="account-link" onClick={connect}>get a new one</button>.</p>}
        </>
      ) : (
        <>
          <p className="account-text">Get a message when a stock you own needs a look, and a summary every Friday evening. Off until you connect.</p>
          <p className="account-note">Messages name the stocks you own, with your buy date, stop-loss, target and gain or loss in percent, and pass through Telegram. They never include quantities or rupee totals.</p>
          {available
            ? <div className="account-actions"><Button onClick={connect} disabled={link.isPending}>{link.isPending ? 'Connecting…' : 'Connect Telegram'}</Button></div>
            : !alerts.isError && <p className="account-text">Not set up on this server yet.</p>}
        </>
      )}
      {error && <p className="text-down account-text" role="alert">{error.message}</p>}
    </Card>
  )
}
