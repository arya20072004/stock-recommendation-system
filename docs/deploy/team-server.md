# Running StockIntel for the team

For the project team only. Opening it to the public waits for SEBI and the other approvals.

The PC runs one server (Waitress) with the web app and the API. It listens on the PC itself, so nobody on the Wi-Fi or
the internet can reach it. Tailscale, a private network, lets the team's own devices in and adds HTTPS.

## Starting by itself

The Windows task **StockRecs Web Server** starts the server, without a window, about 30 seconds after you sign in to Windows.
Messages go to `logs\server\server.log`.

```powershell
Stop-ScheduledTask "StockRecs Web Server"      # stop it
Start-ScheduledTask "StockRecs Web Server"     # start it again (do both after changing Python code)
powershell -ExecutionPolicy Bypass -File scripts\server_task.ps1            # set the task up again
powershell -ExecutionPolicy Bypass -File scripts\server_task.ps1 -Remove    # no more autostart
```

It cannot start before you sign in, and only one copy can use port 8080: stop the task before running the server by hand.

## By hand

```powershell
.venv\Scripts\python.exe scripts\serve.py            # then open http://127.0.0.1:8080
.venv\Scripts\python.exe scripts\serve.py --build    # after any change in frontend/
```

Keep the window open; Ctrl+C stops it. Restart it after changing Python code. New nightly data shows up by itself.

## Once: let the team in

1. Create a Tailscale account and install Tailscale on this PC (tailscale.com). The free plan allows 6 people and is for
   non-commercial use.
2. Invite each teammate in Tailscale's admin page. They install it on their phone or laptop and sign in as themselves.
3. In the admin page under DNS, turn on MagicDNS and HTTPS certificates. This puts the PC's Tailscale name in a public list
   of certificates, so give the PC a neutral name first. The site stays private.
4. Share the site, on this PC:
   ```powershell
   tailscale serve --bg 8080
   tailscale serve status      # shows the https://....ts.net address to give the team
   ```
   It stays on after a restart. `tailscale serve reset` turns it off.
5. Make each teammate an account: `.venv\Scripts\python.exe scripts\users.py add asha --name "Asha R"`. They should change
   the password on the Account page.

**Never use `tailscale funnel`, ngrok or router port forwarding**: those open the site to the whole internet.

## Good to know

- The site works only while the PC is on, awake, signed in and online. If the PC sleeps, the site is down.
- `python app.py` is for development. Its debug pages let anyone who can reach them run code on the PC, so never share port
  5000 or 5173.
- Removing someone: `scripts\users.py disable NAME`, then remove them in Tailscale.
- Back up `data\user\` (accounts and positions) and `saved_experiments\` now and then. They are not in Git.
