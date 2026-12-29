# Telegram alerts and weekly summary

Off for everyone until they connect their own Telegram on the Account page. Code: `src/alerts/`, `scripts/alerts.py`.

## Set up (once, by whoever runs the PC)

1. In Telegram, message **@BotFather**, send `/newbot` and follow the steps.
2. Put the token in `.env` as `TELEGRAM_BOT_TOKEN=...`. Never share or commit it: it controls the bot.
3. Each person opens **Account > Telegram alerts > Connect Telegram** and sends the code to the bot from
   Telegram on any device.

## What is sent

- **Alert**, after the nightly run: only when a position has a *new* action (EXIT, BOOK PROFIT, SELL (TIME'S UP),
  CONSIDER SELLING, HOLD (RENEW PLAN)), or could not be checked. The same action is not repeated each night; it is sent
  again if the position went back on plan in between.
- **Weekly summary**, on Friday's run (made up until Monday if the PC was off): every open position, red flags on them,
  and the shortlist. It replaces that night's alert.

Code writes every message from stored results; no language model is involved. Red flags alone never trigger an alert:
they are facts to read, not a signal to sell.

## Limits

- **No message does not prove all is well.** If the PC is off or the run fails, nothing is sent. A missing Friday summary
  is the sign to check.
- Alerts follow the nightly run, not live prices. A stop-loss hit in the morning is reported that evening.
- A message is recorded as sent after Telegram accepts it. If the reply is lost, the same alert can arrive twice.

## Privacy

- Messages pass through Telegram. They name the stock, buy date, plan prices and gain or loss in percent, and leave out
  quantities and rupee totals.
- Only the chat id is stored, in `accounts.db`. Turning alerts off, sending `/stop` or blocking the bot removes it. `/stop`
  is read at the next nightly run, before anything is sent.
- The connect code works once, for 15 minutes. It can be sent from any device, alone or as `/start CODE`; the link sends it
  for you but needs the Telegram app on that device. Start without a code gets a reply saying what to do. Groups are ignored.
- The nightly log has counts only. `python scripts/alerts.py preview` prints every account's message on the screen.
