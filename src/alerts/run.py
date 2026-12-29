"""
src.alerts.run
Reads what people sent the bot (/start CODE, the code alone, /stop), and sends the nightly alerts and the weekly summary.
"""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime, timedelta, timezone

from src.accounts.store import AccountStore
from src.alerts import messages
from src.alerts.store import AlertStore
from src.alerts.telegram import Blocked, Telegram, TelegramError
from src.positions.review import latest_calls
from src.positions.store import PositionStore

logger = logging.getLogger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))
WEEKLY_GRACE_DAYS = 3   # a Friday the PC was off is made up on the next run, until Monday
WELCOME = ("StockIntel alerts are on for {name}. You get a message when a stock you own needs a look, and a summary "
           "every Friday. To turn them off, send /stop here or use the Account page.")
NO_CODE = ("To turn on alerts, open the Account page in StockIntel, press Connect Telegram, and send me the code it shows. "
           "Pressing Start alone is not enough.")
_reading = threading.Lock()   # Telegram allows one reader at a time


def read_messages(bot: Telegram, store: AlertStore) -> None:
    """Handle everything sent to the bot since last time, whoever sent it."""
    with _reading:
        offset = None
        while updates := bot.updates(offset):
            for update in updates:
                try:
                    _handle(update.get("message") or {}, bot, store)
                except TelegramError as ex:
                    logger.warning("a reply was not delivered: %s", ex)
            offset = updates[-1]["update_id"] + 1


def _handle(message: dict, bot: Telegram, store: AlertStore) -> None:
    chat, words = message.get("chat") or {}, str(message.get("text") or "").split()
    if chat.get("type") != "private" or not words:   # never a group: others would see the holdings
        return
    command = words[0].lower()
    if command == "/stop":
        store.unlink_chat(chat["id"])
        bot.send(chat["id"], "StockIntel alerts are off.")
    elif len(words) == (2 if command == "/start" else 1):   # "/start CODE", or the code alone
        user_id = store.link(words[-1], chat["id"])
        name = next((u["name"] for u in AccountStore().users() if u["id"] == user_id), None)
        bot.send(chat["id"], WELCOME.format(name=name) if name else
                 "That code is wrong or has expired. Open the Account page in StockIntel and get a new one.")
    else:
        bot.send(chat["id"], NO_CODE)


def _week(today: date) -> str | None:
    """The Friday whose summary is due today, or None."""
    since = (today.weekday() - 4) % 7
    return str(today - timedelta(days=since)) if since <= WEEKLY_GRACE_DAYS else None


def compose(user_id: int, calls: dict, told: dict[int, str], weekly_due: bool) -> tuple[str | None, dict[int, str]]:
    """-> (message or None, the actions this user will have been told about once it is sent)"""
    items = messages.check(PositionStore(user_id=user_id).list(status="OPEN"), calls)
    due = {i["id"]: i["action"] for i in items if i["attention"]}
    if weekly_due:   # lists everything that needs a look, so no separate alert that night
        return messages.weekly(items, next(iter(calls.values()))["call_date"] if calls else None), due
    new = [i for i in items if i["attention"] and told.get(i["id"]) != i["action"]]
    return (messages.alert(new) if new else None), due


def run(bot: Telegram, today: date | None = None) -> dict:
    """Send tonight's messages. What was sent is recorded only after Telegram accepts it, so a failure is retried."""
    store, week = AlertStore(), _week(today or datetime.now(IST).date())
    out = {"connected": 0, "sent": 0, "nothing_new": 0, "blocked": 0, "failed": 0, "messages_read": True}
    try:
        read_messages(bot, store)
    except TelegramError as ex:
        logger.warning("messages to the bot were not read: %s", ex)
        out["messages_read"] = False
    calls = latest_calls()
    for user in AccountStore().users():
        link = store.get(user["id"])
        if not link or not user["active"]:
            continue
        out["connected"] += 1
        try:
            weekly_due = bool(week) and link["week"] != week
            text, due = compose(user["id"], calls, store.alerted(user["id"]), weekly_due)
            if text:
                bot.send(link["chat_id"], text)
            store.set_alerted(user["id"], due)
            if weekly_due:
                store.set_week(user["id"], week)
            out["sent" if text else "nothing_new"] += 1
        except Blocked:
            store.unlink(user["id"])
            out["blocked"] += 1
        except TelegramError as ex:
            logger.warning("alert for account %s not sent: %s", user["id"], ex)
            out["failed"] += 1
        except Exception:   # one account's problem must not cost the others their alert
            logger.exception("alert for account %s failed", user["id"])
            out["failed"] += 1
    return out


def preview(weekly_due: bool) -> dict[str, str | None]:
    """The message each active account would get if it had just connected. Sends and stores nothing."""
    calls = latest_calls()
    return {u["username"]: compose(u["id"], calls, {}, weekly_due)[0] for u in AccountStore().users() if u["active"]}
