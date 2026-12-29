"""
src.alerts.api
Turning Telegram alerts on and off for the signed-in account.

    GET    /api/alerts         {available, connected, linked_at}
    POST   /api/alerts/link    a one-time Telegram link for this account
    POST   /api/alerts/check   look for the person's "Start" now
    DELETE /api/alerts         turn alerts off and forget the chat
"""

from __future__ import annotations

from flask import Blueprint, jsonify

from src.accounts.api import current_user, no_store
from src.alerts.run import read_messages
from src.alerts.store import CODE_MINUTES, AlertStore
from src.alerts.telegram import NotSetUp, Telegram, TelegramError, token

bp = Blueprint("alerts", __name__, url_prefix="/api/alerts")
bp.after_request(no_store)


@bp.errorhandler(TelegramError)
def _telegram_failed(ex):
    return jsonify({"error": str(ex)}), 503 if isinstance(ex, NotSetUp) else 502


def _status(store: AlertStore):
    link = store.get(current_user()["id"])
    return jsonify({"data": {"available": bool(token()), "connected": bool(link),
                             "linked_at": link["linked_at"] if link else None}})


@bp.get("")
def status():
    return _status(AlertStore())


@bp.post("/link")
def link():
    name = Telegram().bot_name()
    code = AlertStore().new_code(current_user()["id"])
    return jsonify({"data": {"bot": name, "url": f"https://t.me/{name}?start={code}", "command": f"/start {code}",
                             "minutes": CODE_MINUTES}})


@bp.post("/check")
def check():
    store = AlertStore()
    read_messages(Telegram(), store)
    return _status(store)


@bp.delete("")
def turn_off():
    store = AlertStore()
    store.unlink(current_user()["id"])
    return _status(store)
