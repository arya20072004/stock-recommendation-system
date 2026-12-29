"""
src.alerts.telegram
The three Telegram Bot API calls the alerts need. The token comes from TELEGRAM_BOT_TOKEN. Telegram puts it in the
address of every request, so errors here never repeat an address, and urllib3's debug lines (which do) stay off.
"""

from __future__ import annotations

import logging
import os

import requests

logging.getLogger("urllib3").setLevel(logging.INFO)

MAX_TEXT = 4000   # Telegram's limit is 4096


class TelegramError(RuntimeError):
    """The call failed; the message is safe to log and show."""


class NotSetUp(TelegramError):
    pass


class Blocked(TelegramError):
    """This person blocked the bot or deleted the chat."""


def token() -> str:
    from dotenv import load_dotenv

    load_dotenv()
    return os.getenv("TELEGRAM_BOT_TOKEN", "").strip()


class Telegram:
    def __init__(self, timeout: int = 15):
        self._token, self.timeout = token(), timeout
        if not self._token:
            raise NotSetUp("Telegram is not set up on this server yet.")

    def _call(self, method: str, **body):
        try:
            r = requests.post(f"https://api.telegram.org/bot{self._token}/{method}", json=body, timeout=self.timeout)
            answer = r.json()
        except (requests.RequestException, ValueError) as ex:
            raise TelegramError(f"Telegram could not be reached ({type(ex).__name__}).") from None
        if isinstance(answer, dict) and answer.get("ok"):
            return answer.get("result")
        if r.status_code == 403:
            raise Blocked("The bot is blocked in that chat.")
        if r.status_code in (401, 404):
            raise TelegramError("Telegram refused the bot token.")
        raise TelegramError(f"Telegram refused the request (HTTP {r.status_code}).")

    def bot_name(self) -> str:
        return self._call("getMe")["username"]

    def updates(self, offset: int | None = None) -> list[dict]:
        """Messages sent to the bot. Asking from `offset` makes Telegram forget the earlier ones."""
        return self._call("getUpdates", timeout=0, allowed_updates=["message"], **({"offset": offset} if offset else {}))

    def send(self, chat_id: int, text: str) -> None:
        for part in split(text):
            self._call("sendMessage", chat_id=chat_id, text=part)


def split(text: str, limit: int = MAX_TEXT) -> list[str]:
    """Cut a long message between lines."""
    parts, current = [], ""
    for line in text.split("\n"):
        line = line[:limit]
        if current and len(current) + 1 + len(line) > limit:
            parts.append(current)
            current = line
        else:
            current = f"{current}\n{line}" if current else line
    return parts + [current] if current.strip() else parts
