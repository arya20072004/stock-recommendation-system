"""Telegram alerts: linking, what is sent and when, and that the token and other people's stocks never leak."""

from datetime import date, datetime, timedelta, timezone

import pytest
import requests

import src.alerts.api as alerts_api
import src.alerts.messages as messages
import src.alerts.run as runner
import src.alerts.store as alert_store
import src.alerts.telegram as telegram
from scripts import alerts as script
from src.accounts.store import AccountStore
from src.alerts.store import AlertStore
from src.alerts.telegram import Blocked, Telegram, TelegramError, split
from src.calls.advisor import AdvisorError
from src.positions.store import PositionStore

TOKEN = "123:do-not-leak"
TUESDAY, FRIDAY = date(2026, 12, 29), date(2027, 1, 1)
CALLS = {"AAA": {"symbol": "AAA", "data_through": "2026-12-28", "call_date": "2026-12-29"}}


class Bot:
    """Stands in for Telegram: keeps what was sent, and hands out updates until they are confirmed."""

    def __init__(self):
        self.sent, self.inbox, self.fail = [], [], {}

    def bot_name(self):
        return "test_bot"

    def write(self, chat_id, text, kind="private"):
        self.inbox.append({"update_id": 100 + len(self.inbox), "message": {"chat": {"id": chat_id, "type": kind}, "text": text}})

    def updates(self, offset=None):
        return [u for u in self.inbox if u["update_id"] >= (offset or 0)][:2]

    def send(self, chat_id, text):
        if chat_id in self.fail:
            raise self.fail[chat_id]
        self.sent.append((chat_id, text))


@pytest.fixture()
def world(tmp_path, monkeypatch):
    monkeypatch.setenv("ACCOUNTS_DB", str(tmp_path / "accounts.db"))
    monkeypatch.setenv("POSITIONS_DB", str(tmp_path / "positions.db"))
    monkeypatch.setattr("src.accounts.store.generate_password_hash", lambda p: "x")
    accounts = AccountStore()
    accounts.add_user("tester", "Tester", "long enough password")
    accounts.add_user("ravi", "Ravi", "long enough password")
    state = {"AAA": "HOLD", "BBB": "HOLD"}

    def evaluate(position, calls):
        action = state[position["symbol"]]
        if action == "FAIL":
            raise AdvisorError("No NSE price data.")
        return {"action": action, "why": f"Reason for {action}.", "attention": action != "HOLD", "pnl": 0.05,
                "last_date": state.get("date", "2026-12-28")}

    monkeypatch.setattr(messages, "evaluate", evaluate)
    monkeypatch.setattr(runner, "latest_calls", lambda: CALLS)
    flags = [{"symbol": "AAA", "status": "caution"}, {"symbol": "BBB", "status": "not_reviewed"}]
    monkeypatch.setattr(messages, "FlagStore", lambda: type("F", (), {"sheet": lambda self, *a: flags})())
    picks = {"verdicts": [{"symbol": "PICK", "result": "picked"}, {"symbol": "LEFT", "result": "caution"}]}
    monkeypatch.setattr(messages, "ShortlistStore", lambda: type("S", (), {"get": lambda self, *a: picks})())
    return state


@pytest.fixture()
def bot():
    return Bot()


def connect(user_id, chat_id):
    store = AlertStore()
    assert store.link(store.new_code(user_id), chat_id) == user_id


def hold(user_id, *symbols):
    return [PositionStore(user_id=user_id).add(s, 100.0, "2026-12-01", qty=7)["id"] for s in symbols]


# ------------------------------------------------------------ linking

def test_codes_work_once_and_expire(world, monkeypatch):
    store = AlertStore()
    old, code = store.new_code(1), store.new_code(1)
    assert store.link(old, 11) is None            # replaced by the newer one
    assert store.link(code, 11) == 1
    assert store.link(code, 99) is None           # used up
    assert store.get(1)["chat_id"] == 11
    monkeypatch.setattr(alert_store, "CODE_MINUTES", -1)
    assert store.link(store.new_code(2), 22) is None
    assert code.encode() not in store.db_path.read_bytes()


def test_start_and_stop_messages(world, bot):
    store = AlertStore()
    mine, ravis = store.new_code(1), store.new_code(2)
    bot.write(-5, f"/start {mine}", kind="group")   # a group would show everyone the holdings
    bot.write(11, "/start")                         # pressed Start without the link: say what to do
    bot.write(11, "hello there")
    bot.write(11, "/start wrong")
    bot.write(11, f"/start {mine}")
    bot.write(22, ravis.upper())                    # the code alone, as a phone might write it; read in the same go, so nobody's Start is lost
    runner.read_messages(bot, store)
    assert (store.get(1)["chat_id"], store.get(2)["chat_id"]) == (11, 22)
    assert [chat for chat, _ in bot.sent] == [11, 11, 11, 11, 22]
    assert bot.sent[0][1] == bot.sent[1][1] == runner.NO_CODE
    assert "expired" in bot.sent[2][1] and "on for Tester" in bot.sent[3][1]
    bot.inbox.clear()
    bot.write(11, "/stop")
    runner.read_messages(bot, store)
    assert store.get(1) is None and store.get(2)


def test_an_undelivered_reply_does_not_stop_the_reading(world, bot):
    store = AlertStore()
    bot.fail[11] = Blocked("blocked")
    bot.write(11, "/stop")
    bot.write(22, f"/start {store.new_code(2)}")
    runner.read_messages(bot, store)
    assert store.get(2)["chat_id"] == 22


# ------------------------------------------------------------ nightly alerts

def test_nothing_is_sent_to_someone_who_did_not_connect(world, bot):
    hold(1, "AAA")
    world["AAA"] = "EXIT"
    assert runner.run(bot, TUESDAY)["connected"] == 0 and bot.sent == []


def test_each_action_is_sent_once_and_again_if_it_comes_back(world, bot):
    connect(1, 11)
    hold(1, "AAA", "BBB")
    assert runner.run(bot, TUESDAY)["nothing_new"] == 1 and bot.sent == []
    for action, messages_so_far in (("CONSIDER SELLING", 1), ("CONSIDER SELLING", 1), ("EXIT", 2), ("HOLD", 2), ("EXIT", 3)):
        world["AAA"] = action
        runner.run(bot, TUESDAY)
        assert len(bot.sent) == messages_so_far, action
    text = bot.sent[-1][1]
    assert "1 stock you own needs a look" in text and "AAA: EXIT" in text and "Prices of 28 Dec 2026" in text
    assert "BBB" not in text and "₹" not in text and "/stop" in text


def test_people_only_hear_about_their_own_stocks(world, bot):
    connect(1, 11), connect(2, 22)
    hold(1, "AAA"), hold(2, "BBB")
    world.update(AAA="EXIT", BBB="BOOK PROFIT")
    runner.run(bot, TUESDAY)
    sent = dict(bot.sent)
    assert "AAA" in sent[11] and "BBB" not in sent[11] and "BBB" in sent[22] and "AAA" not in sent[22]


def test_unchecked_or_old_prices_are_never_silent(world, bot):
    connect(1, 11)
    hold(1, "AAA")
    world["AAA"] = "FAIL"
    runner.run(bot, TUESDAY)
    assert "AAA: NOT CHECKED" in bot.sent[-1][1]
    world.update(AAA="HOLD", date="2026-12-22")
    AlertStore().set_alerted(1, {})
    runner.run(bot, TUESDAY)
    assert "last price is from 22 Dec 2026" in bot.sent[-1][1]


def test_failures_are_retried_and_do_not_reach_others(world, bot):
    connect(1, 11), connect(2, 22)
    hold(1, "AAA"), hold(2, "AAA")
    world["AAA"] = "EXIT"
    bot.fail[11] = TelegramError("down")
    out = runner.run(bot, TUESDAY)
    assert (out["failed"], out["sent"]) == (1, 1)
    bot.fail.clear()
    runner.run(bot, TUESDAY)
    assert [chat for chat, _ in bot.sent] == [22, 11]
    bot.fail[11] = Blocked("blocked")
    world["AAA"] = "BOOK PROFIT"
    assert runner.run(bot, TUESDAY)["blocked"] == 1 and AlertStore().get(1) is None


def test_disabled_accounts_get_nothing(world, bot):
    connect(1, 11)
    hold(1, "AAA")
    world["AAA"] = "EXIT"
    AccountStore().set_active(1, False)
    assert runner.run(bot, TUESDAY)["connected"] == 0 and bot.sent == []


def test_turning_alerts_on_again_starts_from_the_current_state(world, bot):
    connect(1, 11)
    hold(1, "AAA")
    world["AAA"] = "EXIT"
    runner.run(bot, TUESDAY)
    connect(1, 12)
    runner.run(bot, TUESDAY)
    assert [chat for chat, _ in bot.sent] == [11, 12]


# ------------------------------------------------------------ weekly summary

@pytest.mark.parametrize("day, week", [(date(2026, 12, 31), None), (FRIDAY, "2027-01-01"), (date(2027, 1, 4), "2027-01-01"),
                                       (date(2027, 1, 5), None), (date(2027, 1, 8), "2027-01-08")])
def test_week(day, week):
    assert runner._week(day) == week


def test_weekly_summary_once_a_week_without_a_second_alert(world, bot):
    connect(1, 11)
    hold(1, "AAA", "BBB")
    world["AAA"] = "EXIT"
    for day in (FRIDAY, FRIDAY, date(2027, 1, 4), date(2027, 1, 5)):
        runner.run(bot, day)
    assert len(bot.sent) == 1
    text = bot.sent[0][1]
    assert "1 of your 2 stocks to look at" in text and "On plan: BBB +5.0%" in text
    assert "Red flags on: AAA" in text and "not fully checked for: BBB" in text
    assert "PICK" in text and "LEFT" not in text and "no measured results" in text and "₹" not in text


def test_weekly_summary_without_positions(world, bot):
    connect(1, 11)
    runner.run(bot, FRIDAY)
    assert "no open positions" in bot.sent[0][1] and "PICK" in bot.sent[0][1]


# ------------------------------------------------------------ Telegram client

class Reply:
    def __init__(self, status, body):
        self.status_code, self._body = status, body

    def json(self):
        return self._body


def test_errors_never_carry_the_token(monkeypatch, caplog):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", TOKEN)
    caplog.set_level("DEBUG")

    def down(url, **_):
        raise requests.ConnectionError(f"cannot reach {url}")

    monkeypatch.setattr(telegram.requests, "post", down)
    with pytest.raises(TelegramError) as err:
        Telegram().send(1, "hi")
    assert TOKEN not in str(err.value) and err.value.__suppress_context__ and TOKEN not in caplog.text
    for status, kind in ((403, Blocked), (401, TelegramError), (429, TelegramError)):
        monkeypatch.setattr(telegram.requests, "post", lambda url, status=status, **_: Reply(status, {"ok": False, "description": url}))
        with pytest.raises(kind) as err:
            Telegram().bot_name()
        assert TOKEN not in str(err.value)


def test_long_messages_are_split_between_lines():
    text = "\n".join(f"line {i}" for i in range(2000))
    parts = split(text)
    assert len(parts) > 1 and all(len(p) <= telegram.MAX_TEXT for p in parts) and "\n".join(parts) == text


# ------------------------------------------------------------ site and script

def test_api(world, bot, monkeypatch):
    from app import app
    client = app.test_client()
    assert client.get("/api/alerts").get_json()["data"] == {"available": False, "connected": False, "linked_at": None}
    assert client.post("/api/alerts/link").status_code == 503
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", TOKEN)
    monkeypatch.setattr(alerts_api, "Telegram", lambda: bot)
    reply = client.post("/api/alerts/link")
    link = reply.get_json()["data"]
    assert link["url"] == f"https://t.me/test_bot?start={link['code']}" and reply.headers["Cache-Control"] == "no-store"
    assert client.post("/api/alerts/check").get_json()["data"]["connected"] is False
    bot.write(11, link["code"])
    assert client.post("/api/alerts/check").get_json()["data"]["connected"] is True
    assert AlertStore().get(1)["chat_id"] == 11
    assert client.delete("/api/alerts").get_json()["data"]["connected"] is False


def test_script(world, bot, monkeypatch, capsys):
    hold(1, "AAA")
    world["AAA"] = "EXIT"
    assert script.main(["run"]) == 0                       # not set up, nobody connected
    assert script.main(["preview"]) == 0
    assert "AAA: EXIT" in capsys.readouterr().out
    connect(1, 11)
    assert script.main(["run"]) == 5                       # someone is waiting but the token is gone
    monkeypatch.setattr(telegram, "Telegram", lambda: bot)
    capsys.readouterr()
    assert script.main(["run"]) == 0 and len(bot.sent) == 1
    assert "AAA" not in capsys.readouterr().out            # the log holds counts, not holdings
