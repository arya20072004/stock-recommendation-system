"""Accounts: login, sessions, the site-wide gate, and that no account can reach another's data."""

import sqlite3
from functools import partial

import pytest
from werkzeug.security import generate_password_hash

import src.accounts.store as accounts
from src.accounts.api import COOKIE, INTERNAL, OPEN_ENDPOINTS
from src.accounts.store import AccountError, AccountStore
from src.positions.store import PositionStore

PASSWORD = "correct horse battery"


@pytest.fixture(autouse=True)
def _signed_in():
    """Overrides conftest's fake login: these tests use the real one."""


@pytest.fixture()
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("ACCOUNTS_DB", str(tmp_path / "accounts.db"))
    monkeypatch.setenv("POSITIONS_DB", str(tmp_path / "positions.db"))
    # A cheap hash keeps the tests quick; test_first_account_from_the_script_takes_old_positions uses the real one.
    monkeypatch.setattr(accounts, "generate_password_hash", partial(generate_password_hash, method="pbkdf2:sha256:1000"))
    accounts._dummy_hash.cache_clear()
    s = AccountStore()
    s.add_user("Asha", "Asha R", PASSWORD)
    s.add_user("ravi", "Ravi K", PASSWORD + "2")
    return s


@pytest.fixture()
def app(store):
    from app import app as flask_app
    return flask_app


def _login(app, username="asha", password=PASSWORD):
    client = app.test_client()
    return client, client.post("/api/auth/login", json={"username": username, "password": password})


# ------------------------------------------------------------ the gate


def test_every_route_needs_a_login(app):
    client, checked = app.test_client(), 0
    for rule in app.url_map.iter_rules():
        if rule.endpoint in OPEN_ENDPOINTS:
            continue
        path = rule.rule
        for arg in rule.arguments:
            path = path.replace(f"<int:{arg}>", "1").replace(f"<path:{arg}>", "x").replace(f"<{arg}>", "x")
        for method in rule.methods - {"OPTIONS", "HEAD"}:
            assert client.open(path, method=method).status_code == 401, (method, path)
            checked += 1
    assert checked > 30
    assert client.get("/no-such-page").status_code == 401


def test_internal_marker_cannot_come_from_a_browser(app):
    headers = {INTERNAL: "True", "Stockintel-Internal": "True", "HTTP_STOCKINTEL_INTERNAL": "True"}
    assert app.test_client().get("/api/stocks", headers=headers).status_code == 401
    assert app.test_client().get("/api/stocks", environ_overrides={INTERNAL: True}).status_code == 200


# ------------------------------------------------------------ login and sessions


def test_login_logout(app, store):
    client, reply = _login(app, " ASHA ")
    assert reply.status_code == 200 and reply.get_json()["data"]["name"] == "Asha R"
    cookie = reply.headers["Set-Cookie"]
    assert "HttpOnly" in cookie and "SameSite=Lax" in cookie
    me = client.get("/api/auth/me")
    assert me.get_json()["data"]["username"] == "asha" and me.headers["Cache-Control"] == "no-store"
    old = client.get_cookie(COOKIE).value
    client.post("/api/auth/logout")
    assert client.get("/api/auth/me").status_code == 401
    assert store.session_user(old) is None                  # ended on the server, not only in the browser


def test_wrong_details_look_the_same(app):
    replies = [_login(app, "asha", "wrong password")[1], _login(app, "nobody", "wrong password")[1],
               app.test_client().post("/api/auth/login", data={"username": "asha", "password": PASSWORD}),  # not JSON
               app.test_client().post("/api/auth/login", json=["asha"])]
    assert {r.status_code for r in replies} == {401} and len({r.get_data() for r in replies}) == 1
    assert all("Set-Cookie" not in r.headers for r in replies)


@pytest.mark.parametrize("username", ["asha", "nobody"])
def test_guessing_is_limited(app, monkeypatch, username):
    codes = [_login(app, username, "wrong password")[1].status_code for _ in range(accounts.MAX_ATTEMPTS + 1)]
    assert codes == [401] * accounts.MAX_ATTEMPTS + [429]
    assert _login(app, username)[1].status_code == 429      # even the right password waits
    assert _login(app, "ravi", PASSWORD + "2")[1].status_code == 200
    later = accounts._now() + accounts.timedelta(minutes=accounts.ATTEMPT_MINUTES + 1)
    monkeypatch.setattr(accounts, "_now", lambda: later)
    assert _login(app, username)[1].status_code == (200 if username == "asha" else 401)


def test_sessions_expire_and_disabled_accounts_are_signed_out(app, store, monkeypatch):
    client, _ = _login(app)
    store.set_active(1, False)
    assert client.get("/api/auth/me").status_code == 401 and _login(app)[1].status_code == 401
    store.set_active(1, True)
    client, _ = _login(app)
    token = client.get_cookie(COOKIE).value
    later = accounts._now() + accounts.timedelta(days=accounts.SESSION_DAYS, minutes=1)
    monkeypatch.setattr(accounts, "_now", lambda: later)
    assert store.session_user(token) is None


def test_change_password(app):
    here, _ = _login(app)
    elsewhere, _ = _login(app)
    change = lambda current, new: here.post("/api/auth/password", json={"current": current, "new": new}).status_code
    assert change("wrong password", "a brand new one") == 400 and change(PASSWORD, "short") == 400
    assert change(PASSWORD, "a brand new one") == 200
    assert here.get("/api/auth/me").status_code == 200 and elsewhere.get("/api/auth/me").status_code == 401
    assert _login(app)[1].status_code == 401 and _login(app, password="a brand new one")[1].status_code == 200


def test_no_secret_is_stored_in_plain_text(app, store):
    client, _ = _login(app)
    with sqlite3.connect(store.db_path) as conn:
        dump = "\n".join(conn.iterdump())
    assert PASSWORD not in dump and client.get_cookie(COOKIE).value not in dump


def test_account_rules(store):
    for bad in ("a", "has space", "x" * 31, "../etc"):
        with pytest.raises(AccountError):
            store.add_user(bad, "", PASSWORD)
    with pytest.raises(AccountError):
        store.add_user("ASHA", "", PASSWORD)
    with pytest.raises(AccountError):
        store.add_user("new", "", "short")


# ------------------------------------------------------------ one account's data


def test_accounts_cannot_reach_each_others_positions(app):
    asha, _ = _login(app)
    ravi, _ = _login(app, "ravi", PASSWORD + "2")
    theirs = PositionStore(user_id=1).add("TCS", 100.0, "2026-03-02", qty=5)
    url = f"/api/positions/{theirs['id']}"
    assert ravi.get("/api/positions").get_json()["data"] == []
    for reply in (ravi.patch(url, json={"note": "mine now"}), ravi.delete(url), ravi.post(f"{url}/reopen"),
                  ravi.post(f"{url}/close", json={"sell_price": 1, "sell_date": "2026-04-01"})):
        assert reply.status_code == 404
    outsider = PositionStore(user_id=2)
    outsider.update(theirs["id"], buy_price=1.0)
    outsider.close(theirs["id"], 1.0, "2026-04-01")
    assert not outsider.delete(theirs["id"])
    assert PositionStore(user_id=1).get(theirs["id"]) == theirs
    mine = asha.get("/api/positions")
    assert [p["symbol"] for p in mine.get_json()["data"]] == ["TCS"] and mine.headers["Cache-Control"] == "no-store"
    assert [p["symbol"] for p in PositionStore().list()] == ["TCS"]     # the nightly review sees everyone


def test_watchlists_are_separate(app):
    asha, _ = _login(app)
    ravi, _ = _login(app, "ravi", PASSWORD + "2")
    assert asha.post("/api/watchlist", json={"tickers": ["TCS.NS", "M&M.NS", "TCS.NS"]}).get_json()["data"] == ["TCS.NS", "M&M.NS"]
    ravi.delete("/api/watchlist/TCS.NS")
    assert ravi.get("/api/watchlist").get_json()["data"] == []
    assert asha.delete("/api/watchlist/M%26M.NS").get_json()["data"] == ["TCS.NS"]
    for bad in (["<script>"], [1], "TCS"):
        assert asha.post("/api/watchlist", json={"tickers": bad}).status_code == 400


def test_database_from_before_accounts_is_upgraded(tmp_path):
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE positions (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, qty REAL, "
                     "buy_price REAL NOT NULL, buy_date TEXT NOT NULL, profile TEXT NOT NULL DEFAULT 'protect', note TEXT, "
                     "status TEXT NOT NULL DEFAULT 'OPEN', sell_price REAL, sell_date TEXT, created_at TEXT NOT NULL, "
                     "updated_at TEXT NOT NULL)")
        conn.execute("INSERT INTO positions (symbol, buy_price, buy_date, created_at, updated_at) VALUES ('TCS', 1, '2026-01-01', 'x', 'x')")
    assert PositionStore(path, user_id=7).list() == []
    assert PositionStore(path).claim_unowned(7) == 1
    assert [p["symbol"] for p in PositionStore(path, user_id=7).list()] == ["TCS"]
    with pytest.raises(ValueError):
        PositionStore(path).add("ABC", 1.0, "2026-01-01")


def test_first_account_from_the_script_takes_old_positions(tmp_path, monkeypatch, capsys):
    import scripts.users as cli
    monkeypatch.setenv("ACCOUNTS_DB", str(tmp_path / "a.db"))
    monkeypatch.setenv("POSITIONS_DB", str(tmp_path / "p.db"))
    PositionStore(user_id=0).add("TCS", 1.0, "2026-01-01")
    with sqlite3.connect(tmp_path / "p.db") as conn:
        conn.execute("UPDATE positions SET user_id = NULL")
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt: PASSWORD)
    assert cli.main(["add", "asha"]) == 0 and cli.main(["add", "ravi"]) == 0 and cli.main(["add", "asha"]) == 1
    assert len(PositionStore(user_id=1).list()) == 1 and PositionStore(user_id=2).list() == []
    assert PASSWORD not in capsys.readouterr().out
