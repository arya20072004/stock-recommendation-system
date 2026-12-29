"""The team server: one address for the web app and the API, private data behind the login, safe cookies and headers."""

import base64
import hashlib
import os

import pytest
from werkzeug.test import Client

import app as flask_app
from scripts import serve
from src.accounts.store import AccountStore
from src.web.site import Site, build_problem

SCRIPT = "\n  var theme = 'dark';\n"
PASSWORD = "correct horse battery"


@pytest.fixture()
def dist(tmp_path):
    (tmp_path / "dist" / "assets").mkdir(parents=True)
    (tmp_path / "dist" / "index.html").write_bytes(f"<head><script>{SCRIPT}</script></head>the app".replace("\n", "\r\n").encode())
    (tmp_path / "dist" / "assets" / "main-abc.js").write_text("run()")
    (tmp_path / "dist" / "favicon.svg").write_text("<svg/>")
    (tmp_path / "secret.txt").write_text("secret")
    return tmp_path / "dist"


@pytest.fixture()
def client(dist):
    return Client(Site(flask_app.app.wsgi_app, dist))


@pytest.mark.parametrize("path", ["/", "/dashboard", "/stocks/M%26M", "/portfolio", "/apiary"])
def test_every_page_address_opens_the_web_app(client, path):
    r = client.get(path)
    assert r.status_code == 200 and "the app" in r.text and r.headers["Cache-Control"] == "no-cache"


def test_files(client):
    asset = client.get("/assets/main-abc.js")
    assert asset.text == "run()" and "immutable" in asset.headers["Cache-Control"] and "javascript" in asset.content_type
    assert client.get("/assets/gone-123.js").status_code == 404      # an old page asking for a replaced file
    assert client.get("/favicon.svg").text == "<svg/>"
    assert client.post("/").status_code == 405


@pytest.mark.parametrize("path", ["/../secret.txt", "/..%2fsecret.txt", "/assets/../../secret.txt", "/assets/..%5c..%5csecret.txt"])
def test_nothing_outside_the_build_can_be_read(client, path):
    assert "secret" not in client.get(path).text


def test_security_headers(client):
    r = client.get("/dashboard")
    digest = base64.b64encode(hashlib.sha256(SCRIPT.encode()).digest()).decode()
    policy = r.headers["Content-Security-Policy"]
    assert f"script-src 'self' 'sha256-{digest}';" in policy and "frame-ancestors 'none'" in policy
    assert r.headers["X-Content-Type-Options"] == "nosniff"


def test_api_needs_a_login_and_unknown_routes_stay_errors(client, monkeypatch):
    assert client.get("/api/no-such-thing").status_code == 404       # not the web app's page
    monkeypatch.setattr("src.accounts.api.session_user", lambda: None)
    for path in ("/api/positions", "/api/calls", "/api/no-such-thing"):
        assert client.get(path).status_code == 401


@pytest.mark.parametrize("host, secure", [("127.0.0.1:8080", False), ("localhost:8080", False), ("pc.tail1234.ts.net", True),
                                          ("127.0.0.1.evil.example", True)])
def test_login_cookie_is_secure_for_everyone_else(client, tmp_path, monkeypatch, host, secure):
    monkeypatch.setenv("ACCOUNTS_DB", str(tmp_path / "accounts.db"))
    AccountStore().add_user("asha", "Asha", PASSWORD)
    r = client.post("/api/auth/login", json={"username": "asha", "password": PASSWORD}, headers={"Host": host})
    cookie = r.headers["Set-Cookie"]
    assert r.status_code == 200 and "HttpOnly" in cookie and ("Secure" in cookie) is secure


def test_build_problem(dist, tmp_path):
    source = tmp_path / "src"
    source.mkdir()
    (source / "a.jsx").write_text("x")
    os.utime(dist / "index.html", (1, 1))
    assert build_problem(dist, source) == "old"
    os.utime(source / "a.jsx", (0, 0))
    assert build_problem(dist, source) is None
    assert build_problem(tmp_path / "nowhere", source) == "missing"


def test_the_server_listens_on_this_pc_only(monkeypatch):
    seen = {}
    monkeypatch.setattr("waitress.serve", lambda site, **options: seen.update(options))
    monkeypatch.setattr("src.web.site.build_problem", lambda: None)
    assert serve.main([]) == 0
    assert seen["host"] == "127.0.0.1" and seen["port"] == 8080
    monkeypatch.setattr("src.web.site.build_problem", lambda: "missing")
    assert serve.main([]) == 1


def test_messages_go_to_the_log_file(monkeypatch, tmp_path):
    monkeypatch.setattr("src.web.site.build_problem", lambda: "missing")
    for name in ("stdout", "stderr"):
        monkeypatch.setattr(serve.sys, name, getattr(serve.sys, name))   # put back afterwards
    assert serve.main(["--log", str(tmp_path / "logs" / "server.log")]) == 1
    serve.sys.stdout.close()
    assert "has not been built" in (tmp_path / "logs" / "server.log").read_text()
