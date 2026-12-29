"""
src.accounts.api
Login, and the gate that keeps the whole site behind it.

    POST   /api/auth/login        {username, password} -> sets the session cookie
    POST   /api/auth/logout
    GET    /api/auth/me           the signed-in account (401 when signed out)
    POST   /api/auth/password     {current, new}; signs out the account's other browsers
    GET    /api/watchlist         the account's tickers
    POST   /api/watchlist         {tickers: [...]} adds them
    DELETE /api/watchlist/<ticker>

`protect(app)` refuses every request without a session, whatever the route: a new endpoint is private unless it is
added to OPEN_ENDPOINTS. The cookie is HttpOnly and SameSite=Lax, and bodies must be JSON, so another site can
neither read it nor make requests with it.
"""

from __future__ import annotations

from flask import Blueprint, Flask, g, jsonify, request

from src.accounts.store import SESSION_DAYS, AccountError, AccountStore, TooManyAttempts

COOKIE = "stockintel_session"
OPEN_ENDPOINTS = {"auth.login", "auth.logout"}
# WSGI key for the pipeline's in-process health check. A browser cannot set it: its headers arrive as HTTP_*.
INTERNAL = "stockintel.internal"

auth_bp = Blueprint("auth", __name__, url_prefix="/api/auth")
watchlist_bp = Blueprint("watchlist", __name__, url_prefix="/api/watchlist")


def session_user() -> dict | None:
    token = request.cookies.get(COOKIE)
    return AccountStore().session_user(token) if token else None


def current_user() -> dict | None:
    if "user" not in g:
        g.user = session_user()
    return g.user


def _require_login():
    if request.endpoint in OPEN_ENDPOINTS or request.environ.get(INTERNAL) is True:
        return None
    if current_user() is None:
        return jsonify({"error": "Please log in."}), 401
    return None


def no_store(response):
    """after_request hook for personal data: never kept by the browser or a proxy."""
    response.headers["Cache-Control"] = "no-store"
    return response


def protect(app: Flask) -> None:
    app.before_request(_require_login)
    app.register_blueprint(auth_bp)
    app.register_blueprint(watchlist_bp)


auth_bp.after_request(no_store)
watchlist_bp.after_request(no_store)


def _body() -> dict:
    body = request.get_json(silent=True)
    return body if isinstance(body, dict) else {}


def _public(user: dict) -> dict:
    return {k: user[k] for k in ("id", "username", "name")}


@auth_bp.post("/login")
def login():
    store = AccountStore()
    body = _body()
    try:
        user = store.verify(body.get("username"), body.get("password"))
    except TooManyAttempts as ex:
        return jsonify({"error": str(ex)}), 429
    if not user:
        return jsonify({"error": "Wrong username or password."}), 401
    store.close_session(request.cookies.get(COOKIE))
    response = jsonify({"data": _public(user)})
    response.set_cookie(COOKIE, store.open_session(user["id"]), max_age=SESSION_DAYS * 86400, httponly=True,
                        samesite="Lax", secure=request.is_secure)
    return response


@auth_bp.post("/logout")
def logout():
    AccountStore().close_session(request.cookies.get(COOKIE))
    response = jsonify({"data": None})
    response.delete_cookie(COOKIE, httponly=True, samesite="Lax", secure=request.is_secure)
    return response


@auth_bp.get("/me")
def me():
    return jsonify({"data": _public(current_user())})


@auth_bp.post("/password")
def change_password():
    store, user, body = AccountStore(), current_user(), _body()
    try:
        if not store.verify(user["username"], body.get("current")):
            return jsonify({"error": "The current password is wrong."}), 400
        store.set_password(user["id"], body.get("new"), keep_token=request.cookies.get(COOKIE))
    except TooManyAttempts as ex:
        return jsonify({"error": str(ex)}), 429
    except AccountError as ex:
        return jsonify({"error": str(ex)}), 400
    return jsonify({"data": _public(user)})


@watchlist_bp.get("")
def get_watchlist():
    return jsonify({"data": AccountStore().watchlist(current_user()["id"])})


@watchlist_bp.post("")
def add_to_watchlist():
    tickers = _body().get("tickers")
    if not isinstance(tickers, list):
        return jsonify({"error": "Send a list of tickers."}), 400
    try:
        return jsonify({"data": AccountStore().watch(current_user()["id"], tickers)})
    except AccountError as ex:
        return jsonify({"error": str(ex)}), 400


@watchlist_bp.delete("/<ticker>")
def remove_from_watchlist(ticker: str):
    return jsonify({"data": AccountStore().unwatch(current_user()["id"], ticker)})
