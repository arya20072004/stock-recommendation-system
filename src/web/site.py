"""
src.web.site
The whole site behind one address: the built web app (frontend/dist) and the API. scripts/serve.py runs it.

    /api/...        the Flask app, where every route needs a login
    /assets/...     the web app's files; their names change with their content, so browsers keep them
    anything else   a file at the top of dist, or index.html, since the web app handles its own addresses

The built files hold no stock or personal data, so they are open: the login page needs them.
"""

from __future__ import annotations

import base64
import hashlib
import re
from pathlib import Path

from werkzeug.exceptions import HTTPException, MethodNotAllowed, NotFound
from werkzeug.utils import send_from_directory
from werkzeug.wrappers import Request, Response

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DIST = PROJECT_ROOT / "frontend" / "dist"
THIS_PC = {"127.0.0.1", "localhost"}
INLINE_SCRIPT = re.compile(r"<script>(.*?)</script>", re.S)


def security_headers(index_html: str) -> dict[str, str]:
    """The browser may run only our own scripts, and no other site may show this one in a frame."""
    # Browsers hash a script after turning Windows line ends into \n.
    scripts = [s.replace("\r\n", "\n") for s in INLINE_SCRIPT.findall(index_html)]
    hashes = " ".join(f"'sha256-{base64.b64encode(hashlib.sha256(s.encode()).digest()).decode()}'" for s in scripts)
    policy = ["default-src 'self'", f"script-src 'self' {hashes}".strip(), "connect-src 'self'",
              "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com", "font-src 'self' https://fonts.gstatic.com",
              "img-src 'self' data: https:",   # news pictures come from the publishers
              "object-src 'none'", "base-uri 'none'", "form-action 'self'", "frame-ancestors 'none'"]
    return {"Content-Security-Policy": "; ".join(policy), "X-Content-Type-Options": "nosniff",
            "X-Frame-Options": "DENY", "Referrer-Policy": "strict-origin-when-cross-origin"}


class Site:
    def __init__(self, api, dist: Path = DIST):
        self.api, self.dist = api, Path(dist)

    def __call__(self, environ, start_response):
        # The server listens on this PC only, so any other name came through the HTTPS proxy. Without this the login
        # cookie would not be marked Secure. A proxy without HTTPS then fails at login, which is what we want.
        host = environ.get("HTTP_HOST", "").rsplit(":", 1)[0].lower()
        environ["wsgi.url_scheme"] = "http" if host in THIS_PC else "https"
        path = environ.get("PATH_INFO", "")
        if path == "/api" or path.startswith("/api/"):
            return self.api(environ, _with_headers(start_response, {"X-Content-Type-Options": "nosniff"}))
        return self._file(Request(environ))(environ, start_response)

    def _file(self, request: Request) -> Response:
        index = (self.dist / "index.html").read_text(encoding="utf-8")
        try:
            if request.method not in ("GET", "HEAD"):
                raise MethodNotAllowed(["GET", "HEAD"])
            response = self._find(request)
        except HTTPException as ex:
            response = ex.get_response(request.environ)
        response.headers.extend(security_headers(index))
        return response

    def _find(self, request: Request) -> Response:
        name = request.path.lstrip("/")
        if name.startswith("assets/"):
            response = send_from_directory(self.dist, name, request.environ, max_age=31536000)
            response.cache_control.immutable = True
            return response
        try:
            if not name:
                raise NotFound()
            response = send_from_directory(self.dist, name, request.environ)
        except NotFound:
            response = send_from_directory(self.dist, "index.html", request.environ)
        response.headers["Cache-Control"] = "no-cache"   # checked each time, so a new build shows up at once
        return response


def _with_headers(start_response, extra: dict[str, str]):
    def start(status, headers, exc_info=None):
        return start_response(status, [*headers, *extra.items()], exc_info)
    return start


def build_problem(dist: Path = DIST, source: Path = PROJECT_ROOT / "frontend" / "src") -> str | None:
    """What is wrong with the built web app, if anything."""
    index = Path(dist) / "index.html"
    if not index.exists():
        return "missing"
    newest = max((f.stat().st_mtime for f in Path(source).rglob("*") if f.is_file()), default=0)
    return "old" if newest > index.stat().st_mtime else None
