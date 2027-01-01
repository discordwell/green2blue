"""Serve the page and its few questions on this computer only."""

from __future__ import annotations

import json
import logging
import secrets
import socketserver
import subprocess
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from urllib.parse import parse_qs, unquote, urlsplit

from green2blue.exceptions import Green2BlueError
from green2blue.window.session import Session, keep_upload

logger = logging.getLogger(__name__)

_STATIC = files("green2blue.window").joinpath("static")
_TYPES = {
    "html": "text/html; charset=utf-8",
    "css": "text/css; charset=utf-8",
    "js": "text/javascript; charset=utf-8",
    "svg": "image/svg+xml",
    "woff2": "font/woff2",
}
_RELOAD_SECONDS = 6
_SILENCE_SECONDS = 300
_POLICY = "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:"

# What the page may open, by name. It never sends a command or a path.
_OPEN = {
    ("mac", "phone"): ["open", "-a", "Finder"],
    ("mac", "access"): [
        "open",
        "x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles",
    ],
    ("windows", "phone"): [
        "explorer.exe",
        "shell:AppsFolder\\AppleInc.AppleDevices_nzyj5cx40ttqa!App",
    ],
}


class WindowServer(ThreadingHTTPServer):
    """The page's server. Other pages in the same browser lack the token."""

    daemon_threads = True

    def server_bind(self) -> None:
        """Without the lookup of this computer's name, for which a Mac asks whether the program
        may "find devices on local networks"."""
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

    def __init__(self, session: Session):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.session = session
        self.token = secrets.token_urlsafe(24)
        self.last_seen = time.monotonic()
        self.page_said_goodbye = False

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_port}/?t={self.token}"

    def start(self) -> None:
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def wait_until_page_is_gone(self) -> None:
        """Return when the page was closed, or when nothing was heard of it for long.

        Browsers let a hidden page ask only once a minute, so silence says little.
        """
        self.last_seen = time.monotonic()
        while self.session.job.state == "running" or not self._page_is_gone():
            time.sleep(0.5)

    def _page_is_gone(self) -> bool:
        silence = time.monotonic() - self.last_seen
        return silence > (_RELOAD_SECONDS if self.page_said_goodbye else _SILENCE_SECONDS)


class _Handler(BaseHTTPRequestHandler):
    server: WindowServer
    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path.lstrip("/") or "index.html"
        if path == "api/state":
            self._answer(lambda _: self.server.session.state())
            return
        kind = _TYPES.get(path.rsplit(".", 1)[-1])
        file = _STATIC.joinpath(path)
        if kind is None or "/" in path or not file.is_file():
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        self._send(HTTPStatus.OK, file.read_bytes(), kind)

    def do_POST(self) -> None:  # noqa: N802
        session = self.server.session
        actions = {
            "/api/look": lambda b: session.look_into(
                b["path"], b.get("country"), b.get("passphrase")
            ),
            "/api/unlock": lambda b: session.unlock(b["backup"], b["password"]),
            "/api/start": lambda b: session.start(
                b["export"], b["backup"], b["country"], b["leave_out"]
            ),
            "/api/stop": lambda _: session.stop(),
            "/api/undo": lambda b: session.undo(b["backup"]),
            "/api/open": self._open,
            "/api/goodbye": lambda _: None,
        }
        url = urlsplit(self.path)
        if url.path == "/api/drop":
            name = unquote(parse_qs(url.query).get("name", [""])[0])
            self._answer(lambda _: self._take_file(name), reads_body=False)
        elif url.path in actions:
            self._answer(actions[url.path])
        else:
            self.send_error(HTTPStatus.NOT_FOUND)

    def _take_file(self, name: str) -> dict[str, object]:
        size = int(self.headers.get("Content-Length", 0))
        return self.server.session.add_export(keep_upload(name, size, self.rfile.read))

    def _open(self, body: dict[str, str]) -> None:
        places = self.server.session.places
        command = _OPEN.get((places.system, body["what"]))
        if command and not places.demo:
            subprocess.Popen(command)

    def _answer(self, action, *, reads_body: bool = True) -> None:
        if not self._is_our_page():
            self.close_connection = True
            self._send(HTTPStatus.FORBIDDEN, b"{}", "application/json")
            return
        self.server.last_seen = time.monotonic()
        self.server.page_said_goodbye = self.path == "/api/goodbye"
        try:
            length = int(self.headers.get("Content-Length") or 0) if reads_body else 0
            body = json.loads(self.rfile.read(length)) if length else {}
            result, status = action(body) or {}, HTTPStatus.OK
        except Green2BlueError as e:
            result, status = {"error": str(e), "hint": e.hint}, HTTPStatus.CONFLICT
            result["kind"] = type(e).__name__
        except Exception as e:
            logger.exception("%s failed", self.path)
            result = {"error": "Something unexpected went wrong.", "hint": repr(e)}
            status = HTTPStatus.INTERNAL_SERVER_ERROR
        self._send(status, json.dumps(result).encode(), "application/json")

    def _is_our_page(self) -> bool:
        host = f"127.0.0.1:{self.server.server_port}"
        return self.headers.get("Host") == host and secrets.compare_digest(
            self.headers.get("X-Token", ""), self.server.token
        )

    def _send(self, status: HTTPStatus, content: bytes, kind: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", _POLICY)
        self.end_headers()
        self.wfile.write(content)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        logger.debug(format, *args)
