"""Loopback HTTP server, name table and loopback allowance for guarded-fetch tests.

``guarded_fetch`` refuses every non-global address, loopback included, and connects
to the address it vetted. To exercise it against a real socket without leaving the
machine, a test maps a made-up name to 127.0.0.1 with ``resolver`` and lets
``allow_loopback`` treat that one address as global; every other private address stays
refused. A name answered with 127.0.0.2 stands for a public address that nothing
listens on. Import the fixtures into a test module:

    from backend.tests.loopback_http import allow_loopback, loopback_server, resolver  # noqa: F401
"""

from __future__ import annotations

import ipaddress
import socket
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

_REAL_GETADDRINFO = socket.getaddrinfo


class _Handler(BaseHTTPRequestHandler):
    server_version = "loopback-test"

    def log_message(self, *a: Any) -> None:  # quiet
        pass

    def do_GET(self) -> None:
        owner: LoopbackServer = self.server.owner  # type: ignore[attr-defined]
        owner.seen.append({"path": self.path, "host": self.headers.get("Host"), "headers": dict(self.headers)})
        route = owner.routes.get(self.path.split("?", 1)[0]) or owner.routes.get(self.path)
        if route is None:
            route = (404, {}, b"nope")
        if callable(route):
            route(self)
            return
        status, headers, body = route
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class LoopbackServer:
    def __init__(self) -> None:
        self.routes: dict[str, Any] = {}
        self.seen: list[dict[str, Any]] = []
        self._srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._srv.owner = self  # type: ignore[attr-defined]
        self.port: int = self._srv.server_address[1]
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)
        self._thread.start()

    def url(self, name: str, path: str = "/") -> str:
        return f"http://{name}:{self.port}{path}"

    def close(self) -> None:
        self._srv.shutdown()
        self._srv.server_close()


@pytest.fixture
def loopback_server():
    srv = LoopbackServer()
    yield srv
    srv.close()


class Resolver:
    """``socket.getaddrinfo`` from a table: each name has a list of answers handed out in
    order (the last one repeats). Literal addresses go to the real resolver; a name with
    no entry does not resolve."""

    def __init__(self) -> None:
        self.table: dict[str, list[str]] = {}
        self.calls: list[str] = []

    def __call__(self, host: Any, port: Any, *a: Any, **kw: Any) -> Any:
        name = (host.decode() if isinstance(host, bytes) else str(host)).lower()
        try:
            ipaddress.ip_address(name)
            return _REAL_GETADDRINFO(host, port, *a, **kw)
        except ValueError:
            pass
        self.calls.append(name)
        answers = self.table.get(name)
        if not answers:
            raise socket.gaierror(socket.EAI_NONAME, "unknown")
        ip = answers.pop(0) if len(answers) > 1 else answers[0]
        fam = socket.AF_INET6 if ":" in ip else socket.AF_INET
        return [(fam, socket.SOCK_STREAM, 6, "", (ip, port or 0))]


@pytest.fixture
def resolver(monkeypatch: pytest.MonkeyPatch) -> Resolver:
    r = Resolver()
    monkeypatch.setattr(socket, "getaddrinfo", r)
    return r


@pytest.fixture
def allow_loopback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test-only: IPv4 loopback passes the address rule so the local server is reachable.

    The server listens on 127.0.0.1 only, so a name answered with 127.0.0.2 stands for a
    "public" address nothing listens on: a connect to it is refused locally."""
    from backend.utils import guarded_fetch

    real: Callable[[Any], bool] = guarded_fetch.ip_is_non_global

    def rule(ip: Any) -> bool:
        addr = ipaddress.ip_address(ip)
        if addr.version == 4 and addr.is_loopback:
            return False
        return real(ip)

    monkeypatch.setattr(guarded_fetch, "ip_is_non_global", rule)


@pytest.fixture(autouse=False)
def no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy", "SCANNER_HTTP_PROXY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "")
