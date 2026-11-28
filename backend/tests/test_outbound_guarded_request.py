"""Outbound address check shared by recipe replays and listing image fetches.

``guarded_request`` vets every hop (first request and each redirect), resolves the
host once and connects to the vetted address. Tests run against a local server on
127.0.0.1; names are mapped with a patched getaddrinfo, and 127.0.0.1 is allowed
through the address rule by a test-only override (``allow_loopback``). Every other
private address stays refused.
"""

from __future__ import annotations

import ipaddress
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from backend.utils import outbound_url as ou

_REAL_GETADDRINFO = socket.getaddrinfo


class _Handler(BaseHTTPRequestHandler):
    routes: dict = {}
    seen: list = []

    def log_message(self, *a):  # quiet
        pass

    def _serve(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else b""
        self.seen.append({"path": self.path, "method": self.command, "headers": dict(self.headers), "body": body})
        status, hdrs, out = self.routes.get(self.path, (404, {}, b"nope"))
        self.send_response(status)
        for k, v in hdrs.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    do_GET = do_POST = _serve


@pytest.fixture
def server():
    _Handler.routes = {}
    _Handler.seen = []
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield srv
    srv.shutdown()
    srv.server_close()


@pytest.fixture
def no_env_proxy(monkeypatch):
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy",
              "SCANNER_HTTP_PROXY"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "")


@pytest.fixture
def allow_loopback(monkeypatch):
    """Test-only: treat 127.0.0.1 as a public address so the local server is reachable."""
    real = ou.ip_is_non_global

    def rule(ip):
        if ipaddress.ip_address(ip) == ipaddress.ip_address("127.0.0.1"):
            return False
        return real(ip)

    monkeypatch.setattr(ou, "ip_is_non_global", rule)


class _Dns:
    """getaddrinfo from a table; each name has a list of answers handed out in order."""

    def __init__(self):
        self.table: dict[str, list[str]] = {}
        self.calls: list[str] = []

    def __call__(self, host, port, *a, **kw):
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
def dns(monkeypatch):
    d = _Dns()
    monkeypatch.setattr(socket, "getaddrinfo", d)
    return d


def _url(server, name, path):
    return f"http://{name}:{server.server_address[1]}{path}"


# ---------------------------------------------------------------- vet_destination


@pytest.mark.parametrize(
    "url",
    ["ftp://x.example.org/y", "data:text/plain,x", "http://user:pw@feed.example.org/", "http://10.0.0.5/",
     "http://[::ffff:10.0.0.5]/", "http://100.64.1.1/", "http://127.0.0.1/", "http://localhost/",
     "http://svc.internal/", "http://224.0.0.1/", "http://0.0.0.0/"],
)
def test_vet_refuses_scheme_credentials_and_private_literals(url):
    with pytest.raises(ou.OutboundBlocked):
        ou.vet_destination(url)


def test_vet_refuses_when_any_answer_is_private(monkeypatch):
    def gai(host, port, *a, **kw):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", 0)),
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.5", 0))]

    monkeypatch.setattr(socket, "getaddrinfo", gai)
    with pytest.raises(ou.OutboundBlocked):
        ou.vet_destination("https://feed.example.org/x")


def test_vet_returns_the_public_answer(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo",
                        lambda *a, **k: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", 0))])
    assert ou.vet_destination("https://Feed.Example.org/x") == ("feed.example.org", "93.184.215.14")


# ---------------------------------------------------------------- guarded_request, local server


def test_public_200_connects_to_vetted_ip_with_original_host_header(server, dns, allow_loopback, no_env_proxy):
    dns.table["feed.example.org"] = ["127.0.0.1"]
    _Handler.routes["/a"] = (200, {"Content-Type": "application/json"}, b'{"ok": 1}')
    r = ou.guarded_request("GET", _url(server, "feed.example.org", "/a"), timeout=5)
    assert r.status_code == 200 and r.json() == {"ok": 1}
    assert _Handler.seen[0]["headers"]["Host"] == f"feed.example.org:{server.server_address[1]}"
    assert dns.calls == ["feed.example.org"]


def test_connection_uses_the_vetted_answer_and_resolves_once(server, dns, allow_loopback, no_env_proxy):
    # The first answer (127.0.0.1) is vetted and the connection goes to it; the name is
    # resolved once per hop, so the table's second answer (10.0.0.5) is never used.
    dns.table["feed.example.org"] = ["127.0.0.1", "10.0.0.5"]
    _Handler.routes["/a"] = (200, {}, b"fine")
    r = ou.guarded_request("GET", _url(server, "feed.example.org", "/a"), timeout=5)
    assert r.status_code == 200 and r.text == "fine"
    assert dns.calls == ["feed.example.org"]


def test_redirect_to_private_literal_is_refused(server, dns, allow_loopback, no_env_proxy):
    dns.table["feed.example.org"] = ["127.0.0.1"]
    _Handler.routes["/a"] = (302, {"Location": "http://10.0.0.5/x"}, b"")
    with pytest.raises(ou.OutboundBlocked):
        ou.guarded_request("GET", _url(server, "feed.example.org", "/a"), timeout=5)
    assert [s["path"] for s in _Handler.seen] == ["/a"]


def test_redirect_to_name_resolving_private_is_refused(server, dns, allow_loopback, no_env_proxy):
    dns.table["feed.example.org"] = ["127.0.0.1"]
    dns.table["inner.example.org"] = ["10.0.0.5"]
    _Handler.routes["/a"] = (302, {"Location": _url(server, "inner.example.org", "/b")}, b"")
    with pytest.raises(ou.OutboundBlocked):
        ou.guarded_request("GET", _url(server, "feed.example.org", "/a"), timeout=5)


def test_relative_redirect_is_followed_and_vetted(server, dns, allow_loopback, no_env_proxy):
    dns.table["feed.example.org"] = ["127.0.0.1"]
    _Handler.routes["/a"] = (302, {"Location": "/b"}, b"")
    _Handler.routes["/b"] = (200, {}, b"done")
    r = ou.guarded_request("GET", _url(server, "feed.example.org", "/a"), timeout=5)
    assert r.text == "done"
    assert dns.calls == ["feed.example.org", "feed.example.org"]


def test_hop_cap(server, dns, allow_loopback, no_env_proxy):
    dns.table["feed.example.org"] = ["127.0.0.1"]
    for i in range(6):
        _Handler.routes[f"/r{i}"] = (302, {"Location": f"/r{i + 1}"}, b"")
    with pytest.raises(requests.TooManyRedirects):
        ou.guarded_request("GET", _url(server, "feed.example.org", "/r0"), timeout=5, max_redirects=3)
    assert len(_Handler.seen) == 4


def test_redirect_to_other_public_host_works_and_strips_sensitive_headers(server, dns, allow_loopback, no_env_proxy):
    dns.table["feed.example.org"] = ["127.0.0.1"]
    dns.table["cdn.example.net"] = ["127.0.0.1"]
    _Handler.routes["/a"] = (302, {"Location": _url(server, "cdn.example.net", "/b")}, b"")
    _Handler.routes["/b"] = (200, {}, b"moved")
    r = ou.guarded_request(
        "GET", _url(server, "feed.example.org", "/a"), timeout=5,
        headers={"Authorization": "t", "Cookie": "c=1", "X-Key": "k", "Accept": "a/b"},
        strip_headers_cross_host=("X-Key",),
    )
    assert r.text == "moved"
    first, second = (s["headers"] for s in _Handler.seen)
    assert first["X-Key"] == "k" and first["Authorization"] == "t"
    assert "X-Key" not in second and "Authorization" not in second and "Cookie" not in second
    assert second["Accept"] == "a/b"
    assert second["Host"].startswith("cdn.example.net:")


def test_same_host_redirect_keeps_custom_headers(server, dns, allow_loopback, no_env_proxy):
    dns.table["feed.example.org"] = ["127.0.0.1"]
    _Handler.routes["/a"] = (307, {"Location": "/b"}, b"")
    _Handler.routes["/b"] = (200, {}, b"ok")
    r = ou.guarded_request("POST", _url(server, "feed.example.org", "/a"), timeout=5,
                           headers={"X-Key": "k"}, data=b'{"q":1}', strip_headers_cross_host=("X-Key",))
    assert r.text == "ok"
    second = _Handler.seen[1]
    assert second["method"] == "POST" and second["body"] == b'{"q":1}' and second["headers"]["X-Key"] == "k"


def test_https_pool_targets_ip_and_keeps_name_for_tls(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo",
                        lambda *a, **k: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", 0))])
    adapter = ou._make_guarded_adapter()()
    req = requests.Request("GET", "https://feed.example.org/x").prepare()
    host, ip = ou.vet_destination(req.url)
    adapter._pins[host] = ip
    pool = adapter.get_connection_with_tls_context(req, True)
    assert pool.host == "93.184.215.14"
    assert pool.conn_kw.get("server_hostname") == "feed.example.org"
    assert pool.assert_hostname == "feed.example.org"


# ---------------------------------------------------------------- curl-style client


class _FakeCurlResp:
    def __init__(self, status, location=None):
        self.status_code = status
        self.headers = {"location": location} if location else {}
        self.cookies = {}

    def close(self):
        pass


class _FakeCurl:
    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def request(self, method, url, *, headers=None, allow_redirects=True, curl_options=None, **kw):
        self.calls.append({"method": method, "url": url, "headers": dict(headers or {}),
                           "allow_redirects": allow_redirects, "curl_options": curl_options, **kw})
        return self.script.pop(0)


def test_curl_hops_are_vetted_and_pinned(monkeypatch):
    pytest.importorskip("curl_cffi")
    from curl_cffi import CurlOpt

    answers = {"feed.example.org": "93.184.215.14", "inner.example.org": "10.0.0.5"}
    monkeypatch.setattr(socket, "getaddrinfo", lambda h, *a, **k: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", (answers[h], 0))])
    lib = _FakeCurl([_FakeCurlResp(302, "https://inner.example.org/x")])
    with pytest.raises(ou.OutboundBlocked):
        ou.guarded_curl_request(lib, "GET", "https://feed.example.org/a", headers={"X-Key": "k"})
    assert len(lib.calls) == 1
    assert lib.calls[0]["allow_redirects"] is False
    assert lib.calls[0]["curl_options"] == {CurlOpt.RESOLVE: ["feed.example.org:443:93.184.215.14"]}


def test_curl_cross_host_redirect_drops_auth_and_post_becomes_get(monkeypatch):
    pytest.importorskip("curl_cffi")
    monkeypatch.setattr(socket, "getaddrinfo", lambda h, *a, **k: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", 0))])
    lib = _FakeCurl([_FakeCurlResp(302, "https://cdn.example.net/b"), _FakeCurlResp(200)])
    r = ou.guarded_curl_request(lib, "POST", "https://feed.example.org/a", data="{}",
                                headers={"X-Key": "k", "Content-Type": "application/json", "Accept": "x"},
                                strip_headers_cross_host=("X-Key",))
    assert r.status_code == 200
    second = lib.calls[1]
    assert second["method"] == "GET" and "data" not in second
    assert second["headers"] == {"Accept": "x"}


def test_curl_hop_cap(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda h, *a, **k: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", 0))])
    lib = _FakeCurl([_FakeCurlResp(302, "/again") for _ in range(5)])
    with pytest.raises(ou.OutboundBlocked):
        ou.guarded_curl_request(lib, "GET", "https://feed.example.org/a", max_redirects=2)
    assert len(lib.calls) == 3


def test_curl_with_proxy_is_vetted_but_not_pinned(monkeypatch):
    pytest.importorskip("curl_cffi")
    monkeypatch.setattr(socket, "getaddrinfo", lambda h, *a, **k: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", 0))])
    lib = _FakeCurl([_FakeCurlResp(200)])
    ou.guarded_curl_request(lib, "GET", "https://feed.example.org/a", proxies={"https": "http://proxy.example.net:1"})
    assert lib.calls[0]["curl_options"] is None


# ---------------------------------------------------------------- recipe replay


class _Hits(BaseHTTPRequestHandler):
    hits: list = []

    def log_message(self, *a):
        pass

    def do_GET(self):
        self.hits.append(self.path)
        out = b'{"inner": true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)


@pytest.fixture
def second_loopback_server():
    """A server on 127.0.0.2: reachable on Linux loopback, and non-global to the address rule."""
    _Hits.hits = []
    try:
        srv = ThreadingHTTPServer(("127.0.0.2", 0), _Hits)
    except OSError:
        pytest.skip("127.0.0.2 is not bindable here")
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield srv
    srv.shutdown()
    srv.server_close()


def _recipe(url, auth=None, method="GET"):
    from backend.scanner import recipes as rec

    return rec.EndpointRecipe(dealer_id="d1", url=url, method=method, content_type="application/json",
                              post_template=None, auth_headers=auth or {}, pagination=rec.PAGINATION_NONE)


@pytest.fixture
def no_cffi(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "curl_cffi", None)
    monkeypatch.setitem(sys.modules, "curl_cffi.requests", None)


def test_replay_does_not_follow_redirect_to_private_address(
        server, second_loopback_server, dns, allow_loopback, no_env_proxy, no_cffi):
    from backend.scanner import recipes as rec

    dns.table["feed.example.org"] = ["127.0.0.1"]
    inner = f"http://127.0.0.2:{second_loopback_server.server_address[1]}/internal"
    _Handler.routes["/a"] = (302, {"Location": inner}, b"")
    status, parsed = rec._replay_request(_recipe(_url(server, "feed.example.org", "/a")), None, "https://dealer.example.org")
    assert (status, parsed) == (0, None)
    assert _Hits.hits == []


def test_replay_follows_public_redirect_without_recipe_headers_on_other_host(
        server, dns, allow_loopback, no_env_proxy, no_cffi):
    from backend.scanner import recipes as rec

    dns.table["feed.example.org"] = ["127.0.0.1"]
    dns.table["cdn.example.net"] = ["127.0.0.1"]
    _Handler.routes["/a"] = (302, {"Location": _url(server, "cdn.example.net", "/b")}, b"")
    _Handler.routes["/b"] = (200, {"Content-Type": "application/json"}, b'{"inventory": []}')
    r = _recipe(_url(server, "feed.example.org", "/a"), auth={"X-Key": "k"})
    assert rec._replay_request(r, None, "https://dealer.example.org") == (200, {"inventory": []})
    first, second = (s["headers"] for s in _Handler.seen)
    assert first["X-Key"] == "k" and first["Origin"] == "https://dealer.example.org"
    assert "X-Key" not in second
    assert second["Origin"] == "https://dealer.example.org"


def test_replay_never_sends_host_or_hop_by_hop_recipe_headers(server, dns, allow_loopback, no_env_proxy, no_cffi):
    from backend.scanner import recipes as rec

    dns.table["feed.example.org"] = ["127.0.0.1"]
    _Handler.routes["/a"] = (200, {"Content-Type": "application/json"}, b"[]")
    r = _recipe(_url(server, "feed.example.org", "/a"),
                auth={"Host": "other.example.org", "Connection": "x", "Transfer-Encoding": "x", "X-Key": "k"})
    assert rec._replay_request(r, None, "https://dealer.example.org") == (200, [])
    h = _Handler.seen[0]["headers"]
    assert h["Host"].startswith("feed.example.org") and h["X-Key"] == "k"
    assert "Transfer-Encoding" not in h and h.get("Connection") != "x"


# ---------------------------------------------------------------- listing image fetch (vision)


def _png() -> bytes:
    from io import BytesIO

    from PIL import Image

    buf = BytesIO()
    # Varied pixels so the encoded file clears the vision fetch's minimum size.
    pixels = bytes((i * 7 + (i // 360) * 13) % 256 for i in range(120 * 90 * 3))
    Image.frombytes("RGB", (120, 90), pixels).save(buf, format="PNG")
    return buf.getvalue()


class _Img(BaseHTTPRequestHandler):
    hits: list = []

    def log_message(self, *a):
        pass

    def do_GET(self):
        self.hits.append(self.path)
        out = _png()
        self.send_response(200)
        self.send_header("Content-Type", "image/png")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)


@pytest.fixture
def image_server_on_second_loopback():
    _Img.hits = []
    try:
        srv = ThreadingHTTPServer(("127.0.0.2", 0), _Img)
    except OSError:
        pytest.skip("127.0.0.2 is not bindable here")
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield srv
    srv.shutdown()
    srv.server_close()


def test_enrichment_image_fetch_does_not_follow_redirect_to_private_address(
        server, image_server_on_second_loopback, dns, allow_loopback, no_env_proxy):
    from backend.enrichment import service

    dns.table["img.example.org"] = ["127.0.0.1"]
    inner = f"http://127.0.0.2:{image_server_on_second_loopback.server_address[1]}/x.png"
    _Handler.routes["/a.jpg"] = (302, {"Location": inner}, b"")
    assert service._fetch_image_b64_optimized(_url(server, "img.example.org", "/a.jpg")) is None
    assert _Img.hits == []


def test_enrichment_image_fetch_refuses_name_resolving_private(server, dns, no_env_proxy):
    from backend.enrichment import service

    dns.table["img.example.org"] = ["127.0.0.1"]  # no allowance: loopback is non-global
    _Handler.routes["/a.jpg"] = (200, {"Content-Type": "image/png"}, _png())
    assert service._fetch_image_b64_optimized(_url(server, "img.example.org", "/a.jpg")) is None
    assert _Handler.seen == []


def test_enrichment_image_fetch_follows_public_redirect(server, dns, allow_loopback, no_env_proxy):
    from backend.enrichment import service

    dns.table["img.example.org"] = ["127.0.0.1"]
    dns.table["cdn.example.net"] = ["127.0.0.1"]
    _Handler.routes["/a.jpg"] = (302, {"Location": _url(server, "cdn.example.net", "/b.png")}, b"")
    _Handler.routes["/b.png"] = (200, {"Content-Type": "image/png"}, _png())
    assert service._fetch_image_b64_optimized(_url(server, "img.example.org", "/a.jpg"))


def test_vision_image_fetch_follows_public_redirect_and_refuses_private(server, dns, allow_loopback, no_env_proxy):
    from backend.vision import claude_vision as cv

    dns.table["img.example.org"] = ["127.0.0.1"]
    dns.table["cdn.example.net"] = ["127.0.0.1"]
    dns.table["inner.example.org"] = ["10.0.0.5"]
    _Handler.routes["/a.jpg"] = (302, {"Location": _url(server, "cdn.example.net", "/b.png")}, b"")
    _Handler.routes["/b.png"] = (200, {"Content-Type": "image/png"}, _png())
    _Handler.routes["/c.jpg"] = (302, {"Location": "http://inner.example.org/x.png"}, b"")
    assert cv._fetch_image_b64(_url(server, "img.example.org", "/a.jpg"))
    assert cv._fetch_image_b64(_url(server, "img.example.org", "/c.jpg")) is None


def test_curl_resolve_brackets_ipv6_and_skips_ip_literals(monkeypatch):
    pytest.importorskip("curl_cffi")
    from curl_cffi import CurlOpt

    monkeypatch.setattr(socket, "getaddrinfo", lambda h, *a, **k: [
        (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2606:4700::1", 0, 0, 0))])
    lib = _FakeCurl([_FakeCurlResp(200), _FakeCurlResp(200)])
    ou.guarded_curl_request(lib, "GET", "https://feed.example.org./a")
    assert lib.calls[0]["curl_options"] == {
        CurlOpt.RESOLVE: ["feed.example.org:443:[2606:4700::1]", "feed.example.org.:443:[2606:4700::1]"]}
    ou.guarded_curl_request(lib, "GET", "https://[2606:4700::1]/a")
    assert lib.calls[1]["curl_options"] is None


def test_host_header_follows_each_hop_when_next_hop_is_proxied(server, dns, allow_loopback, monkeypatch):
    # First hop direct, second hop through a proxy (here the same local server, which
    # answers the absolute-form request): the second hop must not carry the first
    # hop's Host header.
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy", "NO_PROXY", "no_proxy"):
        monkeypatch.delenv(k, raising=False)
    dns.table["feed.example.org"] = ["127.0.0.1"]
    dns.table["cdn.example.net"] = ["127.0.0.1"]
    port = server.server_address[1]
    target = f"http://cdn.example.net:{port}/b"
    _Handler.routes["/a"] = (302, {"Location": target}, b"")
    _Handler.routes[target] = (200, {}, b"via proxy")
    proxies = {"http://cdn.example.net": f"http://127.0.0.1:{port}"}  # a proxy for the second host only
    r = ou.guarded_request("GET", _url(server, "feed.example.org", "/a"), timeout=5, proxies=proxies)
    assert r.text == "via proxy"
    assert _Handler.seen[0]["headers"]["Host"] == f"feed.example.org:{port}"
    assert _Handler.seen[1]["headers"]["Host"] == f"cdn.example.net:{port}"


def test_vet_prefers_an_ipv4_answer(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [
        (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2606:4700::1", 0, 0, 0)),
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.215.14", 0))])
    assert ou.vet_destination("https://feed.example.org/") == ("feed.example.org", "93.184.215.14")


def test_vet_refuses_an_ipv4_mapped_private_answer(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [
        (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::ffff:10.0.0.5", 0, 0, 0))])
    with pytest.raises(ou.OutboundBlocked):
        ou.vet_destination("https://feed.example.org/")
