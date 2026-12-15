"""Outbound fetches of URLs that come from data, and limits on untrusted media.

Covers the shared guarded fetch (``backend.utils.guarded_fetch``) and each place that
now uses it, plus the size limits on images, sticker PDFs, uploads, recipe replays and
the card parser. Sockets stay on loopback: a made-up name is mapped to 127.0.0.1 with
the ``resolver`` fixture and ``allow_loopback`` lets that one address through the
address rule; every other private address stays refused.
"""

from __future__ import annotations

import gzip
import io
import socket
import time
import urllib.error
from types import SimpleNamespace

import pytest
import requests

from backend.tests import loopback_http as _loopback
from backend.utils import guarded_fetch as gf

# The helper's fixtures, bound here by assignment so pytest finds them in this module.
allow_loopback = _loopback.allow_loopback
loopback_server = _loopback.loopback_server
no_env_proxy = _loopback.no_env_proxy
resolver = _loopback.resolver

PUBLIC_IP = "93.184.215.14"


@pytest.fixture(autouse=True)
def _fresh_vet_cache():
    gf.clear_vet_cache()
    yield
    gf.clear_vet_cache()


def _jpeg(size=(900, 600)) -> bytes:
    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGB", size, (40, 40, 40)).save(buf, format="JPEG", quality=90)
    return buf.getvalue()


def _bomb_png(side: int = 8000) -> bytes:
    """A small 1-bit PNG that declares ``side`` x ``side`` pixels."""
    from PIL import Image

    buf = io.BytesIO()
    Image.new("1", (side, side), 0).save(buf, format="PNG", optimize=True)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# vet_destination / check_first_hop
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "ftp://feed.example.org/x",
        "file:///etc/passwd",
        "http://user:pw@feed.example.org/",
        "http://10.0.0.5/",
        "http://127.0.0.1/",
        "http://[::1]/",
        "http://169.254.169.254/latest/meta-data/",
        "http://100.64.1.1/",
        "http://[::ffff:10.0.0.5]/",
        "http://127.1/",
        "http://0x7f.0.0.1/",
        "http://2130706433/",
        "http://localhost/",
        "http://svc.railway.internal/",
        "http://printer.local/",
    ],
)
def test_vet_refuses_non_global_destinations(url):
    with pytest.raises(gf.FetchBlocked):
        gf.vet_destination(url)


def test_vet_refuses_when_any_answer_is_private(monkeypatch):
    def gai(host, port, *a, **kw):
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (PUBLIC_IP, 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.5", 0)),
        ]

    monkeypatch.setattr(socket, "getaddrinfo", gai)
    with pytest.raises(gf.FetchBlocked):
        gf.vet_destination("https://feed.example.org/x")


def test_vet_returns_the_public_answer(resolver):
    resolver.table["feed.example.org"] = [PUBLIC_IP]
    assert gf.vet_destination("https://Feed.Example.org/x") == ("feed.example.org", PUBLIC_IP)


def test_vet_cache_reuses_an_answer_only_when_asked(resolver):
    resolver.table["feed.example.org"] = [PUBLIC_IP]
    gf.vet_destination("https://feed.example.org/a", cache_ttl_s=60)
    gf.vet_destination("https://feed.example.org/b", cache_ttl_s=60)
    assert resolver.calls == ["feed.example.org"]
    gf.vet_destination("https://feed.example.org/c")
    assert resolver.calls == ["feed.example.org"] * 2


def test_check_first_hop_passes_unresolvable_names_and_refuses_private_answers(resolver):
    gf.check_first_hop("https://no-such-host.example.org/x")  # the client's own lookup fails the same way
    resolver.table["internal-name.example.org"] = ["10.1.2.3"]
    with pytest.raises(gf.FetchBlocked):
        gf.check_first_hop("https://internal-name.example.org/x")
    with pytest.raises(gf.FetchBlocked):
        gf.check_first_hop("http://169.254.169.254/")


# ---------------------------------------------------------------------------
# guarded_get over real loopback sockets
# ---------------------------------------------------------------------------


def _get(server, name, path="/", **kw):
    kw.setdefault("timeout", 3)
    return gf.guarded_get(server.url(name, path), **kw)


def test_guarded_get_connects_to_the_vetted_address_and_keeps_the_host_header(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    loopback_server.routes["/x"] = (200, {"Content-Type": "text/plain"}, b"hello")
    r = _get(loopback_server, "feed.example.org", "/x")
    assert (r.status_code, r.content, r.text) == (200, b"hello", "hello")
    assert loopback_server.seen[0]["host"] == f"feed.example.org:{loopback_server.port}"


def test_guarded_get_refuses_a_name_that_resolves_to_loopback(loopback_server, resolver, no_env_proxy):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    with pytest.raises(gf.FetchBlocked):
        _get(loopback_server, "feed.example.org", "/x")
    assert loopback_server.seen == []


def test_guarded_get_second_dns_answer_cannot_reach_loopback(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    """The name is resolved once; the connection goes to that answer, not to a later one."""
    resolver.table["rebind.example.org"] = ["127.0.0.2", "127.0.0.1"]
    with pytest.raises(requests.RequestException):  # nothing listens on the first answer
        _get(loopback_server, "rebind.example.org", "/x", timeout=1)
    assert loopback_server.seen == []
    assert resolver.calls == ["rebind.example.org"]


def test_guarded_get_refuses_a_redirect_to_a_private_host(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    resolver.table["meta.example.net"] = ["169.254.169.254"]
    loopback_server.routes["/go"] = (302, {"Location": "http://meta.example.net/latest/meta-data"}, b"")
    with pytest.raises(gf.FetchBlocked):
        _get(loopback_server, "feed.example.org", "/go")
    assert [h["path"] for h in loopback_server.seen] == ["/go"]


def test_guarded_get_refuses_a_redirect_to_cgnat_and_railway_internal_names(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    for target in ("http://100.64.0.1/x", "http://web.railway.internal:8080/x"):
        loopback_server.routes["/go"] = (302, {"Location": target}, b"")
        with pytest.raises(gf.FetchBlocked):
            _get(loopback_server, "feed.example.org", "/go")


def test_guarded_get_follows_redirects_up_to_the_limit(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    loopback_server.routes["/a"] = (301, {"Location": "/b"}, b"")
    loopback_server.routes["/b"] = (200, {}, b"done")
    assert _get(loopback_server, "feed.example.org", "/a").content == b"done"
    loopback_server.routes["/loop"] = (302, {"Location": "/loop"}, b"")
    with pytest.raises(gf.FetchBlocked):
        _get(loopback_server, "feed.example.org", "/loop", max_redirects=3)
    assert [h["path"] for h in loopback_server.seen].count("/loop") == 4


def test_guarded_get_drops_credentials_headers_on_a_cross_host_hop(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    resolver.table["cdn.example.net"] = ["127.0.0.1"]
    loopback_server.routes["/go"] = (302, {"Location": f"http://cdn.example.net:{loopback_server.port}/y"}, b"")
    loopback_server.routes["/y"] = (200, {}, b"ok")
    _get(loopback_server, "feed.example.org", "/go", headers={"Authorization": "Bearer t", "X-Keep": "1"})
    first, second = loopback_server.seen
    assert first["headers"].get("Authorization") == "Bearer t"
    assert "Authorization" not in second["headers"] and second["headers"].get("X-Keep") == "1"


def test_guarded_get_body_cap_truncates_or_refuses(loopback_server, resolver, allow_loopback, no_env_proxy):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    loopback_server.routes["/big"] = (200, {}, b"a" * 5000)
    cut = _get(loopback_server, "feed.example.org", "/big", max_bytes=100, truncate=True)
    assert cut.content == b"a" * 100 and cut.truncated is True
    with pytest.raises(gf.FetchTooLarge):
        _get(loopback_server, "feed.example.org", "/big", max_bytes=100)


def test_guarded_get_a_compressed_body_cannot_expand_past_the_cap(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    resolver.table["feed.example.org"] = ["127.0.0.1"]
    body = gzip.compress(b"\0" * (40 * 1024 * 1024), compresslevel=9)
    assert len(body) < 100_000
    loopback_server.routes["/bomb"] = (200, {"Content-Encoding": "gzip"}, body)
    r = _get(loopback_server, "feed.example.org", "/bomb", max_bytes=1024 * 1024, truncate=True)
    assert len(r.content) == 1024 * 1024 and r.truncated is True


def test_guarded_get_a_dripping_body_hits_the_deadline(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    resolver.table["feed.example.org"] = ["127.0.0.1"]

    def drip(handler):
        handler.send_response(200)
        handler.send_header("Content-Length", "1000")
        handler.end_headers()
        try:
            for _ in range(100):
                handler.wfile.write(b"x")
                handler.wfile.flush()
                time.sleep(0.05)
        except OSError:
            pass

    loopback_server.routes["/drip"] = drip
    started = time.monotonic()
    with pytest.raises(gf.FetchBlocked):
        _get(loopback_server, "feed.example.org", "/drip", deadline_s=0.4, timeout=5)
    assert time.monotonic() - started < 3


def test_pinned_pool_targets_the_ip_and_keeps_the_name_for_tls(monkeypatch, resolver):
    resolver.table["feed.example.org"] = [PUBLIC_IP]
    adapter = gf._make_pinned_adapter()()
    prepared = requests.Request("GET", "https://feed.example.org/x").prepare()
    captured = {}

    def fake_connection_from_host(**kw):
        captured.update(kw)
        return "pool"

    monkeypatch.setattr(adapter.poolmanager, "connection_from_host", fake_connection_from_host)
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", lambda self, request, **kw: "sent")
    assert adapter.send(prepared) == "sent"
    assert adapter.get_connection_with_tls_context(prepared, True) == "pool"
    assert captured["host"] == PUBLIC_IP
    assert captured["pool_kwargs"]["server_hostname"] == "feed.example.org"
    assert captured["pool_kwargs"]["assert_hostname"] == "feed.example.org"
    assert prepared.headers["Host"] == "feed.example.org"


def test_pinned_pool_refuses_a_name_that_was_not_vetted():
    adapter = gf._make_pinned_adapter()()
    prepared = requests.Request("GET", "https://feed.example.org/x").prepare()
    with pytest.raises(gf.FetchBlocked):
        adapter.get_connection_with_tls_context(prepared, True)


# ---------------------------------------------------------------------------
# guarded_curl_get / GuardedCurl with a fake curl_cffi
# ---------------------------------------------------------------------------


class _CurlResp:
    def __init__(self, status=200, headers=None, body=b"", cookies=None):
        self.status_code = status
        self.headers = headers or {}
        self.cookies = cookies or {}
        self._body = body
        self.content = b""
        self.closed = False

    @property
    def text(self):
        return self.content.decode("utf-8", "replace")

    def iter_content(self):
        for i in range(0, len(self._body), 1000):
            yield self._body[i : i + 1000]

    def close(self):
        self.closed = True


class _FakeCurl:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls: list[tuple[str, dict]] = []

    def get(self, url, **kw):
        self.calls.append((url, kw))
        return self.responses.pop(0)


class _FakeCurlWithOptions(_FakeCurl):
    def get(self, url, curl_options=None, **kw):
        return super().get(url, curl_options=curl_options, **kw)


def test_curl_get_refuses_a_private_first_hop_without_sending(resolver):
    lib = _FakeCurl(_CurlResp(200, body=b"x" * 10))
    for url in ("http://169.254.169.254/latest", "http://127.0.0.1:9/x", "ftp://feed.example.org/x"):
        with pytest.raises(gf.FetchBlocked):
            gf.guarded_curl_get(lib, url)
    assert lib.calls == []


def test_curl_get_vets_every_redirect_hop(resolver):
    resolver.table["feed.example.org"] = [PUBLIC_IP]
    lib = _FakeCurl(_CurlResp(302, {"location": "http://169.254.169.254/x"}), _CurlResp(200, body=b"secret"))
    with pytest.raises(gf.FetchBlocked):
        gf.guarded_curl_get(lib, "https://feed.example.org/a")
    assert [u for u, _ in lib.calls] == ["https://feed.example.org/a"]
    assert lib.calls[0][1]["allow_redirects"] is False and lib.calls[0][1]["stream"] is True


def test_curl_get_follows_public_redirects_carries_cookies_and_caps_the_body(resolver):
    resolver.table["feed.example.org"] = [PUBLIC_IP]
    resolver.table["cdn.example.net"] = [PUBLIC_IP]
    lib = _FakeCurl(
        _CurlResp(302, {"location": "https://feed.example.org/b"}, cookies={"sid": "1"}),
        _CurlResp(302, {"location": "https://cdn.example.net/c"}),
        _CurlResp(200, body=b"z" * 5000),
    )
    r = gf.guarded_curl_get(
        lib, "https://feed.example.org/a", max_bytes=2500, headers={"Authorization": "x", "X-A": "1"}, impersonate="chrome"
    )
    assert r.content == b"z" * 2500 and r.truncated is True
    urls = [u for u, _ in lib.calls]
    assert urls == ["https://feed.example.org/a", "https://feed.example.org/b", "https://cdn.example.net/c"]
    assert lib.calls[1][1]["cookies"] == {"sid": "1"} and "cookies" not in lib.calls[2][1]
    assert "Authorization" in lib.calls[1][1]["headers"] and "Authorization" not in lib.calls[2][1]["headers"]
    assert all(kw["impersonate"] == "chrome" for _, kw in lib.calls)


def test_curl_get_oversized_body_is_refused_when_not_truncating(resolver):
    resolver.table["feed.example.org"] = [PUBLIC_IP]
    lib = _FakeCurl(_CurlResp(200, body=b"z" * 5000))
    with pytest.raises(gf.FetchTooLarge):
        gf.guarded_curl_get(lib, "https://feed.example.org/a", max_bytes=100, truncate=False)


def test_curl_get_pins_the_vetted_address_with_a_resolve_override(resolver):
    from curl_cffi import CurlOpt

    resolver.table["feed.example.org"] = [PUBLIC_IP]
    lib = _FakeCurlWithOptions(_CurlResp(200, body=b"ok"))
    gf.guarded_curl_get(lib, "https://feed.example.org/a")
    assert lib.calls[0][1]["curl_options"] == {CurlOpt.RESOLVE: [f"feed.example.org:443:{PUBLIC_IP}"]}
    proxied = _FakeCurlWithOptions(_CurlResp(200, body=b"ok"))
    gf.guarded_curl_get(proxied, "https://feed.example.org/a", proxies={"https": "http://proxy.example.net:3128"})
    assert proxied.calls[0][1]["curl_options"] is None


def test_impersonating_fetcher_guarded_refuses_private_urls_and_vets_the_rest(monkeypatch, resolver):
    from backend.scanner import chain
    from backend.scanner.net import client

    resolver.table["feed.example.org"] = [PUBLIC_IP]
    html = "<html>" + "x" * 9000 + "</html>"
    lib = _FakeCurl(_CurlResp(200, body=html.encode()))
    monkeypatch.setattr(client, "import_curl_cffi", lambda: lib)
    with pytest.raises(gf.FetchBlocked):
        chain.ImpersonatingFetcher(guarded=True).fetch("http://169.254.169.254/latest/meta-data/")
    assert lib.calls == []
    assert chain.ImpersonatingFetcher(guarded=True).fetch("https://feed.example.org/vdp") == html
    assert lib.calls[0][1]["stream"] is True and lib.calls[0][1]["allow_redirects"] is False


# ---------------------------------------------------------------------------
# net client: first-hop check and the byte cap (the scanner's shared HTTP layer)
# ---------------------------------------------------------------------------


def test_net_client_send_refuses_a_private_first_hop_before_sending(resolver):
    from backend.scanner.net import client

    lib = _FakeCurl(_CurlResp(200, body=b"x"))
    for url in ("http://169.254.169.254/x", "http://127.0.0.1/x", "http://100.64.0.1/x", "gopher://feed.example.org/"):
        with pytest.raises(gf.FetchBlocked):
            client.send(lib, "GET", url, via_get=True)
    assert lib.calls == []


def test_net_client_send_leaves_other_calls_as_they_were(resolver):
    from backend.scanner.net import client

    resolver.table["feed.example.org"] = [PUBLIC_IP]
    resp = _CurlResp(200, body=b"x")
    lib = _FakeCurl(resp)
    assert client.send(lib, "GET", "https://feed.example.org/x", via_get=True, headers={"A": "1"}) is resp
    assert lib.calls == [("https://feed.example.org/x", {"headers": {"A": "1"}})]
    assert client.send(_FakeCurl(resp), "GET", "https://unresolvable.example.org/x", via_get=True) is resp


def test_net_client_send_reads_through_the_byte_cap(resolver):
    from backend.scanner.net import client

    resolver.table["feed.example.org"] = [PUBLIC_IP]
    lib = _FakeCurl(_CurlResp(200, body=b"x" * 5000))
    with pytest.raises(gf.FetchTooLarge):
        client.send(lib, "GET", "https://feed.example.org/x", via_get=True, max_bytes=1000)
    assert lib.calls[0][1]["stream"] is True


def test_urllib_open_url_refuses_private_destinations():
    from backend.scanner import http_fetch

    with pytest.raises(urllib.error.URLError):
        http_fetch.open_url("http://169.254.169.254/latest/meta-data/", timeout=1)
    with pytest.raises(urllib.error.URLError):
        http_fetch.open_url(urllib.request.Request("http://127.0.0.1:9/x"), timeout=1)


# ---------------------------------------------------------------------------
# Listing page fetch (gap_fill)
# ---------------------------------------------------------------------------


def test_listing_page_fetch_refuses_private_hosts_and_redirects_to_them(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.scanner.post_scan import gap_fill

    resolver.table["dealer.example.org"] = ["127.0.0.1"]
    resolver.table["meta.example.net"] = ["169.254.169.254"]
    loopback_server.routes["/vdp"] = (200, {"Content-Type": "text/html"}, b"<html>" + b"v" * 900 + b"</html>")
    loopback_server.routes["/go"] = (302, {"Location": "http://meta.example.net/"}, b"")
    assert gap_fill._requests_fetch_html(loopback_server.url("dealer.example.org", "/vdp")).startswith("<html>")
    assert gap_fill._requests_fetch_html(loopback_server.url("dealer.example.org", "/go")) is None
    assert gap_fill._requests_fetch_html("http://169.254.169.254/latest/meta-data/") is None
    assert gap_fill._requests_fetch_html("http://127.0.0.1:9/x") is None


def test_listing_page_fetch_cuts_an_oversized_page(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.scanner.post_scan import gap_fill

    resolver.table["dealer.example.org"] = ["127.0.0.1"]
    monkeypatch.setattr(gap_fill, "_LISTING_HTML_MAX_BYTES", 2000)
    loopback_server.routes["/vdp"] = (200, {"Content-Type": "text/html"}, b"<html>" + b"v" * 50000 + b"</html>")
    out = gap_fill._requests_fetch_html(loopback_server.url("dealer.example.org", "/vdp"))
    assert out is not None and len(out) == 2000


def test_fetch_listing_html_sends_nothing_to_a_private_url(monkeypatch):
    """The whole chain (impersonating fetcher, plain fetcher) refuses before any request."""
    from backend.scanner.net import client
    from backend.scanner.post_scan import gap_fill

    lib = _FakeCurl(_CurlResp(200, body=b"x" * 10000))
    monkeypatch.setattr(client, "import_curl_cffi", lambda: lib)

    def boom(*a, **k):
        raise AssertionError("no request may be sent")

    monkeypatch.setattr(gf, "_new_session", boom)
    for url in ("http://169.254.169.254/latest/meta-data/", "http://127.0.0.1:9/x", "http://100.64.0.1/x"):
        assert gap_fill.fetch_listing_html(url) is None
    assert lib.calls == []


# ---------------------------------------------------------------------------
# Dealer-supplied sticker fetch is pinned to the vetted address
# ---------------------------------------------------------------------------

VIN = "W1K6G7GB6NA126084"


def test_sticker_fetch_second_dns_answer_cannot_reach_loopback(
    loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.scanner.post_scan import window_sticker as ws

    resolver.table["dealer-cdn.rebind.test"] = ["127.0.0.2", "127.0.0.1"]
    loopback_server.routes[f"/monroney/{VIN}.pdf"] = (200, {}, b"%PDF" + b"0" * 700)
    with pytest.raises((ValueError, requests.RequestException)):
        ws._guarded_sticker_get(
            loopback_server.url("dealer-cdn.rebind.test", f"/monroney/{VIN}.pdf"), timeout=1, accept="*/*"
        )
    assert loopback_server.seen == []
    assert resolver.calls == ["dealer-cdn.rebind.test"]


def test_sticker_fetch_has_a_total_deadline(monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy):
    from backend.scanner.post_scan import window_sticker as ws

    resolver.table["dealer-cdn.example.org"] = ["127.0.0.1"]
    monkeypatch.setattr(ws, "_STICKER_DEADLINE_S", 0.4)

    def drip(handler):
        handler.send_response(200)
        handler.send_header("Content-Length", "1000")
        handler.end_headers()
        try:
            for _ in range(100):
                handler.wfile.write(b"x")
                handler.wfile.flush()
                time.sleep(0.05)
        except OSError:
            pass

    loopback_server.routes["/monroney.pdf"] = drip
    with pytest.raises(ValueError):
        ws._guarded_sticker_get(loopback_server.url("dealer-cdn.example.org", "/monroney.pdf"), timeout=5, accept="*/*")


# ---------------------------------------------------------------------------
# The scanner's VDP prefetch and shared client
# ---------------------------------------------------------------------------


def test_vdp_prefetch_does_not_request_private_detail_urls(monkeypatch):
    from backend.scanner.net import client
    from backend.scanner.vdp import prefetch as pf

    curl = _FakeCurl(_CurlResp(200, {"content-type": "text/html"}, body=b"<html>x</html>"))
    plain = _FakeCurl(_CurlResp(200, {"content-type": "text/html"}, body=b"<html>x</html>"))
    monkeypatch.setattr(client, "import_curl_cffi", lambda: curl)
    monkeypatch.setattr(client, "import_requests", lambda: plain)
    for url in ("http://169.254.169.254/latest/meta-data/", "http://127.0.0.1:8080/x", "http://web.railway.internal/x"):
        assert pf._fetch_html(url) is None
    assert curl.calls == [] and plain.calls == []


# ---------------------------------------------------------------------------
# Interior vision
# ---------------------------------------------------------------------------


def _interior(monkeypatch, payload: bytes, *, no_pillow: bool = False):
    from backend.scanner.post_scan import pipeline
    from backend.llm import client as llm

    sent = []

    def fake_complete(*a, **kw):
        sent.append(kw.get("images"))
        return SimpleNamespace(text='{"interior_color_bucket": "black", "confidence": 0.9}', require_complete=lambda: None)

    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.setattr(llm, "complete", fake_complete)
    monkeypatch.setattr(pipeline, "_download_interior_image", lambda url: payload)
    if no_pillow:
        import sys

        monkeypatch.setitem(sys.modules, "PIL", None)
        monkeypatch.delitem(sys.modules, "PIL.Image", raising=False)
    return pipeline._analyze_interior_with_claude("https://cdn.example.org/a.jpg"), sent


@pytest.mark.parametrize("no_pillow", [False, True])
def test_interior_vision_never_forwards_a_non_image_response(monkeypatch, no_pillow):
    body = b'{"AccessKeyId": "x", "Token": "y"}' * 100
    result, sent = _interior(monkeypatch, body, no_pillow=no_pillow)
    assert result is None and sent == []


def test_interior_vision_refuses_a_huge_pixel_grid(monkeypatch):
    result, sent = _interior(monkeypatch, _bomb_png())
    assert result is None and sent == []


def test_interior_vision_still_classifies_a_real_photo(monkeypatch):
    result, sent = _interior(monkeypatch, _jpeg())
    assert result and result["interior_color_bucket"] == "black" and len(sent) == 1


def test_interior_vision_without_pillow_forwards_an_image_unchanged(monkeypatch):
    result, sent = _interior(monkeypatch, _jpeg(), no_pillow=True)
    assert result and len(sent) == 1


def test_interior_image_download_is_guarded():
    from backend.scanner.post_scan import pipeline

    with pytest.raises(gf.FetchBlocked):
        pipeline._download_interior_image("http://169.254.169.254/latest/meta-data/")


# ---------------------------------------------------------------------------
# Web research page fetch
# ---------------------------------------------------------------------------


def test_research_fetch_second_dns_answer_cannot_reach_loopback(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.utils import web_researcher as wr

    monkeypatch.setattr(wr, "_destination_host_blocked", lambda h: False)  # the pre-check passes; the pin is on trial
    resolver.table["guide.example.org"] = ["127.0.0.2", "127.0.0.1"]
    loopback_server.routes["/g"] = (200, {}, b"<title>INTERNAL</title>secret-token")
    with pytest.raises(urllib.error.URLError):
        wr.fetch_page_text_http(loopback_server.url("guide.example.org", "/g"), timeout_sec=1)
    assert loopback_server.seen == []
    assert len(resolver.calls) == 1  # one lookup, vetted and pinned; the connection does not look the name up again


def test_research_fetch_refuses_a_redirect_to_a_private_host(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.utils import web_researcher as wr

    resolver.table["guide.example.org"] = ["127.0.0.1"]
    resolver.table["meta.example.net"] = ["169.254.169.254"]
    monkeypatch.setattr(wr, "_destination_host_blocked", lambda h: False)
    loopback_server.routes["/g"] = (302, {"Location": "http://meta.example.net/"}, b"")
    with pytest.raises(urllib.error.URLError):
        wr.fetch_page_text_http(loopback_server.url("guide.example.org", "/g"), timeout_sec=2)


def test_research_fetch_returns_title_and_text(monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy):
    from backend.utils import web_researcher as wr

    resolver.table["guide.example.org"] = ["127.0.0.1"]
    monkeypatch.setattr(wr, "_destination_host_blocked", lambda h: False)
    loopback_server.routes["/g"] = (200, {}, b"<html><title>Trims</title><body><p>Base and Sport</p></body></html>")
    assert wr.fetch_page_text_http(loopback_server.url("guide.example.org", "/g"), timeout_sec=2) == ("Trims", "Trims Base and Sport")


# ---------------------------------------------------------------------------
# Loop recipe URLs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "https://127.1/x",
        "https://0x7f.0.0.1/x",
        "https://0177.0.0.1/",
        "https://169.254.43518/x",
        "https://10.1/x",
        "https://1.1.1.1.1/",
        "https://01.02.03.04/",
        "https://localhost.localdomain.internal/",
    ],
)
def test_loop_recipe_url_refuses_shorthand_ip_spellings(url):
    from backend.scanner.loop import requests as rq

    assert rq.url_ok(url) is False


@pytest.mark.parametrize("url", ["https://example.com/x", "https://feed.abc.example/api/inventory?page=1"])
def test_loop_recipe_url_accepts_public_dns_names(url):
    from backend.scanner.loop import requests as rq

    assert rq.url_ok(url) is True


# ---------------------------------------------------------------------------
# Admin dealer URL inference
# ---------------------------------------------------------------------------


def test_dealer_url_infer_never_follows_a_redirect_to_a_private_host(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.dev import dealer_url_infer as infer

    monkeypatch.setattr(infer, "_host_blocked", lambda host, resolve=False: False)  # the root check passes
    resolver.table["dealer.example.org"] = ["127.0.0.1"]
    resolver.table["meta.example.net"] = ["169.254.169.254"]
    loopback_server.routes["/"] = (302, {"Location": "http://meta.example.net/internal"}, b"")
    out = infer.infer_dealer_from_url(f"http://dealer.example.org:{loopback_server.port}/")
    assert out["ok"] is False
    assert [h["path"] for h in loopback_server.seen] == ["/"]


def test_dealer_url_infer_host_rule_is_the_shared_one(resolver):
    from backend.dev import dealer_url_infer as infer

    assert infer._host_blocked("100.64.0.1")  # CGNAT: the old flag list let it through
    assert infer._host_blocked("::ffff:10.0.0.5")
    assert infer._host_blocked("localhost")
    resolver.table["gone.example.org"] = []
    assert infer._host_blocked("gone.example.org") is False  # literal rule only
    assert infer._host_blocked("gone.example.org", resolve=True)  # an unresolvable name is refused when fetching
    resolver.table["ok.example.org"] = [PUBLIC_IP]
    assert infer._host_blocked("ok.example.org", resolve=True) is False


def test_dealer_url_infer_pasted_html_needs_no_resolution(resolver):
    from backend.dev import dealer_url_infer as infer

    html = "<html><head><title>Example Motors</title></head><body>" + "x" * 400 + "</body></html>"
    out = infer.infer_dealer_from_url("https://unresolvable.example.org/", html=html)
    assert out["ok"] is True and resolver.calls == []


# ---------------------------------------------------------------------------
# Gallery image fetches (enrichment and gallery classification)
# ---------------------------------------------------------------------------


def test_gallery_image_fetch_refuses_redirects_to_cgnat_and_private_names(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.enrichment import service
    from backend.vision import claude_vision as cv

    resolver.table["img.example.org"] = ["127.0.0.1"]
    monkeypatch.setattr(service, "normalize_listing_image_url", lambda u: u)
    for target in ("http://100.64.0.1/a.jpg", "http://web.railway.internal:8080/a.jpg"):
        loopback_server.routes["/a.jpg"] = (302, {"Location": target}, b"")
        url = loopback_server.url("img.example.org", "/a.jpg")
        assert service._fetch_image_b64_optimized(url) is None
        assert cv._fetch_image_b64(url) is None
    assert service._fetch_image_b64_optimized("http://169.254.169.254/a.jpg") is None
    assert cv._fetch_image_b64("http://169.254.169.254/a.jpg") is None


def test_gallery_image_fetch_still_returns_a_real_photo(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.enrichment import service
    from backend.vision import claude_vision as cv

    resolver.table["img.example.org"] = ["127.0.0.1"]
    monkeypatch.setattr(service, "normalize_listing_image_url", lambda u: u)
    loopback_server.routes["/a.jpg"] = (200, {"Content-Type": "image/jpeg"}, _jpeg())
    url = loopback_server.url("img.example.org", "/a.jpg")
    assert service._fetch_image_b64_optimized(url)
    assert cv._fetch_image_b64(url)


def test_gallery_image_fetch_has_a_byte_cap(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.enrichment import service
    from backend.vision import claude_vision as cv

    resolver.table["img.example.org"] = ["127.0.0.1"]
    monkeypatch.setattr(service, "normalize_listing_image_url", lambda u: u)
    monkeypatch.setattr(service, "_GALLERY_IMAGE_MAX_BYTES", 1000)
    monkeypatch.setattr(cv, "_MAX_IMAGE_FETCH_BYTES", 1000)
    loopback_server.routes["/a.jpg"] = (200, {"Content-Type": "image/jpeg"}, _jpeg())
    url = loopback_server.url("img.example.org", "/a.jpg")
    assert service._fetch_image_b64_optimized(url) is None
    assert cv._fetch_image_b64(url) is None


# ---------------------------------------------------------------------------
# Pixel cap before decode
# ---------------------------------------------------------------------------


def test_open_image_capped_reads_the_header_only(monkeypatch):
    from PIL import Image

    from backend.utils.image_limits import MAX_IMAGE_PIXELS, open_image_capped

    bomb = _bomb_png()
    assert len(bomb) < 100_000 and 8000 * 8000 > MAX_IMAGE_PIXELS

    def no_decode(self, *a, **k):
        raise AssertionError("the image must not be decoded")

    with monkeypatch.context() as mp:
        mp.setattr(Image.Image, "convert", no_decode)
        mp.setattr(Image.Image, "load", no_decode)
        assert open_image_capped(bomb) is None
    assert open_image_capped(b"not an image at all") is None
    assert open_image_capped(_jpeg()).size == (900, 600)


def test_enrichment_encoder_refuses_a_pixel_bomb_and_keeps_normal_photos():
    from backend.enrichment import service

    assert service._image_to_jpeg_b64(_bomb_png()) is None
    assert service._image_to_jpeg_b64(_jpeg((1600, 1200)))


def test_sniff_image_mime():
    from backend.utils.image_limits import raw_image_b64, sniff_image_mime

    assert sniff_image_mime(_jpeg()) == "image/jpeg"
    assert sniff_image_mime(_bomb_png()) == "image/png"
    assert sniff_image_mime(b"RIFF\x00\x00\x00\x00WEBPVP8 ") == "image/webp"
    assert sniff_image_mime(b"<html>") is None and raw_image_b64(b"<html>") is None


# ---------------------------------------------------------------------------
# Sticker preview render size
# ---------------------------------------------------------------------------


def _pdf(width, height) -> bytes:
    objs = [
        "<< /Type /Catalog /Pages 2 0 R >>",
        "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {width} {height}] >>",
    ]
    out = b"%PDF-1.4\n"
    offsets = []
    for i, body in enumerate(objs, 1):
        offsets.append(len(out))
        out += f"{i} 0 obj\n{body}\nendobj\n".encode()
    xref = len(out)
    out += f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode()
    out += "".join(f"{off:010d} 00000 n \n" for off in offsets).encode()
    out += f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return out


def test_clamped_preview_dpi_rules():
    from backend.enrichment.window_sticker_service import _clamped_preview_dpi as clamp

    assert clamp(612, 792, 200) == 200  # Letter, unchanged
    assert clamp(792, 1224, 300) == 300  # tabloid at the top DPI, still under the cap
    assert clamp(2500, 2500, 200) < 200
    assert clamp(9000, 9000, 200) is None
    assert clamp(0, 792, 200) is None and clamp(float("nan"), 792, 200) is None
    assert clamp(3000, 3000, 120) == 120


def test_sticker_preview_renders_a_normal_page_unchanged(tmp_path):
    from PIL import Image

    from backend.enrichment.window_sticker_service import ensure_sticker_preview_png

    pdf = tmp_path / "window_sticker.pdf"
    pdf.write_bytes(_pdf(612, 792))
    png = ensure_sticker_preview_png(pdf, dpi=200)
    assert png is not None and Image.open(png).size == (1700, 2200)


def test_sticker_preview_does_not_render_an_enormous_page(tmp_path):
    from backend.enrichment.window_sticker_service import ensure_sticker_preview_png

    pdf = tmp_path / "window_sticker.pdf"
    pdf.write_bytes(_pdf(9000, 9000))
    assert ensure_sticker_preview_png(pdf, dpi=200) is None
    assert not list(tmp_path.glob("*.png"))


def test_sticker_preview_caps_the_bitmap_of_a_large_page(tmp_path):
    from PIL import Image

    from backend.enrichment.window_sticker_service import ensure_sticker_preview_png

    pdf = tmp_path / "window_sticker.pdf"
    pdf.write_bytes(_pdf(2500, 2500))
    png = ensure_sticker_preview_png(pdf, dpi=200)
    assert png is not None
    w, h = Image.open(png).size
    assert w * h <= 25_000_000


# ---------------------------------------------------------------------------
# Dealer photo uploads
# ---------------------------------------------------------------------------


@pytest.fixture
def upload_app(tmp_path, monkeypatch):
    from flask import Flask

    from backend.dealer import routes
    from backend.db import dealer_portal_db as ddb

    app = Flask(__name__)
    app.secret_key = "test"
    app.register_blueprint(routes.bp)
    monkeypatch.setattr(routes, "UPLOAD_ROOT", tmp_path)
    monkeypatch.setattr(routes, "_require_login", lambda: 7)
    gallery: list[str] = []
    monkeypatch.setattr(ddb, "get_vehicle", lambda uid, vid: {"id": vid, "gallery": list(gallery)})
    monkeypatch.setattr(ddb, "update_vehicle_gallery", lambda uid, vid, g: gallery.__init__(g))
    import backend.dealer.portal_sync as portal_sync

    monkeypatch.setattr(portal_sync, "sync_portal_vehicle_to_public_listings", lambda *a, **k: None)
    monkeypatch.setattr(routes, "allow_request", lambda *a, **k: True)
    return SimpleNamespace(app=app, routes=routes, root=tmp_path, gallery=gallery)


def _upload(ctx, *files):
    data = {"photos": [(io.BytesIO(body), name, mime) for body, name, mime in files]}
    with ctx.app.test_client() as c:
        return c.post("/inventory/3/upload", data=data, content_type="multipart/form-data")


def test_upload_accepts_real_images_of_the_declared_type(upload_app):
    from PIL import Image

    png = io.BytesIO()
    Image.new("RGB", (40, 30), (1, 2, 3)).save(png, format="PNG")
    _upload(upload_app, (_jpeg(), "a.jpg", "image/jpeg"), (png.getvalue(), "b.png", "image/png"))
    assert len(upload_app.gallery) == 2
    assert len([p for p in upload_app.root.rglob("*") if p.is_file()]) == 2


def test_upload_refuses_content_that_is_not_the_declared_image_type(upload_app):
    _upload(
        upload_app,
        (b"<html><script>1</script></html>" * 50, "page.png", "image/png"),
        (_jpeg(), "wrong.png", "image/png"),  # a JPEG labelled PNG
        (_bomb_png(), "bomb.png", "image/png"),
        (b"\xff\xd8\xff\xe0" + b"junk" * 100, "damaged.jpg", "image/jpeg"),
    )
    assert upload_app.gallery == []
    assert [p for p in upload_app.root.rglob("*") if p.is_file()] == []


def test_upload_size_is_checked_before_anything_is_written(upload_app, monkeypatch):
    monkeypatch.setattr(upload_app.routes, "_MAX_UPLOAD_BYTES", 1000)
    _upload(upload_app, (_jpeg(), "big.jpg", "image/jpeg"))
    assert upload_app.gallery == [] and [p for p in upload_app.root.rglob("*") if p.is_file()] == []


def test_upload_stops_at_the_per_dealer_quota(upload_app, monkeypatch):
    one = len(_jpeg())
    monkeypatch.setattr(upload_app.routes, "_DEALER_UPLOAD_QUOTA_BYTES", one * 2 + 10)
    _upload(upload_app, *[(_jpeg(), f"{i}.jpg", "image/jpeg") for i in range(4)])
    assert len(upload_app.gallery) == 2
    assert upload_app.routes._dealer_upload_bytes(7) == one * 2


def test_upload_is_rate_limited(upload_app, monkeypatch):
    monkeypatch.setattr(upload_app.routes, "allow_request", lambda *a, **k: False)
    _upload(upload_app, (_jpeg(), "a.jpg", "image/jpeg"))
    assert upload_app.gallery == []


# ---------------------------------------------------------------------------
# Recipe URL hosts are bound to the dealer's site or known hosts
# ---------------------------------------------------------------------------


def test_loop_host_rule_matches_whole_labels_only():
    from backend.scanner.loop import requests as rq

    assert rq.host_in("feed.abc.example", {"abc.example"})
    assert rq.host_in("abc.example", {"abc.example"})
    assert not rq.host_in("notabc.example", {"abc.example"})
    assert not rq.host_in("abc.example.other.test", {"abc.example"})
    assert not rq.host_in("", {"abc.example"})


def test_tick_rejects_a_proposal_whose_recipe_host_is_unrelated(tmp_path):
    from backend.tests import test_loop_tick as lt

    clone = tmp_path / "clone"
    lt._put_request(clone, kind="validate", proposal=lt.PROPOSAL)
    lt._put_proposal(clone, "none")
    ctx = {**lt.CTX, "recipe_hosts": {"abc-com": {"other.example"}}, "platform_hosts": {"cosmos.dealeron.example"}}
    io_ = lt.FakeIO()
    calls = []
    gate = io_.gate
    io_.gate = lambda d, rows: (calls.append(d), gate(d, rows))[1]
    counts, clone = lt._run(tmp_path, io=io_, ctx=ctx)
    status = lt._status(clone)
    assert status["state"] == "rejected" and status["reason_code"] == "blocked_egress"
    assert calls == []


def test_tick_runs_a_proposal_on_the_dealer_site_or_a_known_platform_host(tmp_path):
    from backend.tests import test_loop_tick as lt

    for hosts in ({"recipe_hosts": {"abc-com": {"abc.example"}}, "platform_hosts": set()},
                  {"recipe_hosts": {"abc-com": set()}, "platform_hosts": {"abc.example"}},
                  {}):  # no binding supplied: as before
        tmp = tmp_path / str(len(hosts)) / str(id(hosts))
        clone = tmp / "clone"
        lt._put_request(clone, kind="validate", proposal=lt.PROPOSAL)
        lt._put_proposal(clone, "none")
        counts, clone = lt._run(tmp, ctx={**lt.CTX, **hosts})
        assert lt._status(clone)["reason_code"] != "blocked_egress", hosts


# ---------------------------------------------------------------------------
# Replay response limits and the card regex
# ---------------------------------------------------------------------------


def test_card_regex_is_linear_on_unclosed_tags():
    from backend.parsers import html_cards

    started = time.monotonic()
    assert list(html_cards._VIN_ATTR_RE.finditer("<a " * 40000)) == []
    assert list(html_cards._VIN_ATTR_RE.finditer('<a data-vin="1HGCM82633A004352" ' * 5000)) == []
    assert time.monotonic() - started < 2.0


def test_card_regex_still_reads_cards():
    from backend.parsers import html_cards

    html = '<li class="c" data-vin="1HGCM82633A004352" data-price="21000"><a href="/v/1">x</a></li>'
    m = html_cards._VIN_ATTR_RE.search(html)
    assert m and m.group(3) == "1HGCM82633A004352" and 'data-price="21000"' in m.group(4)
    escaped = r'<div class=\"card\" data-vin=\"1HGCM82633A004352\" data-year=\"2020\">'
    assert html_cards._VIN_ATTR_RE.search(escaped)


def _recipe(url):
    from backend.scanner import recipes as rec

    return rec.EndpointRecipe(
        dealer_id="abc-com", url=url, method="GET", content_type="application/json", post_template=None,
        auth_headers={}, pagination=rec.PAGINATION_NONE,
    )


def test_recipe_replay_reads_through_the_byte_cap(
    monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy
):
    from backend.scanner import recipes as rec

    resolver.table["feed.example.org"] = ["127.0.0.1"]
    monkeypatch.setattr(rec, "_REPLAY_MAX_BYTES", 1000)
    loopback_server.routes["/small"] = (200, {"Content-Type": "application/json"}, b'{"inventory": []}')
    loopback_server.routes["/big"] = (200, {"Content-Type": "application/json"}, b'{"inventory": [' + b"1," * 5000 + b"1]}")
    assert rec._replay_request(_recipe(loopback_server.url("feed.example.org", "/small")), None, "https://abc.example")[0] == 200
    assert rec._replay_request(_recipe(loopback_server.url("feed.example.org", "/big")), None, "https://abc.example") == (rec._REPLAY_BLOCKED_STATUS, None)


def test_recipe_replay_does_not_request_a_private_address(monkeypatch):
    from backend.scanner import recipes as rec
    from backend.scanner.net import client

    plain = _FakeCurl(_CurlResp(200, body=b"{}"))
    curl = _FakeCurl(_CurlResp(200, body=b"{}"))
    monkeypatch.setattr(client, "import_curl_cffi", lambda: curl)
    monkeypatch.setattr(client, "curl_cffi_requests", lambda: curl)
    monkeypatch.setattr("requests.get", plain.get)
    assert rec._replay_request(_recipe("https://169.254.169.254/latest"), None, "https://abc.example") == (rec._REPLAY_BLOCKED_STATUS, None)
    assert plain.calls == [] and curl.calls == []
