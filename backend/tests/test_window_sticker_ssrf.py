"""SEC-A-002 / SEC-A-018 / B-066: dealer-supplied sticker URL fetch guard."""

import pytest

from backend.scanner.post_scan import window_sticker as ws
from backend.tests import loopback_http as _loopback

# The helper's fixtures, bound here by assignment so pytest finds them in this module.
allow_loopback = _loopback.allow_loopback
loopback_server = _loopback.loopback_server
no_env_proxy = _loopback.no_env_proxy
resolver = _loopback.resolver

VIN = "W1K6G7GB6NA126084"


def test_ipacket_pattern_must_cover_whole_url():
    assert ws.is_listing_sticker_url(f"https://djapi.autoipacket.com/v2/sticker-puller/download/{VIN}?token=a.b")
    # Pattern smuggled into the query of another host (old .search() accepted it).
    evil = f"http://127.0.0.1:8080/x?u=https://autoipacket.com/v2/sticker-puller/download/{VIN}"
    assert not ws.is_listing_sticker_url(evil)
    assert not ws.is_listing_sticker_url(f"http://169.254.169.254/#https://autoipacket.com/v2/sticker-puller/download/{VIN}")


def test_ipacket_host_is_exact_not_suffix():
    assert ws._is_trusted_ipacket_host("djapi.autoipacket.com")
    assert not ws._is_trusted_ipacket_host("evil.autoipacket.com")
    assert not ws._is_trusted_ipacket_host("autoipacket.com.evil.test")


@pytest.mark.parametrize("host", ["dealer.localhost", "inventory.internal", "cdn.127.0.0.1", "dealer.local"])
def test_dealer_hint_hosts_resolving_private_are_not_fetched(monkeypatch, host, no_env_proxy):
    def boom(*a, **k):
        raise AssertionError("no request may be sent")

    # The address check runs in the connection adapter; nothing may reach the pool.
    monkeypatch.setattr("urllib3.connectionpool.HTTPConnectionPool.urlopen", boom)
    with pytest.raises(ValueError):
        ws.fetch_listing_sticker(f"http://{host}/window-sticker/{VIN}.pdf", VIN)


PUBLIC_IP = "93.184.215.14"
NAME = "dealer-cdn.example.com"


def _sticker_url(server, path=None):
    return server.url(NAME, path or f"/window-sticker/{VIN}.pdf")


def test_redirect_to_internal_host_is_refused(loopback_server, resolver, allow_loopback, no_env_proxy):
    """A hop to a private address is refused before anything is sent to it."""
    resolver.table[NAME] = ["127.0.0.1"]
    resolver.table["metadata.example.net"] = ["169.254.169.254"]
    loopback_server.routes[f"/window-sticker/{VIN}.pdf"] = (
        302, {"Location": "http://metadata.example.net/latest/meta-data"}, b"",
    )
    with pytest.raises(ValueError):
        ws.fetch_listing_sticker(_sticker_url(loopback_server), VIN)
    assert [h["path"] for h in loopback_server.seen] == [f"/window-sticker/{VIN}.pdf"]


def test_public_redirect_followed_by_hand(loopback_server, resolver, allow_loopback, no_env_proxy):
    resolver.table[NAME] = ["127.0.0.1"]
    loopback_server.routes[f"/window-sticker/{VIN}.pdf"] = (301, {"Location": "/final.pdf"}, b"")
    loopback_server.routes["/final.pdf"] = (200, {"Content-Type": "text/plain"}, b"hello")
    out = ws.fetch_listing_sticker(_sticker_url(loopback_server), VIN)
    assert [h["path"] for h in loopback_server.seen] == [f"/window-sticker/{VIN}.pdf", "/final.pdf"]
    assert out["content"] == b"hello"


def test_body_byte_cap(monkeypatch, loopback_server, resolver, allow_loopback, no_env_proxy):
    resolver.table[NAME] = ["127.0.0.1"]
    monkeypatch.setattr(ws, "_STICKER_MAX_BYTES", 100)
    loopback_server.routes[f"/window-sticker/{VIN}.pdf"] = (200, {}, b"a" * 500)
    with pytest.raises(ValueError):
        ws.fetch_listing_sticker(_sticker_url(loopback_server), VIN)


def test_vin_in_url_fallback_requires_vin_shape():
    # 32-hex content hash contains a 17-char run that is not a VIN.
    assert ws._vin_token_in_url("https://dealer-cdn.example.com/window-sticker/0123456789abcdef0123456789abcdef.pdf") is None
    assert ws._vin_token_in_url(f"https://dealer-cdn.example.com/s/{VIN}.pdf") == VIN
