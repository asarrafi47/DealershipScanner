"""Guarded outbound GET for URLs that come from data (listing pages, images, PDFs).

``outbound_url`` holds the address rule (``ip_is_non_global``) and the literal host
checks. This module applies them to a real fetch, for callers whose URL was supplied
by a dealer feed, a scraped page or a search result:

* every hop (the first request and each redirect, followed here) is vetted: http(s)
  only, no userinfo, the host resolved once, and refused when any answer is non-global;
* the connection goes to that vetted address (the pool is keyed by the IP; the Host
  header, TLS SNI and the certificate check keep the name), so a second DNS answer
  cannot move it;
* the body is read through a byte cap (decoded bytes, so a compressed body cannot
  expand past it) and a wall-clock deadline.

Proxies: when a proxy applies to a hop (explicit ``proxies=`` or the environment, as
``requests`` already honours), the proxy resolves the name and opens the connection,
so the address cannot be pinned from here. The hop is still vetted from this host's
resolver before it is sent.

``check_first_hop`` is the lighter check used where the client follows redirects
itself (the scanner's shared HTTP layer): it looks at the first URL only.
"""

from __future__ import annotations

import socket
import threading
import time
from typing import Any
from urllib.parse import urljoin, urlsplit

import requests

from backend.utils.outbound_url import (
    destination_host_blocked,
    ip_is_non_global,
    normalize_host,
    parse_ip_literal,
)

_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_CHUNK_BYTES = 65536
# Dropped when a redirect leaves the host the caller addressed.
_CROSS_HOST_STRIP = ("authorization", "cookie", "proxy-authorization")

DEFAULT_MAX_BYTES = 8 * 1024 * 1024
DEFAULT_MAX_REDIRECTS = 5
DEFAULT_DEADLINE_S = 60.0


class FetchBlocked(requests.exceptions.RequestException, ValueError):
    """A hop was refused by the address check, or the body broke a size or time limit.

    A ``RequestException`` so callers that already treat a failed ``requests`` call as
    "no page" treat a refused one the same way; also a ``ValueError``."""


class FetchTooLarge(FetchBlocked):
    """The body is larger than the caller's byte cap."""


class FetchUnresolved(FetchBlocked):
    """The host name has no address."""


# ---------------------------------------------------------------------------
# Address vetting
# ---------------------------------------------------------------------------

_VET_CACHE: dict[str, tuple[float, str]] = {}
_VET_CACHE_LOCK = threading.Lock()
_VET_CACHE_MAX = 4096


def clear_vet_cache() -> None:
    with _VET_CACHE_LOCK:
        _VET_CACHE.clear()


def _resolve_global(host: str) -> str:
    """The one address a connection to *host* may use; raises ``FetchBlocked`` when
    the name does not resolve or any answer is not globally reachable."""
    import ipaddress

    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except (socket.gaierror, UnicodeError, OSError) as exc:
        raise FetchUnresolved("destination does not resolve") from exc
    first: str | None = None
    for fam, _, _, _, sockaddr in infos:
        if fam not in (socket.AF_INET, socket.AF_INET6):
            continue
        try:
            ip = ipaddress.ip_address(str(sockaddr[0]).split("%", 1)[0])
        except ValueError as exc:
            raise FetchBlocked("unparseable resolved address") from exc
        if ip_is_non_global(ip):
            raise FetchBlocked("destination resolves to a non-global address")
        # The connection goes to this one address (no fallback across answers, as a
        # plain client would do), so an IPv4 answer is preferred: every egress here
        # has IPv4, not every one has IPv6.
        if first is None or (ip.version == 4 and ":" in first):
            first = str(ip)
    if first is None:
        raise FetchBlocked("destination has no address")
    return first


def vet_destination(url: str, *, cache_ttl_s: float = 0.0) -> tuple[str, str]:
    """Check one hop. Returns ``(host, ip)``: the normalized host and the vetted address.

    Raises ``FetchBlocked`` for a non-http(s) scheme, userinfo, a literally blocked
    host, a name that does not resolve, or any resolved address that is non-global.
    *cache_ttl_s* > 0 reuses a vetted answer for that many seconds (callers on a hot
    path); the connection is still pinned to the address that was vetted.
    """
    try:
        parts = urlsplit(url or "")
        _ = parts.port  # a malformed port raises here
    except ValueError as exc:
        raise FetchBlocked("unparseable URL") from exc
    if parts.scheme not in ("http", "https"):
        raise FetchBlocked("scheme not allowed")
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise FetchBlocked("credentials in URL")
    raw_host = parts.hostname or ""
    if not raw_host or destination_host_blocked(raw_host):
        raise FetchBlocked("destination host refused")
    host = normalize_host(raw_host)
    literal = parse_ip_literal(raw_host)
    if literal is not None:
        return host, str(literal)
    if cache_ttl_s > 0:
        now = time.monotonic()
        with _VET_CACHE_LOCK:
            hit = _VET_CACHE.get(host)
        if hit is not None and hit[0] > now:
            return host, hit[1]
    ip = _resolve_global(host)
    if cache_ttl_s > 0:
        with _VET_CACHE_LOCK:
            if len(_VET_CACHE) >= _VET_CACHE_MAX:
                _VET_CACHE.clear()
            _VET_CACHE[host] = (time.monotonic() + cache_ttl_s, ip)
    return host, ip


def check_first_hop(url: str, *, cache_ttl_s: float = 600.0) -> None:
    """Refuse a URL that is not http(s), or whose host is, or resolves to, a non-global address.

    For a client that follows redirects and resolves names itself, so nothing is
    pinned and only the first URL is judged. A name that does not resolve passes: the
    client's own lookup fails the same way, and a lookup that fails here proves nothing
    about where it would connect. Raises ``FetchBlocked``.
    """
    try:
        vet_destination(url, cache_ttl_s=cache_ttl_s)
    except FetchUnresolved:
        return


# ---------------------------------------------------------------------------
# Bounded body read
# ---------------------------------------------------------------------------


def read_capped(resp: Any, max_bytes: int, *, deadline: float | None = None, truncate: bool = False) -> bytes:
    """Read the body of a streamed response (``requests`` or ``curl_cffi``) up to *max_bytes*
    decoded bytes, store it as the response content and close the response.

    Past the cap the body is cut at *max_bytes* and ``resp.truncated`` is set when
    *truncate* is true; otherwise ``FetchTooLarge`` is raised. A *deadline* (a
    ``time.monotonic()`` value) that passes mid-read raises ``FetchBlocked``. An object
    without ``iter_content`` holds no stream and is left as it is.
    """
    if getattr(resp, "iter_content", None) is None:
        return b""
    headers = getattr(resp, "headers", None) or {}
    declared = headers.get("content-length") if hasattr(headers, "get") else None
    if not truncate and declared and str(declared).isdigit() and int(declared) > max_bytes:
        _close(resp)
        raise FetchTooLarge("body larger than the cap")
    buf = bytearray()
    over = False
    try:
        for chunk in _iter_chunks(resp):
            if not chunk:
                continue
            buf.extend(chunk)
            if len(buf) > max_bytes:
                over = True
                break
            if deadline is not None and time.monotonic() > deadline:
                raise FetchBlocked("read deadline exceeded")
    finally:
        _close(resp)
    if over:
        if not truncate:
            raise FetchTooLarge("body larger than the cap")
        del buf[max_bytes:]
        try:
            resp.truncated = True
        except AttributeError:
            pass
    data = bytes(buf)
    _set_content(resp, data)
    return data


def _iter_requests_chunks(resp: Any):
    """Decoded body chunks of a streamed ``requests`` response, each as soon as some bytes
    arrive (``read1``), so a body that drips cannot hold one read open past the deadline
    check in ``read_capped``. Errors are mapped the way ``Response.iter_content`` maps them."""
    from urllib3.exceptions import DecodeError, ProtocolError, ReadTimeoutError
    from urllib3.exceptions import SSLError as Urllib3SSLError

    raw = resp.raw
    try:
        while True:
            chunk = raw.read1(_CHUNK_BYTES, decode_content=True)
            if not chunk:
                return
            yield chunk
    except ProtocolError as exc:
        raise requests.exceptions.ChunkedEncodingError(exc) from exc
    except DecodeError as exc:
        raise requests.exceptions.ContentDecodingError(exc) from exc
    except ReadTimeoutError as exc:
        raise requests.exceptions.ConnectionError(exc) from exc
    except Urllib3SSLError as exc:
        raise requests.exceptions.SSLError(exc) from exc


def _iter_chunks(resp: Any):
    if hasattr(resp, "raw"):  # requests
        if hasattr(resp.raw, "read1"):
            return _iter_requests_chunks(resp)
        return resp.iter_content(_CHUNK_BYTES)
    try:  # curl_cffi ignores a chunk size (and warns about it)
        return resp.iter_content()
    except TypeError:
        return resp.iter_content(_CHUNK_BYTES)


def _close(resp: Any) -> None:
    try:
        resp.close()
    except Exception:  # noqa: BLE001 - a fake or already-closed response
        pass


def _set_content(resp: Any, data: bytes) -> None:
    if hasattr(resp, "_content"):  # requests.Response
        resp._content = data
        resp._content_consumed = True
    else:  # curl_cffi.requests.Response
        resp.content = data


# ---------------------------------------------------------------------------
# requests: pinned connection, redirects followed here
# ---------------------------------------------------------------------------


def _host_header(parts) -> str:
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    port = parts.port
    if port is not None and port != {"http": 80, "https": 443}.get(parts.scheme):
        host = f"{host}:{port}"
    return host


def _pin_names(host: str) -> list[str]:
    names = [host]
    if not host.isascii():
        try:
            names.append(host.encode("idna").decode("ascii"))
        except UnicodeError:
            pass
    return names


def _make_pinned_adapter():
    from requests.adapters import HTTPAdapter
    from requests.utils import select_proxy

    class _PinnedAdapter(HTTPAdapter):
        """Vets every request it sends and connects to the vetted address."""

        def __init__(self, *a, cache_ttl_s: float = 0.0, **kw):
            super().__init__(*a, **kw)
            self._pins: dict[str, str] = {}
            self._cache_ttl_s = cache_ttl_s

        def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
            host, ip = vet_destination(request.url, cache_ttl_s=self._cache_ttl_s)
            # Set on every hop: a redirect copies the previous hop's headers, so a Host
            # left from an earlier hop must not reach the next host.
            request.headers["Host"] = _host_header(urlsplit(request.url))
            if not select_proxy(request.url, proxies or {}):
                for name in _pin_names(host):
                    self._pins[name] = ip
            return super().send(request, stream=stream, timeout=timeout, verify=verify, cert=cert, proxies=proxies)

        def get_connection_with_tls_context(self, request, verify, proxies=None, cert=None):
            if select_proxy(request.url, proxies or {}):
                return super().get_connection_with_tls_context(request, verify, proxies=proxies, cert=cert)
            host_params, pool_kwargs = self.build_connection_pool_key_attributes(request, verify, cert)
            name = normalize_host(host_params["host"])
            ip = self._pins.get(name)
            if ip is None:  # send() always pins first; never connect to an unvetted name
                raise FetchBlocked("destination was not vetted")
            if host_params["scheme"] == "https":
                pool_kwargs = {**pool_kwargs, "server_hostname": name, "assert_hostname": name}
            host_params = {**host_params, "host": ip}
            return self.poolmanager.connection_from_host(**host_params, pool_kwargs=pool_kwargs)

    return _PinnedAdapter


def _drop_redirect_body(resp: Any, *_a: Any, **_kw: Any) -> Any:
    """Response hook: a redirect's body is never wanted. ``Session.send`` reads the whole body
    of a redirect (to free the socket) before this module can apply a cap, so a hostile hop
    could stream an endless body there. Closing the connection first and marking the content
    consumed makes that read return at once."""
    if resp.status_code in _REDIRECT_STATUSES and resp.headers.get("location"):
        _close(resp)
        resp._content = b""
        resp._content_consumed = True
    return resp


def _new_session(cache_ttl_s: float = 0.0):
    import requests

    session = requests.Session()
    session.hooks["response"].append(_drop_redirect_body)
    adapter = _make_pinned_adapter()(cache_ttl_s=cache_ttl_s)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def guarded_get(
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float | tuple[float, float] = 20.0,
    max_bytes: int = DEFAULT_MAX_BYTES,
    max_redirects: int = DEFAULT_MAX_REDIRECTS,
    deadline_s: float | None = DEFAULT_DEADLINE_S,
    truncate: bool = False,
    cache_ttl_s: float = 0.0,
    **kwargs: Any,
):
    """``requests.get`` behind the address check: every hop vetted and pinned, redirects
    followed here (at most *max_redirects*), the body read through *max_bytes* and a
    total *deadline_s*. Returns the ``requests.Response`` with its content filled;
    the caller keeps the usual ``raise_for_status()``.

    Raises ``FetchBlocked`` for a refused hop, too many redirects or a missed deadline,
    ``FetchTooLarge`` (a ``FetchBlocked``) for a body over the cap unless *truncate* is
    set; ``requests`` exceptions pass through. Other *kwargs* go to ``Session.get``.
    """
    deadline = None if deadline_s is None else time.monotonic() + max(0.0, float(deadline_s))
    base_headers = dict(headers or {})
    origin = normalize_host(urlsplit(url).hostname or "")
    session = _new_session(cache_ttl_s)
    try:
        cur = url
        for _ in range(max(0, int(max_redirects)) + 1):
            if deadline is not None and time.monotonic() > deadline:
                raise FetchBlocked("deadline exceeded")
            hop_headers = base_headers
            if normalize_host(urlsplit(cur).hostname or "") != origin:
                hop_headers = {k: v for k, v in base_headers.items() if k.lower() not in _CROSS_HOST_STRIP}
            resp = session.get(cur, headers=hop_headers, timeout=timeout, stream=True, allow_redirects=False, **kwargs)
            location = resp.headers.get("location") if resp.status_code in _REDIRECT_STATUSES else None
            if not location:
                read_capped(resp, max_bytes, deadline=deadline, truncate=truncate)
                return resp
            _close(resp)
            cur = urljoin(cur, location)
        raise FetchBlocked("too many redirects")
    finally:
        session.close()


# ---------------------------------------------------------------------------
# curl_cffi: redirects followed here, connection pinned with a resolve override
# ---------------------------------------------------------------------------


def _curl_resolve_names(host: str, raw_hostname: str | None) -> list[str]:
    """Names a resolve override is set for: the vetted host and the host as the URL spells
    it, IDNA-encoded the way libcurl looks a non-ASCII name up."""
    out: list[str] = []
    for name in (host, (raw_hostname or "").lower()):
        if not name:
            continue
        if not name.isascii():
            try:
                name = name.encode("idna").decode("ascii")
            except UnicodeError:
                continue
        if name not in out:
            out.append(name)
    return out


def _accepts_curl_options(lib: Any) -> bool:
    import inspect

    for attr in ("request", "get"):
        fn = getattr(lib, attr, None)
        if fn is None:
            continue
        try:
            if "curl_options" in inspect.signature(fn).parameters:
                return True
        except (TypeError, ValueError):
            continue
    return False


def guarded_curl_get(
    lib: Any,
    url: str,
    *,
    max_bytes: int = DEFAULT_MAX_BYTES,
    max_redirects: int = DEFAULT_MAX_REDIRECTS,
    deadline_s: float | None = DEFAULT_DEADLINE_S,
    truncate: bool = True,
    cache_ttl_s: float = 0.0,
    **kwargs: Any,
):
    """One GET through ``curl_cffi.requests``-like *lib*, redirects followed here.

    Each hop is vetted with ``vet_destination`` and sent with ``allow_redirects=False``;
    without a proxy the hop is pinned to the vetted address with libcurl's resolve
    override when *lib* accepts ``curl_options``. The body is streamed through
    *max_bytes* (cut at the cap when *truncate*, ``FetchTooLarge`` otherwise) and a total
    *deadline_s*. Cookies a hop sets go back to that host only, as libcurl's own
    redirect handling did; ``Authorization`` and ``Cookie`` headers are dropped on a hop
    to another host. More than *max_redirects* hops raises ``FetchBlocked``.
    """
    deadline = None if deadline_s is None else time.monotonic() + max(0.0, float(deadline_s))
    headers = dict(kwargs.pop("headers", None) or {})
    kwargs.pop("allow_redirects", None)
    kwargs.pop("stream", None)
    proxied = bool(kwargs.get("proxies") or kwargs.get("proxy"))
    pin = not proxied and _accepts_curl_options(lib)
    origin_host = normalize_host(urlsplit(url).hostname or "")
    jar: dict[str, dict] = {}
    cur = url
    for _ in range(max(0, int(max_redirects)) + 1):
        if deadline is not None and time.monotonic() > deadline:
            raise FetchBlocked("deadline exceeded")
        host, ip = vet_destination(cur, cache_ttl_s=cache_ttl_s)
        hop_kwargs = dict(kwargs)
        if pin and parse_ip_literal(host) is None:  # an IP literal needs no pin
            parts = urlsplit(cur)
            port = parts.port or (443 if parts.scheme == "https" else 80)
            from curl_cffi import CurlOpt

            addr = f"[{ip}]" if ":" in ip else ip
            opts = dict(hop_kwargs.get("curl_options") or {})
            opts[CurlOpt.RESOLVE] = [f"{name}:{port}:{addr}" for name in _curl_resolve_names(host, parts.hostname)]
            hop_kwargs["curl_options"] = opts
        if host != origin_host:
            headers = {k: v for k, v in headers.items() if k.lower() not in _CROSS_HOST_STRIP}
        if jar.get(host):
            hop_kwargs["cookies"] = {**dict(hop_kwargs.get("cookies") or {}), **jar[host]}
        resp = lib.get(cur, headers=headers, allow_redirects=False, stream=True, **hop_kwargs)
        loc = None
        if resp.status_code in _REDIRECT_STATUSES:
            loc = (getattr(resp, "headers", None) or {}).get("location")
        if not loc:
            read_capped(resp, max_bytes, deadline=deadline, truncate=truncate)
            return resp
        try:  # cookies a hop sets go back to that host only
            got = dict(getattr(resp, "cookies", None) or {})
        except (TypeError, ValueError):
            got = {}
        if got:
            jar.setdefault(host, {}).update(got)
        _close(resp)
        cur = urljoin(cur, loc)
    raise FetchBlocked("too many redirects")


class GuardedCurl:
    """``curl_cffi.requests`` seen through ``guarded_curl_get``: same ``get`` call shape,
    so the scanner's impersonation rotation can use it in place of the module."""

    def __init__(self, lib: Any, **limits: Any):
        self._lib = lib
        self._limits = limits

    def get(self, url: str, **kwargs: Any) -> Any:
        return guarded_curl_get(self._lib, url, **self._limits, **kwargs)
