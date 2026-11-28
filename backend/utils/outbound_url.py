"""Outbound HTTP(S) URL guards (SSRF mitigation for operator tooling).

The address rule (P3.3): a destination is allowed only when it is globally
reachable. IPv4-mapped (``::ffff:a.b.c.d``) and 6to4 (``2002:aabb:ccdd::/48``)
IPv6 addresses are unwrapped first and judged by the IPv4 address they carry, so
``::ffff:100.64.0.1`` is refused exactly like ``100.64.0.1``. The test is
``not is_global`` rather than a list of ``is_private``-style flags because
``is_private`` is False for CGNAT (100.64.0.0/10), the range Tailscale gives
every tailnet node, which the old flag list let through.

A host is judged in the form a client connects to (``normalize_host``), not as
spelled: browsers (WHATWG host parser) and ``requests`` percent-decode the host,
and browsers fold Unicode compatibility forms (UTS #46) before they look for an
IPv4 address, so ``127.0.0.%31``, ``１００.６４.０.１`` and ``100。64。0。1`` are
127.0.0.1 and 100.64.0.1 to them and to this check.

``ip_is_non_global`` is the one place the rule lives; ``safe_listing_url`` and
any later resolver helper (P16.4) call it rather than restating it.
"""

from __future__ import annotations

import ipaddress
import re
import socket
import unicodedata
from urllib.parse import unquote, urlparse

_MAX_DEV_SCANNER_URL_LEN = 2048

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address

# Special-purpose blocks (IANA registries) that are not globally reachable, listed
# so the verdict does not depend on the interpreter's patch level: before 3.12.4
# (gh-113171) ``ipaddress`` reports 192.0.0.8 and 3fff::/20 as global. The whole
# 192.0.0.0/24 is refused, including the two anycast addresses (.9, .10) newer
# Pythons call global; no listing or dealer host lives there. CGNAT is listed
# even though every supported Python already handles it, because it is the range
# this rule exists for. Every supported Python calls fec0::/10 global.
_NON_GLOBAL_NETWORKS: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...] = (
    ipaddress.ip_network("100.64.0.0/10"),  # shared address space (CGNAT, Tailscale)
    ipaddress.ip_network("192.0.0.0/24"),  # IETF protocol assignments
    ipaddress.ip_network("3fff::/20"),  # documentation (RFC 9637)
    ipaddress.ip_network("fec0::/10"),  # deprecated site-local (RFC 3879)
)

# Names that never resolve on the public internet: ``localhost`` (RFC 6761), mDNS
# ``.local`` (RFC 6762), ``.internal`` (ICANN private-use TLD; Railway private
# networking is ``*.railway.internal``) and ``.home.arpa`` (RFC 8375).
_PRIVATE_USE_NAMES = frozenset({"localhost", "local", "internal", "home.arpa"})
_PRIVATE_USE_SUFFIXES = tuple(f".{name}" for name in sorted(_PRIVATE_USE_NAMES))

# A host whose last label is all digits, or 0x-hex, is an IPv4 address to a browser
# (WHATWG URL host parsing) and to ``inet_aton``: ``127.1``, ``2130706433``,
# ``0x7f.0.0.1`` and ``0177.0.0.1`` all mean 127.0.0.1. No DNS name ends that way.
_NUMERIC_LAST_LABEL = re.compile(r"0x[0-9a-f]*|[0-9]+")

# Code points a browser refuses in a domain (WHATWG "forbidden domain code point").
# A DNS name that still holds one after ``normalize_host`` is no host a browser
# fetches, and ``inet_aton`` reads ``127.0.0.1 x`` as 127.0.0.1, so it is refused
# rather than passed on as a name. ``%`` is here because only one decoding pass is
# applied: ``%2531`` stays ``%31``.
_FORBIDDEN_IN_NAME = re.compile(r"[\x00-\x20\x7f#%/:<>?@\[\\\]^|]")

# The parts of UTS #46 mapping that can turn a non-ASCII spelling into an ASCII
# address or name, applied around NFKC (which folds fullwidth digits and letters):
# three more full stops separate labels, and these code points are dropped
# ("ignored" in the UTS #46 mapping table, Unicode 17), so ``local­host`` is
# localhost. A code point newer than the interpreter's Unicode database is refused
# instead (``destination_host_blocked``): Python 3.12 has Unicode 15.0, which does
# not know the outlined digits (U+1CCF0..U+1CCF9) Unicode 16 folds to 0-9.
_IDNA_FULL_STOPS = {"。": ".", "．": ".", "｡": "."}
_IDNA_IGNORED_RANGES = (
    (0x00AD, 0x00AD),
    (0x034F, 0x034F),
    (0x115F, 0x1160),
    (0x17B4, 0x17B5),
    (0x180B, 0x180F),
    (0x200B, 0x200B),
    (0x2060, 0x2064),
    (0x206A, 0x206F),
    (0x3164, 0x3164),
    (0xFE00, 0xFE0F),
    (0xFEFF, 0xFEFF),
    (0xFFA0, 0xFFA0),
    (0x1BCA0, 0x1BCA3),
    (0x1D173, 0x1D17A),
    (0xE0100, 0xE01EF),
)
_IDNA_MAP = str.maketrans(
    {
        **_IDNA_FULL_STOPS,
        **{chr(cp): None for lo, hi in _IDNA_IGNORED_RANGES for cp in range(lo, hi + 1)},
    }
)


def normalize_host(host: str) -> str:
    """
    The host a client connects to, for comparison: trimmed, IPv6 brackets dropped,
    percent-escapes decoded once (browsers and ``requests`` both decode them:
    ``https://127.0.0.%31/`` fetches 127.0.0.1), Unicode compatibility forms folded
    (NFKC plus ``_IDNA_MAP``), lowercased, trailing root dot dropped.

    Apply it once: a second pass would decode ``%2531`` to ``1`` where the client
    sees ``%31``. The functions below take the raw host and normalize it themselves.
    """
    h = (host or "").strip()
    if h.startswith("[") and h.endswith("]"):
        h = h[1:-1]
    h = unquote(h)
    if not h.isascii():
        h = unicodedata.normalize("NFKC", h.translate(_IDNA_MAP)).translate(_IDNA_MAP)
    return h.lower().rstrip(".")


def unwrap_embedded_ipv4(ip: IPAddress) -> IPAddress:
    """Return the IPv4 address an IPv4-mapped or 6to4 IPv6 address carries, else ``ip``."""
    if isinstance(ip, ipaddress.IPv6Address):
        inner = ip.ipv4_mapped or ip.sixtofour
        if inner is not None:
            return inner
    return ip


def ip_is_non_global(ip: IPAddress) -> bool:
    """
    True when ``ip`` must not be a destination: anything that is not globally
    reachable, after unwrapping IPv4-mapped and 6to4 addresses.

    Covers private, loopback, link-local, unspecified, CGNAT (100.64.0.0/10),
    benchmarking (198.18.0.0/15), IETF protocol assignments (192.0.0.0/24),
    documentation ranges, unique-local, deprecated site-local (fec0::/10) and
    Teredo. Multicast is added because ``is_global`` is True for it.
    ``is_reserved`` is kept from the earlier rule so the reserved IPv6 space stays
    refused (``::a.b.c.d`` IPv4-compatible and the NAT64 prefix 64:ff9b::/96 sit
    in ::/8, which ``is_global`` calls global).
    """
    ip = unwrap_embedded_ipv4(ip)
    return bool(not ip.is_global or ip.is_multicast or ip.is_reserved or any(ip in net for net in _NON_GLOBAL_NETWORKS))


def _parse_normalized_ip(h: str) -> IPAddress | None:
    try:
        return ipaddress.ip_address(h)
    except ValueError:
        pass
    if not _NUMERIC_LAST_LABEL.fullmatch(h.rsplit(".", 1)[-1]):
        return None
    try:
        return ipaddress.IPv4Address(socket.inet_aton(h))
    except OSError as exc:
        raise ValueError(f"numeric host is not an IPv4 address: {h!r}") from exc


def parse_ip_literal(host: str) -> IPAddress | None:
    """
    Parse ``host`` (after ``normalize_host``) as an IP address literal; ``None``
    when it is a DNS name.

    Accepts a bracketed IPv6 form, a ``%zone`` suffix, and the legacy IPv4
    spellings browsers still resolve (see ``_NUMERIC_LAST_LABEL``). Raises
    ``ValueError`` for a numeric-looking host that is no valid address
    (``1.2.3.4.5``); callers treat that as blocked.
    """
    return _parse_normalized_ip(normalize_host(host))


def destination_host_blocked(hostname: str) -> bool:
    """
    Literal check, no DNS, on the host as ``normalize_host`` leaves it: block
    private-use names (localhost, ``.local``, ``.internal``, ``.home.arpa``),
    numeric hosts that are no valid address, every IP literal that
    ``ip_is_non_global`` refuses, and names a browser would not fetch (a forbidden
    code point, or one this interpreter's Unicode database does not know). Any
    other DNS name passes; ``destination_host_blocked_after_dns`` resolves it.
    """
    hl = normalize_host(hostname)
    if not hl:
        return True
    if hl in _PRIVATE_USE_NAMES or hl.endswith(_PRIVATE_USE_SUFFIXES):
        return True
    try:
        ip = _parse_normalized_ip(hl)
    except ValueError:
        return True
    if ip is not None:
        return ip_is_non_global(ip)
    if _FORBIDDEN_IN_NAME.search(hl):
        return True
    return not hl.isascii() and any(unicodedata.category(c) == "Cn" for c in hl)


def destination_host_blocked_after_dns(hostname: str) -> bool:
    """
    True when the hostname is blocked literally, does not resolve, or resolves to
    any non-global address (``ip_is_non_global``). Fails closed: an unresolvable
    name, an answer with no IPv4/IPv6 address, or an address that does not parse
    is blocked. A name that fails the check and resolves privately a moment later
    is the DNS-rebinding gap, so unresolvable is never treated as safe.
    """
    if destination_host_blocked(hostname):
        return True
    h = normalize_host(hostname)
    try:
        infos = socket.getaddrinfo(h, None, type=socket.SOCK_STREAM)
    except (socket.gaierror, UnicodeError):
        return True
    checked = False
    for fam, _, _, _, sockaddr in infos:
        if fam not in (socket.AF_INET, socket.AF_INET6):
            continue
        try:
            ip = ipaddress.ip_address(sockaddr[0])
        except ValueError:
            return True
        checked = True
        if ip_is_non_global(ip):
            return True
    return not checked


def validate_dev_scanner_url(url: str) -> str | None:
    """
    Validate a dealership URL before spawning the Node scanner subprocess.

    Returns an error code string, or ``None`` when the URL is acceptable.
    """
    raw = (url or "").strip()
    if not raw:
        return "url_required"
    if len(raw) > _MAX_DEV_SCANNER_URL_LEN:
        return "url_too_long"
    low = raw.lower()
    if not low.startswith(("http://", "https://")):
        return "url_scheme"
    try:
        parsed = urlparse(raw)
    except Exception:
        return "url_invalid"
    if parsed.scheme not in ("http", "https"):
        return "url_scheme"
    host = (parsed.hostname or "").strip()
    if not host or destination_host_blocked_after_dns(host):
        return "url_host_blocked"
    if parsed.username or parsed.password:
        return "url_credentials"
    return None


# ---------------------------------------------------------------------------
# Guarded outbound requests: one address check per hop, connection pinned to it
# ---------------------------------------------------------------------------
#
# ``guarded_request`` is the shared outbound address check for fetches whose URL
# comes from data (recipe replays, listing images). Each hop - the first request
# and every redirect - is vetted by ``vet_destination``: http(s) only, no userinfo,
# the host resolved ONCE with getaddrinfo and refused when any answer is non-global
# (``ip_is_non_global``). The connection then goes to that vetted address (the
# pool is keyed by the IP; the Host header, TLS SNI and certificate check keep the
# original name), so a second DNS answer cannot move it elsewhere.
#
# Proxies: when a proxy applies to a hop (explicit ``proxies=`` or the
# environment, as ``requests`` already honours), the proxy resolves the name and
# opens the connection, so the address cannot be pinned from here. The hop is
# still vetted from this host's resolver before it is sent; the scanner's egress
# proxies sit outside the private network, so they cannot reach its private
# addresses anyway. This keeps the scanner's existing proxy routing unchanged.

_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
# Header names data-supplied request headers (recipe auth_headers) may not set: Host
# picks the virtual host, and the hop-by-hop names belong to one connection
# (RFC 9110 section 7.6.1).
FORBIDDEN_REQUEST_HEADERS = frozenset({
    "host", "connection", "keep-alive", "proxy-connection", "proxy-authorization", "proxy-authenticate",
    "te", "trailer", "transfer-encoding", "upgrade", "content-length",
})
# Never forwarded to a host other than the one the caller addressed.
_CROSS_HOST_STRIP = ("Authorization", "Cookie", "Proxy-Authorization")


class OutboundBlocked(ValueError):
    """A hop of a guarded request was refused by the outbound address check."""


def vet_destination(url: str) -> tuple[str, str]:
    """Check one hop. Returns ``(host, ip)``: the normalized host and the vetted address.

    Raises ``OutboundBlocked`` for a non-http(s) scheme, userinfo, a literally blocked
    host, a name that does not resolve, or any resolved address that is non-global.
    """
    from urllib.parse import urlsplit

    try:
        parts = urlsplit(url or "")
        _ = parts.port  # a malformed port raises here
    except ValueError as exc:
        raise OutboundBlocked("unparseable URL") from exc
    if parts.scheme not in ("http", "https"):
        raise OutboundBlocked("scheme not allowed")
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise OutboundBlocked("credentials in URL")
    raw_host = parts.hostname or ""
    if not raw_host or destination_host_blocked(raw_host):
        raise OutboundBlocked("destination host refused")
    host = normalize_host(raw_host)
    literal = _parse_normalized_ip(host)
    if literal is not None:
        return host, str(literal)
    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except (socket.gaierror, UnicodeError, OSError) as exc:
        raise OutboundBlocked("destination does not resolve") from exc
    first: str | None = None
    for fam, _, _, _, sockaddr in infos:
        if fam not in (socket.AF_INET, socket.AF_INET6):
            continue
        try:
            ip = ipaddress.ip_address(str(sockaddr[0]).split("%", 1)[0])
        except ValueError as exc:
            raise OutboundBlocked("unparseable resolved address") from exc
        if ip_is_non_global(ip):
            raise OutboundBlocked("destination resolves to a non-global address")
        # The connection goes to this one address (no fallback across answers, as a
        # plain client would do), so an IPv4 answer is preferred: every egress here
        # has IPv4, not every one has IPv6.
        if first is None or (ip.version == 4 and ":" in first):
            first = str(ip)
    if first is None:
        raise OutboundBlocked("destination has no address")
    return host, first


def _host_header(parts) -> str:
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    port = parts.port
    if port is not None and port != {"http": 80, "https": 443}.get(parts.scheme):
        host = f"{host}:{port}"
    return host


def _make_guarded_adapter():
    from requests.adapters import HTTPAdapter
    from requests.utils import select_proxy

    class _PinnedAdapter(HTTPAdapter):
        """Vets every request it sends and connects to the vetted address (see module notes)."""

        def __init__(self, *a, **kw):
            super().__init__(*a, **kw)
            self._pins: dict[str, str] = {}

        def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
            from urllib.parse import urlsplit

            host, ip = vet_destination(request.url)
            # Set on every hop, proxied or not: a redirect copies the previous hop's
            # headers, so a Host left from an earlier hop must not reach the next host.
            request.headers["Host"] = _host_header(urlsplit(request.url))
            if not select_proxy(request.url, proxies or {}):
                self._pins[host] = ip
            return super().send(request, stream=stream, timeout=timeout, verify=verify, cert=cert, proxies=proxies)

        def get_connection_with_tls_context(self, request, verify, proxies=None, cert=None):
            if select_proxy(request.url, proxies or {}):
                return super().get_connection_with_tls_context(request, verify, proxies=proxies, cert=cert)
            host_params, pool_kwargs = self.build_connection_pool_key_attributes(request, verify, cert)
            name = normalize_host(host_params["host"])
            ip = self._pins.get(name)
            if ip is None:  # send() always pins first; never connect to an unvetted name
                raise OutboundBlocked("destination was not vetted")
            if host_params["scheme"] == "https":
                pool_kwargs = {**pool_kwargs, "server_hostname": name, "assert_hostname": name}
            host_params = {**host_params, "host": ip}
            return self.poolmanager.connection_from_host(**host_params, pool_kwargs=pool_kwargs)

    return _PinnedAdapter


def _make_guarded_session(strip_headers: tuple[str, ...], max_redirects: int):
    import requests

    class _GuardedSession(requests.Session):
        def rebuild_auth(self, prepared_request, response):
            super().rebuild_auth(prepared_request, response)
            if self.should_strip_auth(response.request.url, prepared_request.url):
                for name in strip_headers:
                    prepared_request.headers.pop(name, None)

    s = _GuardedSession()
    s.max_redirects = max(0, int(max_redirects))
    adapter = _make_guarded_adapter()()
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    return s


def guarded_request(
    method: str,
    url: str,
    *,
    max_redirects: int = 5,
    strip_headers_cross_host: tuple[str, ...] | list[str] = (),
    **kwargs,
):
    """``requests.request`` behind the outbound address check, every hop vetted and pinned.

    Redirects are followed by ``requests``' own logic (same method rewrites, cookie
    handling and ``Authorization`` stripping), at most *max_redirects* of them
    (``requests.TooManyRedirects`` past that). Every hop goes through
    ``vet_destination``; a refused hop raises ``OutboundBlocked``, which is not a
    ``requests.RequestException``. On a hop to a different host, ``Authorization``,
    ``Cookie``, ``Proxy-Authorization`` and the names in *strip_headers_cross_host*
    are dropped. Other *kwargs* (headers, data, timeout, proxies, stream,
    allow_redirects, ...) pass to ``Session.request`` unchanged.
    """
    strip = tuple(dict.fromkeys((*_CROSS_HOST_STRIP, *strip_headers_cross_host)))
    session = _make_guarded_session(strip, max_redirects)
    try:
        resp = session.request(method, url, **kwargs)
    except BaseException:
        session.close()
        raise
    if not kwargs.get("stream"):
        session.close()
    return resp


def _curl_resolve_names(host: str, raw_hostname: str | None) -> list[str]:
    """Names a resolve override is set for: the vetted host and the host as the URL spells
    it (libcurl matches the spelled form, e.g. with a trailing dot), IDNA-encoded the way
    libcurl looks a non-ASCII name up."""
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


def guarded_curl_request(
    lib,
    method: str,
    url: str,
    *,
    max_redirects: int = 5,
    strip_headers_cross_host: tuple[str, ...] | list[str] = (),
    **kwargs,
):
    """One request through ``curl_cffi.requests``-like *lib*, redirects followed by hand.

    Each hop is vetted with ``vet_destination`` and sent with ``allow_redirects=False``;
    without a proxy the hop is pinned to the vetted address with libcurl's resolve
    override (``CURLOPT_RESOLVE``) when *lib* accepts ``curl_options``. Method rewrites
    follow ``requests`` (303 to GET; 301/302 turn POST into GET; the body is dropped
    with the method change). On a hop to another host the same headers as
    ``guarded_request`` are dropped. More than *max_redirects* hops raises
    ``OutboundBlocked``.
    """
    import inspect
    from urllib.parse import urljoin, urlsplit

    strip = {n.lower() for n in (*_CROSS_HOST_STRIP, *strip_headers_cross_host)}
    headers = dict(kwargs.pop("headers", None) or {})
    kwargs.pop("allow_redirects", None)
    proxied = bool(kwargs.get("proxies") or kwargs.get("proxy"))
    try:
        accepts_curl_options = "curl_options" in inspect.signature(lib.request).parameters
    except (TypeError, ValueError, AttributeError):
        accepts_curl_options = False
    origin_host = normalize_host(urlsplit(url).hostname or "")
    cur, meth = url, (method or "GET").upper()
    jar: dict[str, dict] = {}
    for _ in range(max(0, int(max_redirects)) + 1):
        host, ip = vet_destination(cur)
        hop_kwargs = dict(kwargs)
        if not proxied and accepts_curl_options and _parse_normalized_ip(host) is None:
            # An IP literal needs no pin (libcurl connects to it as written).
            parts = urlsplit(cur)
            port = parts.port or (443 if parts.scheme == "https" else 80)
            from curl_cffi import CurlOpt

            addr = f"[{ip}]" if ":" in ip else ip
            opts = dict(hop_kwargs.get("curl_options") or {})
            opts[CurlOpt.RESOLVE] = [f"{name}:{port}:{addr}" for name in _curl_resolve_names(host, parts.hostname)]
            hop_kwargs["curl_options"] = opts
        if host != origin_host:
            headers = {k: v for k, v in headers.items() if k.lower() not in strip}
        if jar.get(host):
            hop_kwargs["cookies"] = {**dict(hop_kwargs.get("cookies") or {}), **jar[host]}
        resp = lib.request(meth, cur, headers=headers, allow_redirects=False, **hop_kwargs)
        loc = (getattr(resp, "headers", None) or {}).get("location") if resp.status_code in _REDIRECT_STATUSES else None
        if not loc:
            return resp
        nxt = urljoin(cur, loc)
        try:  # cookies a hop sets go back to that host only (libcurl's own redirect did the same)
            got = dict(getattr(resp, "cookies", None) or {})
        except (TypeError, ValueError):
            got = {}
        if got:
            jar.setdefault(host, {}).update(got)
        if (resp.status_code == 303 and meth != "HEAD") or (resp.status_code in (301, 302) and meth == "POST"):
            meth = "GET"
            kwargs.pop("data", None)
            kwargs.pop("json", None)
            headers = {k: v for k, v in headers.items() if k.lower() not in ("content-type", "content-length")}
        try:
            resp.close()
        except Exception:  # noqa: BLE001 - a fake or already-closed response
            pass
        cur = nxt
    raise OutboundBlocked("too many redirects")
