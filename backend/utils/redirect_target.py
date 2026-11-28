"""Redirect target validation for post-login ``next=`` values.

One shared check for every place that redirects to a caller-supplied path. The value
that is checked is the value that is returned: it must be a same-origin absolute path
(no scheme, no netloc), carry no ASCII control character, whitespace or backslash
(browsers and ``urlparse`` drop or rewrite those, so the parsed form could differ from
the raw string), and its normalised path must sit under the given prefix.
"""

from __future__ import annotations

import posixpath
from urllib.parse import urlsplit

__all__ = ["request_next_path", "safe_local_redirect_path"]

_PATH_SAFE = "/:@!$&'()*+,;=-._~"


def request_next_path(path: str, query_string: bytes | str = b"") -> str:
    """Build a ``next=`` value from a (decoded) request path, percent-encoding the path
    so that spaces and other characters survive :func:`safe_local_redirect_path`."""
    from urllib.parse import quote

    out = quote(path or "/", safe=_PATH_SAFE)
    qs = query_string.decode("latin-1") if isinstance(query_string, bytes) else (query_string or "")
    return f"{out}?{qs}" if qs else out


def _has_unsafe_char(raw: str) -> bool:
    for ch in raw:
        o = ord(ch)
        if o < 0x20 or o == 0x7F or ch == "\\" or ch.isspace():
            return True
    return False


def safe_local_redirect_path(next_url: str | None, *, prefix: str) -> str | None:
    """Return ``next_url`` when it is a same-origin path under ``prefix``, else ``None``.

    ``prefix`` is a path such as ``"/dev"``: ``/dev`` and ``/dev/...`` pass, ``/devx``
    does not. Pass ``prefix="/"`` to allow any same-origin path.
    """
    raw = (next_url or "").strip()
    if not raw or not raw.startswith("/") or raw.startswith("//"):
        return None
    if _has_unsafe_char(raw):
        return None
    try:
        parts = urlsplit(raw)
    except ValueError:
        return None
    if parts.scheme or parts.netloc:
        return None
    path = parts.path or "/"
    if not path.startswith("/") or path.startswith("//"):
        return None
    norm = posixpath.normpath(path)
    if norm.startswith("//"):
        return None
    base = "/" + prefix.strip("/")
    if base != "/" and norm != base and not norm.startswith(base + "/"):
        return None
    return raw
