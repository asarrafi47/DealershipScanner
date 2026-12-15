"""Connector bearer tokens: ``CONNECTOR_TOKENS=label:sha256hex,label2:sha256hex``.

Only hashes sit in the variable; the owner keeps the tokens (``scripts/connector_token.py`` makes one). The
variable is read on every call, never at import, so a test (or a redeploy) changes it without a reload.
Anything that is not ``label:64 lowercase hex`` is ignored, and no valid entry means the connector is off.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import re

_ENTRY = re.compile(r"^([a-z0-9_-]{1,32}):([0-9a-f]{64})$")
_MAX_TOKEN_CHARS = 512
_OFF_VALUES = ("0", "false", "no", "off")


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def entries() -> list[tuple[str, str]]:
    """The valid ``(label, sha256hex)`` pairs of ``CONNECTOR_TOKENS``."""
    out: list[tuple[str, str]] = []
    for piece in (os.environ.get("CONNECTOR_TOKENS") or "").split(","):
        m = _ENTRY.match(piece.strip())
        if m:
            out.append((m.group(1), m.group(2)))
    return out


def enabled() -> bool:
    """True only when at least one valid token entry is set and ``CONNECTOR_ENABLED`` is not off."""
    if (os.environ.get("CONNECTOR_ENABLED") or "").strip().lower() in _OFF_VALUES:
        return False
    return bool(entries())


def bearer_token(header_value: str | None) -> str:
    """The token in ``Authorization: Bearer <token>``, or ``""``."""
    value = (header_value or "").strip()
    if len(value) < 8 or value[:7].lower() != "bearer " or len(value) > _MAX_TOKEN_CHARS + 7:
        return ""
    return value[7:].strip()


def authenticate(header_value: str | None) -> str | None:
    """The label of the token presented in an Authorization header, or None.

    The presented token is hashed and compared against every configured entry with
    ``hmac.compare_digest`` and no early exit, so timing does not tell which entry matched."""
    token = bearer_token(header_value)
    if not token:
        return None
    digest = hash_token(token)
    found: str | None = None
    for label, expected in entries():
        if hmac.compare_digest(digest, expected) and found is None:
            found = label
    return found
