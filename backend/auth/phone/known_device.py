"""Recognised devices for phone sign-in, kept in the browser (no database row).

When a code is approved from a request that carried a valid device cookie (``sc_dev``), the answer
sets ``sc_kd``: up to :data:`MAX_TAGS` tags, newest first. Each tag is the first 16 bytes of
``HMAC(pepper, "known_device:" + phone_hash + ":" + device_hash)`` (``numbers.hash_value``), base64url.
The cookie holds no number and no plain number hash. A tag cannot be made without the pepper, and a
tag copied to another browser does not match there because it is bound to that browser's device hash.

The send limits use it only to keep a number's own devices outside the all-sources daily ceiling;
the per-number limits for that device (2 in 15 minutes, 3 a day) still apply.
"""

from __future__ import annotations

import base64
import hmac
import re

from backend.auth.phone import numbers

COOKIE_NAME = "sc_kd"
COOKIE_MAX_AGE_SECONDS = 400 * 24 * 60 * 60  # the device cookie's lifetime
MAX_TAGS = 5
_TAG_BYTES = 16
_TAG_RE = re.compile(r"^[A-Za-z0-9_-]{22}$")
_MAX_COOKIE_LEN = (22 + 1) * MAX_TAGS


def tag_for(phone_hash: str, device_hash: str) -> str:
    digest = bytes.fromhex(numbers.hash_value("known_device", phone_hash + ":" + device_hash))[:_TAG_BYTES]
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def parse(raw: str | None) -> tuple[str, ...]:
    """The well-formed tags of a cookie value (at most :data:`MAX_TAGS`); anything else is dropped."""
    if not raw or len(raw) > _MAX_COOKIE_LEN:
        return ()
    return tuple(t for t in raw.split(".") if _TAG_RE.fullmatch(t))[:MAX_TAGS]


def matches(tags, phone_hash: str, device_hash: str | None) -> bool:
    """True when one of ``tags`` is the tag of (this number, this device)."""
    if device_hash is None or not tags:
        return False
    want = tag_for(phone_hash, device_hash).encode("ascii")
    found = False
    for t in tags:
        found |= hmac.compare_digest(t.encode("ascii"), want)
    return found


def updated(tags, phone_hash: str, device_hash: str) -> str:
    """The cookie value with this (number, device) tag first, at most :data:`MAX_TAGS`."""
    new = tag_for(phone_hash, device_hash)
    rest = [t for t in tags if t != new]
    return ".".join([new, *rest][:MAX_TAGS])
