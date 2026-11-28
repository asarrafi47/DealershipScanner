"""Recognised devices for phone sign-in, kept in the browser (no database row).

When a code is approved from a request that carried a valid device cookie (``sc_dev``), the answer
sets ``sc_kd``: up to :data:`MAX_TAGS` tags, newest first. Each tag is its issue month (``YYMM``,
UTC) followed by the first 16 bytes of
``HMAC(pepper, "known_device:" + phone_hash + ":" + device_hash + ":" + YYMM)`` (``numbers.hash_value``),
base64url. A tag counts for ``AUTH_PHONE_KNOWN_DEVICE_DAYS`` (default 90) after its issue month.
The cookie holds no number and no plain number hash. A tag cannot be made without the pepper, and a
tag copied to another browser does not match there because it is bound to that browser's device hash.

The send limits use it only to keep a number's own devices outside the all-sources daily ceiling;
the per-number limits for that device (2 in 15 minutes, 3 a day) still apply.
"""

from __future__ import annotations

import base64
import hmac
import re
from datetime import datetime, timedelta, timezone

from backend.auth.phone import config as phone_config
from backend.auth.phone import numbers

COOKIE_NAME = "sc_kd"
MAX_TAGS = 5
DEFAULT_DAYS = 90
_TAG_BYTES = 16
_TAG_RE = re.compile(r"^[0-9]{4}[A-Za-z0-9_-]{22}$")
_MAX_COOKIE_LEN = (26 + 1) * MAX_TAGS


def known_device_days() -> int:
    return phone_config._int("AUTH_PHONE_KNOWN_DEVICE_DAYS", DEFAULT_DAYS, minimum=1)


def cookie_max_age_seconds() -> int:
    # The whole issue month plus the window: the tag itself decides when it stops counting.
    return (known_device_days() + 31) * 24 * 60 * 60


def _now(now: datetime | None) -> datetime:
    return (now or datetime.now(timezone.utc)).astimezone(timezone.utc)


def _yymm(at: datetime) -> str:
    return f"{at.year % 100:02d}{at.month:02d}"


def _tag(phone_hash: str, device_hash: str, yymm: str) -> str:
    raw = numbers.hash_value("known_device", phone_hash + ":" + device_hash + ":" + yymm)
    digest = bytes.fromhex(raw)[:_TAG_BYTES]
    return yymm + base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def tag_for(phone_hash: str, device_hash: str, now: datetime | None = None) -> str:
    """The tag issued now for (this number, this device)."""
    return _tag(phone_hash, device_hash, _yymm(_now(now)))


def _fresh(tag: str, now: datetime | None) -> bool:
    """Issued in a month that is not older than the window (compared as YYMM, so within this century)."""
    oldest = _yymm(_now(now) - timedelta(days=known_device_days()))
    return oldest <= tag[:4] <= _yymm(_now(now))


def parse(raw: str | None) -> tuple[str, ...]:
    """The well-formed tags of a cookie value (at most :data:`MAX_TAGS`); anything else is dropped."""
    if not raw or len(raw) > _MAX_COOKIE_LEN:
        return ()
    return tuple(t for t in raw.split(".") if _TAG_RE.fullmatch(t))[:MAX_TAGS]


def _is_for(tag: str, phone_hash: str, device_hash: str) -> bool:
    return hmac.compare_digest(tag.encode("ascii"), _tag(phone_hash, device_hash, tag[:4]).encode("ascii"))


def matches(tags, phone_hash: str, device_hash: str | None, now: datetime | None = None) -> bool:
    """True when one of ``tags`` is a tag of (this number, this device) still inside the window."""
    if device_hash is None or not tags:
        return False
    found = False
    for t in tags:
        found |= _fresh(t, now) and _is_for(t, phone_hash, device_hash)
    return found


def updated(tags, phone_hash: str, device_hash: str, now: datetime | None = None) -> str:
    """The cookie value with a fresh tag for this (number, device) first, older tags for the same pair and
    tags past the window dropped, at most :data:`MAX_TAGS`."""
    new = tag_for(phone_hash, device_hash, now)
    rest = [t for t in tags if _fresh(t, now) and not _is_for(t, phone_hash, device_hash)]
    return ".".join([new, *rest][:MAX_TAGS])
