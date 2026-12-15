"""Editable settings: row in ``app_settings`` > environment variable > code default (card C1).

Read by the chat gate (and later by other features). A value is read at most every 30
seconds per worker, so a change made in the database takes effect within a minute. A bad
value (not a number, negative, absurdly large, unknown time zone) is ignored with one log
line (key and reason only, never the value) and the next level is used, so a typo can never
lock anyone out. If the database cannot be read, or the table does not exist yet, the
environment and the defaults are used.

No Flask import: plain values only.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable
from zoneinfo import ZoneInfo

_log = logging.getLogger(__name__)

CACHE_SECONDS = 30.0
_TRUE = ("1", "true", "yes", "on")
_FALSE = ("0", "false", "no", "off")


@dataclass(frozen=True)
class Spec:
    key: str
    env: str
    default: Any
    kind: str = "int"  # int | bool | tz | pcts | time (ISO 8601 with a zone, as an aware UTC datetime)
    max_value: int = 1_000_000  # an int above this is absurd and ignored
    min_value: int = 0  # an int below this is ignored (a price of 0 would switch the dollar cap off)
    ceiling_env: str = ""  # env-only hard ceiling: no row and no other setting can raise a value above it
    ceiling_default: int = 0


SPECS: dict[str, Spec] = {
    s.key: s
    for s in (
        Spec("chat.enabled", "CHAT_ENABLED", True, "bool"),
        Spec("chat.user_per_hour", "CHAT_USER_PER_HOUR", 10),
        Spec("chat.user_per_day", "CAR_CHAT_MAX_PER_USER_DAILY", 40),
        Spec("chat.listing_per_day", "CAR_CHAT_MAX_PER_LISTING_DAILY", 10),
        Spec("chat.phone_per_day", "CHAT_PHONE_PER_DAY", 40),
        Spec("chat.device_per_day", "CHAT_DEVICE_PER_DAY", 60),
        Spec("chat.ip_per_day", "CHAT_IP_PER_DAY", 100),
        Spec("chat.ip_net_per_day", "CHAT_IP_NET_PER_DAY", 150),
        Spec("chat.new_account_factor_pct", "CHAT_NEW_ACCOUNT_FACTOR_PCT", 50, max_value=100),
        Spec("chat.budget_usd_per_day_cents", "CHAT_BUDGET_CENTS_PER_DAY", 500, max_value=100_000_000,
             ceiling_env="CHAT_BUDGET_HARD_MAX_CENTS", ceiling_default=2000),
        Spec("chat.budget_tokens_per_day", "CHAT_BUDGET_TOKENS_PER_DAY", 2_000_000, max_value=10_000_000_000,
             ceiling_env="CHAT_BUDGET_HARD_MAX_TOKENS", ceiling_default=8_000_000),
        # Sub-budgets of the day's dollar and token budget: accounts under 24 hours old share
        # ``new_account_budget_pct`` of it; accounts under 7 days old may use all but the
        # ``established_reserve_pct`` that only established accounts (over 7 days) can reach.
        Spec("chat.new_account_budget_pct", "CHAT_NEW_ACCOUNT_BUDGET_PCT", 25, max_value=100, min_value=1),
        Spec("chat.established_reserve_pct", "CHAT_ESTABLISHED_RESERVE_PCT", 50, max_value=100),
        # Non-zero from day one so the dollar cap is live before anyone measures real spend (Sonnet-class
        # prices, above the Haiku-class chat model, so the estimate errs towards denying early).
        # 15000 millionths of a dollar is 2500 tokens in plus 500 tokens out at those prices.
        Spec("chat.est_cost_micro_per_message", "CHAT_EST_COST_MICRO", 15_000, max_value=100_000_000, min_value=1),
        Spec("chat.est_tokens_in_per_message", "CHAT_EST_TOKENS_IN", 2500, max_value=1_000_000),
        Spec("chat.est_tokens_out_per_message", "CHAT_EST_TOKENS_OUT", 500, max_value=1_000_000),
        Spec("chat.price_in_micro_per_mtok", "CHAT_PRICE_IN_MICRO_PER_MTOK", 3_000_000, max_value=1_000_000_000,
             min_value=1),
        Spec("chat.price_out_micro_per_mtok", "CHAT_PRICE_OUT_MICRO_PER_MTOK", 15_000_000, max_value=1_000_000_000,
             min_value=1),
        # Messages given back per account per hour when no answer text was shown (tokens never come back).
        Spec("chat.giveback_per_hour", "CHAT_GIVEBACK_PER_HOUR", 3, max_value=100),
        Spec("chat.web_research_weight", "CHAT_WEB_RESEARCH_WEIGHT", 3, max_value=100),
        Spec("chat.reset_tz", "CHAT_RESET_TZ", "America/New_York", "tz"),
        Spec("chat.alert_pcts", "CHAT_ALERT_PCTS", (50, 80), "pcts"),
        # Card S19: stop new dealer sign-ups at once (row "true", or SELLER_SIGNUP_PAUSED).
        Spec("seller.signup_paused", "SELLER_SIGNUP_PAUSED", False, "bool"),
        # Phone sign-in (card S5 review (e)): the prepaid guard reads spend since ``sms.topup_at``
        # (an ISO 8601 time with its zone, written when the owner tops up the vendor balance)
        # against ``sms.prepaid_cents``; ``auth_phone.sends_paused`` stops every text without a release.
        Spec("sms.prepaid_cents", "SMS_PREPAID_CENTS", 2000, max_value=10_000_000),
        Spec("sms.topup_at", "SMS_TOPUP_AT", None, "time"),
        Spec("auth_phone.sends_paused", "AUTH_PHONE_SENDS_PAUSED", False, "bool"),
        # Card S6: the day's text caps (row, then environment, then the config.py first-month default)
        # under env-only ceilings, so a stolen admin session cannot open the bill past them.
        Spec("sms.daily_send_cap", "SMS_DAILY_SEND_CAP", 30, max_value=100_000,
             ceiling_env="SMS_DAILY_SEND_HARD_MAX", ceiling_default=100),
        Spec("sms.daily_spend_cap_cents", "SMS_DAILY_SPEND_CAP_CENTS", 300, max_value=10_000_000,
             ceiling_env="SMS_DAILY_SPEND_HARD_MAX_CENTS", ceiling_default=600),
        # Per-subject send limits and pool shares (DESIGN.md section 5).
        Spec("sms.phone_per_15min", "SMS_PHONE_PER_15MIN", 2, max_value=1000),
        Spec("sms.phone_per_day", "SMS_PHONE_PER_DAY", 3, max_value=1000),
        Spec("sms.phone_all_sources_per_day", "SMS_PHONE_ALL_SOURCES_PER_DAY", 6, max_value=1000),
        Spec("sms.ip_per_hour", "SMS_IP_PER_HOUR", 3, max_value=1000),
        Spec("sms.ip_per_day", "SMS_IP_PER_DAY", 5, max_value=1000),
        Spec("sms.device_per_day", "SMS_DEVICE_PER_DAY", 3, max_value=1000),
        Spec("sms.prefix_per_day", "SMS_PREFIX_PER_DAY", 6, max_value=1000),
        Spec("sms.no_cookie_prefix_per_day", "SMS_NO_COOKIE_PREFIX_PER_DAY", 2, max_value=1000),
        Spec("sms.new_pool_prefix_per_day", "SMS_NEW_POOL_PREFIX_PER_DAY", 2, max_value=1000),
        # What lookups that end in a refused line (VoIP, landline) may cost in a day; kept out of the text spend cap.
        # Past it only the new-number pool is closed (never the reserved seller pool or numbers with an account).
        Spec("sms.refused_lookup_cents", "SMS_REFUSED_LOOKUP_CENTS", 100, max_value=100_000),
        Spec("sms.new_number_share_pct", "SMS_NEW_NUMBER_SHARE_PCT", 50, max_value=100),
        Spec("sms.resend_share_pct", "SMS_RESEND_SHARE_PCT", 20, max_value=100),
        Spec("sms.dealer_share_pct", "SMS_DEALER_SIGNUP_SHARE_PCT", 10, max_value=100),
        Spec("sms.prepaid_stop_pct", "SMS_PREPAID_STOP_PCT", 90, max_value=100),
    )
}

_lock = threading.Lock()
_cache: dict[str, Any] = {"at": None, "rows": {}}
_clock: Callable[[], float] = time.monotonic
_loader: Callable[[], dict[str, str]] | None = None  # tests can replace the database read
_logged: set[tuple[str, str]] = set()


def reset_cache() -> None:
    with _lock:
        _cache["at"] = None
        _cache["rows"] = {}
        _logged.clear()


def set_clock(fn: Callable[[], float] | None) -> None:
    """Tests: a fake monotonic clock (None restores the real one)."""
    global _clock
    _clock = fn or time.monotonic
    reset_cache()


def set_loader(fn: Callable[[], dict[str, str]] | None) -> None:
    """Tests: replace the database read (None restores the real one)."""
    global _loader
    _loader = fn
    reset_cache()


def _note(key: str, why: str) -> None:
    mark = (key, why)
    if mark in _logged:
        return
    _logged.add(mark)
    _log.warning("settings_store: ignoring a bad value for %s (%s); using the next level", key, why)


def _ascii_digits(text: str) -> bool:
    """True for a non-empty run of 0-9 only. ``str.isdigit`` also accepts superscripts and other
    scripts' digits, and ``int`` raises on some of them."""
    return bool(text) and text.isascii() and text.isdigit()


def parse(spec: Spec, raw: Any) -> Any:
    """The validated value, or None when ``raw`` is not usable (caller falls to next level)."""
    text = str(raw).strip()
    if spec.kind == "bool":
        low = text.lower()
        if low in _TRUE:
            return True
        if low in _FALSE:
            return False
        return None
    if spec.kind == "tz":
        try:
            ZoneInfo(text)
        except Exception:
            return None
        return text
    if spec.kind == "time":
        try:
            when = datetime.fromisoformat(text)
            if when.tzinfo is None:  # a time without a zone is ambiguous: refuse it
                return None
            return when.astimezone(timezone.utc)
        except (ValueError, OverflowError):
            return None
    if spec.kind == "pcts":
        out: list[int] = []
        for piece in text.split(","):
            piece = piece.strip()
            if not piece:
                continue
            if not _ascii_digits(piece) or not (1 <= int(piece) <= 1000):
                return None
            out.append(int(piece))
        if not out or len(out) > 10:
            return None
        return tuple(sorted(set(out)))
    # int
    if not _ascii_digits(text):  # rejects "", "-1", "1.5", "abc", "²" and "٣" (non-ASCII digits)
        return None
    n = int(text)
    if n > spec.max_value or n < spec.min_value:
        return None
    return n


def _load_rows() -> dict[str, str]:
    """All app_settings rows, cached for CACHE_SECONDS. Errors give an empty mapping."""
    now = _clock()
    with _lock:
        at = _cache["at"]
        if at is not None and now - at < CACHE_SECONDS:
            return _cache["rows"]
    rows: dict[str, str] = {}
    try:
        if _loader is not None:
            rows = dict(_loader())
        else:
            from backend.db.connect import inventory_dsn

            if inventory_dsn(require=False):
                from backend.db.repositories.chat_usage_repo import load_app_settings

                rows = load_app_settings()
    except Exception as exc:  # missing table, database down: environment and defaults apply
        _note("app_settings", type(exc).__name__)
        # A failed read is NOT cached: empty settings must not stand for 30 seconds after a blip
        # (a stale "no rows" would silently undo every limit an admin tightened). The next call asks again.
        return {}
    with _lock:
        _cache["at"] = now
        _cache["rows"] = rows
    return rows


def _ceiling(spec: Spec) -> int | None:
    """The env-only hard ceiling of ``spec`` (never read from a settings row), or None."""
    if not spec.ceiling_env:
        return None
    raw = (os.environ.get(spec.ceiling_env) or "").strip()
    if raw:
        if _ascii_digits(raw) and int(raw) > 0:
            return int(raw)
        _note(spec.ceiling_env, "environment")
    return spec.ceiling_default


def hard_ceiling(key: str) -> int | None:
    """The env-only hard ceiling of setting ``key`` (the admin form refuses values above it), or None."""
    return _ceiling(SPECS[key])


def resolve(key: str) -> tuple[Any, str]:
    """(value, source) where source is ``row``, ``env``, ``default`` or ``ceiling`` (clamped)."""
    value, source = _resolve(key)
    spec = SPECS[key]
    cap = _ceiling(spec)
    if cap is not None and isinstance(value, int) and value > cap:
        mark = (key, "ceiling")
        if mark not in _logged:
            _logged.add(mark)
            _log.warning("settings_store: %s is above its hard ceiling (%s); using the ceiling", key, spec.ceiling_env)
        return cap, "ceiling"
    return value, source


def _resolve(key: str) -> tuple[Any, str]:
    spec = SPECS[key]
    row = _load_rows().get(key)
    if row is not None:
        val = parse(spec, row)
        if val is not None:
            return val, "row"
        _note(key, "settings row")
    env = os.environ.get(spec.env)
    if env is not None and env.strip() != "":
        val = parse(spec, env)
        if val is not None:
            return val, "env"
        _note(key, "environment")
    return spec.default, "default"


def get(key: str) -> Any:
    return resolve(key)[0]


def get_int(key: str) -> int:
    return int(get(key))


def get_bool(key: str) -> bool:
    return bool(get(key))


def get_str(key: str) -> str:
    return str(get(key))


def all_settings() -> dict[str, dict[str, Any]]:
    """Every setting with its current value and source (for the admin page, card C5)."""
    out: dict[str, dict[str, Any]] = {}
    for key in SPECS:
        value, source = resolve(key)
        out[key] = {"value": value, "source": source, "env": SPECS[key].env}
    return out
