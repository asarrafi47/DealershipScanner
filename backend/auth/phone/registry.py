"""Chooses the provider for this process (``AUTH_PHONE_PROVIDER``). Never builds the fake in production.

No vendor library is imported until the vendor's adapter is asked for.
"""

from __future__ import annotations

import logging
import threading

from backend.auth.phone import config
from backend.auth.phone.provider import PhoneVerifyProvider
from backend.utils.runtime_env import is_production_env, on_railway

_log = logging.getLogger(__name__)

_lock = threading.Lock()
_cached: PhoneVerifyProvider | None = None


class ProviderUnavailable(RuntimeError):
    """No usable provider. ``str(exc)`` is a short reason code, never a value."""


def get_provider() -> PhoneVerifyProvider:
    """The process-wide provider. Raises :class:`ProviderUnavailable` instead of falling back."""
    global _cached
    with _lock:
        if _cached is None:
            _cached = _build(config.provider_name())
        return _cached


def _build(name: str) -> PhoneVerifyProvider:
    if name == config.PROVIDER_FAKE:
        if is_production_env():
            raise ProviderUnavailable("fake_provider_forbidden_in_production")
        if on_railway():
            # A hosted deploy whose FLASK_ENV names a non-production environment still must not
            # load the fake provider by accident: it needs an explicit opt-in (a Railway dev service).
            if not config.fake_provider_opted_in():
                raise ProviderUnavailable("fake_provider_needs_opt_in_on_railway")
            _log.warning("The fake phone provider is active on a Railway deploy (AUTH_PHONE_ALLOW_FAKE_PROVIDER is set).")
        from backend.auth.phone.fake_provider import FakePhoneProvider

        return FakePhoneProvider()
    if name == config.PROVIDER_TWILIO:
        if not config.twilio_ready():
            raise ProviderUnavailable("twilio_not_configured")
        from backend.auth.phone.twilio_verify import build_twilio_verify

        return build_twilio_verify()
    raise ProviderUnavailable("unknown_provider")


def reset() -> None:
    """Forget the cached provider (tests; a changed environment)."""
    global _cached
    with _lock:
        _cached = None
