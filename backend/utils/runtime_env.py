"""Process environment helpers for security-sensitive behavior."""

from __future__ import annotations

import logging
import os

_logger = logging.getLogger(__name__)


# FLASK_ENV values that explicitly mean "not a production deploy". Anything else that is set
# (a typo such as "prod", "staging", "Production-eu") is treated as production so the boot guards
# stay on rather than switching off silently.
_NON_PRODUCTION_ENV_VALUES = frozenset({"development", "dev", "test", "testing", "local"})

_warned_unrecognized_env = False


def on_railway() -> bool:
    """True when any Railway deployment marker variable is present."""
    return bool(
        os.environ.get("RAILWAY_PROJECT_ID")
        or os.environ.get("RAILWAY_ENVIRONMENT_NAME")
        or os.environ.get("RAILWAY_ENVIRONMENT")
    )


def is_production_env() -> bool:
    """True when the app is configured for production deployment.

    ``FLASK_ENV`` decides when it is set: only the explicit non-production names
    (``development``, ``dev``, ``test``, ``testing``, ``local``) turn the production guards off,
    and any other value is treated as production (one warning, naming the variable only, is
    logged for a value that is not ``production``). The generic ``ENV`` variable is not a
    deployment switch (it is a shell startup-file path in POSIX shells); it is honored only when
    ``FLASK_ENV`` is empty and then only as ``ENV=production``.

    Fails safe on hosted deploys: when no deployment variable is set but the process is
    running on Railway, assume production — dev-only affordances (plaintext
    legacy passwords, seeded admin credentials) must not activate just because
    an env var was forgotten in the dashboard.
    """
    v = (os.environ.get("FLASK_ENV") or "").strip().lower()
    if v:
        if v == "production":
            return True
        if v in _NON_PRODUCTION_ENV_VALUES:
            return False
        _warn_unrecognized_env_once()
        return True
    if (os.environ.get("ENV") or "").strip().lower() == "production":
        return True
    return on_railway()


def _warn_unrecognized_env_once() -> None:
    global _warned_unrecognized_env
    if _warned_unrecognized_env:
        return
    _warned_unrecognized_env = True
    _logger.warning(
        "FLASK_ENV is set to a value that is not 'production' or a known development name "
        "(development, dev, test, testing, local); treating this process as production."
    )


def session_cookie_secure_default() -> bool:
    """
    Secure session cookies when in production, or when explicitly forced.
    Set SESSION_COOKIE_SECURE=0 to allow cookies over HTTP (e.g. local prod testing).
    """
    o = (os.environ.get("SESSION_COOKIE_SECURE") or "").strip().lower()
    if o in ("0", "false", "no", "off"):
        return False
    if o in ("1", "true", "yes", "on"):
        return True
    return is_production_env()
