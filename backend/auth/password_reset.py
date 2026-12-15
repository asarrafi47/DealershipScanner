"""Password reset flow (Resend scaffold, B2)."""

from __future__ import annotations

import hashlib
import logging
import os
import secrets
import time
from urllib.parse import urlencode

from backend.auth.phone.accounts import is_placeholder_email
from backend.db.users_db import (
    clear_user_password_reset_token,
    get_user_id_by_password_reset_token_hash,
    get_user_by_login,
    get_user_profile,
    reset_user_password,
    set_user_password_reset_token,
)
from backend.config import Config
from backend.utils.ip_rate_limit import allow_request
from backend.utils.mfa_delivery import send_transactional_email
from backend.utils.registration_validation import email_format_error
from backend.utils.runtime_env import is_production_env

_log = logging.getLogger(__name__)

_RESET_TTL_SECONDS = 3600
# Per-account cooldown: at most this many reset emails per account per window.
# The per-IP limit in backend/auth/pages.py does not stop rotating IPs from mail-bombing
# one address.
_RESET_PER_ACCOUNT_MAX = 3
_RESET_PER_ACCOUNT_WINDOW_SECONDS = 3600.0


def password_reset_enabled() -> bool:
    return (os.environ.get("PASSWORD_RESET_ENABLED") or "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )


def _reset_pepper() -> str:
    # Fall back through Config.secret_key_raw() (SECRET_KEY or legacy
    # FLASK_SECRET_KEY) — a deploy that sets only SECRET_KEY must not end up
    # signing reset tokens with the dev literal.
    return (
        (os.environ.get("PASSWORD_RESET_PEPPER") or "").strip()
        or (os.environ.get("EMAIL_VERIFY_PEPPER") or "").strip()
        or Config.secret_key_raw()
        or "dev-password-reset-pepper"
    )


def hash_reset_token(token: str) -> str:
    raw = (token or "").strip()
    return hashlib.sha256(f"{_reset_pepper()}:password_reset:{raw}".encode("utf-8")).hexdigest()


def _public_base_url() -> str:
    base = (
        (Config.public_base_url() or Config.mfa_qr_base_url()).rstrip("/")
    )
    if base:
        return base
    if is_production_env():
        return ""
    return "http://127.0.0.1:8000"


def build_reset_password_url(token: str) -> str:
    base = _public_base_url()
    q = urlencode({"token": token})
    if not base:
        return f"/reset-password?{q}"
    return f"{base}/reset-password?{q}"


def request_password_reset(*, login_input: str) -> bool:
    """
    Issue reset token and send email when account exists.
    Always returns True to avoid email enumeration.
    """
    if not password_reset_enabled():
        return True
    li = (login_input or "").strip()
    if not li:
        return True
    user = get_user_by_login(li)
    if not user:
        return True
    if (user.get("google_sub") or "").strip() or (user.get("apple_sub") or "").strip():
        return True
    uid = int(user["id"])
    email = (user.get("email") or "").strip().lower()
    if not email or "@" not in email or is_placeholder_email(email):
        return True  # a phone account has no mailbox (card S7)
    if email_format_error(email):
        return True  # not one plain address (an older account may hold a list): mail goes to none
    # Throttle before issuing a token: a throttled request must not rotate the token and
    # invalidate the link already emailed. The response stays the same (no enumeration).
    if not allow_request(
        f"forgot_pw_user:{uid}",
        max_events=_RESET_PER_ACCOUNT_MAX,
        window_seconds=_RESET_PER_ACCOUNT_WINDOW_SECONDS,
    ):
        _log.info("password reset throttled user_id=%s", uid)
        return True
    token = secrets.token_urlsafe(32)
    expires_at = int(time.time()) + _RESET_TTL_SECONDS
    if not set_user_password_reset_token(uid, hash_reset_token(token), expires_at):
        return True
    link = build_reset_password_url(token)
    subject = "Reset your Sarrafi Collection password"
    text = (
        "We received a request to reset your password.\n\n"
        f"Open this link to choose a new password (expires in 1 hour):\n\n"
        f"{link}\n\n"
        "If you did not request this, you can ignore this message.\n"
    )
    # The route runs this whole function off the request thread (backend/utils/background_mail.py),
    # so the send is inline here.
    _send_reset_email(uid, email, subject, text)
    return True


def _send_reset_email(uid: int, email: str, subject: str, text: str) -> None:
    try:
        send_transactional_email(
            to_email=email,
            subject=subject,
            text=text,
            log_surface="password_reset",
        )
    except Exception as e:  # noqa: BLE001
        _log.warning("password reset send failed user_id=%s: %s", uid, type(e).__name__)


def complete_password_reset(*, token: str, new_password: str) -> tuple[bool, str]:
    raw = (token or "").strip()
    if not raw or len(raw) > 256:
        return False, "Invalid or expired reset link."
    uid = get_user_id_by_password_reset_token_hash(hash_reset_token(raw))
    if not uid:
        return False, "Invalid or expired reset link."
    from backend.utils.registration_validation import registration_form_error

    profile = get_user_profile(uid) or {}
    fmt_err = registration_form_error(
        profile.get("username") or "user",
        profile.get("email") or "user@local",
        new_password,
        min_password_len=Config.MIN_PASSWORD_LENGTH,
        strict_email=False,
    )
    if fmt_err:
        return False, fmt_err
    err = reset_user_password(uid, new_password)
    if err:
        return False, err
    clear_user_password_reset_token(uid)
    # Card S10: a reset signs the account out everywhere.
    from backend.auth.phone.session_epoch import REASON_PASSWORD_RESET, revoke_user_sessions

    if revoke_user_sessions(int(uid), reason=REASON_PASSWORD_RESET) is None:
        # The password is changed, but the mark that signs the other browsers out was not stored.
        _log.error("event=reset_revoke_failed user_id=%s", uid)
        return True, (
            "Your password has been updated. You can log in now. We could not sign out your other "
            'browsers just now: after you log in, use "Sign out everywhere" on your account page.'
        )
    return True, "Your password has been updated. You can log in now."
