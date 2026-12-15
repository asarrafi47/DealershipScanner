"""Optional Sign in with Apple for app users (OAuth 2.0 authorization code flow)."""

from __future__ import annotations

import logging
import os

from backend.config import Config
import secrets
import time
from urllib.parse import urlencode

import requests
from flask import Blueprint, redirect, request, session, url_for

from backend.auth.oauth_link import Resolution, resolve_by_email
from backend.db.users_db import (
    get_user_by_apple_sub,
    is_integrity_error,
    save_apple_oauth_user,
    sync_env_admin_user_row,
    user_exists_by_username,
)
from backend.utils.ip_rate_limit import allow_request
from backend.utils.registration_validation import MAX_USERNAME_LEN, normalize_registration_email
from backend.utils.roles import REGISTRATION_ADMIN_BLOCKED_MSG, ROLE_GENERAL, registration_blocked_by_env_admin

_log = logging.getLogger(__name__)

APPLE_AUTH_URL = "https://appleid.apple.com/auth/authorize"
APPLE_TOKEN_URL = "https://appleid.apple.com/auth/token"
APPLE_JWKS_URL = "https://appleid.apple.com/auth/keys"
APPLE_ISSUER = "https://appleid.apple.com"

_jwks_client = None

bp = Blueprint("apple_oauth", __name__, url_prefix="/auth/apple")


def apple_oauth_configured() -> bool:
    cid = (os.environ.get("APPLE_OAUTH_CLIENT_ID") or "").strip()
    team = (os.environ.get("APPLE_OAUTH_TEAM_ID") or "").strip()
    key_id = (os.environ.get("APPLE_OAUTH_KEY_ID") or "").strip()
    key_pem = (os.environ.get("APPLE_OAUTH_PRIVATE_KEY") or "").strip()
    return bool(cid and team and key_id and key_pem)


def apple_signin_visible() -> bool:
    if not apple_oauth_configured():
        return False
    return (os.environ.get("APPLE_OAUTH_SHOW_BUTTON") or "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )


def _client_id() -> str:
    return (os.environ.get("APPLE_OAUTH_CLIENT_ID") or "").strip()


def _redirect_uri() -> str:
    explicit = (os.environ.get("APPLE_OAUTH_REDIRECT_URI") or "").strip()
    if explicit:
        return explicit
    return url_for("apple_oauth.callback", _external=True)


def _login_rpm() -> int:
    return Config.RATE_LIMIT_LOGIN_PER_MIN


def _client_ip() -> str:
    from backend.utils.client_ip import rate_limit_ip as _rate_limit_ip_from_request

    return _rate_limit_ip_from_request(request)


def _oauth_login_error(message: str):
    session["oauth_error"] = message
    return redirect(url_for("login_page"))


def _build_client_secret() -> str:
    """
    Apple requires a JWT client secret signed with your private key.
    Requires PyJWT with crypto extras in production.
    """
    import jwt  # type: ignore

    team_id = (os.environ.get("APPLE_OAUTH_TEAM_ID") or "").strip()
    key_id = (os.environ.get("APPLE_OAUTH_KEY_ID") or "").strip()
    key_pem = (os.environ.get("APPLE_OAUTH_PRIVATE_KEY") or "").strip()
    client_id = _client_id()
    if not all((team_id, key_id, key_pem, client_id)):
        raise RuntimeError("Apple OAuth is not fully configured.")

    now = int(time.time())
    headers = {"kid": key_id}
    payload = {
        "iss": team_id,
        "iat": now,
        "exp": now + 3600,
        "aud": "https://appleid.apple.com",
        "sub": client_id,
    }
    return jwt.encode(payload, key_pem, algorithm="ES256", headers=headers)


def _pick_username(email: str) -> str:
    local = (email.split("@", 1)[0] if "@" in email else "user").strip()
    base = local[:MAX_USERNAME_LEN] if local else "user"
    if len(base) < 2:
        base = "user"
    if not user_exists_by_username(base):
        return base
    for i in range(2, 1000):
        suffix = str(i)
        candidate = f"{base[: max(2, MAX_USERNAME_LEN - len(suffix))]}{suffix}"
        if not user_exists_by_username(candidate):
            return candidate
    return f"user_{secrets.token_hex(4)}"


def _exchange_code(code: str) -> dict | None:
    try:
        resp = requests.post(
            APPLE_TOKEN_URL,
            data={
                "code": code,
                "client_id": _client_id(),
                "client_secret": _build_client_secret(),
                "redirect_uri": _redirect_uri(),
                "grant_type": "authorization_code",
            },
            timeout=15,
        )
        resp.raise_for_status()
        payload = resp.json()
        return payload if isinstance(payload, dict) else None
    except (requests.RequestException, ValueError, RuntimeError) as ex:
        _log.warning("Apple OAuth token exchange failed: %s", ex)
        return None


def _decode_id_token(id_token: str) -> dict | None:
    """Verify the id_token signature against Apple's JWKS and check iss/aud/exp.

    Fails closed: any fetch, key, or claim failure rejects the login.
    """
    global _jwks_client
    try:
        import jwt  # type: ignore
        from jwt import PyJWKClient  # type: ignore

        if _jwks_client is None:
            _jwks_client = PyJWKClient(APPLE_JWKS_URL, timeout=10)
        signing_key = _jwks_client.get_signing_key_from_jwt(id_token)
        payload = jwt.decode(
            id_token,
            signing_key.key,
            algorithms=["RS256"],
            audience=_client_id(),
            issuer=APPLE_ISSUER,
        )
        return payload if isinstance(payload, dict) else None
    except Exception as ex:
        _log.warning("Apple id_token verification failed: %s", ex)
        return None


def _apple_email_verified(info: dict) -> bool:
    """Apple sends ``email_verified`` as a JSON boolean or the string "true"/"false"."""
    claim = info.get("email_verified")
    if claim is True:
        return True
    return isinstance(claim, str) and claim.strip().lower() == "true"


def _resolve_or_create_user(info: dict) -> Resolution:
    """Map verified Apple id_token claims to an app user.

    A returning sub signs in directly. An email is used (to match an account or to
    create one) only when ``email_verified`` is true; an existing account with
    that email is linked only when its email is verified, otherwise the link waits
    for a password login (``backend.auth.oauth_link``).
    """
    apple_sub = (info.get("sub") or "").strip()
    email = normalize_registration_email(str(info.get("email") or ""))
    if not apple_sub:
        return Resolution(error="Apple sign-in did not return a user id.")

    existing = get_user_by_apple_sub(apple_sub)
    if existing:
        return Resolution(user_id=int(existing["id"]))

    if email and "@" in email:
        if not _apple_email_verified(info):
            return Resolution(error="Apple account email is not verified.")
        by_email = resolve_by_email("apple", apple_sub, email)
        if by_email is not None:
            return by_email

    if not email or "@" not in email:
        # Apple may hide email on subsequent logins; username from sub suffix
        email = f"{apple_sub[:12]}@privaterelay.appleid.com"

    username = _pick_username(email)
    if registration_blocked_by_env_admin(email, username):
        return Resolution(error=REGISTRATION_ADMIN_BLOCKED_MSG)
    try:
        uid = save_apple_oauth_user(username, email, apple_sub, role=ROLE_GENERAL)
    except Exception as ex:
        # By class name: SQLCipher's IntegrityError is not a sqlite3.IntegrityError.
        if not is_integrity_error(ex):
            raise
        # A concurrent callback for the same sub may have created the row. Never
        # fall back to an email or username match here: that would log in to an
        # account without the verified-email check above.
        retry = get_user_by_apple_sub(apple_sub)
        if retry:
            return Resolution(user_id=int(retry["id"]))
        return Resolution(error="Could not create your account. Try again.")
    from backend.db.users_db import mark_user_email_verified

    mark_user_email_verified(int(uid))
    return Resolution(user_id=int(uid), is_new_user=True)


def _complete_login(user_id: int, *, is_new_user: bool = False):
    from backend.auth.session import finalize_app_session as _finalize_app_session
    from backend.auth.session import post_login_redirect as _post_login_redirect
    from backend.utils.roles import is_admin_role

    oauth_post_intent = (session.pop("apple_oauth_post_intent", None) or "").strip().lower()
    sync_env_admin_user_row(user_id)
    session.clear()
    if not _finalize_app_session(user_id, auth_method="apple"):
        return _oauth_login_error("Login failed. Try again.")

    if is_admin_role(session.get("user_role")) or bool(session.get("user_is_premium")):
        return _post_login_redirect()

    if Config.billing_stripe_enabled() and (oauth_post_intent == "premium" or is_new_user):
        session["post_auth_intent"] = "premium"
        session["auth_welcome_source"] = "apple_new" if is_new_user else "apple"
    return _post_login_redirect()


@bp.route("")
def start():
    if not apple_oauth_configured():
        return redirect(url_for("login_page"))
    intent = (request.args.get("intent") or "").strip().lower()
    if intent == "premium":
        session["apple_oauth_post_intent"] = "premium"
    state = secrets.token_urlsafe(32)
    session["apple_oauth_state"] = state
    params = {
        "client_id": _client_id(),
        "redirect_uri": _redirect_uri(),
        "response_type": "code",
        "response_mode": "query",
        "scope": "name email",
        "state": state,
    }
    return redirect(f"{APPLE_AUTH_URL}?{urlencode(params)}")


@bp.route("/callback")
def callback():
    if not apple_oauth_configured():
        return redirect(url_for("login_page"))

    ip = _client_ip()
    if not allow_request(f"apple_oauth:{ip}", max_events=_login_rpm(), window_seconds=60.0):
        return _oauth_login_error("Too many sign-in attempts. Try again in a minute.")

    err = (request.args.get("error") or "").strip()
    if err:
        _log.info("Apple OAuth denied: %s", err)
        return _oauth_login_error("Apple sign-in was cancelled.")

    state = (request.args.get("state") or "").strip()
    expected = (session.pop("apple_oauth_state", None) or "").strip()
    # Bytes, not str: compare_digest raises TypeError for a str with non-ASCII characters.
    if not state or not expected or not secrets.compare_digest(state.encode("utf-8"), expected.encode("utf-8")):
        return _oauth_login_error("Apple sign-in session expired. Try again.")

    code = (request.args.get("code") or "").strip()
    if not code:
        return _oauth_login_error("Apple sign-in did not complete.")

    token_payload = _exchange_code(code)
    if not token_payload:
        return _oauth_login_error("Apple sign-in failed. Try again.")

    id_token = (token_payload.get("id_token") or "").strip()
    if not id_token:
        return _oauth_login_error("Apple sign-in failed. Try again.")

    info = _decode_id_token(id_token)
    if not info:
        return _oauth_login_error("Apple sign-in failed. Try again.")

    resolved = _resolve_or_create_user(info)
    if resolved.error:
        return _oauth_login_error(resolved.error)
    if resolved.deferred:
        # The login page shows the pending-link notice from the session.
        return redirect(url_for("login_page"))
    if not resolved.user_id:
        return _oauth_login_error("Apple sign-in failed. Try again.")

    return _complete_login(resolved.user_id, is_new_user=resolved.is_new_user)
