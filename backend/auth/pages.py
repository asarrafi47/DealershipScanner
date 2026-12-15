"""Auth pages: HTML login/register/verify/reset/logout, ``/api/auth/*`` JSON API, MFA "gone" stubs.

Moved out of ``backend/main.py`` (monolith audit W1). ``register(app)`` keeps the
original bare endpoint names: templates call ``url_for("login_page")`` and the CSRF
hook in ``backend/web/security.py`` matches endpoints by bare name.
"""

from __future__ import annotations

from flask import abort, jsonify, redirect, render_template, request, session, url_for

from backend.auth import oauth_link
from backend.auth.phone.accounts import is_placeholder_email
from backend.auth.session import finalize_app_session as _finalize_app_session
from backend.auth.session import post_login_redirect as _post_login_redirect
from backend.billing import access as paid_access
from backend.config import Config
from backend.db.users_db import (
    authenticate_app_user,
    get_user_profile,
    resolve_login_account_id,
    submitted_password_attempts,
    sync_env_admin_user_row,
)
from backend.routes._shared import _client_ip
from backend.utils.csrf import ensure_csrf_token
from backend.utils.ip_rate_limit import allow_request, refund_event
from backend.utils.roles import normalize_role


# Per-account lockout (SEC-A-010): failed logins per normalised login name, across IPs.
_ACCT_FAIL_MAX = 10
_ACCT_FAIL_WINDOW = 900.0


def _login_ip_key(ip: str) -> str:
    """Rate-limit key for a client IP; IPv6 collapses to its /64 so one host rotating
    addresses inside its prefix shares a bucket."""
    raw = (ip or "").strip()
    if ":" not in raw:
        return raw
    try:
        import ipaddress

        addr = ipaddress.ip_address(raw.split("%", 1)[0])
        if addr.version == 6:
            if addr.ipv4_mapped is not None:
                return str(addr.ipv4_mapped)
            return str(ipaddress.ip_network(f"{addr}/64", strict=False))
    except ValueError:
        pass
    return raw


def _acct_key(login_input: str) -> str:
    """Counter key: the resolved account id (so username and email share one bucket),
    else the normalised login string for unknown logins."""
    uid = resolve_login_account_id(login_input)
    if uid:
        return f"login_acct_fail:uid:{uid}"
    return f"login_acct_fail:{(login_input or '').strip().lower()[:254]}"


def _reserve_login_slot(login_input: str) -> str | None:
    """Claim one of the account's failure slots BEFORE the slow password check, so a burst
    of parallel guesses cannot all pass a stale count. Returns the key, or None when the
    account is locked. A successful login refunds the slot (``_refund_login_slot``).
    The memory store is per process."""
    key = _acct_key(login_input)
    return key if reserve_account_slot(key) else None


def reserve_account_slot(key: str) -> bool:
    """One failure slot of ``key``'s per-account window (the app login and the /dev operator
    login share the limits: ``_ACCT_FAIL_MAX`` per ``_ACCT_FAIL_WINDOW`` seconds, sliding)."""
    return allow_request(key, max_events=_ACCT_FAIL_MAX, window_seconds=_ACCT_FAIL_WINDOW)


def _refund_login_slot(key: str) -> None:
    refund_event(key)


_LOCKED_MSG = "Too many failed attempts. Try again in 15 minutes."


def _password_login_page(extra: dict | None = None):
    """The email and password form and its POST handler (``/login``; ``/staff/login`` while phone
    sign-in is on). ``extra`` is added to the template context and is empty on ``/login``, so the
    page that was served before phone sign-in existed is byte for byte the same."""
    extra = extra or {}
    # A Google/Apple sign-in whose email matched an unverified account waits here
    # for this account's password (backend.auth.oauth_link); the notice says so.
    notice = oauth_link.pending_link_notice()
    if request.method == "GET":
        err = request.args.get("_error", "")
        if err == "session_expired":
            return render_template("login.html", error="Your session expired — please log in again.", notice=notice, **extra)
        oauth_err = session.pop("oauth_error", None)
        if oauth_err:
            return render_template("login.html", error=oauth_err, notice=notice, **extra)
    if request.method == "POST":
        ip = _client_ip()
        if not allow_request(f"login:{_login_ip_key(ip)}", max_events=Config.RATE_LIMIT_LOGIN_PER_MIN, window_seconds=60.0):
            return render_template("login.html", error="Too many login attempts. Try again in a minute.", notice=notice, **extra), 429
        login_input = (request.form.get("login") or "").strip()
        attempts = submitted_password_attempts(request.form.get("password"))
        if not login_input or not attempts:
            return render_template("login.html", error="Enter username/email and password.", notice=notice, **extra)
        slot = _reserve_login_slot(login_input)
        if slot is None:
            return render_template("login.html", error=_LOCKED_MSG, notice=notice, **extra), 429
        u = next((x for x in (authenticate_app_user(login_input, pw) for pw in attempts) if x), None)
        if u:
            _refund_login_slot(slot)
            sync_env_admin_user_row(int(u["id"]))
            pending_link = oauth_link.pop_pending_link()
            session.clear()
            if not _finalize_app_session(int(u["id"])):
                return render_template("login.html", error="Login failed. Try again.", **extra)
            oauth_link.complete_pending_link(pending_link, int(u["id"]))
            return _post_login_redirect()
        return render_template("login.html", error="Invalid username/email or password.", notice=notice, **extra)
    return render_template("login.html", notice=notice, **extra)


def login_page():
    """``/login``. With phone sign-in on (``AUTH_PHONE_LOGIN_ENABLED``) it is the phone page and never
    reads a password, except while ``AUTH_PHONE_ALLOWED_NUMBERS`` is set (stage 1): then it stays the
    password form with a link to ``/login/phone``. With the flag off it is the form, unchanged."""
    from backend.auth.phone import config as phone_config

    if phone_config.enabled():
        if phone_config.allow_list_set():
            # Stage 1 (issue #45, DESIGN section 18): while AUTH_PHONE_ALLOWED_NUMBERS limits phone
            # sign-in to a few numbers, /login stays the email and password form for everyone and
            # the phone page is a separate link, so nobody outside the list loses their way in.
            return _password_login_page({"phone_login_url": "/login/phone"})
        from backend.auth.phone.routes import render_login_entry

        return render_login_entry()
    return _password_login_page()


def staff_login_page():
    """``/staff/login``: the email and password form, reachable while phone sign-in is on (it is the
    fallback for accounts that have a password; any role works here). 404 while the flag is off."""
    from backend.auth.phone import config as phone_config

    if not phone_config.enabled():
        abort(404)
    return _password_login_page({"login_action": "/staff/login", "phone_login_url": "/login"})


def _register_context() -> dict:
    """Extra context for ``register.html``. With phone sign-in open to everyone the page leads with
    "Sign up with your phone number"; otherwise (flag off, or an allow-list limiting the first test days)
    it is the page it always was."""
    from backend.auth.phone import config as phone_config

    if phone_config.open_to_everyone():
        return {"phone_signup_url": url_for("login_phone_page")}
    return {}


def register_page():
    ctx = _register_context()
    if request.method == "POST":
        ip = _client_ip()
        if not allow_request(f"register:{ip}", max_events=Config.RATE_LIMIT_REGISTER_PER_MIN, window_seconds=60.0):
            return render_template("register.html", error="Too many registration attempts. Try again later.", **ctx), 429
        from backend.auth.app_registration import register_general_app_user

        plan = request.form.get("plan", "free").strip().lower()
        if not Config.billing_stripe_enabled():
            plan = "free"  # the site is free: a hand-made "premium" choice is ignored
        uid, err_code, err_msg, wants_premium = register_general_app_user(
            request.form.get("username", ""),
            request.form.get("email", ""),
            (request.form.get("password") or "").strip(),
            plan=plan,
            min_password_len=Config.MIN_PASSWORD_LENGTH,
        )
        if err_code:
            return render_template("register.html", error=err_msg or "Registration failed.", **ctx)
        session.clear()
        if wants_premium:
            session["post_auth_intent"] = "premium"
        if not _finalize_app_session(int(uid)):
            return render_template("register.html", error="Registration failed. Try again.", **ctx)
        from backend.auth.email_verification import user_needs_email_verification

        if user_needs_email_verification(int(uid)):
            session["email_verify_notice"] = True
        if wants_premium:
            return _post_login_redirect()
        return redirect(url_for("listings"))
    return render_template("register.html", **ctx)


def verify_email_page():
    from backend.auth.email_verification import verify_email_token

    token = (request.args.get("token") or "").strip()
    ok, message = verify_email_token(token)
    return render_template("verify_email.html", ok=ok, message=message)


_RESEND_PER_USER_MAX = 3
_RESEND_SENT_MSG = "Verification email sent. Check your inbox."


def resend_verification():
    uid = session.get("user_id")
    if not uid:
        return redirect(url_for("login_page"))
    ip = _client_ip()
    if not allow_request(f"resend_verify:{ip}", max_events=5, window_seconds=3600.0):
        return render_template("verify_email.html", ok=False, message="Too many requests. Try again later."), 429
    from backend.auth.email_verification import (
        issue_and_send_verification_email,
        user_needs_email_verification,
    )
    from backend.db.users_db import get_user_profile

    if not user_needs_email_verification(int(uid)):
        return render_template(
            "verify_email.html",
            ok=True,
            message="Your email is already verified.",
        )
    # Per-account cap next to the per-IP one (as forgot_pw_user does): a capped request sends
    # nothing, keeps the link already mailed, and shows the usual "sent" page.
    if not allow_request(f"resend_verify_user:{int(uid)}", max_events=_RESEND_PER_USER_MAX, window_seconds=3600.0):
        return render_template("verify_email.html", ok=True, message=_RESEND_SENT_MSG)
    profile = get_user_profile(int(uid)) or {}
    email = (profile.get("email") or "").strip()
    if not issue_and_send_verification_email(user_id=int(uid), to_email=email, background=True):
        return render_template(
            "verify_email.html",
            ok=False,
            message="Could not send verification email. Try again later.",
        ), 503
    return render_template("verify_email.html", ok=True, message=_RESEND_SENT_MSG)


def forgot_password_page():
    from backend.auth.password_reset import password_reset_enabled, request_password_reset

    if not password_reset_enabled():
        return render_template(
            "forgot_password.html",
            error="Password reset is not enabled on this site.",
        ), 503
    if request.method == "POST":
        ip = _client_ip()
        if not allow_request(f"forgot_pw:{ip}", max_events=10, window_seconds=3600.0):
            return render_template(
                "forgot_password.html",
                error="Too many requests. Try again later.",
            ), 429
        # Mail is sent in the background (backend/utils/background_mail.py).
        from backend.utils import background_mail

        login_input = request.form.get("login", "")
        background_mail.submit(request_password_reset, login_input=login_input, surface="password_reset")
        return render_template(
            "forgot_password.html",
            success=True,
            message="If an account exists for that username or email, we sent reset instructions.",
        )
    return render_template("forgot_password.html")


def reset_password_page():
    from backend.auth.password_reset import complete_password_reset, password_reset_enabled

    if not password_reset_enabled():
        return render_template(
            "reset_password.html",
            error="Password reset is not enabled on this site.",
        ), 503
    token = (request.args.get("token") or request.form.get("token") or "").strip()
    if request.method == "POST":
        ok, message = complete_password_reset(
            token=token,
            new_password=(request.form.get("new_password") or "").strip(),
        )
        if ok:
            return render_template("reset_password.html", ok=True, message=message)
        return render_template("reset_password.html", error=message, token=token)
    if not token:
        return render_template("reset_password.html", error="Missing reset token.")
    return render_template("reset_password.html", token=token)


def logout_page():
    from backend.auth.session import revoke_current_sessions

    revoke_current_sessions()
    session.clear()
    return redirect(url_for("login_page"))


def _auth_user_payload(u: dict) -> dict:
    return {
        "id": int(u["id"]),
        "username": u.get("username"),
        "email": "" if is_placeholder_email(u.get("email")) else u.get("email"),
        "role": normalize_role(u.get("role")),
        "is_premium": bool(u.get("is_premium")),
        "has_paid_access": paid_access.sees_paid_ui(),
    }


def api_auth_csrf():
    return jsonify({"ok": True, "csrf_token": ensure_csrf_token()})


def api_auth_me():
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    u = get_user_profile(int(uid))
    if not u:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    return jsonify({"ok": True, "user": _auth_user_payload(u)})


def api_auth_login():
    ip = _client_ip()
    if not allow_request(f"login:{_login_ip_key(ip)}", max_events=Config.RATE_LIMIT_LOGIN_PER_MIN, window_seconds=60.0):
        return jsonify({"ok": False, "error": "rate_limited"}), 429
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({"ok": False, "error": "bad_request"}), 400
    login_raw = data.get("login") or ""
    password_raw = data.get("password") or ""
    if not isinstance(login_raw, str) or not isinstance(password_raw, str):
        return jsonify({"ok": False, "error": "bad_request"}), 400
    login_input = login_raw.strip()
    attempts = submitted_password_attempts(password_raw)
    if not login_input or not attempts:
        return jsonify({"ok": False, "error": "missing_credentials"}), 400
    slot = _reserve_login_slot(login_input)
    if slot is None:
        return jsonify({"ok": False, "error": "rate_limited", "message": _LOCKED_MSG}), 429
    u = next((x for x in (authenticate_app_user(login_input, pw) for pw in attempts) if x), None)
    if not u:
        return jsonify({"ok": False, "error": "invalid_credentials"}), 401
    _refund_login_slot(slot)
    sync_env_admin_user_row(int(u["id"]))
    pending_link = oauth_link.pop_pending_link()
    session.clear()
    if not _finalize_app_session(int(u["id"])):
        return jsonify({"ok": False, "error": "login_failed"}), 500
    oauth_link.complete_pending_link(pending_link, int(u["id"]))
    return jsonify({"ok": True, "user": _auth_user_payload(u)})


def api_auth_register():
    """Create app user in ``users.db`` (same as HTML ``/register``) for native clients."""
    ip = _client_ip()
    if not allow_request(f"register:{ip}", max_events=Config.RATE_LIMIT_REGISTER_PER_MIN, window_seconds=60.0):
        return jsonify({"ok": False, "error": "rate_limited"}), 429

    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({"ok": False, "error": "json_object"}), 400

    from backend.auth.app_registration import register_general_app_user

    # A JSON body can carry a number or a list where text belongs: answer 400, never a 500.
    fields = {key: data.get(key) or "" for key in ("plan", "username", "email", "password")}
    if not all(isinstance(value, str) for value in fields.values()):
        return (
            jsonify(
                {
                    "ok": False,
                    "error": "validation_error",
                    "message": "Username, email, password and plan must be text.",
                }
            ),
            400,
        )
    plan = (fields["plan"] or "free").strip().lower()
    if not Config.billing_stripe_enabled():
        plan = "free"
    uid, err_code, err_msg, wants_premium = register_general_app_user(
        fields["username"].strip(),
        fields["email"].strip(),
        fields["password"].strip(),
        plan=plan,
        min_password_len=Config.MIN_PASSWORD_LENGTH,
    )
    if err_code:
        status = 400
        if err_code == "duplicate_user":
            status = 409
        elif err_code == "registration_blocked":
            status = 403
        return (
            jsonify(
                {
                    "ok": False,
                    "error": err_code,
                    "message": err_msg,
                }
            ),
            status,
        )

    session.clear()
    if wants_premium:
        session["post_auth_intent"] = "premium"
    if not _finalize_app_session(int(uid)):
        return jsonify({"ok": False, "error": "registration_failed"}), 500

    u = get_user_profile(int(uid))
    if not u:
        return jsonify({"ok": False, "error": "registration_failed"}), 500
    return jsonify({"ok": True, "user": _auth_user_payload(u)})


def api_auth_logout():
    from backend.auth.session import revoke_current_sessions

    revoke_current_sessions()
    session.clear()
    return jsonify({"ok": True})




def _app_mfa_gone():
    """2FA removed: old bookmarks and session redirects land here."""
    if session.get("user_id"):
        return redirect(url_for("app_home"))
    return redirect(url_for("login_page"))


def mfa_qr_complete_gone():
    return _app_mfa_gone()


def mfa_qr_confirm_gone(token):
    return _app_mfa_gone()


def register(app) -> None:
    """Attach the auth routes to ``app`` keeping the original bare endpoint names."""
    app.add_url_rule("/login", endpoint="login_page", view_func=login_page, methods=["GET", "POST"])
    app.add_url_rule("/staff/login", endpoint="staff_login_page", view_func=staff_login_page, methods=["GET", "POST"])
    app.add_url_rule("/register", endpoint="register_page", view_func=register_page, methods=["GET", "POST"])
    app.add_url_rule("/verify-email", endpoint="verify_email_page", view_func=verify_email_page)
    app.add_url_rule("/resend-verification", endpoint="resend_verification", view_func=resend_verification, methods=["POST"])
    app.add_url_rule("/forgot-password", endpoint="forgot_password_page", view_func=forgot_password_page, methods=["GET", "POST"])
    app.add_url_rule("/reset-password", endpoint="reset_password_page", view_func=reset_password_page, methods=["GET", "POST"])
    app.add_url_rule("/logout", endpoint="logout_page", view_func=logout_page, methods=["POST"])
    app.add_url_rule("/api/auth/csrf", endpoint="api_auth_csrf", view_func=api_auth_csrf, methods=["GET"])
    app.add_url_rule("/api/auth/me", endpoint="api_auth_me", view_func=api_auth_me, methods=["GET"])
    app.add_url_rule("/api/auth/login", endpoint="api_auth_login", view_func=api_auth_login, methods=["POST"])
    app.add_url_rule("/api/auth/register", endpoint="api_auth_register", view_func=api_auth_register, methods=["POST"])
    app.add_url_rule("/api/auth/logout", endpoint="api_auth_logout", view_func=api_auth_logout, methods=["POST"])

    for _mfa_legacy_path in (
        "/mfa/choose",
        "/mfa/setup",
        "/mfa/verify",
        "/mfa/qr",
        "/mfa/qr-wait",
        "/mfa/qr-approve-png",
    ):
        app.add_url_rule(
            _mfa_legacy_path,
            endpoint=f"mfa_legacy_{_mfa_legacy_path.strip('/').replace('/', '_')}",
            view_func=_app_mfa_gone,
            methods=["GET", "POST"],
        )

    app.add_url_rule("/mfa/qr/complete", endpoint="mfa_qr_complete_gone", view_func=mfa_qr_complete_gone, methods=["POST"])
    app.add_url_rule("/mfa/qr-confirm/<path:token>", endpoint="mfa_qr_confirm_gone", view_func=mfa_qr_confirm_gone, methods=["GET", "POST"])
