"""Request security hooks: CSP nonce, CSRF, the paid-org billing gate, security headers.

Moved out of ``backend/main.py`` (monolith audit 2026-10-01, W1). The CSRF hook
matches bare endpoint names; a new state-changing route must be added to one of
the lists below (or match a prefix rule) to be protected.
``backend/tests/test_csrf_coverage.py`` fails on any POST/PUT/PATCH/DELETE rule
that is neither covered here nor classified there (own blueprint hook, in-view
check, signature-verified webhook, or redirect-only MFA stub).
"""

from __future__ import annotations

import inspect
import secrets

from flask import Flask, abort, g, redirect, request, session, url_for

from backend.auth.session import (
    billing_enabled as _billing_enabled,
    require_paid_org_session as _require_paid_org_session,
    session_belongs_to_paid_org as _session_belongs_to_paid_org,
)
from backend.auth.phone import config as _phone_config
from backend.auth.phone.endpoints import (
    PHONE_FLAG_PATHS,
    PHONE_FORM_POST_ENDPOINTS,
    PHONE_HEADER_POST_ENDPOINTS,
)
from backend.billing import access as paid_access
from backend.config import Config
from backend.utils.csrf import validate_csrf_form, validate_csrf_header
from backend.utils.device_id import ensure_device_cookie, wants_device_cookie
from backend.utils.runtime_env import is_production_env, session_cookie_secure_default

if not (validate_csrf_header.__code__.co_flags & inspect.CO_VARARGS):
    raise ImportError(
        "backend.utils.csrf.validate_csrf_header must be defined with *args (see repo csrf.py). "
        "Restart the server after git pull; check PYTHONPATH is not shadowing backend/utils/csrf.py."
    )


def _per_request_csp_nonce() -> None:
    g.csp_nonce = secrets.token_urlsafe(16)


def use_nonce_free_csp() -> None:
    """Serve this page with ``script-src 'self'`` and no nonce (perf 2026-11-20).

    Call from a view BEFORE it renders, for a page with no inline script that may be
    cached at the edge (``backend/web/edge_cache.py``): a cached copy would otherwise
    freeze one visitor's nonce for everyone. Templates then render ``nonce=""`` on their
    external ``<script src>`` tags, which ``'self'`` allows; an inline script on such a
    page is blocked, which is the point. Every other directive is unchanged.
    """
    g.csp_nonce = ""
    g.csp_nonce_free = True


def allow_turnstile_csp() -> None:
    """Let this response load the Cloudflare Turnstile widget (card S8: the phone sign-in pages).

    Call from a view BEFORE it returns. The phone page is also served at ``/login`` (endpoint
    ``login_page``) while phone sign-in is on, so the origin cannot be tied to an endpoint name
    without loosening ``/login`` while the flag is off; a request-scoped marker (read by
    ``_csp_headers``) keeps the strict policy everywhere the view did not ask for the widget.
    """
    g.csp_turnstile = True


# State-changing JSON routes served on DELETE. The browser clients already send
# X-CSRF-Token on these; SameSite=Lax and the absence of CORS kept them safe,
# this makes the token mandatory too (security review 2026-09-28).
_CSRF_HEADER_DELETE_ENDPOINTS = frozenset({
    "api_saved_searches_delete",
    "api_hidden_dealers_remove",
    "api_search_history_delete",
    "api_search_history_clear",
})

# POST endpoints whose HTML forms carry the csrf_token field.
_CSRF_FORM_POST_ENDPOINTS = (
    "login_page",
    "register_page",
    "logout_page",
    "verify_email_page",
    "resend_verification",
    "forgot_password_page",
    "reset_password_page",
    "account_password_page",
    "account_profile_page",
    "dev.admin_login",
    "dev.admin_register",
    "dev.admin_logout",
    "dealership_submit_review",
    "dealership_report_review",
    # Phone sign-in (card S8) and the old password form's new address while it is on.
    *PHONE_FORM_POST_ENDPOINTS,
)

# POST endpoints called from JS with the X-CSRF-Token header.
_CSRF_HEADER_POST_ENDPOINTS = (
    "api_search_smart",
    "api_car_chat",
    "api_compare_chat",
    "ai_chat_bp.api_ai_chat",
    "api_toggle_save",
    "api_saved_searches_create",
    "api_hidden_dealers_add",
    "api_session_listings_geo",
    "api_car_packages_ensure",
    "api_car_vehicle_history_intelligence",
    "api_auth_login",
    "api_auth_register",
    "api_auth_logout",
    *PHONE_HEADER_POST_ENDPOINTS,
    "api_admin_dealer_onboard",
    "api_admin_dealer_job_retry",
    "api_admin_dealer_job_smart_retry",
    "api_admin_dealer_job_diagnose",
)


# POST endpoints that are deliberately NOT in any CSRF list above because the caller is a server,
# not a browser, and the request proves itself with a vendor signature instead of a token:
#   billing.stripe_webhook, billing.premium_webhook  (Stripe-Signature, backend/billing/routes.py)
#   twilio_webhook.twilio_verify_webhook  (X-Twilio-Signature checked against the public URL,
#       backend/auth/phone/webhook.py; 403 on a bad or missing signature, 404 while the phone
#       callbacks are off). backend/tests/test_csrf_coverage.py (EXEMPT) is the one list of them: it
#       classifies each as ``exempt`` and checks the view's source for its signature check.

# Endpoint-name prefixes whose POST forms carry the csrf_token field.
_CSRF_FORM_POST_PREFIXES = ("dealer_portal.", "store_admin.")

# Site-admin operator JSON API (backend/dealer/admin/operator_api.py). dev.js
# ``devFetch`` sends X-CSRF-Token on every non-GET call, so the header is
# required on its POST routes and on its DELETE routes
# (``api_admin_operator_delete_incomplete_car``,
# ``api_admin_operator_api_delete_dealer``; P3.4, 2026-10-18).
_CSRF_HEADER_PREFIXES = ("api_admin_operator_",)


def _csrf_mutating_requests():
    ep = request.endpoint or ""
    if request.path in PHONE_FLAG_PATHS and not _phone_config.enabled():
        # Phone sign-in is off: these paths do not exist, for any method, and the answer is decided
        # before the token check, so a POST without a token cannot be told from one to a missing page.
        # Werkzeug would otherwise answer a wrong method with 405 and OPTIONS with 200 (this hook runs
        # before that is raised). The device cookie is still set, as for any other 404 on these paths.
        if wants_device_cookie(request.path):
            ensure_device_cookie(request)
        abort(404)
    if request.method == "DELETE":
        # Only a logged-in session can be forged cross-site; anonymous callers
        # get the view's own 401/403 rather than a 403 about a token they lack.
        header_protected = ep in _CSRF_HEADER_DELETE_ENDPOINTS or ep.startswith(_CSRF_HEADER_PREFIXES)
        if header_protected and session.get("user_id"):
            validate_csrf_header()
        return None
    if request.method != "POST":
        return None
    if ep in _CSRF_FORM_POST_ENDPOINTS or ep.startswith(_CSRF_FORM_POST_PREFIXES):
        csrf_resp = validate_csrf_form()
        if csrf_resp is not None:
            return csrf_resp
    elif ep in _CSRF_HEADER_POST_ENDPOINTS or ep.startswith(_CSRF_HEADER_PREFIXES):
        validate_csrf_header()
    return None


def _billing_gate_paid_routes():
    if not _billing_enabled():
        return None
    ep = request.endpoint or ""
    if not ep:
        return None
    if ep in ("login_page", "register_page", "logout_page", "favicon"):
        return None
    if str(ep).startswith("google_oauth."):
        return None
    if str(ep).startswith("apple_oauth."):
        return None
    if str(ep).startswith("dev.") or str(ep).startswith("billing."):
        return None
    if not session.get("user_id"):
        return None
    if paid_access.is_site_admin():
        return None
    if not _session_belongs_to_paid_org():
        return None
    if ep in ("app_home", "dashboard") or str(ep).startswith("dealer_portal.") or str(ep).startswith("store_admin."):
        if not _require_paid_org_session():
            return redirect(url_for("billing.billing_required"))
    return None


def _csp_enforce_wanted() -> bool:
    v = Config.csp_enforce_raw()
    if v in ("0", "false", "no", "off"):
        return False
    if v in ("1", "true", "yes", "on"):
        return True
    return is_production_env()


# Cloudflare Turnstile (card S19): its script and its frame load from this origin, and only on
# the pages that show the widget (``TURNSTILE_PAGE_ENDPOINTS``); every other page keeps the
# strict policy.
TURNSTILE_ORIGIN = "https://challenges.cloudflare.com"
TURNSTILE_PAGE_ENDPOINTS = frozenset({"dealer_portal.dealer_register"})


def _csp_header_value_enforced(nonce: str | None, *, turnstile: bool = False) -> str:
    # style-src: 'unsafe-inline' for existing inline style="" attributes; script nonces for all script elements.
    # nonce None/"": the nonce-free policy of use_nonce_free_csp() (script-src 'self' only).
    extra = f" {TURNSTILE_ORIGIN}" if turnstile else ""
    script_nonce = f" 'nonce-{nonce}'" if nonce else ""
    return (
        "default-src 'self'; "
        "base-uri 'self'; "
        "form-action 'self'; "
        "frame-ancestors 'none'; "
        "object-src 'none'; "
        f"frame-src 'self'{extra}; "
        "img-src 'self' data: https: http: blob:; "
        "font-src 'self' data:; "
        "style-src 'self' 'unsafe-inline'; "
        "style-src-elem 'self'; "
        f"script-src 'self'{script_nonce}{extra}; "
        "connect-src 'self' https://tile.openstreetmap.org; "
        "worker-src 'self'; "
    )


# Report-only CSP (SEC-032): opt-in via CSP_REPORT_ONLY=1; use for violation collection when not enforcing.
_CSP_REPORT_ONLY = (
    "default-src 'self'; "
    "base-uri 'self'; "
    "form-action 'self'; "
    "frame-ancestors 'none'; "
    "object-src 'none'; "
    "img-src 'self' data: https: http: blob:; "
    "font-src 'self' data:; "
    "style-src 'self' 'unsafe-inline'; "
    "style-src-elem 'self'; "
    "script-src 'self'; "
    "connect-src 'self' https://tile.openstreetmap.org; "
    "worker-src 'self'; "
)


def _csp_headers(response):
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    if session_cookie_secure_default():
        response.headers.setdefault(
            "Strict-Transport-Security",
            "max-age=31536000; includeSubDomains",
        )
    if _csp_enforce_wanted():
        nonce = (getattr(g, "csp_nonce", None) or "") or ""
        nonce_free = bool(getattr(g, "csp_nonce_free", False))
        if (nonce or nonce_free) and not response.headers.get("Content-Security-Policy"):
            response.headers["Content-Security-Policy"] = _csp_header_value_enforced(
                None if nonce_free else nonce,
                turnstile=(request.endpoint or "") in TURNSTILE_PAGE_ENDPOINTS
                or bool(getattr(g, "csp_turnstile", False)),
            )
        return response
    if Config.csp_report_only_enabled():
        if not response.headers.get("Content-Security-Policy-Report-Only"):
            response.headers["Content-Security-Policy-Report-Only"] = _CSP_REPORT_ONLY
    return response


# Pages and JSON that show one signed-in person's own data (profile, saved cars, dealer and
# admin consoles). A browser may keep a copy of these for its Back button, so after sign-out the
# next person on that device could page back into them; for a signed-in viewer they are sent
# ``private, no-store``. Public pages are deliberately not in this list: they keep their own
# headers and stay eligible for the back/forward cache (see ``edge_cache.PRIVATE_CACHE_CONTROL``).
_PRIVATE_PAGE_PREFIXES = (
    "/account",
    "/admin",
    "/dealer",
    "/inventory",
    "/home",
    "/dashboard",
    "/api/auth",
    "/api/profile",
    "/api/saved-cars",
    "/api/saved-searches",
)
_PRIVATE_PAGE_MIMETYPES = ("text/html", "application/json")


def _no_store_for_signed_in_pages(response):
    path = request.path
    if not any(path == p or path.startswith(p + "/") for p in _PRIVATE_PAGE_PREFIXES):
        return response
    if response.headers.get("Cache-Control") or response.mimetype not in _PRIVATE_PAGE_MIMETYPES:
        return response  # a route that chose its own caching keeps it
    if session.get("user_id") or session.get("admin_user_id"):
        response.headers["Cache-Control"] = "private, no-store"
    return response


def register_security(app: Flask) -> None:
    """Install, in this order: CSP nonce, CSRF, billing gate (before); CSP headers (after)."""
    app.before_request(_per_request_csp_nonce)
    app.before_request(_csrf_mutating_requests)
    app.before_request(_billing_gate_paid_routes)
    app.after_request(_csp_headers)
    app.after_request(_no_store_for_signed_in_pages)
