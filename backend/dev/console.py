"""Developer-only HTTP UI for backend maintenance (dealers manifest, etc.)."""
from __future__ import annotations

import json
import logging
import os
import posixpath
import secrets
import subprocess
import threading
from functools import wraps
from urllib.parse import urlparse

from flask import (
    Blueprint,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)

from backend.utils.redirect_target import request_next_path
from backend.dev.dealers import DEALERS_PATH, load_dealers, save_dealers, validate_dealers, PROVIDERS
from backend.dev.pipeline_jobs import REPO_ROOT, pipeline_command, pipeline_out_dir, read_triage_row

bp = Blueprint("dev_console", __name__)
logger = logging.getLogger(__name__)


@bp.before_request
def _dev_console_csrf():
    """Every console request: console requests follow the /dev ``DEV_IP_ALLOWLIST`` setting first
    (/dev/manifest/* and /api/dev/*, the same rule as ``dev_bp``), then CSRF on mutating methods.
    One hook, so the app surface golden keeps its hook names."""
    from backend.dev.routes import _dev_client_ip_allowed
    from backend.utils.csrf import validate_csrf_form, validate_csrf_header

    if not _dev_client_ip_allowed(request):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": "forbidden", "reason": "dev_ip_allowlist"}), 403
        from werkzeug.exceptions import Forbidden

        raise Forbidden()
    ep = request.endpoint or ""
    if request.method not in ("POST", "PUT", "PATCH", "DELETE"):
        return
    if ep in ("dev_console.dev_login", "dev_console.dev_logout"):
        csrf_resp = validate_csrf_form()
        if csrf_resp is not None:
            return csrf_resp
    else:
        validate_csrf_header()


_PROJECT_ROOT = REPO_ROOT


def dev_console_enabled() -> bool:
    v = (os.environ.get("DEV_CONSOLE") or "").strip().lower()
    return v in ("1", "true", "yes", "on")


def _secret_configured() -> bool:
    return bool((os.environ.get("DEV_CONSOLE_SECRET") or "").strip())


_CONSOLE_AT = "dev_console_at"
_CONSOLE_NONCE = "dev_console_nonce"  # names this console session's logout mark (session_epoch)
_CONSOLE_LOGIN_PER_MIN = 10  # per client IP, every attempt
_CONSOLE_FAILS_GLOBAL_PER_MIN = 60  # wrong secrets from all IPs together; counts wrong secrets only


def _end_console_session() -> None:
    for key in ("dev_console_ok", _CONSOLE_AT, _CONSOLE_NONCE):
        session.pop(key, None)


def _session_ok() -> bool:
    """The secret was given in this session less than SESSION_HOURS_ADMIN hours ago, and the session
    was not logged out (its valid_after mark). A failed mark lookup refuses (fail closed)."""
    if not session.get("dev_console_ok"):
        return False
    from backend.auth.phone import session_epoch
    from backend.auth.session import _CLOCK_SKEW_S, _as_time, _now, session_hours_admin

    at = _as_time(session.get(_CONSOLE_AT))
    nonce = session.get(_CONSOLE_NONCE)
    now = _now()
    if (
        at is None
        or not isinstance(nonce, str)
        or not nonce
        or at > now + _CLOCK_SKEW_S
        or now - at > session_hours_admin() * 3600.0
    ):
        _end_console_session()
        return False
    try:
        mark = session_epoch.get_valid_after(session_epoch.console_epoch_id(nonce), strict=True)
    except session_epoch.EpochLookupFailed:
        return False
    if mark is not None and at < mark:
        _end_console_session()
        return False
    return True


_DISABLED_API = (
    "Developer console is disabled for this server process. "
    "Set environment variable DEV_CONSOLE=1 (e.g. export DEV_CONSOLE=1) and restart."
)


def _safe_manifest_next_url(next_url: str, *, default: str) -> str:
    """Post-login redirect: same-origin /dev/manifest paths only (SEC-021 style)."""
    from backend.utils.redirect_target import safe_local_redirect_path

    return safe_local_redirect_path(next_url, prefix="/dev/manifest") or default


def _dev_console_secret_required_block(*, api: bool):
    """DEV_CONSOLE=1 requires DEV_CONSOLE_SECRET in every environment (SEC-092)."""
    if not dev_console_enabled() or _secret_configured():
        return None
    if api:
        return jsonify({"ok": False, "error": "dev_console_secret_required"}), 404
    return render_template("dev_disabled.html"), 200


def dev_console_secret_required_in_production() -> bool:
    """True when manifest console is enabled in production but DEV_CONSOLE_SECRET is missing."""
    from backend.utils.runtime_env import is_production_env

    return bool(dev_console_enabled() and is_production_env() and not _secret_configured())


def require_dev_access(*, api: bool = False):
    def decorator(view):
        @wraps(view)
        def wrapped(*args, **kwargs):
            if not dev_console_enabled():
                if api:
                    return jsonify({"ok": False, "error": _DISABLED_API}), 404
                return render_template("dev_disabled.html"), 200
            blocked = _dev_console_secret_required_block(api=api)
            if blocked is not None:
                return blocked
            if _secret_configured() and not _session_ok():
                if api:
                    return jsonify({"ok": False, "error": "Unauthorized"}), 401
                return redirect(url_for("dev_console.dev_login", next=request_next_path(request.path)))
            return view(*args, **kwargs)

        return wrapped

    return decorator


@bp.route("/dev/manifest/login", methods=["GET", "POST"])
def dev_login():
    if not dev_console_enabled():
        return render_template("dev_disabled.html"), 200
    if not _secret_configured():
        return render_template("dev_disabled.html"), 200
    if _session_ok():
        return redirect(url_for("dev_console.dev_home"))
    error = None
    if request.method == "POST":
        from backend.utils.client_ip import client_ip
        from backend.utils.ip_rate_limit import allow_request

        too_many = render_template("dev_login.html", error="Too many attempts. Try again in a minute.")
        if not allow_request(
            f"dev_console_login:{client_ip(request)}", max_events=_CONSOLE_LOGIN_PER_MIN, window_seconds=60.0
        ):
            return too_many, 429
        provided = (request.form.get("secret") or "").strip()
        expected = (os.environ.get("DEV_CONSOLE_SECRET") or "").strip()
        if provided and expected and secrets.compare_digest(provided, expected):
            from backend.auth.session import _now

            session["dev_console_ok"] = True
            session[_CONSOLE_AT] = _now()
            session[_CONSOLE_NONCE] = secrets.token_urlsafe(16)
            raw_next = request.args.get("next") or url_for("dev_console.dev_home")
            nxt = _safe_manifest_next_url(raw_next, default=url_for("dev_console.dev_home"))
            return redirect(nxt)
        # The all-IP cap counts wrong secrets only.
        if not allow_request(
            "dev_console_login_fail:global", max_events=_CONSOLE_FAILS_GLOBAL_PER_MIN, window_seconds=60.0
        ):
            logger.warning("event=dev_console_login_global_cap")
            return too_many, 429
        error = "Invalid secret."
    return render_template("dev_login.html", error=error)


@bp.post("/dev/manifest/logout")
def dev_logout():
    if not dev_console_enabled():
        return render_template("dev_disabled.html"), 200
    nonce = session.get(_CONSOLE_NONCE)
    if isinstance(nonce, str) and nonce:
        # Logout ends the console session server-side (no store needed per secret).
        from backend.auth.phone import session_epoch

        session_epoch.revoke_user_sessions(session_epoch.console_epoch_id(nonce), reason=session_epoch.REASON_LOGOUT)
    _end_console_session()
    return redirect(url_for("dev_console.dev_login") if _secret_configured() else "/")


@bp.route("/dev/manifest")
@require_dev_access()
def dev_home():
    return render_template(
        "dev_manifest.html",
        providers=sorted(PROVIDERS),
        secret_gate=_secret_configured(),
    )


@bp.get("/api/dev/dealers")
@require_dev_access(api=True)
def api_dev_dealers_get():
    try:
        dealers = load_dealers()
    except (OSError, ValueError) as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    return jsonify({"ok": True, "dealers": dealers})


@bp.post("/api/dev/infer-dealer")
@require_dev_access(api=True)
def api_dev_infer_dealer():
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({"ok": False, "error": "json_object"}), 400
    raw_url = (data.get("url") or data.get("site_url") or "").strip()
    if not raw_url:
        return jsonify({"ok": False, "error": "Missing url"}), 400
    pasted = data.get("html")
    pasted_str = pasted.strip() if isinstance(pasted, str) else None
    try:
        timeout = float(os.environ.get("DEV_INFER_TIMEOUT", "20"))
    except ValueError:
        timeout = 20.0
    timeout = max(5.0, min(timeout, 60.0))
    try:
        from backend.dev.dealer_url_infer import infer_dealer_from_url
    except ImportError as e:
        return jsonify(
            {
                "ok": False,
                "error": (
                    "Look-up dependencies missing (install beautifulsoup4 and requests). "
                    f"Details: {e}"
                ),
            }
        ), 503
    result = infer_dealer_from_url(raw_url, html=pasted_str, timeout=timeout)
    if not result.get("ok"):
        return jsonify({"ok": False, "error": result.get("error", "Inference failed")}), 400
    return jsonify(
        {
            "ok": True,
            "dealer": result["dealer"],
            "hints": result.get("hints") or [],
            "final_url": result.get("final_url"),
        }
    )


@bp.put("/api/dev/dealers")
@require_dev_access(api=True)
def api_dev_dealers_put():
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({"ok": False, "error": "json_object"}), 400
    rows = data.get("dealers")
    if rows is None:
        return jsonify({"ok": False, "error": "Missing dealers array"}), 400
    try:
        validated = validate_dealers(rows)
        save_dealers(validated)
    except (OSError, ValueError) as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    return jsonify({"ok": True, "dealers": validated})


def _run_scanner_subprocess(dealer_id: str) -> None:
    """Blocking: run the HTTP-only dealer pipeline for one manifest row (background thread).

    ``backend/scripts/dealer_pipeline.py`` is the per-dealer loop (recipe -> scan ->
    NHTSA -> assess -> dealer logs); it replaced the bare ``scanner.py --dealer-id`` run
    so a console scan leaves the same logs as a fleet scan.
    """
    out_dir = pipeline_out_dir(f"console_{dealer_id}")
    logger.info("Dealer pipeline starting: dealer_id=%s out=%s", dealer_id, out_dir)
    try:
        proc = subprocess.run(
            pipeline_command(dealer_id, out_dir, manifest_path=DEALERS_PATH),
            cwd=str(_PROJECT_ROOT),
            env=os.environ.copy(),
        )
        row = read_triage_row(out_dir, dealer_id) or {}
        logger.info(
            "Dealer pipeline finished: dealer_id=%s exit_code=%s verdict=%s reason=%s",
            dealer_id,
            proc.returncode,
            row.get("verdict"),
            row.get("reason"),
        )
    except Exception:
        logger.exception("Dealer pipeline failed for dealer_id=%s", dealer_id)


def _scan_dealer_error(
    code: str,
    message: str,
    *,
    dealer_id_received: str = "",
    status: int = 400,
) -> tuple:
    """Structured JSON for /api/dev/scan-dealer failures."""
    return (
        jsonify(
            {
                "ok": False,
                "code": code,
                "message": message,
                "dealer_id": dealer_id_received,
            }
        ),
        status,
    )


@bp.post("/api/dev/scan-dealer")
@require_dev_access(api=True)
def api_dev_scan_dealer():
    """Start the dealer pipeline for one manifest row in a background thread (non-blocking HTTP)."""
    raw_body = request.get_data(cache=True) or b""

    if not raw_body.strip():
        return _scan_dealer_error(
            "missing_payload",
            "Request body is empty. Send JSON: {\"dealer_id\": \"<slug>\"} with Content-Type: application/json.",
            dealer_id_received="",
        )

    try:
        raw_text = raw_body.decode("utf-8")
    except UnicodeDecodeError:
        return _scan_dealer_error(
            "invalid_json_shape",
            "Request body must be UTF-8 text containing a JSON object.",
            dealer_id_received="",
        )

    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError as e:
        return _scan_dealer_error(
            "invalid_json_shape",
            f"Request body is not valid JSON: {e}. Expected an object like {{\"dealer_id\": \"long-beach-bmw\"}}.",
            dealer_id_received="",
        )

    if not isinstance(parsed, dict):
        return _scan_dealer_error(
            "invalid_json_shape",
            "JSON body must be an object with a string field \"dealer_id\", e.g. "
            '{"dealer_id": "long-beach-bmw"}.',
            dealer_id_received="",
        )

    if "dealer_id" not in parsed:
        return _scan_dealer_error(
            "missing_dealer_id",
            'Missing required field "dealer_id". Send: {"dealer_id": "<slug-from-dealers-json>"}.',
            dealer_id_received="",
        )

    raw_id = parsed["dealer_id"]
    if not isinstance(raw_id, str):
        return _scan_dealer_error(
            "invalid_json_shape",
            '"dealer_id" must be a string (the dealer slug saved in dealers.json).',
            dealer_id_received=str(raw_id),
        )

    dealer_id_requested = raw_id.strip()
    dealer_id_key = dealer_id_requested.lower()
    if not dealer_id_key:
        return _scan_dealer_error(
            "missing_dealer_id",
            '"dealer_id" is empty after trimming. Enter the slug in the row, click Save changes, then Scan.',
            dealer_id_received="",
        )

    if not DEALERS_PATH.is_file():
        return _scan_dealer_error(
            "dealers_file_missing",
            f"dealers.json is missing at {DEALERS_PATH}. Click “Save changes” in the dev console to create it.",
            dealer_id_received=dealer_id_requested,
        )

    try:
        dealers = load_dealers()
    except (OSError, ValueError) as e:
        return _scan_dealer_error(
            "invalid_json_shape",
            f"dealers.json exists but could not be loaded: {e}",
            dealer_id_received=dealer_id_requested,
        )

    canonical_by_lower: dict[str, str] = {}
    for d in dealers:
        if not isinstance(d, dict):
            continue
        did = (d.get("dealer_id") or "").strip()
        if not did:
            continue
        canonical_by_lower.setdefault(did.lower(), did)

    if dealer_id_key not in canonical_by_lower:
        if not canonical_by_lower:
            return _scan_dealer_error(
                "dealer_id_not_found",
                "Dealer ID was not found in dealers.json (file has no dealer rows). "
                "Click “Save changes” to persist your table, then try Scan again.",
                dealer_id_received=dealer_id_requested,
            )
        return _scan_dealer_error(
            "dealer_id_not_found",
            "Dealer ID was not found in dealers.json. "
            "If you just added this row, click “Save changes” first. Otherwise check the slug matches the saved row.",
            dealer_id_received=dealer_id_requested,
        )

    dealer_id = canonical_by_lower[dealer_id_key]

    thread = threading.Thread(
        target=_run_scanner_subprocess,
        args=(dealer_id,),
        name=f"scanner-{dealer_id}",
        daemon=True,
    )
    thread.start()
    return (
        jsonify(
            {
                "ok": True,
                "code": "scan_accepted",
                "dealer_id": dealer_id,
                "message": (
                    f"Scan accepted for {dealer_id!r} (HTTP 202). "
                    "Running python -m backend.scripts.dealer_pipeline --dealers in the background "
                    "(HTTP-only scan, NHTSA check, dealer logs under workspace/dealer_logs/); "
                    "watch this server terminal for the verdict."
                ),
            }
        ),
        202,
    )


def register_dev_console(app) -> None:
    """Always attach routes so /dev can explain how to enable the console."""
    app.register_blueprint(bp)
