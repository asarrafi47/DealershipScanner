"""Sarrafi Collection — Flask web application."""

from backend.utils.project_env import load_project_dotenv

load_project_dotenv()

from backend.utils.kmac_vault import load_kmac_vault_secrets

load_kmac_vault_secrets()

# Central env access (single read point; see backend/config.py).
from backend.config import Config

import logging
import os
import sys
import time
from datetime import timedelta

from flask import Flask

from backend.auth.apple_oauth import bp as apple_oauth_bp
from backend.auth.google_oauth import bp as google_oauth_bp
from backend.billing.routes import bp as billing_bp
from backend.auth.phone.webhook import bp as twilio_webhook_bp
from backend.dealer.admin import store_admin_bp

# Site-admin hub pages (must load before first url_for in templates).
import backend.dealer.admin.data_quality_hub  # noqa: F401
import backend.dealer.admin.scanner_ops_hub  # noqa: F401

from backend.dealer.routes import bp as dealer_portal_bp
from backend.dev.console import register_dev_console
from backend.routes.ai_narrate_bp import ai_narrate_bp
from backend.routes.loop_api import bp as loop_api_bp
from backend.routes.mcp_api import bp as mcp_api_bp
from backend.routes.mcp_api import hide_while_disabled as mcp_hide_while_disabled
from backend.routes.ai_chat_bp import ai_chat_bp
from backend.routes.health import bp as health_api_bp
from backend.dev.routes import dev_bp
from backend.db.admin_users_db import init_admin_db
from backend.db.dealer_portal_db import init_dealer_portal_db
from backend.db.inventory_db import init_inventory_db
from backend.db.users_db import init_users_db
from backend.utils.client_ip import trust_proxy_headers
from backend.utils.runtime_env import is_production_env, session_cookie_secure_default

_logger = logging.getLogger(__name__)


from backend.web.security import register_security  # noqa: E402
from backend.web.static import register_static  # noqa: E402
from backend.web.templating import register_templating  # noqa: E402

app = Flask(
    __name__,
    template_folder="../frontend/templates",
    static_folder="../frontend/static",
)

_raw_secret = Config.secret_key_raw()
if is_production_env():
    # Empty (SEC-001), shorter than 16 characters, or the .env.example / a bare placeholder value: refuse.
    # A weaker key (16 to 31 characters, or one that starts like a placeholder) boots with a warning.
    from backend.utils.session_secret import assert_production_secret_key

    assert_production_secret_key(_raw_secret)
    app.secret_key = _raw_secret
else:
    import secrets as _secrets_mod
    app.secret_key = _raw_secret or _secrets_mod.token_hex(32)

# Cap JSON POST bodies (smart search, chat) and allow dealer multipart uploads (8 MiB+).
app.config["MAX_CONTENT_LENGTH"] = Config.MAX_REQUEST_BODY_BYTES

if trust_proxy_headers():
    # Railway's edge terminates TLS and sets X-Forwarded-Proto; without this the app
    # thinks it is served over http and builds http:// redirects and absolute URLs.
    # x_for stays 0: client_ip() reads X-Forwarded-For itself (TRUSTED_PROXY_HOPS).
    from werkzeug.middleware.proxy_fix import ProxyFix

    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=0, x_proto=1, x_host=0)

app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = session_cookie_secure_default()
# Card S10: the cookie lives 30 days; the per-role limits (shopper 30 days sliding, admin 12 hours and
# staff 14 days absolute) are applied by backend.auth.session.enforce_session_policy.
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=30)
app.config["SESSION_REFRESH_EACH_REQUEST"] = True
# Same signed-cookie session; after saving it, a response that set a cookie is never left
# publicly cacheable (backend/web/edge_cache.py, perf 2026-11-20).
from backend.web.edge_cache import EdgeSafeSessionInterface  # noqa: E402

app.session_interface = EdgeSafeSessionInterface()

# Static assets: year-long cache, ?v= cache-buster, precompressed siblings.
register_static(app)

from backend.utils.production_security import assert_production_security_config

assert_production_security_config()

from backend.db.inventory_pg import assert_inventory_backend_configured

assert_inventory_backend_configured()

init_users_db()
init_admin_db()
init_inventory_db()
init_dealer_portal_db()

from backend.scanner.job_queue import init_job_queue_schema
init_job_queue_schema()


def _prewarm_listings_inventory_cache() -> None:
    """
    Background-warm the EPA dictionary index a CAR page needs (well under a second).

    It used to go on to build the whole-fleet listings grid (214k cars, tens of
    seconds of Python, several GB resident). Owner decision 2026-09-28: the listings
    page asks for the shopper's radius only, served from the persisted card store
    (``grid_cards_repo``), so no process holds the fleet and there is nothing to
    prewarm. Deliberately left OFF -- do not add a grid prewarm back.
    """
    import threading

    def _run() -> None:
        try:
            from backend.enrichment.dictionary_catalog import _epa_paths_by_make_norm

            t0 = time.perf_counter()
            makes = len(_epa_paths_by_make_norm())
            _logger.info(
                "EPA dictionary index prewarmed (%d makes, %.1fs)",
                makes,
                time.perf_counter() - t0,
            )
        except Exception:
            _logger.exception("EPA dictionary index prewarm failed")

    threading.Thread(target=_run, name="listings-prewarm", daemon=True).start()
    _start_registry_backfill()


def _start_registry_backfill() -> None:
    """
    Run ``ensure_dealership_registry_backfill`` off the request path.

    It used to run inside the first GET /api/listings/geo-coords (~621 hosts x 0.34 s
    of seq scan, ~210 s once per process). The call is idempotent (process flag plus an
    UPDATE that only touches rows still unstamped) and the endpoint works without it.
    Skipped under pytest so importing the app never writes to a developer DB; set
    DS_SKIP_REGISTRY_BACKFILL=1 to opt out elsewhere.
    """
    import threading

    if "pytest" in sys.modules or os.environ.get("DS_SKIP_REGISTRY_BACKFILL"):
        return

    def _run() -> None:
        try:
            from backend.db.repositories.dealers_repo import (
                ensure_dealership_registry_backfill,
            )

            t0 = time.perf_counter()
            n = ensure_dealership_registry_backfill()
            _logger.info(
                "dealership_registry backfill done (%d rows, %.1fs)",
                n,
                time.perf_counter() - t0,
            )
        except Exception:
            _logger.exception("dealership_registry backfill failed")

    threading.Thread(target=_run, name="registry-backfill", daemon=True).start()


# Under gunicorn this runs in the ARBITER (--preload imports the app there), which
# would warm an index that serves nothing -- see gunicorn.conf.py, whose
# post_fork hook starts the prewarm in each worker instead. Everything else
# (run.py dev server, tests, one-off scripts) keeps the import-time behaviour.
if not os.environ.get("DS_GUNICORN_ARBITER"):
    _prewarm_listings_inventory_cache()
app.register_blueprint(dev_bp, url_prefix="/dev")
app.register_blueprint(store_admin_bp)

from backend.dealer.admin.operator_api import register_admin_operator_api

register_admin_operator_api(app)
app.register_blueprint(dealer_portal_bp)
app.register_blueprint(billing_bp)
app.register_blueprint(twilio_webhook_bp)  # POST /webhooks/twilio/verify; 404 unless TWILIO_WEBHOOK_ENABLED and TWILIO_AUTH_TOKEN are both set
app.register_blueprint(google_oauth_bp)
app.register_blueprint(apple_oauth_bp)
app.register_blueprint(ai_narrate_bp)
app.register_blueprint(loop_api_bp)  # /api/loop: 404 until LOOP_READ_TOKEN or LOOP_SUBMIT_TOKEN is set
app.register_blueprint(mcp_api_bp)  # /mcp (docs/connector/DESIGN.md): the app's own 404 until CONNECTOR_TOKENS is set
app.register_blueprint(ai_chat_bp)
app.register_blueprint(health_api_bp)
register_dev_console(app)

# Route modules extracted from this file. Each exposes ``register(app)`` and
# keeps the original bare endpoint names (templates, the CSRF hook, and the
# billing gate all match endpoints by bare name). Each module imports its
# helpers from their owning modules; tests patch them on the route module.
from backend.routes import admin_dealer_api as _admin_dealer_api_routes  # noqa: E402
from backend.routes import cars_pages as _cars_pages_routes  # noqa: E402
from backend.routes import community_api as _community_api_routes  # noqa: E402
from backend.routes import dealers_recalls as _dealers_recalls_routes  # noqa: E402
from backend.routes import dealer_reviews as _dealer_reviews_routes  # noqa: E402
from backend.routes import dealership_page as _dealership_page_routes  # noqa: E402
from backend.routes import fuel_api as _fuel_api_routes  # noqa: E402
from backend.routes import home_dashboard as _home_dashboard_routes  # noqa: E402
from backend.routes import listings_api as _listings_api_routes  # noqa: E402
from backend.routes import site_misc as _site_misc_routes  # noqa: E402

_site_misc_routes.register(app)
_home_dashboard_routes.register(app)
_listings_api_routes.register(app)
_cars_pages_routes.register(app)
_community_api_routes.register(app)
_dealers_recalls_routes.register(app)
_dealership_page_routes.register(app)
_dealer_reviews_routes.register(app)
_fuel_api_routes.register(app)
_admin_dealer_api_routes.register(app)

# App-wide hooks, in the original order (pinned by test_app_surface_golden):
# gzip after_request + context processor + filters + 404, then the CSP nonce,
# CSRF and billing-gate before_request hooks and the CSP headers after_request.
from backend.auth.session import register_session_policy  # noqa: E402

register_session_policy(app)  # card S10: first before_request hook (before CSP nonce, CSRF, device cookie)
app.before_request(mcp_hide_while_disabled)  # /mcp looks like an unknown path while the connector is off
register_templating(app)
register_security(app)

from backend.utils.device_id import register_device_cookie  # noqa: E402

register_device_cookie(app)


# Auth pages + /api/auth/* + MFA stubs, then account pages (bare endpoint names kept).
from backend.auth import pages as _auth_pages  # noqa: E402
from backend.auth.phone import routes as _phone_routes  # noqa: E402
from backend.routes import account as _account_routes  # noqa: E402

_auth_pages.register(app)
_phone_routes.register(app)
_account_routes.register(app)

# Outermost WSGI layer, registered last: Server-Timing on HTML/JSON responses and one
# reused inventory connection per request (backend/web/request_scope.py).
from backend.web.request_scope import register_request_scope  # noqa: E402

register_request_scope(app)
