"""Dealer locator + NHTSA recall lookup routes (HTML page and JSON APIs).

The NHTSA lookup itself lives in ``backend.enrichment.recalls_lookup`` and is
resolved through that module at call time (tests monkeypatch it there).
"""

from __future__ import annotations

import os

from flask import jsonify, make_response, render_template, request, session

from backend.billing.catalog import FEATURE_NEARBY_DEALERS
from backend.billing import access as paid_access
from backend.config import Config
from backend.enrichment import recalls_lookup
from backend.db.inventory_db import hidden_dealer_ids_for_user
from backend.routes._shared import _client_ip
from backend.utils.ip_rate_limit import allow_request
from backend.utils.runtime_env import is_production_env


def api_nearby_dealers():
    """Return dealerships within radius of a ZIP code (max 50 mi). Premium when billing enabled."""
    ok, err = paid_access.check_feature(FEATURE_NEARBY_DEALERS)
    if not ok:
        return jsonify(paid_access.denied_json(FEATURE_NEARBY_DEALERS, err, dealers=[])), 403
    from backend.listings.nearby_dealers import resolve_nearby_dealers_for_listings

    # Each distinct request reads whole inventory tables: cap the rate per account (per
    # address when there is no session).
    uid = session.get("user_id")
    if not allow_request(
        f"nearby-dealers-user:{uid}" if uid else f"nearby-dealers:{_client_ip()}",
        max_events=Config.RATE_LIMIT_NEARBY_DEALERS_PER_MIN,
        window_seconds=60.0,
    ):
        return jsonify({"ok": False, "error": "rate_limited", "dealers": []}), 429

    zip_code = (request.args.get("zip_code") or request.args.get("zip") or "").strip()
    # ``radius`` is what the listings picker sends; ``radius_miles`` is the name the
    # rest of the listings API uses. Accepting only one silently defaulted the other
    # caller to 50 mi, so the radius selector looked like it did nothing.
    radius_raw = request.args.get("radius")
    if radius_raw in (None, ""):
        radius_raw = request.args.get("radius_miles")
    try:
        radius = float(radius_raw or 50)
    except (ValueError, TypeError):
        radius = 50.0
    # NaN and non-positive values are not a radius: ``min(nan, 50)`` is nan, which no
    # distance comparison ever rejects, so the 50 mi scope would not apply.
    radius = 50.0 if not radius > 0 else min(radius, 50.0)
    if not zip_code:
        return jsonify({"ok": False, "dealers": []})
    q = (request.args.get("q") or request.args.get("search") or "").strip()
    # Signed-in users' hidden dealerships (profile -> Hidden dealerships) stay out of
    # the picker and its search, as they do on every other listings/geo endpoint.
    hidden_dealer_ids: set[str] = set()
    try:
        hidden_dealer_ids = hidden_dealer_ids_for_user(session.get("user_id"))
    except Exception:
        hidden_dealer_ids = set()
    payload = resolve_nearby_dealers_for_listings(
        zip_code=zip_code,
        radius_miles=radius,
        search_query=q or None,
        exclude_dealer_ids=hidden_dealer_ids or None,
    )
    return jsonify(payload)


def find_dealers_page():
    from backend.dealer.admin import onboarding_paused
    from backend.db.inventory_pg import is_inventory_postgres

    # N3.10b: /api/admin/dealer-onboard answers 409 while queue onboarding is
    # paused, so "Request scrape" is not drawn; site admins see the paused line.
    paused = onboarding_paused.QUEUE_ONBOARDING_PAUSED
    # Edge-cacheable for a request with no app cookie (backend/web/edge_cache.py): the
    # anonymous page renders no CSRF token (only the site-admin variant has the meta tag)
    # and no inline script.
    from backend.web.edge_cache import begin_edge_page, finish_edge_page

    begin_edge_page()
    return finish_edge_page(
        make_response(
            render_template(
                "find_dealers.html",
                site_admin_onboard=paid_access.is_site_admin(),
                dealer_onboard_enabled=not paused and is_inventory_postgres(),
                onboarding_paused_message=onboarding_paused.ONBOARDING_PAUSED_MESSAGE if paused else "",
            )
        )
    )


def api_nhtsa_recalls_lookup():
    """JSON NHTSA recall lookup for inline VDP (same inputs as /nhtsa-recalls)."""
    payload, status = recalls_lookup.nhtsa_recalls_lookup_payload(
        vin_raw=(request.args.get("vin") or "").strip(),
        make=request.args.get("make"),
        model=request.args.get("model"),
        year=request.args.get("year") or request.args.get("modelYear"),
        rate_key=f"nhtsa-recalls-api:{_client_ip()}",
    )
    return jsonify(payload), status


def nhtsa_recalls_lookup():
    """VIN recall lookup using NHTSA public API (auto-runs on page load)."""
    vin_raw = (request.args.get("vin") or "").strip()
    payload, status = recalls_lookup.nhtsa_recalls_lookup_payload(
        vin_raw=vin_raw,
        make=request.args.get("make"),
        model=request.args.get("model"),
        year=request.args.get("year") or request.args.get("modelYear"),
        rate_key=f"nhtsa-recalls:{_client_ip()}",
    )
    return render_template(
        "nhtsa_recalls.html",
        vin=payload.get("vin"),
        vin_raw=vin_raw,
        recalls=payload.get("recalls") or [],
        lookup_error=payload.get("error"),
        rate_limited=payload.get("error") == "rate_limited" or status == 429,
        vehicle_label=payload.get("vehicle_label"),
    )


# One Places circle covers ~31 mi; wider radii tile into 9 calls (SEC-A-008).
ANON_GOOGLE_RADIUS_MILES = 25.0


def api_dealer_locator():
    """Nearby car dealers: registry + optional Google Places (server-side)."""
    ip = _client_ip()
    if not allow_request(
        f"dealer-locator:{ip}",
        max_events=Config.RATE_LIMIT_DEALER_LOCATOR_PER_MIN,
        window_seconds=60.0,
    ):
        return jsonify({"ok": False, "error": "rate_limited", "dealers": []}), 429

    from backend.listings.dealer_locator import find_nearby_dealers

    lat = lon = None
    try:
        if request.args.get("lat") not in (None, "") and request.args.get("lon") not in (None, ""):
            lat = float(request.args.get("lat"))
            lon = float(request.args.get("lon"))
    except (TypeError, ValueError):
        lat = lon = None

    zip_code = (request.args.get("zip") or request.args.get("zip_code") or "").strip()
    city = (request.args.get("city") or "").strip()
    state = (request.args.get("state") or "").strip()
    try:
        radius = min(max(float(request.args.get("radius") or 25), 1.0), 50.0)
    except (TypeError, ValueError):
        radius = 25.0
    include_google = (request.args.get("include_google") or "1").strip().lower() not in (
        "0",
        "false",
        "no",
    )

    google_key = (os.environ.get("GOOGLE_MAPS_API_KEY") or "").strip()
    require_login = (os.environ.get("DEALER_LOCATOR_REQUIRE_LOGIN") or "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )
    if (
        require_login
        and is_production_env()
        and include_google
        and google_key
        and not session.get("user_id")
    ):
        return jsonify({"ok": False, "error": "login_required", "dealers": []}), 403

    payload = find_nearby_dealers(
        lat=lat,
        lon=lon,
        zip_code=zip_code or None,
        city=city or None,
        state=state or None,
        radius_miles=radius,
        include_google=include_google,
        # SEC-A-008: anonymous callers get one Places tile, not the 9-circle fan-out.
        google_radius_cap_miles=None if session.get("user_id") else ANON_GOOGLE_RADIUS_MILES,
    )
    status = 200 if payload.get("ok") else 400
    return jsonify(payload), status


def register(app) -> None:
    """Attach routes to ``app`` keeping the original bare endpoint names."""
    app.add_url_rule("/api/nearby-dealers", view_func=api_nearby_dealers)
    app.add_url_rule("/find-dealers", view_func=find_dealers_page)
    app.add_url_rule("/api/nhtsa-recalls", view_func=api_nhtsa_recalls_lookup, methods=["GET"])
    app.add_url_rule("/nhtsa-recalls", view_func=nhtsa_recalls_lookup)
    app.add_url_rule("/api/dealer-locator", view_func=api_dealer_locator)
