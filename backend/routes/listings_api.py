"""Listings pages + listings/search/geo/saved-cars JSON APIs.

Inventory accessors (``get_saved_car_ids``, ``get_cars_by_ids``,
``serialize_cars_for_listings_grid``, ``get_car_by_id``, ...) are imported from
``backend.db.inventory_db`` and looked up as globals of this module at request
time, so tests patch them here (``backend.routes.listings_api.<name>``).
"""

from __future__ import annotations

import gzip
import logging
import os
import threading
from collections import OrderedDict
from typing import Any, NamedTuple

from flask import current_app, jsonify, make_response, redirect, render_template, request, session, url_for

from backend.billing.catalog import FEATURE_MARKET_INTEL, FEATURE_SAVED_SEARCHES
from backend.db.inventory_db import (
    get_filter_options,
    listings_geo_coords_maps,
)
from backend.db.inventory_pg import is_inventory_postgres
from backend.listings.geo_session import apply_listings_geo_to_session
from backend.listings.routes import listings_page
from backend.billing import access as paid_access
from backend.config import Config
from backend.db.inventory_db import (
    clear_search_history,
    create_saved_search,
    delete_saved_search,
    delete_search_history_entry,
    get_car_by_id,
    get_cars_by_ids,
    get_saved_car_ids,
    hidden_dealer_ids_for_user,
    hide_dealer,
    is_car_saved,
    list_hidden_dealers,
    list_saved_searches,
    list_search_history,
    record_search_history,
    save_car,
    serialize_cars_for_listings_grid,
    unhide_dealer,
    unsave_car,
)
from backend.db.repositories.saved_cars_repo import count_saved_cars, max_saved_cars_per_user
from backend.db.repositories.saved_searches_repo import SavedSearchLimitReached
from backend.routes._shared import _client_ip
from backend.utils.ip_rate_limit import allow_request
from backend.utils.query_parser import parse_natural_query
from backend.utils.stream_gzip import gzip_stream

# Hard bound on free-text search input. The parser fans out over every distinct
# make/model/trim in inventory and the remainder feeds the embedding model, so
# an unbounded string amplifies both CPU and paid-API cost. Matches the
# parser's own internal truncation (query_parser.py).
_SMART_QUERY_MAX_LEN = 200

_logger = logging.getLogger(__name__)


def _listings_client_poll_ms() -> int:
    """Optional client refresh of ``/api/listings/cars`` (0 = off)."""
    raw = (os.environ.get("LISTINGS_CLIENT_POLL_MS") or "0").strip() or "0"
    try:
        return max(0, int(raw.split()[0]))
    except (TypeError, ValueError, IndexError):
        return 0


def search():
    """Backward-compatible alias: inventory search lives at ``/listings``."""
    dest = url_for("listings")
    qs = request.query_string.decode("utf-8")
    if qs:
        dest = f"{dest}?{qs}"
    return redirect(dest, code=302)


def listings():
    return listings_page(listings_poll_ms=_listings_client_poll_ms())


def premium_page():
    from backend.billing.catalog import plan_display_list, pricing_rows
    from backend.billing.entitlements import FEATURE_LABELS
    from backend.billing.stripe_billing import billing_enabled as stripe_billing_enabled

    welcome_source = session.pop("auth_welcome_source", None)
    embed = request.args.get("embed") in ("1", "true", "yes")
    return render_template(
        "premium.html",
        auth_welcome_source=welcome_source,
        premium_embed=embed,
        subscription_plans=plan_display_list(),
        billing_enabled=stripe_billing_enabled(),
        current_plan_id=(session.get("subscription_plan_id") or "").strip().lower() or None,
        feature_labels=FEATURE_LABELS,
        pricing_rows=pricing_rows(),
    )


def api_session_listings_geo():
    """Remember ZIP + radius for dashboard recommendations (session cookie)."""
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"ok": False, "error": "json_object"}), 400
    zip_code = str(body.get("zip_code") or "").strip()
    try:
        radius_mi = float(body.get("radius"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "bad_radius"}), 400
    if not apply_listings_geo_to_session(session, zip_code, radius_mi):
        return jsonify({"ok": False, "error": "invalid_zip_or_radius"}), 400
    return jsonify({"ok": True})


def api_listings_filter_options():
    """Facet metadata for listings filters (same source as the listings page sidebar)."""
    opts = get_filter_options()
    return jsonify(
        {
            "ok": True,
            "makes": opts.get("makes") or [],
            "model_rows": opts.get("model_rows") or [],
            "trim_rows": opts.get("trim_rows") or [],
            "fuel_types": opts.get("fuel_types") or [],
            "cylinders": opts.get("cylinders") or [],
            "transmissions": opts.get("transmissions") or [],
            "drivetrains": opts.get("drivetrains") or [],
            "forced_inductions": opts.get("forced_inductions") or [],
            "body_styles": opts.get("body_styles") or [],
            "exterior_colors": opts.get("exterior_colors") or [],
            "interior_colors": opts.get("interior_colors") or [],
            "package_rows": opts.get("package_rows") or [],
            "all_package_names": opts.get("all_package_names") or [],
        }
    )


def api_listings_facets():
    """Cascade table + long facet lists for the listings page (no per-user data).

    ``?v=`` is the payload digest the page links (``backend/listings/facets_payload.py``):
    a matching request is ``immutable`` for a year in the browser and any shared cache;
    any other ``v`` (a page rendered before the facets changed) gets the current body
    with a short shared lifetime. Never touches the session, so no cookie is set."""
    from backend.listings.facets_payload import get_facets_payload

    payload = get_facets_payload()
    if (request.args.get("v") or "") == payload.version:
        cache_control = "public, max-age=31536000, immutable"
    else:
        cache_control = "public, max-age=60"
    inm = (request.headers.get("If-None-Match") or "").strip()
    if inm and inm in (payload.etag, "W/" + payload.etag):
        resp = make_response("", 304)
    elif "gzip" in (request.headers.get("Accept-Encoding") or "").lower():
        resp = make_response(payload.gz_body)
        resp.headers["Content-Encoding"] = "gzip"
        resp.headers["Content-Type"] = "application/json"
    else:
        resp = make_response(gzip.decompress(payload.gz_body))
        resp.headers["Content-Type"] = "application/json"
    resp.headers["ETag"] = payload.etag
    # A request that carries the session cookie can get it back refreshed (permanent session,
    # SESSION_REFRESH_EACH_REQUEST), and a response with Set-Cookie must never be shareable:
    # keep the same lifetime for this browser only (review 2026-11-20).
    if current_app.config.get("SESSION_COOKIE_NAME", "session") in request.cookies:
        cache_control = cache_control.replace("public", "private", 1)
    resp.headers["Cache-Control"] = cache_control
    resp.headers["Vary"] = "Accept-Encoding"
    # The session policy hook reads the session of every request that carries a cookie,
    # and Flask then adds ``Vary: Cookie`` on save. This body never depends on the cookie,
    # and a rolling session cookie would make the browser refetch a year-immutable file.
    if not session.modified:
        session.accessed = False
    return resp


def api_listings_geo_coords():
    """Lazy ZIP + dealer coordinate maps for listings radius filtering."""
    maps = listings_geo_coords_maps()
    resp = make_response(
        jsonify(
            {
                "ok": True,
                "zip_coords": maps.get("zip_coords") or {},
                "dealer_coords": maps.get("dealer_coords") or {},
                # registry_coords is built server-side and read by the client
                # (carGeoCoords → REGISTRY_COORDS[regId]); it was omitted here, so
                # the by-registry-id coordinate path was dead and those dealers'
                # cars were dropped from radius search.
                "registry_coords": maps.get("registry_coords") or {},
                "registry_id_by_host": maps.get("registry_id_by_host") or {},
            }
        )
    )
    resp.headers["Cache-Control"] = "private, max-age=300"
    return resp


LISTINGS_RADIUS_MIN_MI = 5.0
LISTINGS_RADIUS_MAX_MI = 250.0
LISTINGS_RADIUS_DEFAULT_MI = 50.0


def clamp_listings_radius(raw) -> float:
    """Radius for the scoped grid: 5..250 mi, 50 when absent or unparseable."""
    try:
        r = float(raw)
    except (TypeError, ValueError):
        return LISTINGS_RADIUS_DEFAULT_MI
    if r != r or r in (float("inf"), float("-inf")):
        return LISTINGS_RADIUS_DEFAULT_MI
    return max(LISTINGS_RADIUS_MIN_MI, min(LISTINGS_RADIUS_MAX_MI, r))


# The radii the listings page offers. The scoped grid snaps a requested radius UP to
# the nearest of these (a superset the client narrows by the exact radius), so the
# scope cache / build-lock key space is five values per ZIP, not every float a
# client can send (radius=49.99, 50.01, ... would each build and cache a body).
LISTINGS_RADIUS_OPTIONS_MI = (10.0, 25.0, 50.0, 100.0, 250.0)


def snap_listings_radius(raw) -> float:
    """Clamp *raw* (see :func:`clamp_listings_radius`), then snap it up to the
    nearest :data:`LISTINGS_RADIUS_OPTIONS_MI` value (max 250)."""
    r = clamp_listings_radius(raw)
    for opt in LISTINGS_RADIUS_OPTIONS_MI:
        if r <= opt:
            return opt
    return LISTINGS_RADIUS_OPTIONS_MI[-1]


# Versioned shape of the area-scoped listings responses (see backend/mobile/contract.py
# LISTINGS_AREA_CONTRACT). v1 was the whole fleet with no parameters; v2 (2026-09-28)
# is scoped to a ZIP + radius and never ships the fleet.
LISTINGS_API_VERSION = 2


def _area_required_response(results_key: str):
    """The documented no-area answer (contract v2): a 400 whose body still carries an
    empty result list, so a native decoder reads an explicit "no area" rather than a
    malformed payload. Never the whole fleet."""
    return (
        jsonify(
            {
                "ok": False,
                "error": "zip_required",
                "area_required": True,
                "api_version": LISTINGS_API_VERSION,
                results_key: [],
            }
        ),
        400,
    )


def _normalize_zip(raw: str) -> str:
    digits = "".join(ch for ch in (raw or "") if ch.isdigit())
    return digits[:5] if len(digits) >= 5 else ""


class _CarsScopeEntry(NamedTuple):
    token: Any
    store_gen: int | None  # set while the body contains stale cards awaiting refresh
    etag: str
    gz_body: bytes
    count: int
    # monotonic time at which this body was first found behind the current token (set by
    # the request that noticed); None while it is current. Bounds how long it is served.
    stale_since: float | None = None
    # Compact facet index of the body's cards for the server-rendered /listings page
    # (backend/listings/ssr_grid.py); None when it could not be built.
    ssr_index: Any = None


def _entry_bytes(entry: _CarsScopeEntry) -> int:
    idx = entry.ssr_index
    return len(entry.gz_body) + (int(getattr(idx, "nbytes", 0)) if idx is not None else 0)


# Gzipped scoped bodies, keyed by (zip, radius, hidden-dealer set). Bounded by entry
# count AND total bytes: the largest metro is ~3-4 MB gzipped, so 64 entries of that
# would be ~250 MB; the byte cap keeps the worst case well under that.
_CARS_SCOPE_MAX_ENTRIES = 64
_CARS_SCOPE_MAX_BYTES = 96 * 1024 * 1024
_cars_scope_cache: "OrderedDict[tuple, _CarsScopeEntry]" = OrderedDict()
_cars_scope_bytes = 0
_cars_scope_lock = threading.Lock()
# One build per scope key at a time: concurrent shoppers in the same metro wait for
# the first build instead of all running it. A fixed array of striped locks, never a
# growing dict that is pruned: pruning could drop a lock another thread holds or
# waits on, and two builds of the same scope would then run at once. Two scopes that
# hash to the same stripe merely serialize.
_CARS_SCOPE_BUILD_STRIPES = 64
_cars_scope_build_locks: tuple[threading.Lock, ...] = tuple(
    threading.Lock() for _ in range(_CARS_SCOPE_BUILD_STRIPES)
)


def _cars_scope_build_lock(key: tuple) -> threading.Lock:
    return _cars_scope_build_locks[hash(key) % _CARS_SCOPE_BUILD_STRIPES]


def _cars_scope_get(key: tuple) -> _CarsScopeEntry | None:
    with _cars_scope_lock:
        entry = _cars_scope_cache.get(key)
        if entry is not None:
            _cars_scope_cache.move_to_end(key)
        return entry


def _cars_scope_put(key: tuple, entry: _CarsScopeEntry) -> None:
    global _cars_scope_bytes
    with _cars_scope_lock:
        old = _cars_scope_cache.pop(key, None)
        if old is not None:
            _cars_scope_bytes -= _entry_bytes(old)
        _cars_scope_cache[key] = entry
        _cars_scope_bytes += _entry_bytes(entry)
        while _cars_scope_cache and (
            len(_cars_scope_cache) > _CARS_SCOPE_MAX_ENTRIES
            or _cars_scope_bytes > _CARS_SCOPE_MAX_BYTES
        ):
            _, dropped = _cars_scope_cache.popitem(last=False)
            _cars_scope_bytes -= _entry_bytes(dropped)


def clear_cars_scope_cache() -> None:
    global _cars_scope_bytes
    with _cars_scope_lock:
        _cars_scope_cache.clear()
        _cars_scope_bytes = 0
    _cars_scope_rebuild_failed_at.clear()
    clear_page_cache()


def _cars_scope_entry_valid(entry: _CarsScopeEntry | None, token: Any) -> bool:
    if entry is None or entry.token != token:
        return False
    if entry.store_gen is not None:
        from backend.db.repositories.grid_cards_repo import store_generation

        return entry.store_gen == store_generation()
    return True


_BODY_PIECE_CARDS = 256


def _scope_body_parts(head: str, cards: list[str]):
    """The scope body as encoded pieces (never one joined string): the JSON head, then
    the stored cards in groups, then the closing brackets. Concatenated they equal
    ``head[:-1] + ',"cars":[' + ",".join(cards) + "]}"``."""
    yield (head[:-1] + ',"cars":[').encode("utf-8")
    for start in range(0, len(cards), _BODY_PIECE_CARDS):
        piece = ",".join(cards[start:start + _BODY_PIECE_CARDS])
        yield (("," + piece) if start else piece).encode("utf-8")
    yield b"]}"


# Stale-while-revalidate for scope bodies (web speed P19). When the data token moves (a
# scan wrote, a card revision changed) or the UTC day rolls, the cached body for an area
# is still a complete, correct page of cars; the next shopper gets it at once and ONE
# background build replaces it. Without this the first visitor of every area waited for
# the whole rebuild (SQL, concatenation, gzip: 1 to 13 s for a large metro).
#
# LISTINGS_MAX_STALE_S bounds how long a body is served after the token moved (a scan
# writing minutes at a time, or a failing rebuild, must not pin old data);
# LISTINGS_MAX_STALE_DAYROLL_S is the longer bound when ONLY the UTC day changed, since
# the day only moves date labels (cards carry them shifted to today at serve time).
def _env_seconds(name: str, default: float) -> float:
    try:
        return max(0.0, float(os.environ.get(name, default)))
    except (TypeError, ValueError):
        return default


LISTINGS_MAX_STALE_S = _env_seconds("LISTINGS_MAX_STALE_S", 120.0)
LISTINGS_MAX_STALE_DAYROLL_S = _env_seconds("LISTINGS_MAX_STALE_DAYROLL_S", 1800.0)
_SCOPE_REBUILD_RETRY_S = 30.0
_DAY_INDEX = 1  # position of _today() inside grid_scope_token()

_cars_scope_rebuilding: set = set()
_cars_scope_rebuild_failed_at: dict = {}
_cars_scope_rebuild_lock = threading.Lock()
# One background scope build at a time for the whole process: they share the interpreter
# with the request threads, and a burst of areas must queue, not fan out.
_cars_scope_rebuild_slot = threading.Semaphore(1)


def _token_differs_only_by_day(old: Any, new: Any) -> bool:
    if not (isinstance(old, tuple) and isinstance(new, tuple)) or len(old) != len(new) or len(old) <= _DAY_INDEX:
        return False
    return old != new and old[:_DAY_INDEX] == new[:_DAY_INDEX] and old[_DAY_INDEX + 1:] == new[_DAY_INDEX + 1:]


def _stale_entry_to_serve(key: tuple, entry: _CarsScopeEntry | None, token: Any, now: float) -> _CarsScopeEntry | None:
    """The cached body to serve now although its token is behind, or None to build inline.

    Only a body whose cards are all current for its own token (not one waiting on the
    card refresher: ``store_gen`` set) and whose token simply moved on qualifies, and only
    for the bounded time above, counted from the first request that noticed.
    """
    if entry is None or entry.store_gen is not None or entry.token == token:
        return None
    day_only = _token_differs_only_by_day(entry.token, token)
    if not day_only and not is_inventory_postgres():
        # Off Postgres (dev, tests) the data token is the database file's mtime pair: a
        # write must show at once, there is no shared fleet to protect.
        return None
    since = entry.stale_since
    if since is None:
        since = now
        entry = entry._replace(stale_since=since)
        _cars_scope_put(key, entry)
    limit = LISTINGS_MAX_STALE_DAYROLL_S if day_only else LISTINGS_MAX_STALE_S
    return entry if (now - since) <= limit else None


def _rebuild_scope_in_background(key: tuple, zip_code: str, origin: tuple[float, float], radius: float, hidden: tuple) -> None:
    import time as _time

    try:
        with _cars_scope_rebuild_slot:
            from backend.db.repositories.grid_cards_repo import grid_scope_token

            with _cars_scope_build_lock(key):  # an inline build of the same area waits on this
                token = grid_scope_token()
                if _cars_scope_entry_valid(_cars_scope_get(key), token):
                    return
                _cars_scope_put(key, _build_cars_scope_entry(zip_code, origin, radius, hidden, token))
    except Exception:
        if len(_cars_scope_rebuild_failed_at) > 256:
            _cars_scope_rebuild_failed_at.clear()
        _cars_scope_rebuild_failed_at[key] = _time.monotonic()
        logging.getLogger(__name__).warning(
            "background rebuild of listings scope %s/%s failed; serving the old body", zip_code, radius, exc_info=True
        )
    finally:
        with _cars_scope_rebuild_lock:
            _cars_scope_rebuilding.discard(key)


def _kick_scope_rebuild(key: tuple, zip_code: str, origin: tuple[float, float], radius: float, hidden: tuple) -> bool:
    """Start the one background rebuild for *key* (False when one is running or failed lately)."""
    import time as _time

    with _cars_scope_rebuild_lock:
        if key in _cars_scope_rebuilding:
            return False
        failed = _cars_scope_rebuild_failed_at.get(key)
        if failed is not None and (_time.monotonic() - failed) < _SCOPE_REBUILD_RETRY_S:
            return False
        _cars_scope_rebuilding.add(key)
    t = threading.Thread(
        target=_rebuild_scope_in_background,
        args=(key, zip_code, origin, radius, hidden),
        name="listings-scope-rebuild",
        daemon=True,
    )
    try:
        t.start()
    except RuntimeError:
        with _cars_scope_rebuild_lock:
            _cars_scope_rebuilding.discard(key)
        return False
    return True


def _build_cars_scope_entry(
    zip_code: str, origin: tuple[float, float], radius: float, hidden: tuple, token: Any
) -> _CarsScopeEntry:
    import hashlib
    import json as _json

    from backend.db.repositories.grid_cards_repo import cards_near, store_generation

    gen_before = store_generation()
    res = cards_near(origin[0], origin[1], radius, exclude_dealer_ids=hidden)
    head = _json.dumps(
        {
            "ok": True,
            "api_version": LISTINGS_API_VERSION,
            "zip": zip_code,
            "radius": radius,
            "count": len(res.entries),
            "missing_coords": res.missing_coords,
            # True while some cards in this scope are stale or not yet built and a
            # background refresh is running: the client should refetch shortly.
            "partial": bool(res.partial),
        },
        separators=(",", ":"),
    )
    cards = res.cards_json()
    gz_body = gzip_stream(_scope_body_parts(head, cards), level=6)
    digest = hashlib.blake2b(gz_body, digest_size=10).hexdigest()
    etag = f'W/"lc-{zip_code}-{int(radius)}-{digest}"'
    ssr_index = None
    try:
        from backend.listings.ssr_grid import build_scope_index

        ssr_index = build_scope_index(cards)
    except Exception:
        logging.getLogger(__name__).warning("listings ssr index build failed", exc_info=True)
    return _CarsScopeEntry(
        token=token,
        store_gen=gen_before if res.partial else None,
        etag=etag,
        gz_body=gz_body,
        count=len(res.entries),
        ssr_index=ssr_index,
    )


def cached_scope_for_page(zip_code: str, radius_raw, hidden: tuple) -> _CarsScopeEntry | None:
    """The area body the /listings document may render its first page from, or None.

    Never builds on the request path (a cold metro is 1-13 s of SQL and gzip): a current
    or stale-but-servable cached body is returned as is (a stale one kicks its one
    background rebuild, as the API does); with nothing cached, one rate-limited
    background build starts, which the client's ``/api/listings/cars`` request joins on
    the per-scope build lock, and the page renders without server cards."""
    import time as _time

    from backend.db.geo import zip_to_coords
    from backend.db.repositories.grid_cards_repo import grid_scope_token

    zip_code = _normalize_zip(zip_code)
    if not zip_code:
        return None
    radius = snap_listings_radius(radius_raw)
    key = (zip_code, radius, tuple(hidden or ()))
    token = grid_scope_token()
    entry = _cars_scope_get(key)
    if _cars_scope_entry_valid(entry, token):
        return entry
    origin = zip_to_coords(zip_code)
    if origin is None:
        return None
    origin_f = (float(origin[0]), float(origin[1]))
    stale = _stale_entry_to_serve(key, entry, token, _time.monotonic())
    if stale is not None:
        _kick_scope_rebuild(key, zip_code, origin_f, radius, key[2])
        return stale
    # Off Postgres (dev, tests) an area build is cheap and the client's request builds it
    # inline; no background thread is started there (same rule as _stale_entry_to_serve).
    # Its own per-IP budget: the shopper's own /api/listings/cars build is not charged
    # for the page's head start. Background builds run one at a time (the slot).
    if is_inventory_postgres() and allow_request(
        f"listings-page-build:{_client_ip()}",
        max_events=Config.RATE_LIMIT_LISTINGS_BUILD_PER_MIN,
        window_seconds=60.0,
    ):
        _kick_scope_rebuild(key, zip_code, origin_f, radius, key[2])
    return None


def _cars_json_response(entry: _CarsScopeEntry, *, private: bool):
    partial = entry.store_gen is not None
    if private:
        cache_control = "private, no-cache"
    elif partial:
        # Cards still being rebuilt: a shared cache must not pin this body for 60 s.
        cache_control = "public, no-cache"
    else:
        cache_control = "public, max-age=0, s-maxage=60, stale-while-revalidate=30"
    inm = (request.headers.get("If-None-Match") or "").strip()
    if inm and inm == entry.etag:
        resp = make_response("", 304)
    elif "gzip" in (request.headers.get("Accept-Encoding") or "").lower():
        resp = make_response(entry.gz_body)
        resp.headers["Content-Encoding"] = "gzip"
        resp.headers["Content-Type"] = "application/json"
    else:
        resp = make_response(gzip.decompress(entry.gz_body))
        resp.headers["Content-Type"] = "application/json"
    resp.headers["ETag"] = entry.etag
    resp.headers["Cache-Control"] = cache_control
    if partial:
        resp.headers["X-Listings-Partial"] = "1"
    resp.headers["Vary"] = "Accept-Encoding, Cookie" if private else "Accept-Encoding"
    return resp


def _listings_area_from_request() -> tuple[str, Any, bool]:
    """``(zip, radius_raw, from_session)`` of an area-scoped listings request.

    The request's ZIP (+ radius) first; failing that, the area the client stored with
    ``POST /api/session/listings-geo`` (the iOS app does, right before fetching), which makes
    the answer depend on the cookie (``from_session``). ``zip`` is "" when there is no area."""
    zip_code = _normalize_zip(request.args.get("zip") or request.args.get("zip_code") or "")
    radius_raw = request.args.get("radius") or request.args.get("radius_miles")
    from_session = False
    if not zip_code:
        from backend.listings.geo_session import listings_geo_kwargs_from_session

        remembered = listings_geo_kwargs_from_session(session)
        zip_code = _normalize_zip(str(remembered.get("zip_code") or ""))
        if zip_code:
            from_session = True
            if radius_raw is None or str(radius_raw).strip() == "":
                radius_raw = remembered.get("radius_miles")
    return zip_code, radius_raw, from_session


# One page of an area, straight from the card store (``cards_page_near``): the answer a
# shopper's FIRST cards come from while the whole-area body (above) is still being built or
# downloaded. Bounded by entry count; each body is ~25-50 KB (12-48 cards).
_PAGE_CACHE_MAX = 192
_page_cache: "OrderedDict[tuple, tuple[Any, str, bytes, bool]]" = OrderedDict()
_page_cache_lock = threading.Lock()
# Single flight: visitors from many addresses opening the same cold area in the same second
# run its page query once (the rest wait here, then find the answer in the cache), as the
# area body does with _cars_scope_build_locks. Striped by key; the query is tens of ms.
_PAGE_BUILD_STRIPES = 16
_page_build_locks: tuple[threading.Lock, ...] = tuple(threading.Lock() for _ in range(_PAGE_BUILD_STRIPES))
_PAGE_PER_PAGE_CHOICES = (12, 24, 48)


def clear_page_cache() -> None:
    with _page_cache_lock:
        _page_cache.clear()


def _page_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        v = int(str(request.args.get(name) or "").strip())
    except ValueError:
        return default
    return max(lo, min(hi, v))


class StorePageAnswer:
    """What :func:`store_page_answer` found: ``status`` is "ok" (``etag``, ``body`` and
    ``volatile`` set), "limited" (this address is over its miss budget) or "unavailable"
    (the store cannot answer exactly: the caller waits for the area body)."""

    __slots__ = ("status", "etag", "body", "volatile")

    def __init__(self, status: str, etag: str = "", body: bytes = b"", volatile: bool = False) -> None:
        self.status = status
        self.etag = etag
        self.body = body
        self.volatile = volatile


def store_page_answer(
    zip_code: str,
    origin: tuple[float, float],
    radius: float,
    hidden: tuple,
    page: int,
    per_page: int,
) -> StorePageAnswer:
    """One page of an area as the page endpoint serves it (JSON bytes plus ETag), from the
    in-memory page cache or one ordered, LIMITed query of the card store.

    The page endpoint AND the server-rendered /listings document go through here, so both
    share the cache and the per-address miss budget (``RATE_LIMIT_LISTINGS_PAGE_PER_MIN``):
    a hit costs nothing, a miss is one store query and one token. A page is kept only while
    ``grid_scope_token()`` is unchanged and only when it is complete: an answer with cars
    still waiting for their card (or for the refresher) or with no cars at all is
    ``volatile``, never kept in memory and never shared-cached."""
    import hashlib
    import json as _json
    import math

    from backend.db.repositories.grid_cards_repo import cards_page_near, grid_scope_token

    token = grid_scope_token()
    key = (zip_code, radius, hidden, page, per_page)

    def cached():
        with _page_cache_lock:
            found = _page_cache.get(key)
            if found is not None and found[0] == token:
                _page_cache.move_to_end(key)
                return found
        return None

    hit = cached()
    if hit is None:
        with _page_build_locks[hash(key) % _PAGE_BUILD_STRIPES]:
            hit = cached()  # another request built it while this one waited
            if hit is None:
                if not allow_request(
                    f"listings-page:{_client_ip()}",
                    max_events=Config.RATE_LIMIT_LISTINGS_PAGE_PER_MIN,
                    window_seconds=60.0,
                ):
                    return StorePageAnswer("limited")
                try:
                    res = cards_page_near(
                        float(origin[0]), float(origin[1]), radius,
                        offset=(page - 1) * per_page, limit=per_page, exclude_dealer_ids=hidden,
                    )
                except Exception:
                    _logger.warning("listings page query failed", exc_info=True)
                    return StorePageAnswer("unavailable")
                if res is None:
                    return StorePageAnswer("unavailable")
                head = _json.dumps(
                    {
                        "ok": True,
                        "api_version": LISTINGS_API_VERSION,
                        "zip": zip_code,
                        "radius": radius,
                        "count": res.total,
                        "page": page,
                        "per_page": per_page,
                        "total_pages": max(1, math.ceil(res.total / per_page)) if res.total else 1,
                        "missing_coords": res.missing_coords,
                        "partial": bool(res.partial or res.missing_cards),
                    },
                    separators=(",", ":"),
                )
                body = (head[:-1] + ',"cars":[' + ",".join(res.cards_json()) + "]}").encode("utf-8")
                digest = hashlib.blake2b(body, digest_size=10).hexdigest()
                etag = f'W/"lp-{zip_code}-{int(radius)}-{page}-{per_page}-{digest}"'
                volatile = bool(res.partial) or bool(res.missing_cards) or not res.total
                hit = (token, etag, body, volatile)
                if not volatile:
                    with _page_cache_lock:
                        _page_cache[key] = hit
                        _page_cache.move_to_end(key)
                        while len(_page_cache) > _PAGE_CACHE_MAX:
                            _page_cache.popitem(last=False)
    return StorePageAnswer("ok", hit[1], hit[2], hit[3])


def api_listings_page():
    """One page of the cars within ``radius`` miles of ``zip``, in the area body's order.

    ``GET /api/listings/page?zip=&radius=&page=&per_page=`` answers the same area as
    ``GET /api/listings/cars`` (same cars, order and distances, same ZIP/radius/session
    resolution and snapping, hidden dealers excluded) but only ``per_page`` (12, 24 or 48;
    default 24) of them, plus ``count`` (the whole area's size), ``page`` and
    ``total_pages``. It never builds the area: a few ordered, LIMITed queries against the
    card store, so it answers in tens of milliseconds for a metro whose full body takes
    seconds. The page is the store's view: a car whose card is out of date or missing can
    rank differently here than in the body until the next area build rewrites it.

    The listings page paints its first cards from this while the area body (which every
    client-side filter needs) downloads. 400 ``zip_required`` / ``zip_not_found`` as
    ``/api/listings/cars``; 503 ``page_unavailable`` when the store cannot answer exactly
    (the caller waits for the area body instead); 429 past the per-IP miss budget.
    """
    zip_code, radius_raw, from_session = _listings_area_from_request()
    if not zip_code:
        return _area_required_response("cars")
    radius = snap_listings_radius(radius_raw)
    from backend.db.geo import zip_to_coords

    origin = zip_to_coords(zip_code)
    if origin is None:
        return jsonify({"ok": False, "error": "zip_not_found"}), 400

    hidden: tuple = ()
    try:
        hidden = tuple(sorted(hidden_dealer_ids_for_user(session.get("user_id")) or ()))
    except Exception:
        hidden = ()
    page = _page_int("page", 1, 1, 10_000)
    pp = _page_int("per_page", 24, 1, 1_000)
    if pp not in _PAGE_PER_PAGE_CHOICES:
        pp = 24

    private = bool(hidden) or from_session
    answer = store_page_answer(zip_code, (float(origin[0]), float(origin[1])), radius, hidden, page, pp)
    if answer.status == "limited":
        resp = jsonify({"ok": False, "error": "rate_limited"})
        resp.status_code = 429
        resp.headers["Retry-After"] = "30"
        return resp
    if answer.status != "ok":
        resp = jsonify({"ok": False, "error": "page_unavailable", "api_version": LISTINGS_API_VERSION, "cars": []})
        resp.status_code = 503
        return resp
    inm = (request.headers.get("If-None-Match") or "").strip()
    if inm and inm == answer.etag:
        resp = make_response("", 304)
    else:
        resp = make_response(answer.body)
        resp.headers["Content-Type"] = "application/json"
    resp.headers["ETag"] = answer.etag
    if private:
        resp.headers["Cache-Control"] = "private, no-cache"
        resp.headers["Vary"] = "Accept-Encoding, Cookie"
    else:
        resp.headers["Cache-Control"] = (
            "public, no-cache" if answer.volatile else "public, max-age=0, s-maxage=30, stale-while-revalidate=30"
        )
        resp.headers["Vary"] = "Accept-Encoding"
    if answer.volatile:
        resp.headers["X-Listings-Partial"] = "1"
    return resp


def api_listings_cars():
    """Grid cards for the cars within ``radius`` miles of ``zip`` (listings page).

    Owner decision 2026-09-28: the listings page no longer downloads the whole
    fleet (214k rows, 32 MB gzipped, ~9.5 GB peak in the web process). It asks for
    the shopper's area once a search starts and filters that subset client-side.

    * The area is ``zip`` (or ``zip_code``) + ``radius`` (or ``radius_miles``);
      without a ZIP the session's remembered area (``POST /api/session/listings-geo``)
      is used. With neither it is the documented contract-v2 400 ``zip_required``
      (``area_required: true``, ``cars: []``), never the fleet.
    * ``radius`` is clamped to 5..250 mi (default 50) and snapped up to one of
      10/25/50/100/250, so the cache key space stays bounded; the client narrows
      the superset to its exact radius (every card carries ``distance_miles``).
    * Signed-in users' hidden dealerships are excluded in SQL.
    * Cards come from the persisted card store (``grid_cards_repo``), so a response
      is SQL plus string concatenation, not a serializer pass.
    * The gzipped body is cached per (zip, radius, hidden set) in a small LRU
      bounded by entries and bytes; the ETag is a digest of that body, so it moves
      exactly when the served data does (and a 304 is always honest).
    """
    zip_code, radius_raw, from_session = _listings_area_from_request()
    if not zip_code:
        return _area_required_response("cars")
    radius = snap_listings_radius(radius_raw)
    from backend.db.geo import zip_to_coords

    origin = zip_to_coords(zip_code)
    if origin is None:
        return jsonify({"ok": False, "error": "zip_not_found"}), 400

    hidden: tuple = ()
    try:
        hidden = tuple(sorted(hidden_dealer_ids_for_user(session.get("user_id")) or ()))
    except Exception:
        hidden = ()

    from backend.db.repositories.grid_cards_repo import grid_scope_token

    token = grid_scope_token()
    key = (zip_code, radius, hidden)
    entry = _cars_scope_get(key)
    if not _cars_scope_entry_valid(entry, token):
        import time as _time

        stale = _stale_entry_to_serve(key, entry, token, _time.monotonic())
        if stale is not None:
            # P19: serve the body we have, rebuild once off the request.
            _kick_scope_rebuild(key, zip_code, (float(origin[0]), float(origin[1])), radius, hidden)
            return _cars_json_response(stale, private=bool(hidden) or from_session)
    if not _cars_scope_entry_valid(entry, token):
        with _cars_scope_build_lock(key):
            entry = _cars_scope_get(key)
            if not _cars_scope_entry_valid(entry, token):
                # SEC-A-005: only cache misses cost SQL + gzip; cap them per IP so
                # distinct zip/radius loops cannot starve the one-worker server.
                if not allow_request(
                    f"listings-build:{_client_ip()}",
                    max_events=Config.RATE_LIMIT_LISTINGS_BUILD_PER_MIN,
                    window_seconds=60.0,
                ):
                    resp = jsonify({"ok": False, "error": "rate_limited"})
                    resp.status_code = 429
                    resp.headers["Retry-After"] = "30"
                    return resp
                entry = _build_cars_scope_entry(
                    zip_code, (float(origin[0]), float(origin[1])), radius, hidden, token
                )
                _cars_scope_put(key, entry)
    # A session-derived area makes the body depend on the cookie: never shared-cache it.
    return _cars_json_response(entry, private=bool(hidden) or from_session)


def api_listings_market_stats():
    """Trim-level average prices for premium listings grid (cached server-side)."""
    ok, err = paid_access.check_feature(FEATURE_MARKET_INTEL)
    if not ok:
        return jsonify(paid_access.denied_json(FEATURE_MARKET_INTEL, err)), 403
    # A cache miss reads every active listing: cap the rate per account (per address when
    # there is no session).
    uid = session.get("user_id")
    if not allow_request(
        f"market-stats-user:{uid}" if uid else f"market-stats:{_client_ip()}",
        max_events=Config.RATE_LIMIT_MARKET_STATS_PER_MIN,
        window_seconds=60.0,
    ):
        return jsonify({"ok": False, "error": "rate_limited"}), 429
    from backend.listings.geo_session import listings_geo_kwargs_from_session
    from backend.utils.market_price import trim_price_stats_for_client

    zip_code = (request.args.get("zip_code") or "").strip()
    radius_s = (request.args.get("radius") or "").strip()
    geo = listings_geo_kwargs_from_session(session)
    if not zip_code and geo.get("zip_code"):
        zip_code = str(geo["zip_code"])
    if not radius_s and geo.get("radius_miles") is not None:
        radius_s = str(geo["radius_miles"])
    radius_mi = None
    if radius_s:
        try:
            radius_mi = float(radius_s)
        except (TypeError, ValueError):
            radius_mi = None

    payload = trim_price_stats_for_client(zip_code=zip_code or None, radius_miles=radius_mi)
    return jsonify({"ok": True, **payload})


def api_zip_coords():
    """Return {lat, lon} for a US zip code via pgeocode."""
    zip_code = request.args.get("zip", "").strip()
    if not zip_code:
        return jsonify({"error": "zip required"}), 400
    try:
        from backend.db.geo import zip_to_coords
        coords = zip_to_coords(zip_code)
        if coords is None:
            return jsonify({"error": "not found"}), 404
        import math
        if math.isnan(coords[0]) or math.isnan(coords[1]):
            return jsonify({"error": "not found"}), 404
        return jsonify({"lat": float(coords[0]), "lon": float(coords[1])})
    except Exception:
        return jsonify({"error": "lookup failed"}), 500


def api_coords_to_zip():
    """Return nearest US ZIP for lat/lon (browser geolocation → listings ZIP)."""
    try:
        lat = float(request.args.get("lat", ""))
        lon = float(request.args.get("lon", ""))
    except (TypeError, ValueError):
        return jsonify({"error": "lat and lon required"}), 400
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return jsonify({"error": "invalid coordinates"}), 400
    if not allow_request(
        f"coords-to-zip:{_client_ip()}",
        max_events=Config.RATE_LIMIT_COORDS_TO_ZIP_PER_MIN,
        window_seconds=60.0,
    ):
        return jsonify({"error": "rate_limited"}), 429
    try:
        from backend.db.geo import nearest_us_postal_meta

        meta = nearest_us_postal_meta(lat, lon)
        if not meta or not meta.get("postal_code"):
            return jsonify({"error": "not found"}), 404
        return jsonify({"zip_code": meta["postal_code"], "lat": lat, "lon": lon})
    except Exception:
        return jsonify({"error": "lookup failed"}), 500


def _highlight_params_from_filters(filters: dict) -> list[str]:
    """UI filter control keys for styling (matches data-param / form names)."""
    keys = []
    for k in filters:
        if k == "exterior_color":
            keys.append("exterior_color")
        elif k == "drivetrain":
            keys.append("drivetrain")
        elif k == "body_style":
            keys.append("body_style")
        elif k == "max_price":
            keys.append("max_price")
        elif k == "max_mileage":
            keys.append("max_mileage")
        elif k == "inventory_condition":
            keys.append("inventory_condition")
        elif k in ("min_year", "max_year"):
            if "year" not in keys:
                keys.append("year")
        elif k in ("make", "model", "vehicle_or"):
            if "make" not in keys:
                keys.append("make")
            if "model" not in keys:
                keys.append("model")
        elif k == "interior_color":
            keys.append("interior_color")
        elif k in ("engine_displacement_l_min", "engine_displacement_l_max", "engine_l_min", "engine_l_max"):
            if "engine_l_min" not in keys:
                keys.append("engine_l_min")
            if "engine_l_max" not in keys:
                keys.append("engine_l_max")
        elif k in ("packages_json_contains", "packages_json_contains_list", "package_contains"):
            if "package" not in keys:
                keys.append("package")
    return keys


def api_search_smart_parse():
    """Fast parse-only for listings instant preview (no DB search)."""
    ip = _client_ip()
    if not allow_request(f"smart:{ip}", max_events=Config.RATE_LIMIT_SMART_SEARCH_PER_MIN, window_seconds=60.0):
        return jsonify({"ok": False, "error": "rate_limited"}), 429
    q = (request.args.get("query") or request.args.get("q") or "").strip()[:_SMART_QUERY_MAX_LEN]
    filters = parse_natural_query(q)
    return jsonify(
        {
            "ok": True,
            "filters": filters,
            "highlight": _highlight_params_from_filters(filters),
        }
    )


def api_search_smart():
    """Listings search bar: local ``parse_natural_query`` + SQL/pgvector only (no Claude)."""
    ip = _client_ip()
    if not allow_request(f"smart:{ip}", max_events=Config.RATE_LIMIT_SMART_SEARCH_PER_MIN, window_seconds=60.0):
        return jsonify({"ok": False, "error": "rate_limited"}), 429

    if request.content_length is not None and request.content_length > Config.CHAT_MAX_BODY_BYTES:
        return jsonify({"ok": False, "error": "payload_too_large"}), 413

    data = request.get_json() or {}
    if not isinstance(data, dict):
        return jsonify({"ok": False, "error": "bad_request"}), 400
    q = str(data.get("query") or data.get("q") or "").strip()[:_SMART_QUERY_MAX_LEN]
    filters = parse_natural_query(q)
    from backend.utils.hybrid_search import hybrid_smart_search

    # Owner decision 2026-09-28: every search is scoped to the shopper's ZIP +
    # radius, like the grid it replaces. The request's ZIP wins, then the remembered
    # (session) area; with neither there is no area to search.
    zc = _normalize_zip(str(data.get("zip_code") or data.get("zip") or ""))
    rad_raw = data.get("radius")
    if not zc:
        from backend.listings.geo_session import listings_geo_kwargs_from_session

        remembered = listings_geo_kwargs_from_session(session)
        zc = _normalize_zip(str(remembered.get("zip_code") or ""))
        if rad_raw is None or str(rad_raw).strip() == "":
            rad_raw = remembered.get("radius_miles")
    if not zc:
        return _area_required_response("results")
    geo_kw = {"zip_code": zc, "radius_miles": clamp_listings_radius(rad_raw)}

    from backend.utils.hybrid_search import NO_PARSE_MATCH_MESSAGE, public_search_meta

    hidden_dealers: set[str] = set()
    try:
        hidden_dealers = hidden_dealer_ids_for_user(session.get("user_id"))
    except Exception:
        hidden_dealers = set()
    results, search_meta = hybrid_smart_search(
        q,
        filters,
        vector_top_k=50,
        listing_geo_kwargs=geo_kw if geo_kw else None,
        exclude_dealer_ids=hidden_dealers or None,
    )
    safe_results = serialize_cars_for_listings_grid(results)
    try:
        from backend.db.search_analytics_db import analytics_session_key, record_search_event
        from backend.utils.client_ip import phone_client_ip

        uid_raw = session.get("user_id")
        user_id = int(uid_raw) if uid_raw is not None else None
        record_search_event(
            source="smart_search",
            query_text=q or None,
            filters={**filters, **geo_kw},
            result_count=len(safe_results),
            user_id=user_id,
            session_key=analytics_session_key(session),
            geo_zip=geo_kw.get("zip_code") if geo_kw else None,
            client_key=phone_client_ip(request),
        )
    except Exception:
        pass
    _record_smart_search_history(q, geo_kw, len(safe_results))
    empty_message = None
    if not safe_results and search_meta.get("mode") == "no_parse_match":
        empty_message = NO_PARSE_MATCH_MESSAGE
    return jsonify(
        {
            "ok": True,
            "api_version": LISTINGS_API_VERSION,
            "filters": filters,
            "results": safe_results,
            "highlight": _highlight_params_from_filters(filters),
            "search_meta": public_search_meta(search_meta),
            "empty_message": empty_message,
        }
    )


def _record_smart_search_history(q: str, geo_kw: dict, result_count: int) -> None:
    """Profile -> Recent searches row for a signed-in smart search.

    Stored as the listings-URL shape (``q`` + zip/radius) so "Run again" is a plain
    ``/listings?q=...`` link that re-runs the same hybrid search. Never raises."""
    uid_raw = session.get("user_id")
    if not uid_raw or not q:
        return
    try:
        raw = {"q": q}
        if geo_kw:
            raw["zip_code"] = str(geo_kw.get("zip_code") or "")
            rm = geo_kw.get("radius_miles")
            if rm:
                raw["radius"] = str(int(rm)) if float(rm).is_integer() else str(rm)
        filters = _clean_saved_search_filters(raw)
        if not filters:
            return
        record_search_history(
            int(uid_raw), filters, query_text=q, result_count=result_count
        )
    except Exception:
        _logger.warning("search history write failed for user %s", uid_raw, exc_info=True)


def api_saved_cars():
    """Saved inventory for the signed-in user (native clients)."""
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    saved_ids = get_saved_car_ids(int(uid))
    raw_saved = get_cars_by_ids(saved_ids)
    cars = serialize_cars_for_listings_grid(raw_saved)
    return jsonify({"ok": True, "cars": cars})


# Save/unsave toggles one signed-in account may make per minute.
_SAVE_TOGGLES_PER_MINUTE = 60


def api_toggle_save(car_id):
    try:
        uid = session["user_id"]
    except KeyError:
        uid = None
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    uid = int(uid)
    if not allow_request(f"save:{uid}", max_events=_SAVE_TOGGLES_PER_MINUTE, window_seconds=60.0):
        return jsonify({"ok": False, "error": "rate_limited"}), 429
    currently_saved = is_car_saved(uid, car_id)
    # Only a NEW save needs a live listing: a car that sold or was delisted stays in the
    # saved list, so un-saving it must keep working (it used to 404 and could never leave).
    if not currently_saved and not get_car_by_id(car_id, include_inactive=False):
        return jsonify({"ok": False, "error": "not_found"}), 404
    # Adding is bounded per account; removing always works, at or over the maximum.
    if not currently_saved and count_saved_cars(uid) >= max_saved_cars_per_user():
        return jsonify({"ok": False, "error": "limit_reached"}), 409
    if currently_saved:
        unsave_car(uid, car_id)
    else:
        save_car(uid, car_id)
    _home_cache_drop(uid)
    return jsonify({"ok": True, "saved": not currently_saved})


_SAVED_SEARCH_MAX_FILTERS = 40  # generous bound on number of filter keys stored per search


def _clean_saved_search_filters(raw) -> dict | None:
    """Keep only scalar/list-of-scalar filter values (mirrors listings query params)."""
    if not isinstance(raw, dict) or not raw:
        return None
    out: dict = {}
    for k, v in raw.items():
        if len(out) >= _SAVED_SEARCH_MAX_FILTERS:
            break
        key = str(k).strip()
        if not key or len(key) > 80:
            continue
        if isinstance(v, (str, int, float, bool)):
            out[key] = v
        elif isinstance(v, list) and all(isinstance(x, (str, int, float, bool)) for x in v):
            out[key] = v[:50]
    return out or None


def api_saved_searches_list():
    """This user's saved searches (listings toolbar "Saved searches" panel)."""
    ok, err = paid_access.check_feature(FEATURE_SAVED_SEARCHES)
    if not ok:
        return jsonify(paid_access.denied_json(FEATURE_SAVED_SEARCHES, err, searches=[])), 403
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in", "searches": []}), 401
    searches = list_saved_searches(int(uid))
    return jsonify({"ok": True, "searches": searches})


def api_saved_searches_create():
    """Persist the listings page's current filter state ("Save this search")."""
    ok, err = paid_access.check_feature(FEATURE_SAVED_SEARCHES)
    if not ok:
        return jsonify(paid_access.denied_json(FEATURE_SAVED_SEARCHES, err)), 403
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        body = {}  # a list or scalar body has no filters: the 400 below, not an AttributeError
    filters = _clean_saved_search_filters(body.get("filters"))
    if filters is None:
        return jsonify({"ok": False, "error": "filters_required"}), 400
    try:
        search_id = create_saved_search(int(uid), filters)
    except SavedSearchLimitReached:
        return jsonify({"ok": False, "error": "limit_reached"}), 409
    except ValueError:
        return jsonify({"ok": False, "error": "filters_too_large"}), 400
    return jsonify({"ok": True, "id": search_id, "filters": filters})


def api_saved_searches_delete(search_id):
    ok, err = paid_access.check_feature(FEATURE_SAVED_SEARCHES)
    if not ok:
        return jsonify(paid_access.denied_json(FEATURE_SAVED_SEARCHES, err)), 403
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    removed = delete_saved_search(int(uid), int(search_id))
    if not removed:
        return jsonify({"ok": False, "error": "not_found"}), 404
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# Hidden dealerships (account profile). Free for every signed-in user -- no
# paid_access.check_feature gate, only the login check the saved-search routes make.
# ---------------------------------------------------------------------------

_DEALER_ID_MAX_LEN = 128


def _clean_dealer_id_param(raw) -> str | None:
    """Lower-cased ``cars.dealer_id`` key or None when the value cannot be one."""
    import re

    key = str(raw or "").strip().lower()
    if not key or len(key) > _DEALER_ID_MAX_LEN:
        return None
    if not re.match(r"^[a-z0-9][a-z0-9._-]*$", key):
        return None
    return key


def _known_dealer_name(dealer_id: str) -> tuple[bool, str | None]:
    """(exists, display_name) for a ``cars.dealer_id`` key.

    A dealer is known when it has (or had) inventory rows under that key, or when
    a dealerships registry row's website host maps to it (the same resolution the
    dealership research page uses), so a rooftop with no scan yet can still be hidden.
    """
    from backend.db.repositories.base_repo import db_conn

    with db_conn() as conn:
        row = conn.execute(
            "SELECT dealer_name FROM cars WHERE dealer_id = ? "
            "ORDER BY CASE WHEN dealer_name IS NULL OR dealer_name = '' THEN 1 ELSE 0 END LIMIT 1",
            (dealer_id,),
        ).fetchone()
    if row is not None:
        name = row["dealer_name"] if isinstance(row, dict) else row[0]
        return True, (str(name).strip() or None) if name else None
    try:
        from backend.routes.dealership_page import _find_dealership_by_dealer_id

        reg = _find_dealership_by_dealer_id(dealer_id)
    except Exception:
        reg = None
    if reg:
        return True, (str(reg.get("name") or "").strip() or None)
    return False, None


def api_hidden_dealers_list():
    """GET /api/profile/hidden-dealers -- this user's hidden dealerships."""
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in", "dealers": []}), 401
    dealers = list_hidden_dealers(int(uid))
    return jsonify({"ok": True, "dealers": dealers})


def api_hidden_dealers_add():
    """POST /api/profile/hidden-dealers {dealer_id} -- hide a dealership for this user."""
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    body = request.get_json(silent=True) or {}
    if not isinstance(body, dict):
        return jsonify({"ok": False, "error": "bad_request"}), 400
    dealer_id = _clean_dealer_id_param(body.get("dealer_id"))
    if not dealer_id:
        return jsonify({"ok": False, "error": "dealer_id_required"}), 400
    known, name = _known_dealer_name(dealer_id)
    if not known:
        return jsonify({"ok": False, "error": "not_found"}), 404
    try:
        added = hide_dealer(int(uid), dealer_id, name)
    except ValueError:
        return jsonify({"ok": False, "error": "list_full"}), 400
    _home_cache_drop(int(uid), hard=True)
    return jsonify(
        {
            "ok": True,
            "hidden": True,
            "added": bool(added),
            "dealer": {"dealer_id": dealer_id, "dealer_name": name},
        }
    )


def _home_cache_drop(uid: int, *, hard: bool = False) -> None:
    """The signed-in home page caches per user; tell it this user's data changed."""
    from backend.routes.home_dashboard import _invalidate_reco_cache

    _invalidate_reco_cache(uid, hard=hard)


def api_hidden_dealers_remove(dealer_id):
    """DELETE /api/profile/hidden-dealers/<dealer_id> -- unhide."""
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    key = _clean_dealer_id_param(dealer_id)
    if not key:
        return jsonify({"ok": False, "error": "not_found"}), 404
    removed = unhide_dealer(int(uid), key)
    if not removed:
        return jsonify({"ok": False, "error": "not_found"}), 404
    _home_cache_drop(int(uid), hard=True)
    return jsonify({"ok": True, "hidden": False, "dealer_id": key})


# ---------------------------------------------------------------------------
# Recent searches (account profile). Free for every signed-in user, like hidden
# dealerships: login check only, no plan gate. Rows are written by the search
# endpoints above; these routes only read and delete.
# ---------------------------------------------------------------------------

_SEARCH_HISTORY_DEFAULT_LIMIT = 20


def api_search_history_list():
    """GET /api/profile/search-history?limit=20 -- this user's recent searches, newest first."""
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in", "searches": []}), 401
    from backend.utils.search_history_format import decorate_search_rows

    try:
        limit = int(request.args.get("limit", _SEARCH_HISTORY_DEFAULT_LIMIT))
    except (TypeError, ValueError):
        limit = _SEARCH_HISTORY_DEFAULT_LIMIT
    rows = list_search_history(int(uid), limit)
    return jsonify({"ok": True, "searches": decorate_search_rows(rows)})


def api_search_history_delete(entry_id):
    """DELETE /api/profile/search-history/<id> -- forget one search."""
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    removed = delete_search_history_entry(int(uid), int(entry_id))
    if not removed:
        return jsonify({"ok": False, "error": "not_found"}), 404
    return jsonify({"ok": True, "id": int(entry_id)})


def api_search_history_clear():
    """DELETE /api/profile/search-history -- forget every search."""
    uid = session.get("user_id")
    if not uid:
        return jsonify({"ok": False, "error": "not_logged_in"}), 401
    removed = clear_search_history(int(uid))
    return jsonify({"ok": True, "removed": int(removed or 0)})


def register(app) -> None:
    """Attach routes to ``app`` keeping the original bare endpoint names."""
    app.add_url_rule("/search", view_func=search)
    app.add_url_rule("/listings", view_func=listings)
    app.add_url_rule("/premium", view_func=premium_page)
    app.add_url_rule(
        "/api/session/listings-geo", view_func=api_session_listings_geo, methods=["POST"]
    )
    app.add_url_rule("/api/listings/filter-options", view_func=api_listings_filter_options)
    app.add_url_rule("/api/listings/facets", view_func=api_listings_facets)
    app.add_url_rule("/api/listings/geo-coords", view_func=api_listings_geo_coords)
    app.add_url_rule("/api/listings/cars", view_func=api_listings_cars)
    app.add_url_rule("/api/listings/page", view_func=api_listings_page)
    app.add_url_rule("/api/listings/market-stats", view_func=api_listings_market_stats)
    app.add_url_rule("/api/zip-coords", view_func=api_zip_coords)
    app.add_url_rule("/api/coords-to-zip", view_func=api_coords_to_zip)
    app.add_url_rule("/api/search/smart/parse", view_func=api_search_smart_parse, methods=["GET"])
    app.add_url_rule("/api/search/smart", view_func=api_search_smart, methods=["POST"])
    app.add_url_rule("/api/saved-cars", view_func=api_saved_cars, methods=["GET"])
    app.add_url_rule("/api/cars/<int:car_id>/save", view_func=api_toggle_save, methods=["POST"])
    app.add_url_rule(
        "/api/saved-searches", view_func=api_saved_searches_list, methods=["GET"]
    )
    app.add_url_rule(
        "/api/saved-searches", view_func=api_saved_searches_create, methods=["POST"]
    )
    app.add_url_rule(
        "/api/saved-searches/<int:search_id>",
        view_func=api_saved_searches_delete,
        methods=["DELETE"],
    )
    app.add_url_rule(
        "/api/profile/hidden-dealers", view_func=api_hidden_dealers_list, methods=["GET"]
    )
    app.add_url_rule(
        "/api/profile/hidden-dealers", view_func=api_hidden_dealers_add, methods=["POST"]
    )
    app.add_url_rule(
        "/api/profile/hidden-dealers/<dealer_id>",
        view_func=api_hidden_dealers_remove,
        methods=["DELETE"],
    )
    app.add_url_rule(
        "/api/profile/search-history", view_func=api_search_history_list, methods=["GET"]
    )
    app.add_url_rule(
        "/api/profile/search-history", view_func=api_search_history_clear, methods=["DELETE"]
    )
    app.add_url_rule(
        "/api/profile/search-history/<int:entry_id>",
        view_func=api_search_history_delete,
        methods=["DELETE"],
    )
