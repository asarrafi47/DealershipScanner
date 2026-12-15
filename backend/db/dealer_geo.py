"""Dealer URL → lat/lon lookup for listings radius filtering."""

from __future__ import annotations

import logging
from typing import Any
from urllib.parse import urlparse

_log = logging.getLogger(__name__)


def _table_missing(ex: BaseException) -> bool:
    """True for "the table does not exist" (SQLite or Postgres): a permanent condition, not a transient failure."""
    return (
        type(ex).__name__ == "UndefinedTable"
        or getattr(ex, "sqlstate", None) == "42P01"
        or "no such table" in str(ex).lower()
    )


def _geo_read_failed(conn: Any, what: str) -> None:
    """Log a failed best-effort geo read and clear the connection's failed transaction.

    On Postgres a failed statement aborts the open transaction, so without the rollback
    every later query on the same connection fails too. Callers that cannot accept a
    partial result pass ``strict=True`` and re-raise after this (a missing table is the
    exception: it cannot recover by itself, so it reads as an empty source).
    """
    _log.warning("dealer geo: %s failed", what, exc_info=True)
    try:
        conn.rollback()
    except Exception:
        pass


def normalize_dealer_host(dealer_url: str) -> str:
    """Lowercase netloc without ``www.`` — stable key for URL variants."""
    try:
        host = (urlparse((dealer_url or "").strip()).netloc or "").lower()
    except ValueError:
        return ""
    if host.startswith("www."):
        host = host[4:]
    return host


def build_dealer_geo_index(
    rows: list[tuple[str, float, float]],
) -> dict[str, tuple[float, float]]:
    """
    Build a lookup dict keyed by full ``dealer_url`` and by normalized host.

    Host keys use the ``host:`` prefix so they cannot collide with URL strings. A host
    whose rows disagree on coordinates is a shared host (22 AutoSavvy stores on one
    domain): it gets NO ``host:`` key, since "last row wins" put every store of the
    host at one arbitrary point. Those stores resolve by exact URL or registry id.
    """
    out: dict[str, tuple[float, float]] = {}
    shared: set[str] = set()
    for dealer_url, lat, lon in rows:
        if not dealer_url:
            continue
        try:
            coords = (float(lat), float(lon))
        except (TypeError, ValueError):
            continue
        url_key = str(dealer_url).strip()
        if not url_key:
            continue
        out[url_key] = coords
        host = normalize_dealer_host(url_key)
        if host:
            hk = f"host:{host}"
            if hk in out and out[hk] != coords:
                shared.add(hk)
            out[hk] = coords
    for hk in shared:
        out.pop(hk, None)
    return out


def lookup_dealer_coords(
    dealer_url: str,
    dealer_geo: dict[str, tuple[float, float]],
) -> tuple[float, float] | None:
    """Resolve dealer coordinates from exact URL or normalized host."""
    du = (dealer_url or "").strip()
    if not du or not dealer_geo:
        return None
    hit = dealer_geo.get(du)
    if hit:
        return hit
    host = normalize_dealer_host(du)
    if host:
        return dealer_geo.get(f"host:{host}")
    return None


def lookup_car_coords(
    car: dict[str, Any],
    dealer_geo: dict[str, tuple[float, float]],
    registry_coords: dict[str, list[float]] | None = None,
) -> tuple[float, float] | None:
    """A car's dealer coordinates: its own registry row first, then ``dealer_url``.

    The registry id is the store; the URL host is only the store's website, which several
    stores can share. Same order as ``grid_cards_repo`` (registry coordinates first).
    """
    if registry_coords:
        try:
            rid = int(car.get("dealership_registry_id") or 0)
        except (TypeError, ValueError):
            rid = 0
        hit = registry_coords.get(str(rid)) if rid > 0 else None
        if hit:
            return (float(hit[0]), float(hit[1]))
    return lookup_dealer_coords(str(car.get("dealer_url") or ""), dealer_geo)


def dealer_coords_client_map(
    dealer_geo: dict[str, tuple[float, float]],
) -> dict[str, list[float]]:
    """
    JSON-friendly map for ``GET /api/listings/geo-coords``.

    Includes full URLs and ``host:`` keys so the browser can match listing rows
    even when ``dealer_url`` text differs from ``dealer_geopoints.dealer_url``.
    """
    out: dict[str, list[float]] = {}
    for key, (lat, lon) in dealer_geo.items():
        out[key] = [lat, lon]
    return out


def load_dealer_geo_index(conn: Any, *, strict: bool = False) -> dict[str, tuple[float, float]]:
    """Merge dealer_geopoints with dealerships registry (registry fills gaps).

    Best-effort by default: a failed read is logged and the rows read so far are returned.
    With ``strict=True`` it is re-raised, for callers that cache the result and must not
    store an index built from a failed load.
    """
    rows: list[tuple[str, float, float]] = []
    seen_urls: set[str] = set()

    def add_row(url: str, lat: float, lon: float) -> None:
        u = (url or "").strip()
        if not u:
            return
        key = u.lower()
        if key in seen_urls:
            return
        seen_urls.add(key)
        rows.append((u, float(lat), float(lon)))

    try:
        for url, lat, lon in conn.execute(
            "SELECT dealer_url, lat, lon FROM dealer_geopoints "
            "WHERE lat IS NOT NULL AND lon IS NOT NULL"
        ).fetchall():
            if url:
                add_row(str(url).strip(), float(lat), float(lon))
    except Exception as ex:
        _geo_read_failed(conn, "dealer_geopoints read")
        if strict and not _table_missing(ex):
            raise
    try:
        for url, lat, lon in conn.execute(
            "SELECT website_url, latitude, longitude FROM dealerships "
            "WHERE latitude IS NOT NULL AND longitude IS NOT NULL "
            "AND website_url IS NOT NULL AND TRIM(website_url) != ''"
        ).fetchall():
            if url:
                add_row(str(url).strip(), float(lat), float(lon))
    except Exception as ex:
        _geo_read_failed(conn, "dealerships.website_url read")
        if strict and not _table_missing(ex):
            raise
    try:
        for url, lat, lon in conn.execute(
            "SELECT dealer_website_url, latitude, longitude FROM dealerships "
            "WHERE latitude IS NOT NULL AND longitude IS NOT NULL "
            "AND dealer_website_url IS NOT NULL AND TRIM(dealer_website_url) != ''"
        ).fetchall():
            if url:
                add_row(str(url).strip(), float(lat), float(lon))
    except Exception as ex:
        _geo_read_failed(conn, "dealerships.dealer_website_url read")
        if strict and not _table_missing(ex):
            raise
    return build_dealer_geo_index(rows)


# Geocode sources whose city/state came from an identity check (the place's own
# website, or the dealer's own feed). Name-matched sources are excluded on
# purpose: their coordinates can be close enough while the city label is a
# neighboring town, and a wrong city makes the sister-store filter drop real cars.
TRUSTED_LOCALITY_SOURCES = ("google_places", "registry", "nominatim_corroborated", "feed_zip")


def dealer_locality_for_url(conn: Any, dealer_url: str) -> tuple[str, str] | None:
    """
    ``(city, state)`` for a dealer URL from ``dealer_geopoints``, or None.

    Only rows whose ``geocode_source`` is in :data:`TRUSTED_LOCALITY_SOURCES`
    qualify -- see the note there on why a name-matched city is not good enough.
    """
    host = normalize_dealer_host(dealer_url)
    if not host:
        return None
    placeholders = ",".join("?" for _ in TRUSTED_LOCALITY_SOURCES)
    try:
        rows = conn.execute(
            "SELECT dealer_url, city, state FROM dealer_geopoints "
            "WHERE city IS NOT NULL AND TRIM(city) != '' "
            f"AND geocode_source IN ({placeholders})",
            tuple(TRUSTED_LOCALITY_SOURCES),
        ).fetchall()
    except Exception:
        return None
    for row_url, city, state in rows:
        if normalize_dealer_host(str(row_url or "")) == host:
            c = (city or "").strip()
            s = (state or "").strip().upper()
            if c:
                return (c, s)
    return None


def load_registry_coords_map(conn: Any, *, strict: bool = False) -> dict[str, list[float]]:
    """Dealership registry id → [lat, lon] for listings radius (cars often lack zip_code).

    Best-effort by default (a failed read is logged and an empty or partial map returned);
    ``strict=True`` re-raises.
    """
    out: dict[str, list[float]] = {}
    try:
        for rid, lat, lon in conn.execute(
            "SELECT id, latitude, longitude FROM dealerships "
            "WHERE latitude IS NOT NULL AND longitude IS NOT NULL"
        ).fetchall():
            if rid is None:
                continue
            try:
                out[str(int(rid))] = [float(lat), float(lon)]
            except (TypeError, ValueError):
                continue
    except Exception as ex:
        _geo_read_failed(conn, "registry coordinates read")
        if strict and not _table_missing(ex):
            raise
    return out
