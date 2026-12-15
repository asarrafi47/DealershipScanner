"""
Dealership registry table (developer dashboard) in inventory.db.
"""

from __future__ import annotations

import functools
import math
import re
import sqlite3
from datetime import datetime, timezone
from typing import Any

from thefuzz import fuzz

from backend.db.inventory_db import DB_PATH, get_conn

_DEDUPE_THRESHOLD = 88


# New discovery/classification columns collected by the Google Places tier and
# the platform classifier. Kept in one list so the sqlite and Postgres schema
# paths stay in sync.
_DISCOVERY_EXTRA_COLUMNS: list[tuple[str, str]] = [
    ("oem_brand", "TEXT"),
    ("business_status", "TEXT"),
    ("google_primary_type", "TEXT"),
    ("phone", "TEXT"),
    ("platform", "TEXT"),
    ("strategy", "TEXT"),
]


def ensure_dealerships_table(cursor: sqlite3.Cursor) -> None:
    from backend.db.inventory_pg import is_inventory_postgres, pg_add_columns

    if is_inventory_postgres():
        from backend.db.schema_version import schema_is_current

        # migrations/ owns the table (V001 + V020 add these columns). Only a
        # database behind the chain still gets the legacy additive pass.
        if schema_is_current():
            return
        pg_add_columns(cursor, "dealerships", _DISCOVERY_EXTRA_COLUMNS)
        return
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS dealerships (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            name              TEXT NOT NULL,
            website_url       TEXT NOT NULL,
            city              TEXT NOT NULL,
            state             TEXT NOT NULL,
            latitude          REAL,
            longitude         REAL,
            created_at        TEXT NOT NULL DEFAULT (datetime('now')),
            duplicate_of_id   INTEGER,
            duplicate_score   REAL,
            is_active         INTEGER NOT NULL DEFAULT 1,
            street_address    TEXT,
            zip_code          TEXT,
            dealer_website_url TEXT,
            source_dmv        INTEGER NOT NULL DEFAULT 0,
            source_osm        INTEGER NOT NULL DEFAULT 0,
            source_web        INTEGER NOT NULL DEFAULT 0,
            osm_id            TEXT,
            FOREIGN KEY (duplicate_of_id) REFERENCES dealerships(id)
        )
        """
    )
    cursor.execute("PRAGMA table_info(dealerships)")
    dcols = [row[1] for row in cursor.fetchall()]
    additive = [
        ("is_active",         "INTEGER NOT NULL DEFAULT 1"),
        ("street_address",    "TEXT"),
        ("zip_code",          "TEXT"),
        ("dealer_website_url","TEXT"),
        ("source_dmv",        "INTEGER NOT NULL DEFAULT 0"),
        ("source_osm",        "INTEGER NOT NULL DEFAULT 0"),
        ("source_web",        "INTEGER NOT NULL DEFAULT 0"),
        ("osm_id",            "TEXT"),
        ("sticker_provider",  "TEXT NOT NULL DEFAULT 'unknown'"),
        ("sticker_ipacket_fail_count", "INTEGER NOT NULL DEFAULT 0"),
        ("sticker_provider_updated_at", "TEXT"),
        ("google_place_id",       "TEXT"),
        ("google_rating",         "REAL"),
        ("google_review_count",   "INTEGER"),
        ("google_rating_fetched_at", "TEXT"),
        # V003 provenance column; rooftop_disown.roster_place SELECTs it, so the
        # SQLite fallback schema must carry it too.
        ("street_address_source", "TEXT"),
        *_DISCOVERY_EXTRA_COLUMNS,
    ]
    for col, coltype in additive:
        if col not in dcols:
            cursor.execute(f"ALTER TABLE dealerships ADD COLUMN {col} {coltype}")
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_dealerships_created ON dealerships(created_at DESC)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_dealerships_zip ON dealerships(zip_code)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_dealerships_google_place ON dealerships(google_place_id)"
    )


def _normalize_dedupe_key(name: str, url: str, city: str, state: str) -> str:
    u = re.sub(r"^https?://(www\.)?", "", (url or "").lower())
    u = u.rstrip("/")
    return " ".join(
        [
            (name or "").lower().strip(),
            u,
            (city or "").lower().strip(),
            (state or "").upper().strip(),
        ]
    )


def _distinct_rooftops(
    city_a: str | None,
    osm_a: str | None,
    city_b: str | None,
    osm_b: str | None,
    street_a: str | None = None,
    street_b: str | None = None,
) -> bool:
    """True when two registry rows are provably different stores despite a similar key.

    Different rooftops share a name and site (multi-city groups), so a differing city, a
    differing osm_id, or a differing street number means a distinct store, not a duplicate.
    A blank on either side proves nothing and never separates two rows.
    """
    ca, cb = (city_a or "").strip().lower(), (city_b or "").strip().lower()
    if ca and cb and ca != cb:
        return True
    oa, ob = (osm_a or "").strip(), (osm_b or "").strip()
    if oa and ob and oa != ob:
        return True
    na = re.match(r"\s*(\d+)", street_a or "")
    nb = re.match(r"\s*(\d+)", street_b or "")
    return bool(na and nb and na.group(1) != nb.group(1))


# A city name is a short label: letters (any script), digits, space, period, apostrophe and
# hyphen. Anything longer or with other characters is not a place name in the registry.
_GEOCODE_CITY_MAX_LEN = 64
_GEOCODE_CITY_RE = re.compile(r"[\w .'\u2019\-]+")
_GEOCODE_STATE_RE = re.compile(r"[A-Z]{2}")
# pgeocode's own cap on the rows a place-name query hands back.
_GEOCODE_TOP_K = 80


@functools.lru_cache(maxsize=1)
def _us_place_index() -> tuple[Any, Any]:
    """``(places, lowercased place names)`` of the US postal table, built once per process.

    Shares the table ``backend.db.geo`` already holds, so a lookup neither re-reads the
    pgeocode data nor copies it; callers only read it.
    """
    from backend.db import geo

    places = geo._nomi._data
    return places, places["place_name"].str.lower()


def geocode_city_state(city: str, state: str) -> tuple[float, float] | None:
    """Resolve lat/lon using pgeocode place names, filtered by state.

    The city is matched as literal text (never as a regular expression) and only after a
    length and character check, so a request-supplied city costs one substring scan.
    """
    city = (city or "").strip()
    state = (state or "").strip().upper()
    if not city or len(city) > _GEOCODE_CITY_MAX_LEN or not _GEOCODE_CITY_RE.fullmatch(city):
        return None
    if not _GEOCODE_STATE_RE.fullmatch(state):
        return None
    places, names_lower = _us_place_index()
    hit = names_lower.str.contains(city.lower(), regex=False, na=False)
    df = places[hit].iloc[:_GEOCODE_TOP_K]
    if df.empty:
        return None
    if "state_code" in df.columns:
        df = df[df["state_code"] == state]
    if df.empty:
        return None
    # Prefer rows whose place_name matches the city (not "Port Charlotte" for "Charlotte")
    place = df["place_name"].astype(str).str.lower()
    exact = df[place == city.lower()]
    use = exact if not exact.empty else df
    lat = float(use["latitude"].median())
    lon = float(use["longitude"].median())
    if math.isnan(lat) or math.isnan(lon):
        return None
    return (lat, lon)


def upsert_discovery_row(row: dict[str, Any]) -> int:
    """
    Insert or update a dealership discovered by the ingestion pipeline.

    Uniqueness key: ``osm_id`` when present; otherwise fuzzy-dedupe against
    existing rows via ``deduplicate_dealerships``.  Returns the canonical row id.

    Provenance booleans (source_dmv / source_osm / source_web) are ORed so a row
    that was first found by OSM and later confirmed by DDG accumulates both flags.
    """
    from backend.db.inventory_pg import is_inventory_postgres

    conn = get_conn()
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)

    now = datetime.now(timezone.utc).isoformat()
    osm_id = (row.get("osm_id") or "").strip() or None

    if is_inventory_postgres():
        # Serialize concurrent upserts that could target the same dealer so two
        # overlapping discovery-pipeline calls can't both miss the existing-row
        # check below and both INSERT, producing duplicate registry rows.
        # Transaction-scoped: released automatically on commit/rollback below.
        # Keyed on osm_id when we have an exact identifier; otherwise on state,
        # matching the scope of the fuzzy name+city+state scan further down.
        lock_key = osm_id or (row.get("state") or "").strip().upper() or "unknown"
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext(?))", (lock_key,))

    existing_id: int | None = None
    if osm_id:
        cursor.execute("SELECT id FROM dealerships WHERE osm_id = ?", (osm_id,))
        r = cursor.fetchone()
        if r:
            existing_id = int(r[0])

    if existing_id is None:
        # Fall back to name+city+state fuzzy match
        name = (row.get("name") or "").strip()
        city = (row.get("city") or "").strip()
        state = (row.get("state") or "").strip().upper()
        if name:
            cursor.execute(
                "SELECT id, name, website_url, city, state, osm_id FROM dealerships "
                "WHERE state = ? AND duplicate_of_id IS NULL",
                (state,),
            )
            for cid, cname, curl, ccity, cstate, cosm in cursor.fetchall():
                # Different rooftops share a name and site (multi-city groups); a
                # differing city or osm_id means a distinct store, not a duplicate.
                if _distinct_rooftops(city, osm_id, ccity, cosm):
                    continue
                score = fuzz.token_set_ratio(
                    _normalize_dedupe_key(name, row.get("dealer_website_url") or "", city, state),
                    _normalize_dedupe_key(cname, curl or "", ccity, cstate),
                )
                if score >= _DEDUPE_THRESHOLD:
                    existing_id = int(cid)
                    break

    website_url = (
        row.get("dealer_website_url")
        or row.get("website_url")
        or ""
    ).strip() or ""

    if existing_id is not None:
        # Merge: fill blanks, OR provenance flags (never NULL out website_url — NOT NULL column).
        rating_fetched_at = datetime.now(timezone.utc).isoformat() if row.get("google_rating") is not None or row.get("google_place_id") else None
        cursor.execute(
            """
            UPDATE dealerships SET
                street_address     = COALESCE(NULLIF(TRIM(street_address),''),   NULLIF(TRIM(?),'')),
                zip_code           = COALESCE(NULLIF(TRIM(zip_code),''),         NULLIF(TRIM(?),'')),
                dealer_website_url = COALESCE(NULLIF(TRIM(dealer_website_url),''), NULLIF(TRIM(?), ''), ''),
                website_url        = COALESCE(NULLIF(TRIM(?), ''), NULLIF(TRIM(website_url), ''), ''),
                latitude           = COALESCE(latitude,  ?),
                longitude          = COALESCE(longitude, ?),
                osm_id             = COALESCE(osm_id,    NULLIF(TRIM(?),'')),
                google_place_id    = COALESCE(NULLIF(TRIM(google_place_id), ''), NULLIF(TRIM(?), '')),
                google_rating      = COALESCE(?, google_rating),
                google_review_count = COALESCE(?, google_review_count),
                google_rating_fetched_at = COALESCE(?, google_rating_fetched_at),
                oem_brand          = COALESCE(NULLIF(TRIM(oem_brand), ''),           NULLIF(TRIM(?), '')),
                business_status    = COALESCE(NULLIF(TRIM(?), ''),                   NULLIF(TRIM(business_status), '')),
                google_primary_type = COALESCE(NULLIF(TRIM(google_primary_type),''), NULLIF(TRIM(?), '')),
                phone              = COALESCE(NULLIF(TRIM(phone), ''),               NULLIF(TRIM(?), '')),
                platform           = COALESCE(NULLIF(TRIM(?), ''),                   NULLIF(TRIM(platform), '')),
                strategy           = COALESCE(NULLIF(TRIM(?), ''),                   NULLIF(TRIM(strategy), '')),
                source_dmv         = source_dmv | ?,
                source_osm         = source_osm | ?,
                source_web         = source_web | ?
            WHERE id = ?
            """,
            (
                row.get("street_address") or "",
                row.get("zip_code") or "",
                website_url,
                website_url,
                row.get("latitude"),
                row.get("longitude"),
                osm_id or "",
                row.get("google_place_id") or "",
                row.get("google_rating"),
                row.get("google_review_count"),
                rating_fetched_at,
                row.get("oem_brand") or "",
                row.get("business_status") or "",
                row.get("google_primary_type") or "",
                row.get("phone") or "",
                row.get("platform") or "",
                row.get("strategy") or "",
                int(bool(row.get("source_dmv"))),
                int(bool(row.get("source_osm"))),
                int(bool(row.get("source_web"))),
                existing_id,
            ),
        )
        conn.commit()
        conn.close()
        return existing_id

    # Insert new row
    name = (row.get("name") or "Unknown Dealer").strip()
    city = (row.get("city") or "").strip()
    state = (row.get("state") or "").strip().upper()
    rating_fetched_at = datetime.now(timezone.utc).isoformat() if row.get("google_rating") is not None or row.get("google_place_id") else None
    insert_params = (
        name,
        website_url,
        city,
        state,
        row.get("latitude"),
        row.get("longitude"),
        now,
        row.get("street_address") or "",
        row.get("zip_code") or "",
        website_url,
        int(bool(row.get("source_dmv"))),
        int(bool(row.get("source_osm"))),
        int(bool(row.get("source_web"))),
        osm_id,
        row.get("google_place_id") or None,
        row.get("google_rating"),
        row.get("google_review_count"),
        rating_fetched_at,
        (row.get("oem_brand") or "").strip() or None,
        (row.get("business_status") or "").strip() or None,
        (row.get("google_primary_type") or "").strip() or None,
        (row.get("phone") or "").strip() or None,
        (row.get("platform") or "").strip() or None,
        (row.get("strategy") or "").strip() or None,
    )

    if is_inventory_postgres():
        cursor.execute(
            """
            INSERT INTO dealerships
                (name, website_url, city, state, latitude, longitude, created_at,
                 street_address, zip_code, dealer_website_url,
                 source_dmv, source_osm, source_web, osm_id, is_active,
                 google_place_id, google_rating, google_review_count, google_rating_fetched_at,
                 oem_brand, business_status, google_primary_type, phone, platform, strategy)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,1,?,?,?,?,?,?,?,?,?,?)
            RETURNING id
            """,
            insert_params,
        )
        inserted = cursor.fetchone()
        if not inserted:
            raise RuntimeError("INSERT INTO dealerships did not return id")
        new_id = int(inserted[0])
    else:
        cursor.execute(
            """
            INSERT INTO dealerships
                (name, website_url, city, state, latitude, longitude, created_at,
                 street_address, zip_code, dealer_website_url,
                 source_dmv, source_osm, source_web, osm_id, is_active,
                 google_place_id, google_rating, google_review_count, google_rating_fetched_at,
                 oem_brand, business_status, google_primary_type, phone, platform, strategy)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,1,?,?,?,?,?,?,?,?,?,?)
            """,
            insert_params,
        )
        new_id = int(cursor.lastrowid)
    conn.commit()
    conn.close()
    return new_id


def search_dealerships_by_radius(
    lat: float, lon: float, radius_miles: float
) -> list[dict[str, Any]]:
    """Return all active dealerships within *radius_miles* of (lat, lon)."""
    from backend.db.geo import haversine

    conn = get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)
    cursor.execute(
        """
        SELECT id, name, website_url, city, state, latitude, longitude, created_at,
               street_address, zip_code, dealer_website_url, phone,
               source_dmv, source_osm, source_web, osm_id,
               duplicate_of_id, duplicate_score, is_active
        FROM dealerships
        WHERE is_active = 1 AND duplicate_of_id IS NULL
          AND latitude IS NOT NULL AND longitude IS NOT NULL
        """
    )
    results = []
    for row in cursor.fetchall():
        d = haversine(lat, lon, float(row["latitude"]), float(row["longitude"]))
        if d <= radius_miles:
            r = dict(row)
            r["distance_miles"] = round(d, 2)
            results.append(r)
    conn.close()
    results.sort(key=lambda x: x["distance_miles"])
    return results


def get_dealership_by_id(dealer_id: int) -> dict[str, Any] | None:
    """Return a single dealership row by primary key, or None."""
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)
    cursor.execute(
        """
        SELECT id, name, website_url, city, state, latitude, longitude,
               street_address, zip_code, dealer_website_url, is_active,
               google_place_id, google_rating, google_review_count, google_rating_fetched_at
        FROM dealerships WHERE id = ?
        """,
        (dealer_id,),
    )
    row = cursor.fetchone()
    conn.close()
    return dict(row) if row else None


def list_dealers_needing_google_rating(*, limit: int = 25) -> list[dict[str, Any]]:
    """Active registry rows that have never had a Google rating lookup."""
    cap = max(1, int(limit))
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)
    cursor.execute(
        """
        SELECT id, name, city, state, latitude, longitude, google_place_id
        FROM dealerships
        WHERE is_active = 1
          AND duplicate_of_id IS NULL
          AND google_rating_fetched_at IS NULL
        ORDER BY id ASC
        LIMIT ?
        """,
        (cap,),
    )
    rows = [dict(r) for r in cursor.fetchall()]
    conn.close()
    return rows


def save_dealer_google_rating(
    dealer_id: int,
    *,
    place_id: str | None,
    rating: float | None,
    review_count: int | None,
) -> None:
    """Persist Google rating cache fields on a registry dealership row."""
    conn = get_conn()
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)
    now = datetime.now(timezone.utc).isoformat()
    cursor.execute(
        """
        UPDATE dealerships
        SET google_place_id = ?,
            google_rating = ?,
            google_review_count = ?,
            google_rating_fetched_at = ?
        WHERE id = ?
        """,
        (
            (place_id or "").strip() or None,
            rating,
            review_count,
            now,
            int(dealer_id),
        ),
    )
    conn.commit()
    conn.close()


def get_dealer_sticker_provider_row(dealer_id: int) -> dict[str, Any] | None:
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)
    cursor.execute(
        """
        SELECT id, sticker_provider, sticker_ipacket_fail_count, sticker_provider_updated_at
        FROM dealerships WHERE id = ?
        """,
        (int(dealer_id),),
    )
    row = cursor.fetchone()
    conn.close()
    return dict(row) if row else None


def update_dealer_sticker_provider(
    dealer_id: int,
    provider: str,
    *,
    source: str = "",
    reset_fail_count: bool = False,
) -> None:
    conn = get_conn()
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)
    now = datetime.now(timezone.utc).isoformat()
    if reset_fail_count:
        cursor.execute(
            """
            UPDATE dealerships
            SET sticker_provider = ?, sticker_ipacket_fail_count = 0, sticker_provider_updated_at = ?
            WHERE id = ?
            """,
            (provider, now, int(dealer_id)),
        )
    else:
        cursor.execute(
            """
            UPDATE dealerships
            SET sticker_provider = ?, sticker_provider_updated_at = ?
            WHERE id = ?
            """,
            (provider, now, int(dealer_id)),
        )
    conn.commit()
    conn.close()
    if source:
        logger = __import__("logging").getLogger(__name__)
        logger.debug("dealer %s sticker_provider=%s (%s)", dealer_id, provider, source)


def bump_dealer_ipacket_fail_count(dealer_id: int) -> int:
    conn = get_conn()
    cursor = conn.cursor()
    ensure_dealerships_table(cursor)
    cursor.execute(
        """
        UPDATE dealerships
        SET sticker_ipacket_fail_count = COALESCE(sticker_ipacket_fail_count, 0) + 1
        WHERE id = ?
        """,
        (int(dealer_id),),
    )
    cursor.execute(
        "SELECT sticker_ipacket_fail_count FROM dealerships WHERE id = ?",
        (int(dealer_id),),
    )
    row = cursor.fetchone()
    conn.commit()
    conn.close()
    try:
        return int(row[0]) if row else 1
    except (TypeError, ValueError, IndexError):
        return 1


def insert_dealership(row: dict[str, Any]) -> int:
    from backend.db.inventory_pg import is_inventory_postgres

    conn = get_conn()
    cursor = conn.cursor()
    now = datetime.now(timezone.utc).isoformat()
    insert_params = (
        row["name"],
        row["website_url"],
        row["city"],
        row["state"],
        now,
    )
    if is_inventory_postgres():
        # psycopg has no lastrowid; use RETURNING id like upsert_discovery_row does.
        cursor.execute(
            """
            INSERT INTO dealerships (name, website_url, city, state, created_at, is_active)
            VALUES (?, ?, ?, ?, ?, 1)
            RETURNING id
            """,
            insert_params,
        )
        inserted = cursor.fetchone()
        if not inserted:
            raise RuntimeError("INSERT INTO dealerships did not return id")
        new_id = int(inserted[0])
    else:
        cursor.execute(
            """
            INSERT INTO dealerships (name, website_url, city, state, created_at, is_active)
            VALUES (?, ?, ?, ?, ?, 1)
            """,
            insert_params,
        )
        new_id = int(cursor.lastrowid)
    conn.commit()
    conn.close()
    return new_id


def list_recent_dealerships(limit: int = 10) -> list[dict[str, Any]]:
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT id, name, website_url, city, state, latitude, longitude, created_at,
               duplicate_of_id, duplicate_score, is_active
        FROM dealerships
        ORDER BY datetime(created_at) DESC
        LIMIT ?
        """,
        (limit,),
    )
    rows = [dict(r) for r in cursor.fetchall()]
    conn.close()
    return rows


def delete_dealership(dealer_id: int) -> bool:
    conn = get_conn()
    cursor = conn.cursor()
    cursor.execute("DELETE FROM dealerships WHERE id = ?", (dealer_id,))
    n = cursor.rowcount
    conn.commit()
    conn.close()
    return n > 0


def geocode_missing_dealerships() -> dict[str, int]:
    """Fill latitude/longitude where null, using city + state."""
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT id, city, state FROM dealerships
        WHERE (latitude IS NULL OR longitude IS NULL)
        """
    )
    rows = list(cursor.fetchall())
    updated = 0
    for r in rows:
        coords = geocode_city_state(r["city"], r["state"])
        if not coords:
            continue
        lat, lon = coords
        cursor.execute(
            "UPDATE dealerships SET latitude = ?, longitude = ? WHERE id = ?",
            (lat, lon, r["id"]),
        )
        updated += 1
    conn.commit()
    conn.close()
    return {"updated": updated, "examined": len(rows)}


def deduplicate_dealerships() -> dict[str, Any]:
    """
    Flag likely duplicates: the row with higher id points duplicate_of_id to the lower id.
    Uses token_set_ratio on a normalized key.

    Rows that are provably different stores (a differing city, osm_id or street number, as in
    ``upsert_discovery_row``) are never paired, and a row that is itself already a duplicate
    never becomes the canonical row of another one, so flags cannot chain.
    """
    conn = get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT id, name, website_url, city, state, duplicate_of_id, osm_id, street_address
        FROM dealerships ORDER BY id ASC
        """
    )
    all_rows = [dict(r) for r in cursor.fetchall()]
    keys = [
        _normalize_dedupe_key(r["name"], r["website_url"], r["city"], r["state"])
        for r in all_rows
    ]
    flagged: list[dict[str, Any]] = []
    n = len(all_rows)

    for i in range(n):
        a = all_rows[i]
        if a.get("duplicate_of_id"):
            continue
        for j in range(i + 1, n):
            b = all_rows[j]
            if b.get("duplicate_of_id"):
                continue
            sa, sb = (a["state"] or "").strip().upper(), (b["state"] or "").strip().upper()
            if sa and sb and sa != sb:
                continue
            if _distinct_rooftops(
                a["city"],
                a.get("osm_id"),
                b["city"],
                b.get("osm_id"),
                a.get("street_address"),
                b.get("street_address"),
            ):
                continue
            score = fuzz.token_set_ratio(keys[i], keys[j])
            if score >= _DEDUPE_THRESHOLD:
                cursor.execute(
                    """
                    UPDATE dealerships
                    SET duplicate_of_id = ?, duplicate_score = ?
                    WHERE id = ? AND duplicate_of_id IS NULL
                    """,
                    (a["id"], float(score) / 100.0, b["id"]),
                )
                if cursor.rowcount:
                    b["duplicate_of_id"] = a["id"]
                    flagged.append(
                        {
                            "duplicate_id": b["id"],
                            "canonical_id": a["id"],
                            "score": score,
                        }
                    )

    conn.commit()
    conn.close()
    return {"pairs_flagged": len(flagged), "details": flagged}
