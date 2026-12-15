"""Observed package/option value registry — the price book behind the build sheet.

Every time we see a package or option priced on a real OEM window sticker, or
named in a dealer listing, we record an *observation*. Observations aggregate
into a deduped canonical ``package_values`` row per (year, make, model, trim,
kind, code|name) holding the best price we've seen and how sure we are of it.

Authority order for adopting a price: OEM sticker > dealer listing > estimate.
A sticker price always overrides a dealer-listing price; a dealer price only
fills a slot that has no price yet. This is how a single parsed sticker teaches
the value of that option for every future car of the same configuration.

Reference data only — mirrors the reference-store rule: never written onto cars.
"""
from __future__ import annotations

import re
import time
from functools import lru_cache
from typing import Any, Iterable

from backend.enrichment.knowledge_engine import _conn

# Source authority + baseline confidence. Higher authority wins price conflicts.
# Authority ranks how much a source may overrule another when they disagree.
#
# 'sticker_photo' is an option price read off a PHOTOGRAPH of a Monroney found in a
# dealer's gallery (see backend/scripts/feed_package_registry_from_vision.py). It sits at
# 2, level with dealer_listing and deliberately below the parsed PDF, for one specific
# reason: a sticker shot at an angle shifts the price column against the label column, so
# an option can inherit its neighbour's price. That is documented three times in this
# corpus (a $1,450 "First Aid Kit", centre caps priced at a destination charge, and a
# $1,550 "Decoding additional functions"). A parsed PDF cannot fail that way. Guards catch
# most of it; "mostly caught" is not "structurally impossible", and this ladder is where
# that difference belongs. Raise it if the photo-sourced values prove out against the PDFs.
# 'brochure' is an option/package NAME (and sometimes price) read off the manufacturer's
# own published brochure PDF (see backend/scripts/feed_package_registry_from_brochure_vision.py) --
# a vision-model read of the document image, citation-backed by (source_pdf, page,
# quoted_text) in brochure_vision_facts. It sits at 2, level with dealer_listing and
# sticker_photo, deliberately BELOW oem_sticker: a brochure describes what a TRIM offers in
# general, not what one specific VIN was actually built with, so it can never outrank a
# sticker read for that exact car -- only fill a slot no sticker has priced yet.
_SOURCE_AUTHORITY = {"oem_sticker": 3, "dealer_listing": 2, "sticker_photo": 2, "brochure": 2, "estimate": 1}
# Keep every source present in BOTH maps. Registering one and not the other raises a
# bare KeyError deep inside record_package_observations, where a caller reads it as
# "unknown source" rather than "half-wired source".
_SOURCE_CONFIDENCE = {
    "oem_sticker": 0.95, "dealer_listing": 0.6, "sticker_photo": 0.75, "brochure": 0.8, "estimate": 0.3,
}

# Trailing nouns that are noise for matching ("Premium Package" == "Premium").
_NAME_SUFFIX_RE = re.compile(
    r"\b(package|pkg|packages|group|grp|option|options|equipment|edition)\b", re.I
)
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


def normalize_name(name: Any) -> str:
    """Lowercase, drop package/option nouns and punctuation for matching."""
    s = str(name or "").strip().lower()
    if not s:
        return ""
    s = _NAME_SUFFIX_RE.sub(" ", s)
    s = _NON_ALNUM_RE.sub(" ", s)
    return " ".join(s.split())


_PACKAGE_HINT_RE = re.compile(r"\b(package|pkg|group|preferred pkg|conv(?:enience)?)\b", re.I)


def classify_kind(name: Any) -> str:
    """'package' when the name reads like a package/group, else 'option'."""
    return "package" if _PACKAGE_HINT_RE.search(str(name or "")) else "option"


# ---------------------------------------------------------------------------
# Registry eligibility gate. Enforced INSIDE record_package_observations so
# every writer — window_sticker_service, feed_package_registry_from_vision,
# backfill_package_registry, and any future caller — passes through it. The
# gates started life per-caller, and the one writer that applied none of them
# (backfill_package_registry) could replay the documented damage back into
# package_values in a single re-run.
# ---------------------------------------------------------------------------

# Sticker lines that state the price of the CAR (or a mandatory fee), not of an
# option. Matched as case-insensitive substrings of the whitespace-collapsed
# name, because OCR/parse noise glues neighbouring text onto these labels.
VEHICLE_PRICE_NAME_PATTERNS = (
    "total vehicle price",
    "total price",
    "total msrp",
    "base price",
    "base msrp",
    "destination charge",
    "destination & delivery",
    "destination and delivery",
    "delivery charge",
    "gas guzzler",
)

# Names that are vehicle-price rows only when they are the ENTIRE name.
VEHICLE_PRICE_NAME_EXACT = ("base", "msrp")

# Mandatory fees that every car carries and nobody can decline; recording them
# as purchasable equipment pollutes the price book (14 "Destination Charge"
# observations leaked through before this filter existed). Match the WORD, not
# the phrase: a reader that hedges its label ("Destination/handling charge
# (printed on sticker as 'Refrigerant')") walks through a full-phrase list.
FEE_TERMS = (
    "destination", "delivery charge", "delivery, processing", "processing and handling",
    "freight", "doc fee", "documentation fee", "advertising fee", "dealer fee",
    "acquisition fee", "handling charge",
)

# Line items that are BUNDLED and never carry a price on a Monroney; a figure
# beside one is the neighbouring row's, picked up from a shifted column. This
# class defeats corroboration — a shared sticker template misprices the same
# line the same way on every car that uses it (eight cars "corroborated" a
# $900 SiriusXM Trial Subscription that was the Harman Kardon line above).
# Only a domain fact catches it: a free trial is free.
NEVER_PRICED_TERMS = (
    "trial subscription", "trial period", "trial extension", "month trial", "year trial",
    "-year trial", "included subscription", "complimentary", "no charge", "included at no",
)

_SQUASH_RE = re.compile(r"[^a-z0-9]+")


def _squash_name(value: Any) -> str:
    """Lowercase and strip everything but letters/digits ('i8 Roadster' -> 'i8roadster')."""
    return _SQUASH_RE.sub("", str(value or "").lower())


def is_never_priced(name: Any) -> bool:
    low = " ".join(str(name or "").lower().split())
    return any(term in low for term in NEVER_PRICED_TERMS)


def is_mandatory_fee(name: Any) -> bool:
    low = str(name or "").strip().lower()
    return any(term in low for term in FEE_TERMS)


def is_vehicle_price_row(
    name: Any,
    price: float | int | None = None,
    car: dict[str, Any] | None = None,
    sticker_msrp: float | int | None = None,
) -> bool:
    """True when a parsed "priced option" is really the vehicle's own price line.

    Before this filter existed the sticker's BASE VEHICLE PRICE, TOTAL VEHICLE
    PRICE and destination-charge lines went into the registry as if they were
    optional equipment. Live damage observed in ``package_values``: 390 rows
    over $25,000, including ``name_display='Base'`` at $198,300 on a Mercedes
    S-Class and ``'i8Roadster'`` at $163,300 (the model+trim string echoed back
    as an "option").

    Drops entries whose name is 'base'/'msrp'/empty, matches a total-price /
    base-price / destination / gas-guzzler pattern, or is (nearly) the car's own
    model identity — and entries whose price equals the sticker's parsed
    total/base MSRP when that value is known.
    """
    low = " ".join(str(name or "").lower().split())
    if not low:
        return True
    if low in VEHICLE_PRICE_NAME_EXACT:
        return True
    if any(pat in low for pat in VEHICLE_PRICE_NAME_PATTERNS):
        return True

    # The car's own identity echoed back as an "option" name ('i8Roadster' on an
    # i8 Roadster). Compare with case/space/punctuation squashed out. Bare trim
    # is deliberately NOT in this set: trims are frequently real package names
    # (BMW "M Sport", Audi "Black Optic") that stickers itemize with their own
    # price — only model-echo concatenations are identity.
    if car:
        squashed = _squash_name(name)
        make = _squash_name(car.get("make"))
        model = _squash_name(car.get("model"))
        trim = _squash_name(car.get("trim"))
        identity = {
            model,
            model + trim,
            trim + model,
            make + model,
            make + model + trim,
        }
        identity.discard("")
        if squashed and squashed in identity:
            return True

    # A price identical to the sticker's own total/base MSRP is the car's price,
    # whatever the line happened to be labelled.
    if sticker_msrp is not None and price is not None:
        try:
            if abs(float(price) - float(sticker_msrp)) < 0.5:
                return True
        except (TypeError, ValueError):
            pass
    return False


def _clean(v: Any) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def _price_or_none(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


def record_package_observations(
    car: dict[str, Any],
    source: str,
    items: Iterable[dict[str, Any]],
    *,
    conn: Any = None,
) -> int:
    """Record package/option sightings for one car and fold them into the registry.

    ``source`` is 'oem_sticker' | 'dealer_listing' | 'estimate'. ``items`` are
    dicts with keys: kind ('package'|'option'), name, and optional code, price,
    category. Returns the number of NEW observations (a sighting of a VIN/name/source
    already on file is not counted). Safe to re-run: the observation UNIQUE key makes
    it idempotent per (vin, kind, name, source), and a re-run does not add to the
    ``package_values`` observation / sticker counters either.
    """
    if source not in _SOURCE_AUTHORITY:
        raise ValueError(f"unknown source: {source!r}")
    year = car.get("year")
    try:
        year = int(year) if year not in (None, "") else None
    except (TypeError, ValueError):
        year = None
    make = _clean(car.get("make"))
    model = _clean(car.get("model"))
    if not (make and model):
        return 0
    trim = _clean(car.get("trim")) or ""
    vin = _clean(car.get("vin"))
    now = _now_iso()
    authority = _SOURCE_AUTHORITY[source]
    confidence = _SOURCE_CONFIDENCE[source]

    own_conn = conn is None
    if own_conn:
        conn = _conn()
    written = 0
    try:
        cur = conn.cursor()
        for item in items:
            kind = (item.get("kind") or "option").strip().lower()
            if kind not in ("package", "option"):
                kind = "option"
            raw_name = _clean(item.get("name"))
            name_norm = normalize_name(raw_name)
            if not name_norm:
                continue
            code = _clean(item.get("code"))
            price = _price_or_none(item.get("price"))
            category = _clean(item.get("category"))
            # Choke-point gate: the car's own price lines, mandatory fees, and
            # identity echoes never enter the price book, whichever writer
            # calls us. Bundled no-charge lines keep the sighting but lose the
            # price — a figure beside them is the neighbouring row's.
            if is_vehicle_price_row(raw_name, price, car) or is_mandatory_fee(raw_name):
                continue
            if price is not None and is_never_priced(raw_name):
                price = None
            # Key on the normalized NAME, not the code: dealer listings never
            # carry OEM codes, so name-keying is what lets a coded sticker fold
            # into the codeless listing sightings of the same package. Two
            # genuinely different packages sharing a normalized name on one trim
            # is vanishingly rare; the code is kept as a display attribute.
            match_key = name_norm[:200]
            price_authority = authority if price is not None else 0

            cur.execute(
                """
                INSERT INTO package_observations
                    (vin, year, make, model, trim, kind, code, raw_name, name_norm,
                     price, category, source, seen_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (vin, kind, name_norm, source) DO NOTHING
                """,
                (vin, year, make, model, trim, kind, code, raw_name, name_norm,
                 price, category, source, now),
            )
            # rowcount 0 = this VIN/name/source was already on file: a replay, not a
            # new sighting. (Anything else, including a driver that reports -1, is
            # treated as new, which is what every call used to be.)
            new_sighting = cur.rowcount != 0
            if not new_sighting:
                cur.execute(
                    """
                    UPDATE package_observations SET
                        price = COALESCE(?, price),
                        code = COALESCE(?, code),
                        category = COALESCE(?, category),
                        seen_at = ?
                    WHERE vin = ? AND kind = ? AND name_norm = ? AND source = ?
                    """,
                    (price, code, category, now, vin, kind, name_norm, source),
                )

            # Counters move only for a new sighting; a row created here starts at 1.
            obs_inc = 1 if new_sighting else 0
            sticker_first = 1 if source == "oem_sticker" else 0
            sticker_inc = sticker_first if new_sighting else 0
            cur.execute(
                """
                INSERT INTO package_values
                    (year, make, model, trim, kind, match_key, name_display, name_norm,
                     code, msrp, msrp_source, msrp_authority, category,
                     observation_count, sticker_count, confidence, first_seen_at, last_seen_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                ON CONFLICT (year, make, model, trim, kind, match_key) DO UPDATE SET
                    observation_count = package_values.observation_count + ?,
                    sticker_count = package_values.sticker_count + ?,
                    -- adopt the new price only when it beats the incumbent's authority
                    msrp = CASE
                        WHEN EXCLUDED.msrp IS NOT NULL
                             AND EXCLUDED.msrp_authority >= package_values.msrp_authority
                        THEN EXCLUDED.msrp ELSE package_values.msrp END,
                    msrp_source = CASE
                        WHEN EXCLUDED.msrp IS NOT NULL
                             AND EXCLUDED.msrp_authority >= package_values.msrp_authority
                        THEN EXCLUDED.msrp_source ELSE package_values.msrp_source END,
                    msrp_authority = CASE
                        WHEN EXCLUDED.msrp IS NOT NULL
                             AND EXCLUDED.msrp_authority >= package_values.msrp_authority
                        THEN EXCLUDED.msrp_authority ELSE package_values.msrp_authority END,
                    -- prefer a real code / sticker display name once we have one
                    code = COALESCE(package_values.code, EXCLUDED.code),
                    name_display = CASE
                        WHEN EXCLUDED.msrp_authority > package_values.msrp_authority
                        THEN EXCLUDED.name_display ELSE package_values.name_display END,
                    category = COALESCE(package_values.category, EXCLUDED.category),
                    confidence = GREATEST(package_values.confidence, EXCLUDED.confidence),
                    last_seen_at = EXCLUDED.last_seen_at
                """,
                (year, make, model, trim, kind, match_key, raw_name, name_norm,
                 code, price, source if price is not None else None, price_authority,
                 category, sticker_first, confidence, now, now,
                 obs_inc, sticker_inc),
            )
            if new_sighting:
                written += 1
        if own_conn:
            conn.commit()
    finally:
        if own_conn:
            try:
                conn.close()
            except Exception:
                pass
    if written:
        # This process's memoized lookups predate the write: a miss (or an older
        # price) cached for this package would otherwise outlive it. Other
        # processes' writes are picked up by the lookups' time bucket.
        clear_lookup_cache()
    return written


# package_values is written by this process (window-sticker analysis) and by others
# (scanner post-scan, backfills), so a memoized lookup, a miss above all, must not be
# believed for the life of the process. The memo keys below carry a coarse time bucket:
# an entry is read again once the bucket turns over. A read that FAILS raises, which
# ``lru_cache`` never stores, so it is not remembered at all.
_LOOKUP_TTL_S = 300.0


def _ttl_bucket() -> int:
    return int(time.monotonic() // _LOOKUP_TTL_S)


@lru_cache(maxsize=4096)
def _lookup_cached(
    year: int | None, make: str, model: str, trim: str, bucket: int
) -> tuple[tuple, tuple]:
    del bucket  # part of the memo key only
    conn = None
    try:
        conn = _conn()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT kind, code, name_display, msrp, msrp_source, category,
                   confidence, sticker_count, observation_count
            FROM package_values
            WHERE year IS NOT DISTINCT FROM ?
              AND lower(make)=lower(?) AND lower(model)=lower(?)
              AND (lower(trim)=lower(?) OR trim='')
            ORDER BY kind, (msrp IS NULL), msrp DESC
            """,
            (year, make, model, trim),
        )
        packages: list[tuple] = []
        options: list[tuple] = []
        for row in cur.fetchall():
            (kind, code, name, msrp, msrp_source, category, conf, scount, ocount) = row
            entry = (name, code, msrp, msrp_source, category, conf, scount, ocount)
            (packages if kind == "package" else options).append(entry)
        return tuple(packages), tuple(options)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _entry_to_dict(e: tuple) -> dict[str, Any]:
    (name, code, msrp, msrp_source, category, conf, scount, ocount) = e
    return {
        "name": name,
        "code": code,
        "msrp": msrp,
        "msrp_source": msrp_source,
        "category": category,
        "confidence": conf,
        "sticker_count": scount,
        "observation_count": ocount,
        "from_sticker": bool(scount),
    }


def lookup_package_values(
    year: Any, make: Any, model: Any, trim: Any
) -> dict[str, list[dict[str, Any]]]:
    """Observed packages/options with prices for a configuration.

    Returns ``{"packages": [...], "options": [...]}``; empty lists when we have
    no observations yet. Includes trim-specific and model-wide (trim='') rows.
    """
    make_s = _clean(make)
    model_s = _clean(model)
    if not (make_s and model_s):
        return {"packages": [], "options": []}
    try:
        y = int(year) if year not in (None, "") else None
    except (TypeError, ValueError):
        y = None
    trim_s = _clean(trim) or ""
    try:
        packages, options = _lookup_cached(y, make_s, model_s, trim_s, _ttl_bucket())
    except Exception:
        packages, options = (), ()
    return {
        "packages": [_entry_to_dict(e) for e in packages],
        "options": [_entry_to_dict(e) for e in options],
    }


# ---------------------------------------------------------------------------
# Where the numbers in this registry come from, measured 2026-08-02
#
# Every price in it is OBSERVED, not inferred. Of 25,773 ``package_values`` rows,
# 2,376 carry an ``msrp`` and all 2,376 have ``msrp_source='oem_sticker'`` /
# ``msrp_authority=3``; no row has ever adopted a dealer-listing or ``estimate``
# price, because dealer-listing observations carry no price (36,384 of the
# 47,830 observations are ``oem_sticker``, 11,446 ``dealer_listing``). Nothing
# here is averaged, interpolated or modelled.
#
# WHAT WAS STILL BEING PRESENTED AS OBSERVED WHEN IT WAS NOT. :func:`price_for_package`
# scored an exact (year, trim) match highest and then took the best remaining row
# for the make+model — any model year, any trim — and returned it with
# ``from_sticker=True`` and no indication that it had widened. 331 of the 1,547
# priced (make, model, name) groups span more than one model year and 272 span
# more than one trim; 163 hold more than one distinct price for the same name,
# and the spread inside a group reaches $114,500-$198,300. So the widened answer
# was frequently a real sticker price for a different car, shown as this car's
# option price with a "sticker" badge on it.
#
# The observation is still returned — it is real and useful — but it now says
# which (year, trim) it was seen on and whether that is this car's, and the
# caller decides. See ``generated_spec_sheet._catalog_equipment``, which prices
# only exact matches and keeps the rest as unpriced named packages.
#
# NOT FIXED HERE, and it is a writer-side bug, not a lookup one: 266 priced rows
# hold a base-vehicle MSRP parsed off a window sticker as though it were an
# option — ``name_display='Base'`` at $198,300, ``'i8Roadster'`` at $163,300.
# They are unreachable from the build sheet, whose only input is the package
# names a listing states, but they are wrong in the store. Fixing that means
# changing what ``backend.enrichment.window_sticker_service`` feeds
# :func:`record_package_observations`, which is not this file.
# ---------------------------------------------------------------------------


@lru_cache(maxsize=8192)
def _price_cached(
    make: str, model: str, year: int | None, trim: str, name_norm: str, bucket: int
) -> tuple:
    """Best observed price for a named package, and the config it was seen on.

    Returns ``(price, source, from_sticker, observed_year, observed_trim, exact)``
    or ``(None, None, False, None, None, False)`` when we have never seen a price
    for that name on this make+model.

    ``exact`` is True only when the observation's model year and trim are this
    car's. The query still widens — a price from another year is worth knowing —
    but the caller is told, instead of being handed a number that looks like a
    quote for the car in front of it.
    """
    del bucket  # part of the memo key only
    conn = None
    try:
        conn = _conn()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT msrp, msrp_source, sticker_count, year, trim,
                   (CASE WHEN year IS NOT DISTINCT FROM ? THEN 2 ELSE 0 END
                    + CASE WHEN lower(trim)=lower(?) THEN 1 ELSE 0 END) AS spec
            FROM package_values
            WHERE lower(make)=lower(?) AND lower(model)=lower(?)
              AND name_norm=? AND msrp IS NOT NULL
            ORDER BY spec DESC, (sticker_count > 0) DESC, confidence DESC,
                     observation_count DESC
            LIMIT 1
            """,
            (year, trim, make, model, name_norm),
        )
        row = cur.fetchone()
        if not row:
            return (None, None, False, None, None, False)
        msrp, source, sticker_count, obs_year, obs_trim, spec = row
        return (msrp, source, bool(sticker_count), obs_year, obs_trim, spec == 3)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def price_for_package(
    make: Any, model: Any, year: Any, trim: Any, name: Any
) -> dict[str, Any]:
    """Look up the observed price of a package/option named on a listing.

    Returns ``{"price", "source", "from_sticker", "observed_year",
    "observed_trim", "exact_config"}``. ``price`` is ``None`` when we have no
    observed price for that name on this make+model.

    ``exact_config`` False means the price is real but was observed on a
    DIFFERENT year or trim of this nameplate. Callers must not print such a
    price as this car's without saying whose it is — see the block comment above
    for how far the widening reaches and how far apart the prices inside one
    group get.
    """
    make_s = _clean(make)
    model_s = _clean(model)
    name_norm = normalize_name(name)
    miss = {
        "price": None,
        "source": None,
        "from_sticker": False,
        "observed_year": None,
        "observed_trim": None,
        "exact_config": False,
    }
    if not (make_s and model_s and name_norm):
        return miss
    try:
        y = int(year) if year not in (None, "") else None
    except (TypeError, ValueError):
        y = None
    try:
        price, source, from_sticker, obs_year, obs_trim, exact = _price_cached(
            make_s, model_s, y, _clean(trim) or "", name_norm, _ttl_bucket()
        )
    except Exception:
        return miss
    if price is None:
        return miss
    return {
        "price": price,
        "source": source,
        "from_sticker": from_sticker,
        "observed_year": obs_year,
        "observed_trim": _clean(obs_trim),
        "exact_config": exact,
    }


def clear_lookup_cache() -> None:
    _lookup_cached.cache_clear()
    _price_cached.cache_clear()
