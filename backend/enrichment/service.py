"""
Inventory enrichment — Nitro Mode (M4 Max / 48GB RAM).

**Throughput target: 1,000 cars in ≤ 15 min.**

* 16 ``ThreadPoolExecutor`` workers (default, env ``ENRICHMENT_MAX_WORKERS``).
* Vision images resized to ``VISION_MAX_DIM=1600px`` on the longest edge.
* Only **one** image per car (sticker/Monroney preferred, else hero shot).
* SQLite writes are batched: rows accumulate in ``_write_buffer`` and flush every
  ``BATCH_COMMIT_SIZE=50`` vehicles, eliminating per-car I/O stalls.
* A ``_PrefetchCache`` (8 download threads) keeps the next ``PREFETCH_AHEAD=20`` images
  in memory while workers process the current wave.
* Vision analysis uses Claude Haiku via ``ANTHROPIC_API_KEY``.
* Logging is one INFO line per vehicle; warnings/errors are kept.

CLI::

    python -m backend.enrichment.service --all --workers 16
    python -m backend.enrichment.service --all
    python -m backend.enrichment.service --vision-only --limit 50
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import re
import sqlite3
import sys
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from io import BytesIO
from pathlib import Path
from typing import Any


# bare imports like `from scraping.xxx` and `from oem.intake.xxx` require backend/ on sys.path
_backend_dir = str(Path(__file__).resolve().parents[1])
if _backend_dir not in sys.path:
    sys.path.insert(0, _backend_dir)

from backend.db.inventory_db import get_conn, get_car_by_id
from backend.utils.field_clean import is_effectively_empty, normalize_optional_str
from backend.utils.safe_listing_url import normalize_listing_image_url
from backend.vector.catalog_service import MasterCatalog
from backend.vision.equipment_vision import VisionRefusal, is_vision_refusal_text

logger = logging.getLogger(__name__)

DEFAULT_MAX_WORKERS = int(os.environ.get("ENRICHMENT_MAX_WORKERS", "4"))
BATCH_COMMIT_SIZE = 50       # flush SQLite every N vehicles
_WRITE_BUFFER_MAX = BATCH_COMMIT_SIZE * 20  # most updates held back while writes keep failing transiently
PREFETCH_AHEAD = 20          # images to pre-download ahead of GPU
VISION_MAX_DIM = 1600        # longest-edge cap for vision images

_ENRICHMENT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("engine_l", "TEXT"),
    ("mpg_city", "INTEGER"),
    ("mpg_highway", "INTEGER"),
    ("packages", "TEXT"),
)


def _is_ev_label(val: Any) -> bool:
    """``engine_l`` holds a plug-in marker ("Electric" / "PHEV") instead of a
    displacement. Read with ``vehicle_facts.fuel_label_electrification``: BEV or
    PHEV (so "EV", "Electricity", "Plug-In Hybrid" count too; "Hybrid" does not)."""
    if not isinstance(val, str):
        return False
    from backend.vehicle_facts.electrification import BEV, PHEV, fuel_label_electrification

    return fuel_label_electrification(val) in (BEV, PHEV)


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


_DISPLACEMENT_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)")


def _displacement_liters(val: Any) -> float | None:
    """Engine displacement in liters from a number or a string such as "2.0L" /
    "2.0 L"; None when *val* holds no positive number (never a placeholder value)."""
    if isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        liters = float(val)
    else:
        m = _DISPLACEMENT_RE.match(str(val or ""))
        if not m:
            return None
        liters = float(m.group(1))
    return liters if liters > 0 else None


def _is_field_empty(val: Any) -> bool:
    if val is None:
        return True
    s = str(val).strip()
    return s in ("", "---", "0", "0.0")


def _is_missing(val: Any) -> bool:
    return is_effectively_empty(val)


def _is_sqlite_conn(conn: Any) -> bool:
    """True only for a connection known to be SQLite: a raw ``sqlite3.Connection``
    or an inventory compat connection on the sqlite backend (pytest).

    The enrichment DDL below runs only on a positive match. Anything else (the
    Postgres compat connection, a raw psycopg connection, an unrecognised object)
    takes the no-DDL path, so an unrecognised connection can never reach
    ``ALTER TABLE cars``.
    """
    if isinstance(conn, sqlite3.Connection):
        return True
    return getattr(conn, "_backend", None) == "sqlite"


def ensure_enrichment_columns(conn: Any) -> None:
    """Make sure ``cars`` has the enrichment columns and ``haiku_spec_cache`` exists.

    Postgres: no DDL on ``cars``. Migration V001 owns engine_l, mpg_city,
    mpg_highway and packages. The SQLite probe below cannot work there: the
    Postgres adapter turns ``PRAGMA table_info`` into a no-op (inventory_compat),
    so the probe saw no columns and issued ``ALTER TABLE cars ADD COLUMN
    engine_l``, which queued for an ACCESS EXCLUSIVE lock on ``cars`` behind
    every running reader before failing with DuplicateColumn.

    SQLite (tests): unchanged; adds whichever columns are missing.
    """
    if not _is_sqlite_conn(conn):
        _ensure_haiku_cache_table(conn)
        return
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(cars)")
    existing = {row[1] for row in cur.fetchall()}
    for col, ctype in _ENRICHMENT_COLUMNS:
        if col not in existing:
            cur.execute(f"ALTER TABLE cars ADD COLUMN {col} {ctype}")
    conn.commit()
    _ensure_haiku_cache_table(conn)


# Postgres shape of the table the SQLite DDL below produced through the adapter
# (``datetime('now')`` -> ``CURRENT_TIMESTAMP``), written out so it does not depend
# on adapter rewrites. V026 (remediation P4.3) takes ownership of this table.
_HAIKU_CACHE_PG_DDL = """
CREATE TABLE IF NOT EXISTS haiku_spec_cache (
    cache_key TEXT PRIMARY KEY,
    make TEXT,
    model TEXT,
    year INTEGER,
    trim TEXT,
    engine_l TEXT,
    cylinders INTEGER,
    transmission TEXT,
    drivetrain TEXT,
    fuel_type TEXT,
    mpg_city INTEGER,
    mpg_highway INTEGER,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
)
"""

_HAIKU_CACHE_PG_LOCK_TIMEOUT = "3s"


def _first_value(row: Any) -> Any:
    if row is None:
        return None
    if isinstance(row, dict):
        return next(iter(row.values()), None)
    return row[0]


def _ensure_haiku_cache_table_pg(conn: Any) -> None:
    """Postgres: create ``haiku_spec_cache`` only when ``to_regclass`` says it is
    absent, and never wait more than 3 s for a lock while doing it.

    A present table costs one catalog lookup and no DDL. A failed create (lock
    timeout or anything else) rolls back and raises: enrichment does not run
    against a cache table it could not confirm.
    """
    row = conn.execute("SELECT to_regclass('haiku_spec_cache')").fetchone()
    if _first_value(row) is not None:
        conn.commit()  # end the probe's read transaction
        return
    try:
        conn.execute(f"SET LOCAL lock_timeout = '{_HAIKU_CACHE_PG_LOCK_TIMEOUT}'")
        conn.execute(_HAIKU_CACHE_PG_DDL)
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise


def _ensure_haiku_cache_table(conn: Any) -> None:
    if not _is_sqlite_conn(conn):
        _ensure_haiku_cache_table_pg(conn)
        return
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS haiku_spec_cache (
            cache_key TEXT PRIMARY KEY,
            make TEXT,
            model TEXT,
            year INTEGER,
            trim TEXT,
            engine_l TEXT,
            cylinders INTEGER,
            transmission TEXT,
            drivetrain TEXT,
            fuel_type TEXT,
            mpg_city INTEGER,
            mpg_highway INTEGER,
            created_at TEXT DEFAULT (datetime('now'))
        )
        """
    )
    conn.commit()


_haiku_cache_lock = threading.Lock()


def _haiku_cache_key(make: str, model: str, year: Any, trim: str | None) -> str:
    return f"{(make or '').strip().lower()}|{(model or '').strip().lower()}|{str(year or '').strip()}|{(trim or '').strip().lower()}"


def _load_haiku_cache(key: str) -> dict[str, Any] | None:
    conn = get_conn()
    try:
        row = conn.execute(
            "SELECT engine_l, cylinders, transmission, drivetrain, fuel_type, mpg_city, mpg_highway "
            "FROM haiku_spec_cache WHERE cache_key = ?",
            (key,),
        ).fetchone()
        if not row:
            return None
        return {
            "engine_l": row[0],
            "cylinders": row[1],
            "transmission": row[2],
            "drivetrain": row[3],
            "fuel_type": row[4],
            "mpg_city": row[5],
            "mpg_highway": row[6],
        }
    finally:
        conn.close()


def _save_haiku_cache(key: str, make: str, model: str, year: Any, trim: str | None, specs: dict[str, Any]) -> None:
    conn = get_conn()
    try:
        _ensure_haiku_cache_table(conn)
        # Portable upsert: ``INSERT OR REPLACE`` is SQLite-only and has no Postgres
        # mapping in the SQL adapter, so it was a syntax error on the Postgres inventory.
        conn.execute(
            """
            INSERT INTO haiku_spec_cache
                (cache_key, make, model, year, trim, engine_l, cylinders, transmission, drivetrain, fuel_type, mpg_city, mpg_highway)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (cache_key) DO UPDATE SET
                make = EXCLUDED.make,
                model = EXCLUDED.model,
                year = EXCLUDED.year,
                trim = EXCLUDED.trim,
                engine_l = EXCLUDED.engine_l,
                cylinders = EXCLUDED.cylinders,
                transmission = EXCLUDED.transmission,
                drivetrain = EXCLUDED.drivetrain,
                fuel_type = EXCLUDED.fuel_type,
                mpg_city = EXCLUDED.mpg_city,
                mpg_highway = EXCLUDED.mpg_highway
            """,
            (
                key,
                make, model, year, trim,
                specs.get("engine_l"), specs.get("cylinders"),
                specs.get("transmission"), specs.get("drivetrain"),
                specs.get("fuel_type"), specs.get("mpg_city"), specs.get("mpg_highway"),
            ),
        )
        conn.commit()
    finally:
        conn.close()


def _ask_haiku_specs(make: str, model: str, year: Any, trim: str | None) -> dict[str, Any] | None:
    """Ask Haiku for mechanical specs. Results are cached per make/model/year/trim."""
    if not make or not model:
        return None

    key = _haiku_cache_key(make, model, year, trim)
    with _haiku_cache_lock:
        cached = _load_haiku_cache(key)
        if cached is not None:
            return cached

    api_key = (os.environ.get("ANTHROPIC_API_KEY") or "").strip()
    if not api_key:
        return None

    year_str = str(year).strip() if year else ""
    trim_str = (trim or "").strip()
    car_desc = " ".join(filter(None, [year_str, make, model, trim_str]))

    prompt = (
        f"Return mechanical specs for a {car_desc} as JSON only. "
        "Use typical/most-common specs if a trim has variants. "
        "Fields:\n"
        '{"engine_l": number|null, "cylinders": integer|null, '
        '"transmission": string|null, "drivetrain": "FWD"|"RWD"|"AWD"|"4WD"|null, '
        '"fuel_type": string|null, "mpg_city": integer|null, "mpg_highway": integer|null}\n'
        "engine_l: displacement in liters (e.g. 2.5), or \"Electric\" / \"PHEV\" string. "
        "transmission: e.g. \"8-Speed Automatic\", \"6-Speed Manual\". "
        "fuel_type: e.g. \"Gasoline\", \"Electric\", \"Plug-In Hybrid\". "
        "Return null for unknown fields. Raw JSON only, no explanation."
    )

    try:
        from backend.llm.client import complete

        res = complete(
            prompt,
            model_role="extract",
            max_tokens=256,
            system="JSON-only response engine. Output a single valid JSON object, nothing else.",
            timeout=20.0,
            api_key=api_key,
            max_attempts=1,  # one request, as before the consolidation (no retries)
        )
        # A refused or max_tokens-cut answer is not a spec sheet; repairing the
        # partial JSON would cache half a spec sheet for this make/model/year/trim.
        res.require_complete()
        text = res.text
    except Exception as e:
        logger.debug("Haiku spec lookup failed for %s: %s", car_desc, e)
        return None

    specs = _parse_vision_json_response(text)
    if not specs:
        return None

    # Normalise numeric fields
    for int_key in ("cylinders", "mpg_city", "mpg_highway"):
        v = specs.get(int_key)
        if v is not None:
            try:
                specs[int_key] = int(float(v))
            except (TypeError, ValueError):
                specs[int_key] = None
    eng = specs.get("engine_l")
    if eng is not None and not _is_ev_label(eng):
        # A displacement in liters. The model sometimes answers "2.0L" / "2.0 L";
        # keep the number, and drop anything that is not one (never a made-up value).
        specs["engine_l"] = _displacement_liters(eng)

    # A failed cache write must not throw away the answer that was just paid for.
    try:
        with _haiku_cache_lock:
            _save_haiku_cache(key, make, model, year, trim, specs)
    except Exception as e:
        logger.warning("Haiku spec cache write failed for %s: %s", car_desc, e)

    return specs


def _row_has_any_image(row: dict[str, Any]) -> bool:
    if row.get("image_url") and str(row["image_url"]).strip().startswith("http"):
        return True
    g = row.get("gallery")
    if isinstance(g, list):
        for u in g:
            if isinstance(u, str) and u.strip().startswith("http"):
                return True
    if isinstance(g, str) and "http" in g:
        return True
    return False


def _all_gallery_urls_ordered(row: dict[str, Any]) -> list[str]:
    """All HTTP(S) image URLs in stable order (hero first, then gallery)."""
    urls: list[str] = []

    def _add(raw: str) -> None:
        safe = normalize_listing_image_url(raw)
        if safe and safe.startswith("http") and safe not in urls:
            urls.append(safe)

    main = row.get("image_url")
    if isinstance(main, str):
        _add(main.strip())
    g = row.get("gallery")
    if isinstance(g, list):
        for u in g:
            if isinstance(u, str):
                _add(u.strip())
    elif isinstance(g, str):
        try:
            arr = json.loads(g)
            if isinstance(arr, list):
                for u in arr:
                    if isinstance(u, str):
                        _add(u.strip())
        except (json.JSONDecodeError, TypeError):
            pass
    return urls


def _is_sticker_url(url: str) -> bool:
    ul = url.lower()
    return any(n in ul for n in ("sticker", "monroney", "label"))


def _pick_vision_url(row: dict[str, Any]) -> str | None:
    """Single image per car: prefer sticker/Monroney label, else first available URL."""
    urls = _all_gallery_urls_ordered(row)
    if not urls:
        return None
    sticker = next((u for u in urls if _is_sticker_url(u)), None)
    return sticker or urls[0]


def _pick_interior_url(row: dict[str, Any]) -> str | None:
    """Pick a gallery image likely to show the interior (index 3-5 of dealer photo sets)."""
    urls = _all_gallery_urls_ordered(row)
    if not urls:
        return None
    # Check for explicit "interior" keyword in URL first
    for u in urls:
        ul = u.lower()
        if "interior" in ul or "/int/" in ul or "_int_" in ul or "-int-" in ul:
            return u
    # Dealer photo sets: exterior shots fill indices 0-2, interior starts ~index 3
    for idx in (3, 4, 2, 5):
        if idx < len(urls):
            return urls[idx]
    return urls[-1]


VISION_JPEG_QUALITY = 100
_DB_RETRY_ATTEMPTS = 3
_DB_RETRY_BASE_DELAY = 0.5  # seconds; exponential backoff: 0.5, 1.0, 2.0


def _is_retryable_db_error(exc: BaseException) -> bool:
    """A transient write failure the batch's idempotent ``UPDATE ... WHERE id`` can rerun.

    SQLite: "database is locked". Postgres (psycopg): ``OperationalError`` and its
    subclasses, which cover a dropped connection, a deadlock victim
    (``DeadlockDetected``) and a ``SerializationFailure``. Matched by class name so
    this module does not import a driver.
    """
    if isinstance(exc, sqlite3.OperationalError):
        return "locked" in str(exc).lower()
    return any(
        c.__name__ == "OperationalError" and c.__module__.startswith("psycopg")
        for c in type(exc).__mro__
    )


def _image_to_jpeg_b64(raw: bytes, *, quality: int = VISION_JPEG_QUALITY) -> str | None:
    """Encode to RGB JPEG, capping the longest edge at VISION_MAX_DIM for speed."""
    try:
        from PIL import Image

        from backend.utils.image_limits import open_image_capped

        opened = open_image_capped(raw)
        if opened is None:  # unreadable, or a pixel grid over the cap
            return None
        im = opened.convert("RGB")
        w, h = im.size
        if max(w, h) > VISION_MAX_DIM:
            scale = VISION_MAX_DIM / max(w, h)
            im = im.resize((int(w * scale), int(h * scale)), Image.LANCZOS)
        buf = BytesIO()
        im.save(buf, format="JPEG", quality=quality, optimize=False)
        return base64.b64encode(buf.getvalue()).decode("ascii")
    except Exception as e:
        logger.debug("Image encode failed: %s", e)
        return None


def _is_vision_refusal(text: str) -> bool:
    # Phrase list lives beside the VisionRefusal sentinel so the batch lane
    # (claude_vision) classifies refusals from the same source.
    return is_vision_refusal_text(text)


# stop_reason values from the vision API that mean the output was cut off
# before the model finished — the payload IS truncated, no guessing needed.
_TRUNCATION_STOP_REASONS: tuple[str, ...] = (
    "max_tokens",
    "length",
    "model_context_window_exceeded",
)


def _stop_reason_is_truncation(stop_reason: Any) -> bool:
    return str(stop_reason or "").strip().lower() in _TRUNCATION_STOP_REASONS


def _extract_json_substring(text: str) -> str | None:
    """Find the first '{' and the last '}' and return that substring.

    This slices past any conversational preamble ('Here is the JSON:'),
    markdown fences, or trailing prose the model may add.
    If no closing '}' exists (hard truncation), returns from the first '{'
    to end-of-string so the repair layer can close brackets.
    """
    if not text:
        return None
    first = text.find("{")
    if first < 0:
        return None
    last = text.rfind("}")
    if last > first:
        return text[first : last + 1]
    # No closing brace at all — hand the tail to the repair layer
    return text[first:]


def repair_truncated_json(raw_str: str) -> dict[str, Any] | None:
    """Best-effort repair for JSON truncated mid-value (e.g. cut at 'Head-').

    Strips the trailing incomplete key/value after the last comma, closes
    any unmatched ``[`` / ``{`` brackets, and re-parses.  Returns the partial
    dict (saving the 5 packages found even when the 6th was cut off) or None.
    """
    if not raw_str or "{" not in raw_str:
        return None
    # Close any dangling quoted string
    if raw_str.count('"') % 2 != 0:
        raw_str += '"'
    # Strip trailing incomplete entry after the last comma
    candidate = re.sub(r',\s*"[^"]*"?\s*:?\s*"?[^"]*$', "", raw_str)
    # Close remaining open brackets
    open_braces = candidate.count("{") - candidate.count("}")
    open_brackets = candidate.count("[") - candidate.count("]")
    candidate += "]" * max(0, open_brackets) + "}" * max(0, open_braces)
    try:
        out = json.loads(candidate)
        return out if isinstance(out, dict) else None
    except json.JSONDecodeError:
        return None


def _parse_vision_json_response(
    content: str, *, stop_reason: str | None = None
) -> dict[str, Any] | None:
    """Parse vision model text into a dict.

    Outcomes:
    - ``VisionRefusal()`` (empty, falsy dict subclass): the model answered but
      refused / could not assess. Callers must NOT count this as success.
    - ``dict``: parsed feature payload.
    - ``None``: no usable answer (empty / non-JSON).

    Pipeline:
    1. Detect conversational refusals and return the typed refusal sentinel.
    2. Strip markdown fences.
    3. Locate first '{' to last '}', parse that slice.
    4. If parse fails (or no closing '}' found), run ``repair_truncated_json``.
       When *stop_reason* says the API cut the output (max_tokens/length),
       the payload is KNOWN truncated — repair is deterministic, not a guess.
    """
    raw = (content or "").strip()
    if not raw:
        return None

    if _is_vision_refusal(raw):
        logger.warning("Vision refusal detected, returning VisionRefusal. Snippet: %.50s", raw)
        return VisionRefusal()

    truncated = _stop_reason_is_truncation(stop_reason)

    # Strip markdown code-fences
    raw = re.sub(r"^```(?:json)?\s*", "", raw, flags=re.IGNORECASE).strip()
    raw = re.sub(r"\s*```\s*$", "", raw).strip()

    blob = _extract_json_substring(raw)
    if not blob:
        return None

    # Happy path: well-formed JSON
    try:
        out = json.loads(blob)
        if isinstance(out, dict):
            return out
    except json.JSONDecodeError:
        pass

    # Truncation repair path (e.g. id=4179 cut mid-list)
    repaired = repair_truncated_json(blob)
    if repaired is not None:
        if truncated:
            logger.warning(
                "Vision output truncated by the API (stop_reason=%s); recovered partial JSON. Snippet: %.50s",
                stop_reason,
                raw,
            )
        else:
            logger.warning("Parsed vision JSON after truncation repair. Snippet: %.50s", raw)
        return repaired

    return None


def _needs_catalog(row: dict[str, Any]) -> bool:
    if _is_missing(row.get("transmission")):
        return True
    if _is_missing(row.get("drivetrain")):
        return True
    cyl = row.get("cylinders")
    if cyl is None or (isinstance(cyl, (int, float)) and int(cyl) <= 0):
        # 0 cylinders with an EV label is intentional, not missing
        if not _is_ev_label(row.get("engine_l")):
            return True
    eng = row.get("engine_l")
    if _is_ev_label(eng):
        pass  # already resolved — don't require a numeric displacement
    elif eng is None or _safe_float(eng) <= 0:
        return True
    if row.get("mpg_city") is None or row.get("mpg_highway") is None:
        return True
    return False


def _needs_vision(row: dict[str, Any]) -> bool:
    if not _row_has_any_image(row):
        return False
    if _is_missing(row.get("exterior_color")):
        return True
    if _is_missing(row.get("interior_color")):
        return True
    try:
        from backend.vision.equipment_vision import packages_lacks_photo_equipment

        if packages_lacks_photo_equipment(row.get("packages")):
            return True
    except Exception:
        if _is_missing(row.get("packages")):
            return True
    return False


def _mechanical_complete(row: dict[str, Any]) -> bool:
    return not _needs_catalog(row)


def _sql_catalog_incomplete() -> str:
    return """
        (COALESCE(TRIM(transmission), '') = '' OR TRIM(transmission) = '---')
        OR (COALESCE(TRIM(drivetrain), '') = '' OR TRIM(drivetrain) = '---')
        OR (cylinders IS NULL OR (cylinders <= 0 AND LOWER(COALESCE(TRIM(engine_l), '')) NOT IN ('electric', 'phev')))
        OR (
            LOWER(COALESCE(TRIM(engine_l), '')) NOT IN ('electric', 'phev')
            AND (engine_l IS NULL OR CAST(engine_l AS REAL) <= 0)
        )
        OR mpg_city IS NULL OR mpg_highway IS NULL
    """


def fetch_enrichment_candidate_ids(
    conn: sqlite3.Connection,
    *,
    vision_only: bool,
    limit: int | None,
    only_ids: list[int] | None = None,
) -> list[int]:
    cur = conn.cursor()
    lim = "LIMIT ?" if limit is not None else ""
    id_filter = ""
    id_params: list[int] = []
    if only_ids:
        uniq = sorted({int(x) for x in only_ids})
        if not uniq:
            return []
        id_filter = f" AND id IN ({','.join('?' * len(uniq))}) "
        id_params = uniq

    _sql_color_missing = """(
                    exterior_color IS NULL OR TRIM(exterior_color) = '' OR TRIM(exterior_color) = '---'
                    OR interior_color IS NULL OR TRIM(interior_color) = '' OR TRIM(interior_color) = '---'
                    OR packages IS NULL OR TRIM(packages) = '' OR TRIM(packages) = '---'
                )"""
    _sql_has_image = """(
                    (image_url IS NOT NULL AND TRIM(image_url) LIKE 'http%')
                    OR (gallery IS NOT NULL AND gallery LIKE '%http%')
                )"""
    if vision_only:
        sql = f"""
            SELECT id FROM cars
            WHERE
                NOT ({_sql_catalog_incomplete().strip()})
                AND {_sql_color_missing}
                AND {_sql_has_image}
                {id_filter}
            ORDER BY id
            {lim}
        """
    else:
        sql = f"""
            SELECT id FROM cars
            WHERE
                ({_sql_catalog_incomplete().strip()})
                OR (
                    NOT ({_sql_catalog_incomplete().strip()})
                    AND {_sql_color_missing}
                    AND {_sql_has_image}
                )
                {id_filter}
            ORDER BY id
            {lim}
        """
    params_list: list[Any] = list(id_params)
    if limit is not None:
        params_list.append(limit)
    cur.execute(sql, tuple(params_list))
    return [int(r[0]) for r in cur.fetchall()]


def _log_vision_skipped(exc: BaseException, *, context: str = "", raw_response: str = "") -> None:
    suffix = f" ({context})" if context else ""
    snippet = f" | raw[:50]={raw_response[:50]!r}" if raw_response else ""
    logger.warning("Vision Skipped%s: %s%s", suffix, exc, snippet)


# Browser-like agent so dealer CDNs that require a listing Referer (hotlink / anti-bot) still deliver.
_GALLERY_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)


# Decoded bytes kept of one gallery image; a longer body is refused.
_GALLERY_IMAGE_MAX_BYTES = 16 * 1024 * 1024


def _fetch_image_b64_optimized(
    url: str, timeout: int = 25, *, referer: str | None = None
) -> str | None:
    safe_url = normalize_listing_image_url(url)
    if not safe_url or not safe_url.startswith("http"):
        logger.debug("Image fetch blocked (unsafe URL): %s", url)
        return None
    headers: dict[str, str] = {
        "User-Agent": _GALLERY_UA,
        "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }
    rfer = (referer or "").strip()
    if rfer.lower().startswith("http"):
        headers["Referer"] = rfer[:2000]
    try:
        # The URL comes from a listing: every hop is vetted against the shared address
        # rule, the connection is pinned to the vetted address, and the body is read
        # through a byte cap and a deadline.
        from backend.utils.guarded_fetch import guarded_get

        resp = guarded_get(
            safe_url, timeout=timeout, headers=headers, max_bytes=_GALLERY_IMAGE_MAX_BYTES, deadline_s=60.0,
        )
        resp.raise_for_status()
        return _image_to_jpeg_b64(resp.content)
    except Exception as e:
        logger.debug("Image fetch failed %s: %s", safe_url, e)
        return None


_PREFETCH_POOL_WORKERS = 8


class _PrefetchCache:
    """Background image downloader.

    ``warm(car_id, url)`` immediately submits a download future.
    ``fetch(car_id, url)`` blocks on the future (or falls back to a live download).
    Keeps the next ``PREFETCH_AHEAD`` images resident in memory while the GPU
    is busy processing the current wave of 16 workers.
    """

    def __init__(self, max_workers: int = _PREFETCH_POOL_WORKERS) -> None:
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="ImgPrefetch")
        self._cache: dict[int, Future[str | None]] = {}
        self._lock = threading.Lock()

    def warm(self, car_id: int, url: str) -> None:
        with self._lock:
            if car_id not in self._cache:
                self._cache[car_id] = self._pool.submit(_fetch_image_b64_optimized, url)

    def fetch(self, car_id: int, url: str) -> str | None:
        with self._lock:
            fut = self._cache.pop(car_id, None)
        if fut is not None:
            try:
                return fut.result(timeout=30.0)
            except Exception:
                return None
        return _fetch_image_b64_optimized(url)

    def shutdown(self) -> None:
        self._pool.shutdown(wait=False)


def _fetch_vision_urls_for_ids(conn: sqlite3.Connection, ids: list[int]) -> dict[int, str]:
    """One SQL round-trip: returns {car_id: best_vision_url} for prefetch warming."""
    if not ids:
        return {}
    placeholders = ",".join("?" * len(ids))
    cur = conn.cursor()
    cur.execute(f"SELECT id, image_url, gallery FROM cars WHERE id IN ({placeholders})", ids)
    result: dict[int, str] = {}
    for row_id, image_url, gallery in cur.fetchall():
        url = _pick_vision_url({"id": row_id, "image_url": image_url, "gallery": gallery})
        if url:
            result[int(row_id)] = url
    return result


def _vision_analyze_car(row: dict[str, Any], prefetch_cache: _PrefetchCache | None = None, *, url_override: str | None = None) -> dict[str, Any] | None:
    """One image per car via Nitro Mode: uses pre-fetched b64 when available."""
    url = url_override or _pick_vision_url(row)
    if not url:
        return None

    car_id = int(row.get("id") or 0)
    if prefetch_cache is not None and url_override is None:
        b64 = prefetch_cache.fetch(car_id, url)
    else:
        b64 = _fetch_image_b64_optimized(url)
    if not b64:
        return None

    prompt = (
        "Analyze this dealership car photo. Report ONLY optional/upgraded equipment you can clearly see.\n\n"
        "DO NOT list standard base-trim items that most vehicles have (alloy wheels, chrome grille, LED headlights, "
        "power windows/locks/mirrors, fog lights, floor mats, steering-wheel controls, cup holders, generic trim badges).\n\n"
        "LOOK FOR THESE SPECIFIC UPGRADES (only when clearly visible):\n"
        "- Adaptive Cruise Control: steering wheel buttons labeled SET+/SET-/CANC/RES with distance/car icons\n"
        "- Lane Keep Assist / Lane Departure: steering wheel buttons with lane-line icons, or windshield camera mount\n"
        "- Heads-Up Display (HUD): small frosted/clear rectangular projection zone on dashboard top\n"
        "- Surround View / 360 Cameras: cameras embedded in side mirrors or front grille mesh holes\n"
        "- Night Vision: circular mesh hole in center of front grille (thermal camera housing)\n"
        "- Blind Spot Monitoring: amber warning indicators on mirrors or A-pillars\n"
        "- Parking Sensors: small round dots on front/rear bumpers\n"
        "- Panoramic Sunroof: large glass roof panel visible from interior or exterior\n"
        "- Heated/Ventilated Seats: buttons with wavy lines or fan icons on center console\n"
        "- Massage Seats: buttons with wavy line patterns on seat controls\n"
        "- Memory Seats: numbered buttons on door panel (1, 2, 3)\n"
        "- Ambient Lighting: colored LED strips along dash/doors\n"
        "- Digital Instrument Cluster: full-screen display replacing analog gauges\n"
        "- Wireless Charging Pad: Qi symbol or phone charging pad on center console\n"
        "- Sunroof/Moonroof: glass panel in roof visible from interior\n"
        "- Sport/Performance Package: red brake calipers, sport seats, carbon fiber trim\n"
        "- Premium audio: Bang & Olufsen (B&O), Bose, Harman Kardon, Burmester, Meridian, JBL, Sony badges on speakers or dash\n"
        "- Tow package: visible trailer hitch receiver, tow hooks, trailer wiring connector at rear\n"
        "- Exhaust: quad exhaust tips, dual exhaust, performance exhaust\n"
        "- Red brake calipers: brightly colored (often red) calipers visible through wheel spokes\n"
        "- 360° / surround-view cameras: bird's-eye view on infotainment screen, camera icons, mirror/grille camera lenses\n"
        "- Ventilated Seats: mesh perforations on seat surfaces\n"
        "- Window sticker / Monroney label: paper label on window — read ALL options/packages listed\n\n"
        "AFTERMARKET & ADD-ON EQUIPMENT (always list in observed_features when visible):\n"
        "- Aftermarket wheels / rims (non-OEM design, black/machined/custom finish unlike stock for trim)\n"
        "- Suspension lift / leveling kit (raised ride height, oversized tires, extra wheel-well gap)\n"
        "- Aftermarket side step rails / running boards / nerf bars (metal tubes or step-in rails under doors)\n"
        "- Aftermarket drop steps or side steps (individual steps below each door)\n"
        "- Aftermarket fender flares (bolt-on or wide body flares)\n"
        "- Aftermarket grille, bull bar, or brush guard\n"
        "- Aftermarket bed liner, tonneau cover, bed cap, or toolbox (trucks)\n"
        "- Roof rack, cross bars, or cargo basket\n"
        "- Aftermarket exhaust tips or performance exhaust\n"
        "- Aftermarket hood scoop or vented hood\n"
        "- Aftermarket tint (very dark windows)\n"
        "- Aftermarket lighting (LED light bar, fog light pods)\n\n"
        "exterior_color: name the paint color if visible (e.g. 'Alpine White', 'Midnight Blue', 'Gray'). "
        "Set confidence.exterior_color to 'high' when certain, 'medium' when likely but not 100%.\n"
        "interior_color: name the cabin/seat color as a simple color word (e.g. 'Black', 'Tan', 'Gray', 'Beige', 'Red', 'Brown'). "
        "Use the most prominent color visible on seats/trim. Set confidence.interior_color to 'high' or 'medium'.\n"
        "interior_color_hint: brief description of cabin material/color (e.g. 'black leather', 'tan perforated leather').\n\n"
        "Output raw JSON only:\n"
        '{"observed_features": string[], "observed_badges": string[], "possible_packages": string[], '
        '"detected_adas": string[], '
        '"confidence": {"exterior_color": "low"|"medium"|"high"|null, "interior_color": "low"|"medium"|"high"|null}, '
        '"exterior_color": string|null, "interior_color": string|null, "interior_color_hint": string|null, '
        '"vin": string|null, "msrp": number|null, "sticker_options": string[]}\n\n'
        "observed_features: optional/upgraded factory equipment and visible aftermarket add-ons only. "
        "Use short plain-English labels. Skip standard trim equipment.\n"
        "possible_packages: inferred OEM packages only when multiple upgraded features clearly suggest one.\n"
        "detected_adas: list confirmed ADAS features you SEE (ACC, LKA, HUD, 360_cameras, night_vision, blind_spot, etc.)\n"
        "sticker_options: if a window sticker is visible, list every option/package name from it\n"
        "Use null/[] when unknown."
    )

    api_key = (os.environ.get("ANTHROPIC_API_KEY") or "").strip()
    if not api_key:
        _log_vision_skipped(RuntimeError("ANTHROPIC_API_KEY not set"))
        return None

    from backend.llm.client import complete

    try:
        res = complete(
            prompt,
            model_role="vision",
            max_tokens=768,
            system=(
                "You are a JSON-only response engine for dealership vehicle photo analysis. "
                "List only clearly visible optional/upgraded equipment and aftermarket add-ons. "
                "Do not guess standard base-trim features. "
                "Never output text other than a valid JSON object. "
                "If you are unsure about a field, return null. "
                "Do not explain yourself."
            ),
            images=[("image/jpeg", b64)],
            timeout=45.0,
            api_key=api_key,
        )
    except Exception as e:
        # Transport failures already went through the shared retry policy
        # (429/5xx/overloaded/connection, jittered backoff, shared limiter).
        _log_vision_skipped(e)
        return None
    if res.refused:
        # API-level refusal (stop_reason="refusal"): an unassessed outcome, the
        # same as a text refusal — never a parse error, never a success.
        _log_vision_skipped(
            ValueError("model refused / could not assess"),
            context=f"id={car_id}",
            raw_response=res.text,
        )
        return VisionRefusal()
    raw_content = res.text
    stop_reason: str | None = res.stop_reason

    content = raw_content
    if _stop_reason_is_truncation(stop_reason):
        logger.warning(
            "Vision API reports truncated output (stop_reason=%s) for id=%s", stop_reason, car_id
        )
    parsed = _parse_vision_json_response(content, stop_reason=stop_reason)
    if isinstance(parsed, VisionRefusal):
        # The model answered but refused / could not assess. Distinct from
        # non-JSON: surface it as an unassessed outcome, not a parse error.
        _log_vision_skipped(
            ValueError("model refused / could not assess"),
            context=f"id={car_id}",
            raw_response=content,
        )
    elif parsed is None:
        reason = (
            f"vision output truncated (stop_reason={stop_reason}) and unrepairable"
            if _stop_reason_is_truncation(stop_reason)
            else "model returned non-JSON"
        )
        _log_vision_skipped(
            ValueError(reason),
            context=f"id={car_id}",
            raw_response=content,
        )
    return parsed


def _merge_vision_observations(existing: str | None, vision: dict[str, Any]) -> str:
    """Merge vision output into packages JSON without treating vision as ground truth."""
    base: dict[str, Any] = {}
    if existing and str(existing).strip() and not _is_missing(existing):
        try:
            parsed = json.loads(existing)
            if isinstance(parsed, dict):
                base = dict(parsed)
        except (json.JSONDecodeError, TypeError):
            base = {"legacy_text": str(existing).strip()}

    for k in ("observed_features", "observed_badges", "possible_packages"):
        cur = base.get(k)
        if not isinstance(cur, list):
            # Migrate legacy keys into v2 shape
            legacy_map = {
                "observed_features": ("features", "observed_features"),
                "observed_badges": ("badges", "observed_badges"),
                "possible_packages": ("optional_packages", "possible_packages"),
            }
            legacy_a, legacy_b = legacy_map[k]
            merged: list[str] = []
            for src_key in (legacy_a, legacy_b):
                v = base.get(src_key)
                if isinstance(v, list):
                    for item in v:
                        s = str(item).strip()
                        if s and s not in merged:
                            merged.append(s)
            base[k] = merged
        else:
            base[k] = list(cur)

    if not isinstance(base.get("confidence"), dict):
        base["confidence"] = {}

    lv = base.get("legacy_vision")
    if not isinstance(lv, dict):
        lv = {}
    if vision.get("vin"):
        lv["vin_seen"] = str(vision.get("vin") or "").strip()[:32]
    if vision.get("msrp") is not None:
        try:
            lv["msrp_seen"] = float(vision["msrp"])
        except (TypeError, ValueError):
            pass
    base["legacy_vision"] = lv

    def _extend_list(key: str, items: Any) -> None:
        if not isinstance(items, list):
            return
        seen = {str(x).strip().lower() for x in base[key] if x}
        for item in items:
            s = str(item).strip()
            if s and s.lower() not in seen:
                base[key].append(s)
                seen.add(s.lower())

    _extend_list("observed_features", vision.get("observed_features") or vision.get("features"))
    _extend_list("observed_badges", vision.get("observed_badges") or vision.get("badges"))
    _extend_list("possible_packages", vision.get("possible_packages") or vision.get("optional_packages"))

    # ADAS features detected visually
    if not isinstance(base.get("detected_adas"), list):
        base["detected_adas"] = []
    _extend_list("detected_adas", vision.get("detected_adas"))

    # Window sticker options read from visible Monroney label
    if not isinstance(base.get("sticker_options"), list):
        base["sticker_options"] = []
    _extend_list("sticker_options", vision.get("sticker_options"))

    note = (vision.get("vision_notes") or vision.get("notes") or "").strip()
    if note:
        prev = (base.get("vision_notes") or "").strip()
        base["vision_notes"] = f"{prev}; {note}".strip("; ") if prev else note

    conf_in = vision.get("confidence")
    if isinstance(conf_in, dict):
        base["confidence"].update(conf_in)

    for req in ("observed_features", "observed_badges", "possible_packages"):
        if req not in base or not isinstance(base.get(req), list):
            base[req] = []
    if not isinstance(base.get("confidence"), dict):
        base["confidence"] = {}

    if vision.get("interior_color_hint"):
        h = str(vision["interior_color_hint"]).strip()[:120]
        if h:
            base["interior_color_hint_vision"] = h

    return json.dumps(base, ensure_ascii=False)


def _worker_tag() -> str:
    return threading.current_thread().name


class InventoryEnricher:
    def __init__(self, catalog: MasterCatalog | None = None) -> None:
        self.catalog = catalog or MasterCatalog()
        # Eagerly load the sentence-transformer model before workers start
        # so the lazy-init inside MasterCatalog._model() never races.
        if hasattr(self.catalog, "_model"):
            self.catalog._model()
        self._catalog_lock = threading.Lock()
        self._db_write_lock = threading.Lock()
        self._write_buffer: list[tuple[int, dict[str, Any]]] = []
        self._prefetch_cache: _PrefetchCache | None = None
        conn = get_conn()
        try:
            ensure_enrichment_columns(conn)
        finally:
            conn.close()

    def save_enriched_data(self, vehicle_id: int, data: dict[str, Any]) -> list[str]:
        allowed = {
            "cylinders",
            "transmission",
            "drivetrain",
            "fuel_type",
            "engine_l",
            "mpg_city",
            "mpg_highway",
            "exterior_color",
            "interior_color",
            "packages",
        }
        updates = {k: v for k, v in data.items() if k in allowed and v is not None}
        if not updates:
            return []

        str_cols = ("transmission", "drivetrain", "fuel_type", "exterior_color", "interior_color")
        for k in str_cols:
            if k in updates:
                updates[k] = normalize_optional_str(updates[k])
                if updates[k] is None:
                    del updates[k]
        if "packages" in updates and isinstance(updates["packages"], str):
            ps = updates["packages"].strip()
            if ps:
                updates["packages"] = ps
            else:
                del updates["packages"]
        if not updates:
            return []

        # EV/PHEV identity: a vehicle with 0 cylinders is electric or plug-in hybrid —
        # store a human-readable label instead of the meaningless "0.0L" float.
        cyl = updates.get("cylinders")
        if cyl is not None and int(cyl) == 0:
            ft = str(updates.get("fuel_type") or "").lower()
            if "plug" in ft or "phev" in ft or "hybrid" in ft:
                updates["engine_l"] = "PHEV"
            else:
                updates["engine_l"] = "Electric"

        flush_batch: list[tuple[int, dict[str, Any]]] | None = None
        with self._db_write_lock:
            self._write_buffer.append((vehicle_id, updates))
            if len(self._write_buffer) >= BATCH_COMMIT_SIZE:
                flush_batch = self._write_buffer[:]
                self._write_buffer.clear()

        if flush_batch is not None:
            self._write_batch_or_requeue(flush_batch)
        return list(updates.keys())

    def _write_batch_or_requeue(self, batch: list[tuple[int, dict[str, Any]]]) -> None:
        """``_do_batch_write``, but a batch that could not be written goes back to the
        front of the buffer (and the error still propagates). The buffer was already
        emptied for this batch, so without this one failed flush discarded up to
        ``BATCH_COMMIT_SIZE`` cars' updates that had been counted as healed."""
        try:
            self._do_batch_write(batch)
        except BaseException as exc:
            # Only a transient failure (locked, dropped connection, deadlock) is worth keeping:
            # a batch that fails the same way every time would be re-run by every later save
            # and block all writes after it, so it is dropped (and logged) as it always was.
            if not isinstance(exc, Exception) or _is_retryable_db_error(exc):
                with self._db_write_lock:
                    self._write_buffer[:0] = batch
                    overflow = len(self._write_buffer) - _WRITE_BUFFER_MAX
                    if overflow > 0:  # a long outage must not grow the buffer without bound
                        del self._write_buffer[:overflow]
                        logger.error("enrichment write buffer is full; dropped the %d oldest updates", overflow)
            else:
                logger.error(
                    "enrichment batch of %d updates failed with %s and was dropped",
                    len(batch), type(exc).__name__,
                )
            raise

    def _do_batch_write(self, batch: list[tuple[int, dict[str, Any]]]) -> None:
        for attempt in range(1, _DB_RETRY_ATTEMPTS + 1):
            conn = get_conn()
            try:
                for vehicle_id, updates in batch:
                    cols = ", ".join(f"{k} = ?" for k in updates)
                    vals = list(updates.values()) + [vehicle_id]
                    conn.execute(f"UPDATE cars SET {cols} WHERE id = ?", vals)
                conn.commit()
                try:
                    from backend.db import incomplete_listings_db as ild

                    for vehicle_id, _ in batch:
                        ild.sync_incomplete_listing_for_car_id(int(vehicle_id))
                except Exception:
                    logger.exception("incomplete_listings sync after enrichment batch failed")
                return
            except Exception as e:
                if _is_retryable_db_error(e) and attempt < _DB_RETRY_ATTEMPTS:
                    delay = _DB_RETRY_BASE_DELAY * (2 ** (attempt - 1))
                    logger.warning("Retryable DB error on batch write (%s; attempt %d/%d), retrying in %.1fs",
                                   type(e).__name__, attempt, _DB_RETRY_ATTEMPTS, delay)
                    time.sleep(delay)
                else:
                    raise
            finally:
                conn.close()

    def _flush_write_buffer(self) -> None:
        with self._db_write_lock:
            batch = self._write_buffer[:]
            self._write_buffer.clear()
        if batch:
            self._write_batch_or_requeue(batch)

    def apply_catalog_best(self, row: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
        out: dict[str, Any] = {}
        heal: list[str] = []
        if not _needs_catalog(row):
            return out, heal

        year = row.get("year")
        with self._catalog_lock:
            lk = self.catalog.lookup_car(
                {
                    "year": year,
                    "make": row.get("make"),
                    "model": row.get("model"),
                    "trim": row.get("trim"),
                },
                n_results=5,
            )
        if not lk.get("ok"):
            # Catalog miss — fall back to Haiku for this make/model/year/trim
            haiku = _ask_haiku_specs(
                row.get("make") or "",
                row.get("model") or "",
                year,
                row.get("trim"),
            )
            if not haiku:
                return out, heal
            best = haiku
            logger.info("Haiku fallback for id=%s %s %s %s", row.get("id"), year, row.get("make"), row.get("model"))
        else:
            best = lk.get("best") or {}

        if best.get("cylinders") is not None and (row.get("cylinders") is None or row.get("cylinders") == 0):
            if not _is_ev_label(row.get("engine_l")):
                out["cylinders"] = int(best["cylinders"])
                heal.append(f"{best['cylinders']} cyl")
        if _is_ev_label(row.get("engine_l")):
            pass  # never overwrite a resolved EV/PHEV label with a numeric displacement
        elif best.get("engine_l") is not None and _safe_float(row.get("engine_l")) <= 0:
            _best_eng = best["engine_l"]
            if _is_ev_label(_best_eng):
                out["engine_l"] = str(_best_eng).strip().title()
                heal.append(f"{_best_eng} engine")
            else:
                # A value that is not a positive displacement ("abc", "", 0) writes
                # nothing: the old default of 0.1 L put a bogus engine on the car.
                liters = _displacement_liters(_best_eng)
                if liters is not None:
                    out["engine_l"] = liters
                    heal.append(f"{liters}L engine")
        if best.get("transmission") and _is_missing(row.get("transmission")):
            out["transmission"] = str(best["transmission"])[:200]
            heal.append("transmission")
        if best.get("drivetrain") and _is_missing(row.get("drivetrain")):
            out["drivetrain"] = str(best["drivetrain"])[:120]
            heal.append("drivetrain")
        if best.get("mpg_city") is not None and row.get("mpg_city") is None:
            out["mpg_city"] = int(best["mpg_city"])
            heal.append(f"{best['mpg_city']} MPG city")
        if best.get("mpg_highway") is not None and row.get("mpg_highway") is None:
            out["mpg_highway"] = int(best["mpg_highway"])
            heal.append(f"{best['mpg_highway']} MPG hwy")
        if best.get("fuel_type") and _is_missing(row.get("fuel_type")):
            out["fuel_type"] = str(best["fuel_type"])[:80]
            heal.append("fuel type")
        return out, heal

    def apply_vision(self, row: dict[str, Any]) -> tuple[dict[str, Any], list[str], dict[str, Any]]:
        """Returns (updates, heal_labels, vision_stats).

        vision_stats carries 'refusals' (model answered but refused/could not
        assess) and 'urls_analyzed' (images actually assessed) so callers can
        tell "healed nothing because every call refused" from "nothing to do".
        """
        vstats: dict[str, Any] = {"refusals": 0, "urls_analyzed": 0}
        if not _row_has_any_image(row):
            return {}, [], vstats
        try:
            from backend.vision.equipment_vision import analyze_car_equipment_from_gallery

            def _analyze(row_in: dict[str, Any], url: str) -> dict[str, Any] | None:
                return _vision_analyze_car(row_in, self._prefetch_cache, url_override=url)

            merged_json, stats = analyze_car_equipment_from_gallery(
                row,
                gallery_urls=_all_gallery_urls_ordered(row),
                analyze_url=_analyze,
                merge_observations=_merge_vision_observations,
            )
        except Exception as e:
            _log_vision_skipped(e, context="apply_vision equipment")
            merged_json, stats = None, {}
        vstats["refusals"] += int(stats.get("refusals") or 0)
        vstats["urls_analyzed"] += int(stats.get("urls_analyzed") or 0)
        if not merged_json:
            return {}, [], vstats

        out: dict[str, Any] = {"packages": merged_json[:8000]}
        heal: list[str] = ["vision_observations (packages JSON)"]
        if stats.get("urls_analyzed"):
            heal.append(
                f"photo equipment scan ({stats.get('urls_analyzed')} images)"
            )

        # Best-effort color fill from a hero/interior pass when still missing
        if _is_missing(row.get("exterior_color")) or _is_missing(row.get("interior_color")):
            hero = _pick_vision_url(row)
            int_url = _pick_interior_url(row)
            for url in (hero, int_url):
                if not url:
                    continue
                try:
                    vis = _vision_analyze_car(row, self._prefetch_cache, url_override=url)
                except Exception as e:
                    _log_vision_skipped(e, context="apply_vision color pass")
                    continue
                if vis is None:
                    # Fetch/parse failure — no answer produced.
                    continue
                if not vis:
                    # VisionRefusal / empty answer — the model assessed nothing.
                    if isinstance(vis, VisionRefusal):
                        vstats["refusals"] += 1
                    continue
                vstats["urls_analyzed"] += 1
                conf = vis.get("confidence") if isinstance(vis.get("confidence"), dict) else {}
                ext_conf = str(conf.get("exterior_color", "") or "").strip().lower()
                if (
                    vis.get("exterior_color")
                    and _is_missing(row.get("exterior_color"))
                    and _is_missing(out.get("exterior_color"))
                    and ext_conf in ("high", "medium")
                ):
                    out["exterior_color"] = str(vis["exterior_color"])[:120]
                    heal.append(f"exterior color ({out['exterior_color']})")
                int_hint = (vis.get("interior_color") or vis.get("interior_color_hint") or "").strip()
                if int_hint and _is_missing(row.get("interior_color")) and _is_missing(out.get("interior_color")):
                    out["interior_color"] = int_hint[:120]
                    heal.append(f"interior color ({int_hint})")
                if not _is_missing(out.get("exterior_color")) and not _is_missing(out.get("interior_color")):
                    break

        return out, heal, vstats

    def enrich_one(self, car_id: int, *, vision_only: bool = False) -> dict[str, Any]:
        wt = _worker_tag()
        catalog_ms: float | None = None
        vision_ms: float | None = None
        row = get_car_by_id(car_id)
        if not row:
            return {"ok": False, "error": "not_found", "id": car_id}

        needs_cat = not vision_only and _needs_catalog(row)
        needs_vis = _needs_vision(row)

        if not needs_cat and not needs_vis:
            logger.info("[%s] id=%s skip (already complete)", wt, car_id)
            return {"ok": True, "id": car_id, "healed": []}

        all_heals: list[str] = []
        if vision_only and not _mechanical_complete(row):
            return {
                "ok": False,
                "error": "mechanical_incomplete",
                "id": car_id,
                "message": "Use full enrichment first; vision-only requires MPG/engine/trans/drive filled.",
            }

        if needs_cat:
            t0 = time.perf_counter()
            cat_updates, cat_heal = self.apply_catalog_best(row)
            catalog_ms = (time.perf_counter() - t0) * 1000.0
            if cat_updates:
                self.save_enriched_data(car_id, cat_updates)
                all_heals.extend(cat_heal)
            row = get_car_by_id(car_id) or row

        vision_refusals = 0
        vision_assessed = 0
        if vision_only or _needs_vision(row):
            try:
                t1 = time.perf_counter()
                vis_updates, vis_heal, vstats = self.apply_vision(row)
                vision_ms = (time.perf_counter() - t1) * 1000.0
                vision_refusals = int(vstats.get("refusals") or 0)
                vision_assessed = int(vstats.get("urls_analyzed") or 0)
                if vis_updates:
                    self.save_enriched_data(car_id, vis_updates)
                    all_heals.extend(vis_heal)
            except Exception as e:
                _log_vision_skipped(e, context="enrich_one")

        logger.info("[%s] id=%s healed=%s", wt, car_id, all_heals or "—")
        out: dict[str, Any] = {"ok": True, "id": car_id, "healed": all_heals}
        if vision_refusals:
            out["vision_refusals"] = vision_refusals
        if vision_refusals and not vision_assessed and not all_heals:
            # Every vision call refused and nothing else healed — the car was
            # never actually assessed. Do NOT report it as a success.
            out["ok"] = False
            out["refused"] = True
        if catalog_ms is not None:
            out["catalog_ms"] = round(catalog_ms, 2)
        if vision_ms is not None:
            out["vision_ms"] = round(vision_ms, 2)
        return out

    def _enrich_one_job(self, car_id: int, vision_only: bool) -> dict[str, Any]:
        """Worker entry: one SQLite connection stack per thread (via get_conn in helpers)."""
        try:
            return self.enrich_one(car_id, vision_only=vision_only)
        except Exception:
            logger.exception("[%s] Enrichment failed for car id=%s", _worker_tag(), car_id)
            return {"ok": False, "error": "exception", "id": car_id}

    def run_all(
        self,
        *,
        limit: int | None = None,
        vision_only: bool = False,
        max_workers: int = DEFAULT_MAX_WORKERS,
        only_ids: list[int] | None = None,
    ) -> dict[str, Any]:
        conn = get_conn()
        try:
            ensure_enrichment_columns(conn)
            ids = fetch_enrichment_candidate_ids(
                conn,
                vision_only=vision_only,
                limit=limit,
                only_ids=only_ids,
            )
            url_map = _fetch_vision_urls_for_ids(conn, ids)
        finally:
            conn.close()

        workers = max(1, min(int(max_workers), max(1, len(ids))))
        stats: dict[str, Any] = {
            "processed": 0,
            "ok": 0,
            "refused": 0,
            "errors": 0,
            "ids": ids,
            "max_workers": workers,
            "elapsed_seconds": 0.0,
            "vehicles_per_minute": 0.0,
        }
        t0 = time.perf_counter()
        if not ids:
            stats["elapsed_seconds"] = round(time.perf_counter() - t0, 3)
            logger.info("Nitro Mode: no candidates found.")
            return stats

        # Spin up prefetch pool and warm the first window of images before GPU starts.
        prefetch = _PrefetchCache()
        self._prefetch_cache = prefetch
        warm_idx = 0
        for cid in ids[:PREFETCH_AHEAD]:
            url = url_map.get(cid)
            if url:
                prefetch.warm(cid, url)
        warm_idx = min(PREFETCH_AHEAD, len(ids))

        try:
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="EnrichWorker") as pool:
                future_map = {
                    pool.submit(self._enrich_one_job, cid, vision_only): cid for cid in ids
                }
                for fut in as_completed(future_map):
                    cid = future_map[fut]
                    stats["processed"] += 1
                    try:
                        r = fut.result()
                        if r.get("refused"):
                            # Vision refused every call and nothing healed —
                            # the car was not assessed; this is not a success.
                            stats["refused"] += 1
                        elif r.get("ok"):
                            stats["ok"] += 1
                        else:
                            stats["errors"] += 1
                    except Exception:
                        logger.exception("Enrichment future failed for car id=%s", cid)
                        stats["errors"] += 1
                    # Roll the prefetch window forward as each job completes.
                    if warm_idx < len(ids):
                        next_url = url_map.get(ids[warm_idx])
                        if next_url:
                            prefetch.warm(ids[warm_idx], next_url)
                        warm_idx += 1
        finally:
            try:
                self._flush_write_buffer()
            except Exception:
                # The batch is back in the buffer; do not lose the run's stats over it.
                logger.exception("Final enrichment batch flush failed; %d update(s) left unwritten",
                                 len(self._write_buffer))
            prefetch.shutdown()
            self._prefetch_cache = None

        elapsed = time.perf_counter() - t0
        stats["elapsed_seconds"] = round(elapsed, 3)
        if elapsed > 0 and stats["processed"] > 0:
            stats["vehicles_per_minute"] = round((stats["processed"] / elapsed) * 60.0, 2)
        else:
            stats["vehicles_per_minute"] = 0.0
        logger.info(
            "Nitro Mode finished in %.1fs | VPM=%.1f | ok=%s refused=%s errors=%s",
            stats["elapsed_seconds"],
            stats["vehicles_per_minute"],
            stats["ok"],
            stats["refused"],
            stats["errors"],
        )
        return stats


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    p = argparse.ArgumentParser(description="Enrich inventory.db from EPA catalog + optional vision.")
    p.add_argument("--all", action="store_true", help="Process enrichment candidates.")
    p.add_argument(
        "--vision-only",
        action="store_true",
        help="Only run Llama 3.2-Vision on cars that already have mechanical + MPG filled.",
    )
    p.add_argument("--limit", type=int, default=None, help="Max cars to process (e.g. 5 or 10).")
    p.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help=(
            f"Parallel worker threads (default {DEFAULT_MAX_WORKERS}, env ENRICHMENT_MAX_WORKERS)."
        ),
    )
    args = p.parse_args(argv)

    if not args.all:
        print("Pass --all to run (optionally with --limit N or --vision-only).", file=sys.stderr)
        return 2

    enricher = InventoryEnricher()
    if not enricher.catalog.collection_exists() and not args.vision_only:
        logger.warning(
            "Master catalog collection not found — falling back to Haiku spec lookup for all cars. "
            "To build the pgvector index: python -m backend.vector.ingest_master_specs --reindex"
        )

    stats = enricher.run_all(
        limit=args.limit,
        vision_only=args.vision_only,
        max_workers=max(1, args.workers),
    )
    print(json.dumps(stats, indent=2))
    return 0 if stats["errors"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
