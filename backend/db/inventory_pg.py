"""
PostgreSQL inventory backend when DATABASE_URL / INVENTORY_DATABASE_URL points at Postgres.

Scanner + Flask share this connection via :func:`backend.db.inventory_db.get_conn`.
"""

from __future__ import annotations

import contextlib
import functools
import logging
import os
import re
import threading
from typing import Any, Iterator

_log = logging.getLogger(__name__)

# Optional per-thread shared read connection. When a ``borrow_read_connection``
# block is active, :func:`backend.db.inventory_compat.open_inventory_connection`
# hands out a thin wrapper around this single raw psycopg connection instead of
# opening a fresh one per call. This is an opt-in fast path for read-heavy batch
# jobs (e.g. the incomplete-listings index rebuild, which otherwise opens ~3
# Postgres connections per car). Serving code never enters a borrow block, so its
# connect-per-call behavior is unchanged.
_shared_read = threading.local()


def current_shared_read_raw() -> Any | None:
    """Raw psycopg connection for the active borrow block on this thread, or None."""
    return getattr(_shared_read, "raw", None)


@contextlib.contextmanager
def borrow_read_connection() -> Iterator[Any]:
    """
    Reuse ONE Postgres connection for every ``get_conn()`` on this thread inside
    the block. Read-oriented: each wrapped ``.close()`` rolls back (resetting any
    open/aborted transaction) but keeps the raw connection alive; ``.commit()``
    still commits. Committed writes persist and uncommitted work is discarded —
    identical to the per-call connection lifecycle, minus the reconnect cost.

    No-op (yields None) unless Postgres is configured. Not re-entrant per thread.
    """
    if not is_inventory_postgres():
        yield None
        return
    raw = pg_connect()
    _shared_read.raw = raw
    try:
        yield raw
    finally:
        _shared_read.raw = None
        try:
            raw.rollback()
        except Exception:
            pass
        try:
            raw.close()
        except Exception:
            pass

_PG_INV_SCHEMA_OK = False


def reset_postgres_inventory_schema_cache() -> None:
    """Tests / tooling: next ``init_postgres_inventory`` re-checks (and, if behind, re-runs DDL)."""
    global _PG_INV_SCHEMA_OK
    _PG_INV_SCHEMA_OK = False
    from backend.db.schema_version import reset_schema_check_cache

    reset_schema_check_cache()


def inventory_postgres_dsn() -> str | None:
    raw = (os.environ.get("INVENTORY_DATABASE_URL") or os.environ.get("DATABASE_URL") or "").strip()
    if not raw:
        return None
    if raw.startswith(("postgresql://", "postgres://")):
        return raw
    return None


def is_inventory_postgres() -> bool:
    return inventory_postgres_dsn() is not None


def inventory_sqlite_tests_allowed() -> bool:
    """Pytest-only escape hatch; never set in production or local dev."""
    return (os.environ.get("INVENTORY_SQLITE_TESTS") or "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )


_INVENTORY_POSTGRES_REQUIRED_MSG = (
    "INVENTORY_DATABASE_URL must be set to a postgresql:// or postgres:// URL. "
    "SQLite inventory is disabled. For local dev run: WEB_PORT=8000 ./deploy/up.sh "
    "(Postgres + web + scanner workers)."
)


def assert_inventory_backend_configured() -> None:
    """Fail fast when inventory would fall back to SQLite (SEC-102)."""
    if is_inventory_postgres() or inventory_sqlite_tests_allowed():
        return
    raise RuntimeError(_INVENTORY_POSTGRES_REQUIRED_MSG)


_PG_CONNECT_TIMEOUT_DEFAULT_S = 10


def _pg_connect_timeout_s() -> int:
    """``PG_CONNECT_TIMEOUT`` seconds (default 10); bad/<=0 values fall back to the default."""
    try:
        v = int(float((os.environ.get("PG_CONNECT_TIMEOUT") or "").strip()))
    except ValueError:
        return _PG_CONNECT_TIMEOUT_DEFAULT_S
    return v if v > 0 else _PG_CONNECT_TIMEOUT_DEFAULT_S


def pg_connect():
    import psycopg

    from backend.utils import request_timing

    dsn = inventory_postgres_dsn() or ""
    kwargs: dict = {"autocommit": False}
    # Without a bound a dead host hangs the caller at libpq's wait-forever
    # default. A connect_timeout already in the DSN is the operator's choice
    # and a kwarg would silently override it, so only add ours when absent.
    if "connect_timeout" not in dsn.lower():
        kwargs["connect_timeout"] = _pg_connect_timeout_s()
    options = _web_request_connect_options(dsn)
    if options is not None:
        kwargs["options"] = options
    with request_timing.timed("db_connect"):
        return psycopg.connect(dsn, **kwargs)


# ── web request scope ────────────────────────────────────────────────────────────────
#
# A car page used to open 14-15 Postgres connections, one per ``db_conn()`` /
# ``get_conn()`` call (~3 ms each locally, a TLS handshake more on Railway). Inside a
# web request (``backend.web.request_scope`` enters the scope; nothing else does, so the
# scanner, jobs, background threads and scripts keep connect-per-call) the thread keeps
# ONE raw connection and hands it to SEQUENTIAL ``get_conn()`` calls:
#
# * a wrapper's ``close()`` rolls back (committed work persists, uncommitted work is
#   discarded, an aborted transaction is cleared: what closing a fresh connection did)
#   and restores ``autocommit=False``; a second ``close()`` is a no-op;
# * while one wrapper is still open, the next ``get_conn()`` gets a FRESH connection, so
#   two logical connections that are open at once never share a transaction;
# * a broken or closed raw connection is dropped and replaced on the next call;
# * when the request ends the raw connection is closed; a wrapper still open then (leaked
#   or handed to another thread) takes ownership and closes it on its own ``close()``.
#
# ``INVENTORY_REQUEST_CONN_REUSE=0`` turns the reuse off (connect-per-call everywhere).
#
# ``WEB_PG_STATEMENT_TIMEOUT_MS`` (default 30000; 0 = off) adds
# ``-c statement_timeout=<ms>`` and ``WEB_PG_IDLE_TX_TIMEOUT_MS`` (default 60000; 0 = off)
# adds ``-c idle_in_transaction_session_timeout=<ms>`` to every connection a web request
# thread opens while the scope is active; never to the scanner, jobs, background threads,
# migrations or scripts.
_request_scope = threading.local()


class _RequestConnSlot:
    __slots__ = ("raw", "leased", "closed")

    def __init__(self) -> None:
        self.raw: Any = None
        self.leased = False
        self.closed = False


def request_conn_reuse_enabled() -> bool:
    raw = (os.environ.get("INVENTORY_REQUEST_CONN_REUSE") or "").strip().lower()
    return raw not in ("0", "false", "no", "off")


_WEB_STATEMENT_TIMEOUT_DEFAULT_MS = 30_000
_WEB_IDLE_TX_TIMEOUT_DEFAULT_MS = 60_000


def _env_ms(name: str, default: int) -> int:
    """Milliseconds from ``name``: unset or unparsable -> ``default``; 0 or less -> 0 (off)."""
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        v = int(float(raw))
    except ValueError:
        return default
    return v if v > 0 else 0


def web_statement_timeout_ms() -> int:
    """``WEB_PG_STATEMENT_TIMEOUT_MS`` (default 30000), or 0 (off)."""
    return _env_ms("WEB_PG_STATEMENT_TIMEOUT_MS", _WEB_STATEMENT_TIMEOUT_DEFAULT_MS)


def web_idle_tx_timeout_ms() -> int:
    """``WEB_PG_IDLE_TX_TIMEOUT_MS`` (default 60000), or 0 (off)."""
    return _env_ms("WEB_PG_IDLE_TX_TIMEOUT_MS", _WEB_IDLE_TX_TIMEOUT_DEFAULT_MS)


def _web_request_connect_options(dsn: str) -> str | None:
    """libpq ``options`` for a connection opened inside a web request scope, or None."""
    if getattr(_request_scope, "active", False) is not True:
        return None
    parts = []
    ms = web_statement_timeout_ms()
    if ms:
        parts.append(f"-c statement_timeout={ms}")
    idle_ms = web_idle_tx_timeout_ms()
    if idle_ms:
        parts.append(f"-c idle_in_transaction_session_timeout={idle_ms}")
    if not parts:
        return None
    extra = " ".join(parts)
    try:
        from psycopg.conninfo import conninfo_to_dict

        existing = str(conninfo_to_dict(dsn).get("options") or "").strip()
    except Exception:  # noqa: BLE001 - unparsable DSN: connect() reports it
        existing = ""
    return f"{existing} {extra}".strip()


def in_request_scope() -> bool:
    return getattr(_request_scope, "active", False) is True


def begin_request_scope() -> None:
    """Enter the web request scope on this thread (see the block comment above)."""
    _request_scope.active = True
    _request_scope.slot = _RequestConnSlot() if request_conn_reuse_enabled() else None


def end_request_scope() -> None:
    """Leave the scope: close the kept connection unless a wrapper still holds it."""
    slot = getattr(_request_scope, "slot", None)
    _request_scope.active = False
    _request_scope.slot = None
    if slot is None:
        return
    slot.closed = True
    if slot.raw is not None and not slot.leased:
        _close_quietly(slot.raw)
        slot.raw = None


def _close_quietly(raw: Any) -> None:
    try:
        raw.close()
    except Exception:  # noqa: BLE001
        pass


def _raw_usable(raw: Any) -> bool:
    return not (getattr(raw, "closed", False) or getattr(raw, "broken", False))


def acquire_request_connection() -> tuple[Any, _RequestConnSlot] | None:
    """The scope's raw connection and its slot, or None (no scope, reuse off, or in use)."""
    slot = getattr(_request_scope, "slot", None)
    if slot is None or slot.leased or slot.closed:
        return None
    if slot.raw is not None and not _raw_usable(slot.raw):
        _close_quietly(slot.raw)
        slot.raw = None
    if slot.raw is None:
        slot.raw = pg_connect()
    slot.leased = True
    return slot.raw, slot


def release_request_connection(raw: Any, slot: _RequestConnSlot) -> None:
    """Give a leased connection back: reset it for the next caller, or close it."""
    slot.leased = False
    keep = not slot.closed and slot.raw is raw and _raw_usable(raw)
    if keep:
        try:
            raw.rollback()
            if getattr(raw, "autocommit", False):
                raw.autocommit = False
        except Exception:  # noqa: BLE001 - unusable: drop it, the next call reconnects
            keep = False
    if not keep:
        if slot.raw is raw:
            slot.raw = None
        _close_quietly(raw)


# Lexical runs of one SQL statement, as Postgres reads them. Only what decides
# whether a ``?`` is a placeholder matters here: a ``'`` string literal (``''``
# escapes a quote), a ``"`` identifier (``""`` escapes a quote), a ``--`` line
# comment (to the next newline) and a ``/* */`` block comment (nested, like the
# Postgres lexer). Everything else is code. E'' strings and $$ bodies are
# Postgres-only syntax that the SQLite-shaped call sites never use.
_SQL_RUN_START_RE = re.compile(r"""'|"|--|/\*""")
_SQL_LINE_END_RE = re.compile(r"[\n\r]")
_SQL_BLOCK_EDGE_RE = re.compile(r"/\*|\*/")


def _quoted_run_end(sql: str, start: int, quote: str) -> int:
    """End offset of the ``quote``-delimited run opened at ``start`` (doubled quote = escape)."""
    i = start + 1
    while True:
        j = sql.find(quote, i)
        if j < 0:
            return len(sql)  # unterminated: runs to the end, as the old adapter did
        if sql.startswith(quote, j + 1):
            i = j + 2
            continue
        return j + 1


def _block_comment_end(sql: str, start: int) -> int:
    """End offset of the ``/* */`` comment opened at ``start``; nested comments count."""
    depth = 1
    i = start + 2
    while depth:
        m = _SQL_BLOCK_EDGE_RE.search(sql, i)
        if m is None:
            return len(sql)
        depth += 1 if m.group() == "/*" else -1
        i = m.end()
    return i


def sql_lexical_runs(sql: str) -> list[tuple[str, str]]:
    """Split ``sql`` into ``(kind, text)`` runs whose texts join back to ``sql``.

    ``kind`` is ``"code"``, ``"string"`` (``'...'``), ``"ident"`` (``"..."``),
    ``"line_comment"`` (``--`` up to, not including, the newline) or
    ``"block_comment"`` (``/* ... */``). An unterminated run extends to the end.
    """
    runs: list[tuple[str, str]] = []
    i = 0
    n = len(sql)
    while i < n:
        m = _SQL_RUN_START_RE.search(sql, i)
        if m is None:
            runs.append(("code", sql[i:]))
            break
        start = m.start()
        if start > i:
            runs.append(("code", sql[i:start]))
        tok = m.group()
        if tok == "'":
            kind, end = "string", _quoted_run_end(sql, start, "'")
        elif tok == '"':
            kind, end = "ident", _quoted_run_end(sql, start, '"')
        elif tok == "--":
            nl = _SQL_LINE_END_RE.search(sql, start)
            kind, end = "line_comment", (nl.start() if nl else n)
        else:
            kind, end = "block_comment", _block_comment_end(sql, start)
        runs.append((kind, sql[start:end]))
        i = end
    return runs


def qmarks_to_percent_s(sql: str) -> str:
    """Convert SQLite ``?`` placeholders to psycopg ``%s``, aware of quotes and comments.

    A ``?`` is a placeholder only in code: inside a ``'`` literal, a ``"``
    identifier, a ``--`` comment or a ``/* */`` comment it stays as written.
    The old adapter knew only ``'`` literals, so an apostrophe in a comment
    flipped every later ``?`` (UPSERT_CARS_SQL adapted correctly only because
    the apostrophes in its comments happened to balance).

    psycopg3 scans the WHOLE query text for ``%`` (it does not know SQL
    comments or literals), so every bare ``%`` outside code is doubled to
    ``%%``: ``LIKE 'http%'`` and a ``%`` in a comment or identifier would
    otherwise be read as an invalid placeholder. A ``%`` in code is left
    alone, as before (a call site may already have written ``%%`` or ``%s``).
    """
    out: list[str] = []
    for kind, text in sql_lexical_runs(sql):
        if kind == "code":
            out.append(text.replace("?", "%s"))
        else:
            out.append(text.replace("%", "%%"))
    return "".join(out)


def _strip_statement_terminator(sql: str) -> str:
    """Drop trailing ``;`` terminators and comments so a clause can be appended.

    ``INSERT ... VALUES (?);`` plus `` ON CONFLICT DO NOTHING`` is two statements,
    and a trailing ``-- note`` would swallow the clause. Trailing whitespace
    alone is kept, so a statement that already ends in code is returned as is.
    """
    keep = len(sql)
    for kind, text in reversed(sql_lexical_runs(sql)):
        if kind in ("line_comment", "block_comment"):
            keep -= len(text)
            continue
        if kind != "code":
            break
        body = text.rstrip(" \t\r\n\f\v;")
        keep -= len(text) - len(body)
        if body:
            break
    if not sql[keep:].strip():
        return sql
    return sql[:keep]


def adapt_sqlite_functions_to_pg(sql: str) -> str:
    s = sql
    s = re.sub(r"\bIFNULL\s*\(", "COALESCE(", s, flags=re.IGNORECASE)
    # SQLite UPSERT pseudo-table vs PostgreSQL EXCLUDED
    s = re.sub(r"\bexcluded\.", "EXCLUDED.", s, flags=re.IGNORECASE)
    s = re.sub(r"\bdatetime\s*\(\s*['\"]now['\"]\s*\)", "CURRENT_TIMESTAMP", s, flags=re.IGNORECASE)
    s = re.sub(r"\bINSTR\s*\(", "strpos(", s, flags=re.IGNORECASE)
    # SQLite GROUP_CONCAT(DISTINCT col) / GROUP_CONCAT(col) -> Postgres STRING_AGG(..., ',')
    s = re.sub(
        r"\bGROUP_CONCAT\s*\(\s*DISTINCT\s+([^)]+?)\s*\)",
        r"STRING_AGG(DISTINCT \1, ',')",
        s,
        flags=re.IGNORECASE,
    )
    s = re.sub(r"\bGROUP_CONCAT\s*\(\s*([^)]+?)\s*\)", r"STRING_AGG(\1, ',')", s, flags=re.IGNORECASE)
    # SQLite ORDER BY datetime(col) — ISO text sorts lexicographically; drop wrapper for PG compatibility.
    s = re.sub(r"\bdatetime\s*\(\s*([a-zA-Z_][a-zA-Z0-9_.]*)\s*\)", r"\1", s)
    return s


def adapt_insert_or_ignore_pg(sql: str) -> str | None:
    """Map SQLite ``INSERT OR IGNORE`` to Postgres ``ON CONFLICT … DO NOTHING``."""
    m = re.match(
        r"^\s*INSERT\s+OR\s+IGNORE\s+INTO\s+(\w+)\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)\s*$",
        sql,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return None
    table = m.group(1)
    cols = [c.strip() for c in m.group(2).split(",")]
    vals = m.group(3).strip()
    if table.lower() == "saved_cars" and "user_id" in cols and "car_id" in cols:
        return (
            f"INSERT INTO saved_cars ({', '.join(cols)}) VALUES ({vals}) "
            f"ON CONFLICT (user_id, car_id) DO NOTHING"
        )
    if table.lower() == "cars" and "vin" in cols:
        return f"INSERT INTO cars ({', '.join(cols)}) VALUES ({vals}) ON CONFLICT (vin) DO NOTHING"
    return None


def adapt_insert_or_replace_pg(sql: str) -> str | None:
    """Map SQLite ``INSERT OR REPLACE`` to PostgreSQL ``ON CONFLICT … DO UPDATE``."""
    m = re.match(
        r"^\s*INSERT\s+OR\s+REPLACE\s+INTO\s+(\w+)\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)\s*$",
        sql,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return None
    table = m.group(1).lower()
    cols = [c.strip() for c in m.group(2).split(",")]
    vals = m.group(3).strip()
    if table == "incomplete_listings_meta" and cols == ["k", "v"]:
        return (
            f"INSERT INTO incomplete_listings_meta (k, v) VALUES ({vals}) "
            "ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"
        )
    if table == "dealer_geopoints" and "dealer_url" in cols:
        update_cols = [c for c in cols if c != "dealer_url"]
        set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
        return (
            f"INSERT INTO dealer_geopoints ({', '.join(cols)}) VALUES ({vals}) "
            f"ON CONFLICT (dealer_url) DO UPDATE SET {set_clause}"
        )
    if table == "model_specs" and "make" in cols and "model" in cols:
        update_cols = [c for c in cols if c not in ("make", "model")]
        set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
        return (
            f"INSERT INTO model_specs ({', '.join(cols)}) VALUES ({vals}) "
            f"ON CONFLICT (make, model) DO UPDATE SET {set_clause}"
        )
    return None


@functools.lru_cache(maxsize=512)
def adapt_sql_for_postgres_execute(sql: str) -> str | None:
    """
    Return SQL suitable for psycopg3, or None if the statement should be skipped (no-op).

    Pure function of ``sql`` (str in, str/None out), so results are memoized: the
    scanner re-adapts the same few ~10 KB upsert statements per row (~0.8 ms each).
    The "no Postgres mapping" warning below therefore logs once per distinct statement.
    """
    stripped = sql.strip()
    if stripped.upper().startswith("PRAGMA"):
        return None
    low = stripped.upper()
    if low.startswith("INSERT OR REPLACE"):
        alt = adapt_insert_or_replace_pg(sql)
        if alt:
            sql = alt
        else:
            _log.warning("INSERT OR REPLACE without Postgres mapping; statement may fail: %s", stripped[:200])
    elif low.startswith("INSERT OR IGNORE"):
        # NOTE: ON CONFLICT DO NOTHING skips unique/exclusion conflicts only;
        # SQLite OR IGNORE also skips NOT NULL and CHECK violations, which
        # Postgres still raises (pinned in test_inventory_pg_adapter.py).
        body = _strip_statement_terminator(sql)
        alt = adapt_insert_or_ignore_pg(body)
        if alt:
            sql = alt
        else:
            sql = re.sub(r"INSERT\s+OR\s+IGNORE\s+INTO", "INSERT INTO", body, count=1, flags=re.IGNORECASE)
            sql += " ON CONFLICT DO NOTHING"
    sql = adapt_sqlite_functions_to_pg(sql)
    sql = qmarks_to_percent_s(sql)
    return sql


def pg_table_columns(cur, table: str) -> set[str]:
    cur.execute(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = %s
        """,
        (table,),
    )
    # Robust to either row factory: pg_connect() yields tuple rows, but some
    # callers pass a dict_row cursor (column-name access) — index access on the
    # latter raises KeyError: 0.
    out: set[str] = set()
    for r in cur.fetchall():
        out.add(str(r["column_name"] if isinstance(r, dict) else r[0]))
    return out


def pg_add_columns(cur, table: str, additive: list[tuple[str, str]]) -> None:
    existing = pg_table_columns(cur, table)
    for col, typ in additive:
        if col not in existing:
            cur.execute(f'ALTER TABLE "{table}" ADD COLUMN "{col}" {typ}')


def init_postgres_inventory(conn: Any) -> None:
    """Confirm inventory Postgres is at the schema ``migrations/`` defines.

    The versioned chain in ``migrations/`` is the schema. This used to re-create
    17 of its tables by hand on every process start (``CREATE TABLE IF NOT EXISTS``
    + ``pg_add_columns`` + ``CREATE INDEX``) -- a second copy that had to be synced
    by hand, and whose ``CREATE INDEX`` caused the 2026-07-30 lock pile-up. Now it
    is a two-query check (:func:`backend.db.schema_version.ensure_schema_current`):

    * at the expected version -> no DDL at all;
    * behind, ``INVENTORY_SCHEMA_CHECK=warn`` (default) -> loud warning naming the
      operator command, then the legacy DDL below runs exactly as before (a live
      database is behind whenever a new migration has merged but not yet been
      applied to it; the P0A.2 census, 2026-10-08, found prod and local at V025);
    * behind, ``INVENTORY_SCHEMA_CHECK=strict`` -> ``SchemaNotMigratedError``,
      which ``schema_repo.init_inventory_db`` and the scanner's ``_ensure_schema``
      re-raise;
    * ``INVENTORY_AUTO_MIGRATE=1`` -> applies ``migrations/`` first (dev).

    Per-process: after the first success it is a no-op.
    """
    global _PG_INV_SCHEMA_OK
    if _PG_INV_SCHEMA_OK:
        return
    from backend.db.schema_version import ensure_schema_current

    if ensure_schema_current(conn):
        _PG_INV_SCHEMA_OK = True
        return
    _legacy_postgres_inventory_ddl(conn)


def _legacy_postgres_inventory_ddl(conn: Any) -> None:
    """Pre-migration runtime DDL, kept ONLY for databases behind the chain.

    Everything here is also created by ``migrations/``: checked statically against
    the captured runtime schema (``backend/tests/fixtures/runtime_ddl_schema_golden.json``)
    and, opt-in, by a live build-and-diff (``SCHEMA_PARITY_PG_DSN``), both in
    ``backend/tests/test_schema_from_migrations.py``. Delete once every database
    (prod, local, mini) records V025+ in ``schema_migrations``.

    Lock behaviour: ``CREATE INDEX`` takes a SHARE lock, so while a scanner holds open
    transactions on ``cars`` the statement queues -- and in PostgreSQL a waiting
    strong lock parks every later reader and writer behind it (2026-07-30 incident).
    A short ``lock_timeout`` turns that from an outage into a no-op. It is
    ``SET LOCAL``: it ends with this function's commit (or a rollback), so the
    caller's connection (the scanner reuses its raw connection for every upsert)
    does not keep a 3 s lock_timeout for the rest of its life.
    """
    global _PG_INV_SCHEMA_OK
    if _PG_INV_SCHEMA_OK:
        return
    cur = conn.cursor()
    try:
        # One transaction from here to the commit below (psycopg opens it on this
        # first statement), so SET LOCAL covers every DDL statement.
        cur.execute("SET LOCAL lock_timeout = '3s'")
    except Exception:
        # Non-PostgreSQL/compat cursors simply do not support it; the DDL below is
        # still correct, it just keeps the old blocking behaviour.
        pass
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS cars (
            id BIGSERIAL PRIMARY KEY,
            vin TEXT NOT NULL UNIQUE,
            title TEXT,
            year INTEGER,
            make TEXT,
            model TEXT,
            trim TEXT,
            price DOUBLE PRECISION,
            mileage INTEGER,
            fuel_type TEXT,
            cylinders INTEGER,
            transmission TEXT,
            drivetrain TEXT,
            exterior_color TEXT,
            interior_color TEXT,
            image_url TEXT,
            dealer_name TEXT,
            dealer_url TEXT,
            scraped_at TEXT,
            dealer_id TEXT,
            stock_number TEXT,
            gallery TEXT,
            carfax_url TEXT,
            history_highlights TEXT,
            msrp DOUBLE PRECISION,
            dealership_registry_id INTEGER,
            source_url TEXT,
            body_style TEXT,
            engine_description TEXT,
            transmission_type TEXT,
            condition TEXT,
            description TEXT,
            data_quality_score DOUBLE PRECISION,
            is_cpo INTEGER,
            model_full_raw TEXT,
            mpg_city INTEGER,
            mpg_highway INTEGER,
            engine_l TEXT,
            recovery_status TEXT,
            recovery_attempted_at TEXT,
            recovery_source TEXT,
            recovery_notes TEXT,
            missing_field_count INTEGER,
            recoverability_score DOUBLE PRECISION,
            spec_source_json TEXT,
            packages TEXT,
            listing_active INTEGER DEFAULT 1,
            listing_removed_at TEXT,
            interior_color_buckets TEXT,
            first_seen_at TEXT,
            last_price_change_at TEXT,
            internal_notes TEXT,
            marked_for_review INTEGER,
            price_provenance_json TEXT,
            spin_frames TEXT,
            interior_pano TEXT
        )
        """
    )
    pg_add_columns(
        cur,
        "cars",
        [
            ("transmission_type", "TEXT"),
            ("recovery_status", "TEXT"),
            ("recovery_attempted_at", "TEXT"),
            ("recovery_source", "TEXT"),
            ("recovery_notes", "TEXT"),
            ("missing_field_count", "INTEGER"),
            ("recoverability_score", "DOUBLE PRECISION"),
            ("price_provenance_json", "TEXT"),
            ("window_sticker_url", "TEXT"),
            ("spin_frames", "TEXT"),
            ("interior_pano", "TEXT"),
            ("forced_induction", "TEXT"),
            ("zip_code", "TEXT"),
            ("epa_master_id", "BIGINT"),
            ("epa_match_confidence", "DOUBLE PRECISION"),
            ("epa_match_method", "TEXT"),
        ],
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_cars_dealer_listing ON cars(dealer_id, listing_active)"
    )
    from backend.db.inventory_db import ensure_cars_listings_indexes

    ensure_cars_listings_indexes(cur)

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS epa_master (
            id BIGSERIAL PRIMARY KEY,
            epa_vehicle_id INTEGER,
            year INTEGER,
            make TEXT,
            model TEXT,
            cylinders INTEGER,
            displacement DOUBLE PRECISION,
            trany TEXT,
            drive TEXT,
            fuel_type TEXT,
            city08 DOUBLE PRECISION,
            highway08 DOUBLE PRECISION,
            city_e DOUBLE PRECISION,
            highway_e DOUBLE PRECISION,
            atv_type TEXT
        )
        """
    )
    pg_add_columns(
        cur,
        "epa_master",
        [
            ("city08", "DOUBLE PRECISION"),
            ("highway08", "DOUBLE PRECISION"),
            ("city_e", "DOUBLE PRECISION"),
            ("highway_e", "DOUBLE PRECISION"),
            ("atv_type", "TEXT"),
            ("trim", "TEXT"),
            ("body_style", "TEXT"),
            ("engine_description", "TEXT"),
            ("engine_display", "TEXT"),
            ("forced_induction", "TEXT"),
        ],
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_epa_master_lookup ON epa_master(year, make, model)"
    )
    cur.execute(
        'CREATE INDEX IF NOT EXISTS idx_epa_master_trim ON epa_master(year, make, model, "trim")'
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS epa_extended_specs (
            epa_master_id BIGINT PRIMARY KEY REFERENCES epa_master(id) ON DELETE CASCADE,
            year INTEGER NOT NULL,
            make TEXT NOT NULL,
            model TEXT NOT NULL,
            trim TEXT,
            horsepower INTEGER,
            torque_lb_ft INTEGER,
            torque_nm INTEGER,
            curb_weight_lb INTEGER,
            curb_weight_kg INTEGER,
            zero_to_60_sec DOUBLE PRECISION,
            fuel_tank_gal DOUBLE PRECISION,
            ev_range_miles INTEGER,
            battery_kwh DOUBLE PRECISION,
            body_style_detail TEXT,
            specs_json JSONB NOT NULL DEFAULT '{}'::jsonb,
            source_url TEXT,
            source_host TEXT,
            scrape_status TEXT NOT NULL DEFAULT 'pending',
            scraped_at TIMESTAMPTZ,
            last_error TEXT,
            tow_capacity_lb INTEGER
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_epa_extended_specs_ymm ON epa_extended_specs(year, make, model)"
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS model_specs (
            make TEXT NOT NULL,
            model TEXT NOT NULL,
            cylinders INTEGER,
            gears INTEGER,
            transmission TEXT,
            drivetrain TEXT,
            body_style TEXT,
            fuel_type TEXT,
            PRIMARY KEY (make, model)
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS saved_cars (
            id BIGSERIAL PRIMARY KEY,
            user_id BIGINT NOT NULL,
            car_id BIGINT NOT NULL,
            saved_at TEXT DEFAULT (CURRENT_TIMESTAMP::text),
            UNIQUE(user_id, car_id)
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS saved_searches (
            id BIGSERIAL PRIMARY KEY,
            user_id BIGINT NOT NULL,
            filters_json TEXT NOT NULL,
            created_at TEXT DEFAULT (CURRENT_TIMESTAMP::text),
            last_notified_at TEXT
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_saved_searches_user ON saved_searches(user_id, created_at)"
    )

    # Mirrors migrations/V021__user_hidden_dealers.sql (per-user hidden dealerships).
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS user_hidden_dealers (
            id BIGSERIAL PRIMARY KEY,
            user_id BIGINT NOT NULL,
            dealer_id TEXT NOT NULL,
            dealer_name TEXT,
            created_at TEXT DEFAULT (CURRENT_TIMESTAMP::text),
            UNIQUE(user_id, dealer_id)
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_user_hidden_dealers_user "
        "ON user_hidden_dealers(user_id, created_at)"
    )

    # Mirrors migrations/V022__user_search_history.sql (per-user recent searches).
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS user_search_history (
            id BIGSERIAL PRIMARY KEY,
            user_id BIGINT NOT NULL,
            filters_json TEXT NOT NULL,
            query_text TEXT,
            result_count INTEGER,
            created_at TEXT DEFAULT (CURRENT_TIMESTAMP::text)
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_user_search_history_user "
        "ON user_search_history(user_id, created_at DESC, id DESC)"
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS scan_runs (
            id BIGSERIAL PRIMARY KEY,
            dealer_id TEXT NOT NULL,
            dealer_name TEXT,
            finished_at TEXT NOT NULL,
            duration_seconds DOUBLE PRECISION,
            upserted INTEGER,
            inventory_rows INTEGER,
            deduped_rows INTEGER,
            vdps_visited INTEGER,
            vehicles_vdp_enriched INTEGER,
            error TEXT,
            provider TEXT,
            summary_json TEXT NOT NULL DEFAULT '{}'
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_scan_runs_dealer_time ON scan_runs(dealer_id, finished_at DESC)"
    )
    pg_add_columns(cur, "scan_runs", [("provider", "TEXT")])

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS dealer_scan_profile (
            dealer_id TEXT PRIMARY KEY,
            last_winning_strategy TEXT,
            platform_hints_json TEXT NOT NULL DEFAULT '[]',
            updated_at TEXT NOT NULL
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS nhtsa_vpic_cache (
            vin TEXT PRIMARY KEY NOT NULL,
            response_json TEXT NOT NULL,
            fetched_at TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP::text)
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS dealer_geopoints (
            dealer_url TEXT PRIMARY KEY,
            dealer_name TEXT,
            lat DOUBLE PRECISION,
            lon DOUBLE PRECISION,
            zip_code TEXT,
            city TEXT,
            state TEXT,
            geocode_source TEXT,
            geocoded_at TEXT DEFAULT (CURRENT_TIMESTAMP::text)
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_dgp_dealer_url ON dealer_geopoints(dealer_url)"
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS dealerships (
            id BIGSERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            website_url TEXT NOT NULL,
            city TEXT NOT NULL,
            state TEXT NOT NULL,
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            created_at TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP::text),
            duplicate_of_id BIGINT REFERENCES dealerships(id),
            duplicate_score DOUBLE PRECISION,
            is_active INTEGER NOT NULL DEFAULT 1,
            street_address TEXT,
            zip_code TEXT,
            dealer_website_url TEXT,
            source_dmv INTEGER NOT NULL DEFAULT 0,
            source_osm INTEGER NOT NULL DEFAULT 0,
            source_web INTEGER NOT NULL DEFAULT 0,
            osm_id TEXT
        )
        """
    )
    pg_add_columns(
        cur,
        "dealerships",
        [
            ("is_active", "INTEGER NOT NULL DEFAULT 1"),
            ("street_address", "TEXT"),
            ("zip_code", "TEXT"),
            ("dealer_website_url", "TEXT"),
            ("source_dmv", "INTEGER NOT NULL DEFAULT 0"),
            ("source_osm", "INTEGER NOT NULL DEFAULT 0"),
            ("source_web", "INTEGER NOT NULL DEFAULT 0"),
            ("osm_id", "TEXT"),
            ("sticker_provider", "TEXT NOT NULL DEFAULT 'unknown'"),
            ("sticker_ipacket_fail_count", "INTEGER NOT NULL DEFAULT 0"),
            ("sticker_provider_updated_at", "TEXT"),
            ("google_place_id", "TEXT"),
            ("google_rating", "DOUBLE PRECISION"),
            ("google_review_count", "INTEGER"),
            ("google_rating_fetched_at", "TEXT"),
            # Where street_address/zip_code came from and when it was confirmed.
            # See migrations/V003__dealership_address_provenance.sql.
            ("street_address_source", "TEXT"),
            ("street_address_verified_at", "TEXT"),
        ],
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_dealerships_created ON dealerships(created_at DESC)"
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_dealerships_zip ON dealerships(zip_code)")
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_dealerships_google_place ON dealerships(google_place_id)"
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS incomplete_listings (
            car_id BIGINT PRIMARY KEY NOT NULL,
            vin TEXT NOT NULL,
            missing_fields_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS incomplete_listings_meta (
            k TEXT PRIMARY KEY NOT NULL,
            v TEXT NOT NULL
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_incomplete_listings_updated ON incomplete_listings(updated_at DESC)"
    )

    # Package / option value registry. Append-only observations (every sticker or
    # listing sighting) feed a deduped canonical table of observed prices, so we
    # can reproduce a window sticker's package-value breakdown. Reference data —
    # never written back onto cars rows.
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS package_observations (
            id BIGSERIAL PRIMARY KEY,
            vin TEXT,
            year INTEGER,
            make TEXT,
            model TEXT,
            trim TEXT,
            kind TEXT NOT NULL,
            code TEXT,
            raw_name TEXT,
            name_norm TEXT NOT NULL,
            price DOUBLE PRECISION,
            category TEXT,
            source TEXT NOT NULL,
            seen_at TEXT NOT NULL,
            UNIQUE (vin, kind, name_norm, source)
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_package_obs_ymm ON package_observations(year, make, model, trim)"
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS package_values (
            id BIGSERIAL PRIMARY KEY,
            year INTEGER,
            make TEXT NOT NULL,
            model TEXT NOT NULL,
            trim TEXT NOT NULL DEFAULT '',
            kind TEXT NOT NULL,
            match_key TEXT NOT NULL,
            name_display TEXT NOT NULL,
            name_norm TEXT NOT NULL,
            code TEXT,
            msrp DOUBLE PRECISION,
            msrp_source TEXT,
            msrp_authority INTEGER NOT NULL DEFAULT 0,
            category TEXT,
            observation_count INTEGER NOT NULL DEFAULT 0,
            sticker_count INTEGER NOT NULL DEFAULT 0,
            confidence DOUBLE PRECISION NOT NULL DEFAULT 0,
            first_seen_at TEXT,
            last_seen_at TEXT,
            UNIQUE (year, make, model, trim, kind, match_key)
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_package_values_ymm ON package_values(year, make, model, trim)"
    )

    conn.commit()
    cur.close()
    _PG_INV_SCHEMA_OK = True
    _log.info("PostgreSQL inventory schema ensured.")
