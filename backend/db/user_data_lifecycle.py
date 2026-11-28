"""Everything the site keeps about one account: export it, and remove it when the account goes.

Account rows are spread over four stores:

* ``users``      -- the users database (``backend/db/users_sqlite.py``): the account row, org
  invites, view and compare history, search analytics.
* ``inventory``  -- the inventory database (SQLite in tests, Postgres in production): saved cars,
  saved searches, hidden dealers, search history, comments, photos, dealer reviews and the
  public listings mirrored from the dealer portal.
* ``portal``     -- the dealer portal store (``backend/db/dealer_portal_db.py``).
* ``postgres``   -- tables that only exist in Postgres (phone sign-in, session marks, chat usage,
  app settings, and the Postgres copies of the users-domain tables created by V013).

:data:`USER_DATA_TABLES` names every (store, table, column) that holds an account id, and what
deletion does with it. ``backend/tests/test_user_data_lifecycle.py`` reads the schema of every
store and fails when a column that refers to an account is in neither this registry nor
:data:`NOT_USER_DATA`, so a new table cannot be forgotten.

:func:`purge_user_data_outside_users_store`, :func:`purge_users_store` and
:func:`finish_user_purge` are called, in that order, by
:func:`backend.db.users_db.accounts._delete_user` (behind ``delete_user_by_id`` and
``delete_user_by_email``), the one path every account deletion goes through (admin user hub,
admin create rollback, self-service deletion). :func:`export_user_data` builds the self-service download.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

_log = logging.getLogger(__name__)

STORE_USERS = "users"
STORE_INVENTORY = "inventory"
STORE_PORTAL = "portal"
STORE_POSTGRES = "postgres"

DELETE = "delete"  # delete the rows whose column equals the account id
NULLIFY = "nullify"  # set the column to NULL, keep the row (it is not the account's data)
SCRUB = "scrub"  # keep the row but remove what identified the account (custom step)
TOMBSTONE = "tombstone"  # replaced by a mark that holds no personal data (custom step)

# Display name written over the public listings an account published through the dealer portal.
FORMER_PORTAL_SELLER = "Dealer portal seller (account closed)"
# dealer_id given to those listings: still a user-posted marker (the scanner leaves them alone),
# but never ``dealer-portal-<id>``, so an account later given the same id owns none of them.
CLOSED_PORTAL_PREFIX = "dealer-portal-closed-"


@dataclass(frozen=True)
class UserTable:
    store: str
    table: str
    column: str
    action: str
    note: str = ""
    # Extra WHERE clause ANDed to ``column = <id>`` (``subject_kind`` for chat usage).
    where: str = ""
    # The column holds the id as text (chat usage subject keys).
    as_text: bool = False
    # The column holds ``<id>:<something>`` (chat usage per-listing keys): match the prefix.
    prefix: bool = False
    # Included in the self-service export.
    export: bool = True


USER_DATA_TABLES: tuple[UserTable, ...] = (
    # users database
    UserTable(STORE_USERS, "users", "id", DELETE, "the account row itself", export=False),
    UserTable(STORE_USERS, "org_invites", "used_by_user_id", DELETE, "invites this account redeemed", export=False),
    UserTable(STORE_USERS, "car_view_history", "user_id", DELETE, "cars viewed"),
    UserTable(STORE_USERS, "car_compare_history", "user_id", DELETE, "cars compared"),
    UserTable(STORE_USERS, "compare_sessions", "user_id", DELETE, "compare sessions"),
    UserTable(STORE_USERS, "search_events", "user_id", DELETE, "searches run while signed in"),
    # inventory database
    UserTable(STORE_INVENTORY, "saved_cars", "user_id", DELETE, "saved cars"),
    UserTable(STORE_INVENTORY, "saved_searches", "user_id", DELETE, "saved searches"),
    UserTable(STORE_INVENTORY, "user_hidden_dealers", "user_id", DELETE, "hidden dealers"),
    UserTable(STORE_INVENTORY, "user_search_history", "user_id", DELETE, "search history"),
    UserTable(STORE_INVENTORY, "comment_attachments", "user_id", DELETE, "comment photos (files removed too)"),
    UserTable(STORE_INVENTORY, "car_comments", "user_id", DELETE, "comments on cars (their flags too)"),
    UserTable(STORE_INVENTORY, "dealer_comments", "user_id", DELETE, "comments on dealers (their flags too)"),
    UserTable(STORE_INVENTORY, "dealer_reviews", "user_id", DELETE, "dealer reviews (their reports too)"),
    UserTable(
        STORE_INVENTORY, "dealer_vehicles", "user_id", DELETE,
        "dealer portal vehicles when the portal shares the inventory database",
    ),
    # dealer portal store (SQLite sidecar when the inventory is not Postgres)
    UserTable(STORE_PORTAL, "dealer_vehicles", "user_id", DELETE, "dealer portal vehicles"),
    # Postgres-only tables
    UserTable(STORE_POSTGRES, "auth_phone_identities", "user_id", DELETE, "phone sign-in identity", export=False),
    UserTable(
        STORE_POSTGRES, "auth_phone_identities", "dormant_user_id", NULLIFY,
        "link from a number later given to another account", export=False,
    ),
    UserTable(STORE_POSTGRES, "auth_phone_challenges", "user_id", NULLIFY, "account link of old code challenges", export=False),
    UserTable(
        STORE_POSTGRES, "auth_session_epochs", "user_id", TOMBSTONE,
        "replaced by a sign-out mark (a timestamp only) so a cookie issued to this id never works again",
        export=False,
    ),
    UserTable(
        STORE_POSTGRES, "chat_usage_buckets", "subject_key", DELETE, "chat usage counters",
        where="subject_kind = 'user'", as_text=True,
    ),
    UserTable(
        STORE_POSTGRES, "chat_usage_buckets", "subject_key", DELETE, "per-listing chat usage counters",
        where="subject_kind = 'listing'", prefix=True, export=False,
    ),
    UserTable(STORE_POSTGRES, "app_settings", "updated_by", NULLIFY, "who last changed a site setting", export=False),
    # Postgres copies of the users-domain tables (V013); empty until the users cutover.
    UserTable(STORE_POSTGRES, "users", "id", DELETE, "V013 copy of the account row", export=False),
    UserTable(STORE_POSTGRES, "org_invites", "used_by_user_id", DELETE, "V013 copy", export=False),
    UserTable(STORE_POSTGRES, "car_view_history", "user_id", DELETE, "V013 copy", export=False),
    UserTable(STORE_POSTGRES, "car_compare_history", "user_id", DELETE, "V013 copy", export=False),
    UserTable(STORE_POSTGRES, "compare_sessions", "user_id", DELETE, "V013 copy", export=False),
    UserTable(STORE_POSTGRES, "search_events", "user_id", DELETE, "V013 copy", export=False),
)

# Columns that look like an account reference but are not one, with the reason. The schema test
# accepts a candidate column only when it is in USER_DATA_TABLES or here.
NOT_USER_DATA: dict[tuple[str, str], str] = {
    ("cars", "dealer_id"): (
        "dealer key, not an account id; listings an account published through the dealer portal "
        "are retired, scrubbed and moved to a closed dealer id by _scrub_portal_listings"
    ),
    ("admin_users", "username"): "/dev operator accounts, a separate store with its own deletion",
    ("admin_users", "email"): "/dev operator accounts, a separate store with its own deletion",
    ("orgs", "stripe_customer_id"): "the organisation's Stripe customer, not an account id (orgs go with their last member)",
    ("package_values_msrp_quarantine", "reviewed_by"): "operator name on a data-quality review, not a site account",
    ("package_value_purge_log", "reviewed_by"): "operator name on a data-quality review, not a site account",
    ("brochure_vision_facts", "extracted_by"): "name of the extraction model or script, not a site account",
    ("brochure_vision_facts", "reviewed_by"): "operator name on a data-quality review, not a site account",
    ("car_image_vision_facts", "extracted_by"): "name of the extraction model or script, not a site account",
    ("car_image_vision_facts", "reviewed_by"): "operator name on a data-quality review, not a site account",
}

# Columns never written to an export: credentials, one-time tokens and payment identifiers.
EXPORT_EXCLUDED_COLUMNS = frozenset({
    "password",
    "totp_secret",
    "password_reset_token_hash",
    "password_reset_expires_at",
    "email_verify_token_hash",
    "email_verify_expires_at",
    "premium_stripe_customer_id",
    "premium_stripe_session_id",
    "premium_stripe_subscription_id",
    "ip_hash",
    "storage_key",
    "session_key",
})


class UserPurgeError(RuntimeError):
    """A store holding the account's rows could not be cleaned. The account row is kept, so the
    deletion can be run again (every purge step is idempotent)."""

    def __init__(self, store: str):
        super().__init__(f"user data purge failed in store {store}")
        self.store = store


def tables_for(store: str) -> list[UserTable]:
    return [t for t in USER_DATA_TABLES if t.store == store]


# ---------------------------------------------------------------- connections


def _postgres_inventory() -> bool:
    try:
        from backend.db import inventory_pg

        return bool(inventory_pg.is_inventory_postgres())
    except Exception:
        return False


def _pg_connect() -> Any | None:
    """A psycopg connection to the Postgres store, or None when this process has none."""
    try:
        from backend.db.connect import InventoryDsnMissing, connect
    except Exception:
        return None
    if not _postgres_inventory():
        return None
    try:
        return connect()
    except InventoryDsnMissing:
        return None


def _sqlite_has_table(conn: Any, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()
    return row is not None


def _sqlite_columns(conn: Any, table: str) -> list[str]:
    return [str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]


def _pg_has_table(cur_exec: Any, table: str) -> bool:
    row = cur_exec("SELECT to_regclass(%s)", (f"public.{table}",)).fetchone()
    return row is not None and row[0] is not None


def _inventory_is_pg(conn: Any) -> bool:
    return getattr(conn, "_backend", "sqlite") == "postgres"


def _inv_has_table(conn: Any, table: str) -> bool:
    if _inventory_is_pg(conn):
        row = conn.execute("SELECT to_regclass(?)", (f"public.{table}",)).fetchone()
        return row is not None and row[0] is not None
    return _sqlite_has_table(conn, table)


def _portal_is_inventory() -> bool:
    return _postgres_inventory()


# ---------------------------------------------------------------- deletion


def _id_param(spec: UserTable, uid: int) -> Any:
    if spec.prefix:
        return f"{int(uid)}:%"
    return str(uid) if spec.as_text else uid


def _where(spec: UserTable, ph: str) -> str:
    clause = f"{spec.column} LIKE {ph}" if spec.prefix else f"{spec.column} = {ph}"
    if spec.where:
        clause += f" AND {spec.where}"
    return clause


def purge_users_store(conn: Any, uid: int) -> dict[str, int]:
    """Delete the account's rows from the users database on ``conn`` (no commit).

    The ``users`` row itself goes last, so a failure before it leaves an account that can be
    deleted again.
    """
    out: dict[str, int] = {}
    specs = [t for t in tables_for(STORE_USERS) if t.table != "users"]
    for spec in specs:
        if not _sqlite_has_table(conn, spec.table):
            continue
        cur = conn.execute(f"DELETE FROM {spec.table} WHERE {_where(spec, '?')}", (_id_param(spec, uid),))
        out[f"users.{spec.table}"] = max(int(cur.rowcount or 0), 0)
    return out


def _delete_comments(conn: Any, table: str, scope: str, uid: int) -> int:
    """Delete one account's comments of ``scope`` and the flags pointing at them."""
    if not _inv_has_table(conn, table):
        return 0
    if _inv_has_table(conn, "comment_flags"):
        conn.execute(
            f"DELETE FROM comment_flags WHERE scope = ? AND comment_id IN "
            f"(SELECT id FROM {table} WHERE user_id = ?)",
            (scope, uid),
        )
    if _inv_has_table(conn, "comment_attachments"):
        # Photos other people attached to this account's comments cannot exist (a photo belongs to
        # its comment's author), but a stray row is removed with its comment either way.
        conn.execute(
            f"DELETE FROM comment_attachments WHERE scope = ? AND comment_id IN "
            f"(SELECT id FROM {table} WHERE user_id = ?)",
            (scope, uid),
        )
    cur = conn.execute(f"DELETE FROM {table} WHERE user_id = ?", (uid,))
    return max(int(cur.rowcount or 0), 0)


def purge_inventory_store(uid: int) -> tuple[dict[str, int], list[str]]:
    """Delete the account's rows from the inventory database in one transaction.

    Returns the row counts and the comment photo storage keys to remove from disk once committed.
    Raises when the database cannot be reached, so the caller keeps the account and reports it.
    """
    from backend.db.repositories.base_repo import db_conn

    out: dict[str, int] = {}
    photo_keys: list[str] = []
    with db_conn() as conn:
        try:
            if _inv_has_table(conn, "comment_attachments"):
                rows = conn.execute(
                    "SELECT storage_key FROM comment_attachments WHERE user_id = ?", (uid,)
                ).fetchall()
                photo_keys = [str(r[0]) for r in rows if r and r[0]]
                cur = conn.execute("DELETE FROM comment_attachments WHERE user_id = ?", (uid,))
                out["inventory.comment_attachments"] = max(int(cur.rowcount or 0), 0)
            out["inventory.car_comments"] = _delete_comments(conn, "car_comments", "car", uid)
            out["inventory.dealer_comments"] = _delete_comments(conn, "dealer_comments", "dealer", uid)
            if _inv_has_table(conn, "dealer_reviews"):
                if _inv_has_table(conn, "review_reports"):
                    conn.execute(
                        "DELETE FROM review_reports WHERE review_id IN "
                        "(SELECT id FROM dealer_reviews WHERE user_id = ?)",
                        (uid,),
                    )
                cur = conn.execute("DELETE FROM dealer_reviews WHERE user_id = ?", (uid,))
                out["inventory.dealer_reviews"] = max(int(cur.rowcount or 0), 0)
            handled = {"comment_attachments", "car_comments", "dealer_comments", "dealer_reviews"}
            for spec in tables_for(STORE_INVENTORY):
                if spec.table in handled or not _inv_has_table(conn, spec.table):
                    continue
                cur = conn.execute(f"DELETE FROM {spec.table} WHERE {_where(spec, '?')}", (_id_param(spec, uid),))
                out[f"inventory.{spec.table}"] = max(int(cur.rowcount or 0), 0)
            out["inventory.cars_scrubbed"] = _scrub_portal_listings(conn, uid)
            conn.commit()
        except BaseException:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
    return out, photo_keys


def _scrub_portal_listings(conn: Any, uid: int) -> int:
    """Retire the public listings this account published through the dealer portal, remove the
    seller name and free-text notes, drop their cached grid cards (which hold the seller name),
    and move them to a closed dealer id no account can ever have."""
    if not _inv_has_table(conn, "cars"):
        return 0
    import secrets

    from backend.dealer.portal_sync import dealer_portal_dealer_id

    old_id = dealer_portal_dealer_id(uid)
    if _inv_has_table(conn, "listings_grid_cards"):
        conn.execute(
            "DELETE FROM listings_grid_cards WHERE car_id IN (SELECT id FROM cars WHERE dealer_id = ?)",
            (old_id,),
        )
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    cols = set(_inventory_columns(conn, "cars"))
    sets = ["dealer_name = ?"]
    params: list[Any] = [FORMER_PORTAL_SELLER]
    if "listing_active" in cols:
        sets.append("listing_active = 0")
    if "listing_removed_at" in cols:
        sets.append("listing_removed_at = COALESCE(listing_removed_at, ?)")
        params.append(now)
    if "description" in cols:
        sets.append("description = NULL")
    sets.append("dealer_id = ?")
    params.append(CLOSED_PORTAL_PREFIX + secrets.token_hex(8))
    params.append(old_id)
    cur = conn.execute(f"UPDATE cars SET {', '.join(sets)} WHERE dealer_id = ?", tuple(params))
    return max(int(cur.rowcount or 0), 0)


def _inventory_columns(conn: Any, table: str) -> list[str]:
    if _inventory_is_pg(conn):
        rows = conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = ?",
            (table,),
        ).fetchall()
        return [str(r[0]) for r in rows]
    return _sqlite_columns(conn, table)


def purge_portal_store(uid: int) -> int:
    """Delete the account's dealer portal vehicles (no-op when the portal lives in the inventory
    database, which :func:`purge_inventory_store` already covered)."""
    if _portal_is_inventory():
        return 0
    from backend.db import dealer_portal_db as ddb

    ddb.delete_vehicles_for_user(uid)
    return 1


def purge_postgres_store(uid: int, *, conn: Any = None) -> dict[str, int]:
    """Delete or detach the account's rows in the Postgres-only tables, in one transaction. An
    error is logged by class name and reported as ``postgres.error`` in the result, never raised;
    :func:`purge_user_data_outside_users_store` turns it into :class:`UserPurgeError` so the
    account row stays. Idempotent: running it again after a failure finishes the job.

    The session mark is written, not deleted: it holds only a timestamp, and it is what keeps a
    cookie issued to this id from ever working again, even if the id were issued a second time.
    """
    out: dict[str, int] = {}
    own = conn is None
    try:
        c = conn if conn is not None else _pg_connect()
    except Exception as exc:  # noqa: BLE001
        _log.warning("event=user_purge_pg_connect_failed err=%s", type(exc).__name__)
        out["postgres.error"] = 1
        return out
    if c is None:
        return out
    try:
        for spec in tables_for(STORE_POSTGRES):
            if spec.action == TOMBSTONE:
                continue
            if not _pg_has_table(c.execute, spec.table):
                continue
            ph = "%s"
            if spec.action == NULLIFY:
                sql = f"UPDATE public.{spec.table} SET {spec.column} = NULL WHERE {_where(spec, ph)}"
            else:
                sql = f"DELETE FROM public.{spec.table} WHERE {_where(spec, ph)}"
            if spec.table == "auth_phone_identities" and spec.action == DELETE:
                # End the open code challenges of that number first (they hold the number in clear).
                c.execute(
                    "UPDATE public.auth_phone_challenges SET status = 'cancelled', phone_e164 = NULL, "
                    "finished_at = now() WHERE status = 'open' AND phone_hash IN "
                    "(SELECT phone_hash FROM public.auth_phone_identities WHERE user_id = %s)",
                    (uid,),
                )
            cur = c.execute(sql, (_id_param(spec, uid),))
            out[f"postgres.{spec.table}.{spec.column}"] = max(int(cur.rowcount or 0), 0)
        c.commit()
    except Exception as exc:  # noqa: BLE001 - best effort by design
        try:
            c.rollback()
        except Exception:
            pass
        _log.warning("event=user_purge_pg_failed err=%s", type(exc).__name__)
        out["postgres.error"] = 1
    finally:
        if own:
            try:
                c.close()
            except Exception:
                pass
    return out


def _revoke_sessions(uid: int) -> None:
    try:
        from backend.auth.phone import session_epoch

        session_epoch.revoke_user_sessions(uid, reason=session_epoch.REASON_DELETE)
    except BaseException as exc:  # noqa: BLE001 - InventoryDsnMissing is a SystemExit
        if isinstance(exc, (KeyboardInterrupt, GeneratorExit)):
            raise
        _log.warning("event=user_purge_revoke_failed err=%s", type(exc).__name__)


def remove_photo_files(keys: Iterable[str]) -> None:
    try:
        from backend.utils.comment_images import discard
    except Exception:
        return
    for key in keys:
        try:
            discard(key)
        except Exception:  # noqa: BLE001
            pass


def dealer_upload_dir(uid: int):
    """The account's dealer portal photo directory (``DEALER_UPLOAD_ROOT/<id>``), or None."""
    import os
    from pathlib import Path

    try:
        from backend.dealer.routes import UPLOAD_ROOT as root
    except Exception:
        default = Path(__file__).resolve().parent.parent / "uploads" / "dealer"
        root = Path(os.environ.get("DEALER_UPLOAD_ROOT", str(default))).resolve()
    uid = int(uid)
    if uid <= 0:
        return None
    path = (Path(root) / str(uid)).resolve()
    if path.parent != Path(root).resolve():
        return None
    return path


def remove_dealer_uploads(uid: int) -> None:
    """Best-effort removal of the account's dealer portal photos (every vehicle)."""
    import shutil

    path = dealer_upload_dir(uid)
    if path is None or not path.is_dir():
        return
    try:
        shutil.rmtree(path)
    except OSError as exc:
        _log.warning("event=user_purge_uploads_failed err=%s", type(exc).__name__)


def purge_user_data_outside_users_store(uid: int) -> tuple[dict[str, int], list[str]]:
    """Step 1 of a deletion (before the users row goes): inventory and portal stores, the
    sign-out mark for the id, then the Postgres-only tables (phone sign-in, chat usage, ...).

    Raises when the inventory store fails, and :class:`UserPurgeError` when the Postgres-only
    tables could not be cleaned: the caller then keeps the account row and reports the failure,
    and a later run of the same deletion finishes it (every step here is idempotent).
    """
    counts, photo_keys = purge_inventory_store(uid)
    counts["portal.dealer_vehicles"] = purge_portal_store(uid)
    # Written before the users row goes, so no moment exists where the row is gone and a cookie
    # issued to the id could still be honoured for an account given that id later.
    _revoke_sessions(uid)
    pg = purge_postgres_store(uid)
    if pg.get("postgres.error"):
        raise UserPurgeError(STORE_POSTGRES)
    counts.update(pg)
    return counts, photo_keys


def finish_user_purge(uid: int, photo_keys: Iterable[str]) -> None:
    """Step 3 (after the users row is gone): the comment photo files and dealer portal uploads.
    Best effort; nothing in a database is left for this step."""
    remove_photo_files(photo_keys)
    remove_dealer_uploads(uid)


# ---------------------------------------------------------------- export


def _jsonable(value: Any) -> Any:
    if isinstance(value, (datetime,)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return None
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except Exception:
            return str(value)
    if isinstance(value, (int, float, str, bool)) or value is None:
        return value
    return str(value)


def _rows_to_dicts(cols: list[str], rows: Iterable[Any]) -> list[dict[str, Any]]:
    out = []
    for r in rows:
        values = list(r.values()) if isinstance(r, dict) else list(r)
        out.append({
            k: _jsonable(v) for k, v in zip(cols, values) if k not in EXPORT_EXCLUDED_COLUMNS
        })
    return out


def export_user_data(uid: int) -> dict[str, Any]:
    """Every row the site keeps for this account, minus credentials and tokens (see
    :data:`EXPORT_EXCLUDED_COLUMNS`). Sections that cannot be read are listed under ``unavailable``."""
    uid = int(uid)
    data: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "account": None,
        "tables": {},
        "unavailable": [],
    }
    from backend.db.users_sqlite import get_users_conn

    try:
        conn = get_users_conn()
        try:
            if _sqlite_has_table(conn, "users"):
                cols = _sqlite_columns(conn, "users")
                rows = conn.execute(f"SELECT {', '.join(cols)} FROM users WHERE id = ?", (uid,)).fetchall()
                found = _rows_to_dicts(cols, rows)
                data["account"] = found[0] if found else None
            org_id = (data["account"] or {}).get("org_id")
            if org_id and _sqlite_has_table(conn, "orgs"):
                # Membership only: the organisation's name, never its other members or billing ids.
                row = conn.execute("SELECT id, name FROM orgs WHERE id = ?", (int(org_id),)).fetchone()
                if row:
                    data["organisation"] = {"id": int(row[0]), "name": row[1],
                                            "your_role": (data["account"] or {}).get("role")}
            for spec in tables_for(STORE_USERS):
                if not spec.export or not _sqlite_has_table(conn, spec.table):
                    continue
                cols = _sqlite_columns(conn, spec.table)
                rows = conn.execute(
                    f"SELECT {', '.join(cols)} FROM {spec.table} WHERE {_where(spec, '?')}",
                    (_id_param(spec, uid),),
                ).fetchall()
                data["tables"][spec.table] = _rows_to_dicts(cols, rows)
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        _log.warning("event=user_export_failed store=users err=%s", type(exc).__name__)
        data["unavailable"].append(STORE_USERS)

    try:
        from backend.db.repositories.base_repo import db_conn

        with db_conn() as conn:
            for spec in tables_for(STORE_INVENTORY):
                if not spec.export or not _inv_has_table(conn, spec.table):
                    continue
                cols = _inventory_columns(conn, spec.table)
                if not cols:
                    continue
                rows = conn.execute(
                    f"SELECT {', '.join(cols)} FROM {spec.table} WHERE {_where(spec, '?')}",
                    (_id_param(spec, uid),),
                ).fetchall()
                data["tables"][spec.table] = _rows_to_dicts(cols, rows)
    except BaseException as exc:  # noqa: BLE001 - a missing DSN is a SystemExit
        if isinstance(exc, (KeyboardInterrupt, GeneratorExit)):
            raise
        _log.warning("event=user_export_failed store=inventory err=%s", type(exc).__name__)
        data["unavailable"].append(STORE_INVENTORY)

    if not _portal_is_inventory():
        try:
            from backend.db import dealer_portal_db as ddb

            conn = ddb.get_conn()
            try:
                if _sqlite_has_table(conn, "dealer_vehicles"):
                    cols = _sqlite_columns(conn, "dealer_vehicles")
                    rows = conn.execute(
                        f"SELECT {', '.join(cols)} FROM dealer_vehicles WHERE user_id = ?", (uid,)
                    ).fetchall()
                    data["tables"]["dealer_vehicles"] = _rows_to_dicts(cols, rows)
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001
            _log.warning("event=user_export_failed store=portal err=%s", type(exc).__name__)
            data["unavailable"].append(STORE_PORTAL)

    c = None
    try:
        c = _pg_connect()
        if c is not None:
            for spec in tables_for(STORE_POSTGRES):
                if not spec.export or not _pg_has_table(c.execute, spec.table):
                    continue
                cur = c.execute(
                    f"SELECT * FROM public.{spec.table} WHERE {_where(spec, '%s')}",
                    (_id_param(spec, uid),),
                )
                cols = [d[0] for d in (cur.description or [])]
                data["tables"][spec.table] = _rows_to_dicts(cols, cur.fetchall())
            if _pg_has_table(c.execute, "auth_phone_identities"):
                # The account's own phone sign-in number (never a number another account holds).
                cur = c.execute(
                    "SELECT phone_e164, country, verified_at, last_login_at, consent_at, "
                    "consent_text_version FROM public.auth_phone_identities WHERE user_id = %s",
                    (uid,),
                )
                cols = [d[0] for d in (cur.description or [])]
                rows = _rows_to_dicts(cols, cur.fetchall())
                if rows:
                    data["phone_sign_in"] = rows[0]
            c.rollback()
    except Exception as exc:  # noqa: BLE001
        _log.warning("event=user_export_failed store=postgres err=%s", type(exc).__name__)
        data["unavailable"].append(STORE_POSTGRES)
    finally:
        if c is not None:
            try:
                c.close()
            except Exception:
                pass
    return data
