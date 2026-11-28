"""Saved searches (FEATURE_SAVED_SEARCHES) — persisted listings filter sets.

Mirrors saved_cars_repo.py: a thin CRUD layer over the inventory DB connection
(SQLite in tests, Postgres in prod via backend.db.inventory_compat). No
notification/alerting cron reads last_notified_at yet (see migrations/
V018__saved_searches.sql) — this module only supports create/list/delete.
"""
import json
import os

from backend.db.repositories.base_repo import db_conn

# Filters are stored as opaque JSON (whatever query params the listings page
# had at save time) but bounded so one saved search can't bloat the table.
_MAX_FILTERS_JSON_LEN = 4000

# Per-user count cap (``SAVED_SEARCHES_MAX_PER_USER``, default 50; values below 1 fall
# back to the default). The list is bounded well above it (``max(cap, 500)``), so an account
# that saved more before the cap existed still sees every one of them.
_DEFAULT_MAX_PER_USER = 50
_LIST_BOUND_FLOOR = 500


class SavedSearchLimitReached(Exception):
    """The user already holds the maximum number of saved searches."""

    def __init__(self, limit: int):
        super().__init__(f"saved search limit of {limit} reached")
        self.limit = limit


def max_saved_searches_per_user() -> int:
    raw = (os.environ.get("SAVED_SEARCHES_MAX_PER_USER") or "").strip()
    try:
        v = int(raw) if raw else _DEFAULT_MAX_PER_USER
    except ValueError:
        return _DEFAULT_MAX_PER_USER
    return v if v >= 1 else _DEFAULT_MAX_PER_USER


def _is_postgres(conn) -> bool:
    return getattr(conn, "_backend", "sqlite") == "postgres"


def create_saved_search(user_id: int, filters: dict) -> int:
    """Store a saved search; returns its new id.

    Raises ValueError when the filters are too large and SavedSearchLimitReached when the
    user is at the cap. The count and the insert run in one transaction; on Postgres a
    per-user transaction lock serializes concurrent saves by the same user, and the id
    comes from ``RETURNING`` (never from a "newest row" guess).
    """
    filters_json = json.dumps(filters or {}, separators=(",", ":"))
    if len(filters_json) > _MAX_FILTERS_JSON_LEN:
        raise ValueError("filters payload too large")
    uid = int(user_id)
    limit = max_saved_searches_per_user()
    with db_conn() as conn:
        if _is_postgres(conn):
            conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext('saved_searches'), ?)", (uid,)
            ).fetchone()
        row = conn.execute(
            "INSERT INTO saved_searches (user_id, filters_json) "
            "SELECT ?, ? WHERE (SELECT COUNT(*) FROM saved_searches WHERE user_id = ?) < ? "
            "RETURNING id",
            (uid, filters_json, uid, limit),
        ).fetchone()
        conn.commit()
    if row is None:
        raise SavedSearchLimitReached(limit)
    return int(row["id"] if isinstance(row, dict) else row[0])


def list_saved_searches(user_id: int) -> list[dict]:
    with db_conn() as conn:
        rows = conn.execute(
            "SELECT id, filters_json, created_at, last_notified_at "
            "FROM saved_searches WHERE user_id = ? ORDER BY created_at DESC, id DESC LIMIT ?",
            (int(user_id), max(max_saved_searches_per_user(), _LIST_BOUND_FLOOR)),
        ).fetchall()
    out: list[dict] = []
    for r in rows:
        if isinstance(r, dict):
            rid, filters_json, created_at, last_notified_at = (
                r["id"], r["filters_json"], r["created_at"], r["last_notified_at"]
            )
        else:
            rid, filters_json, created_at, last_notified_at = r
        try:
            filters = json.loads(filters_json) if filters_json else {}
        except (TypeError, ValueError):
            filters = {}
        out.append(
            {
                "id": int(rid),
                "filters": filters,
                "created_at": created_at,
                "last_notified_at": last_notified_at,
            }
        )
    return out


def delete_saved_search(user_id: int, search_id: int) -> bool:
    """Delete a saved search owned by ``user_id``. Returns True if a row was removed."""
    with db_conn() as conn:
        cur = conn.execute(
            "DELETE FROM saved_searches WHERE id = ? AND user_id = ?",
            (int(search_id), int(user_id)),
        )
        conn.commit()
        deleted = getattr(cur, "rowcount", None)
    if deleted is not None:
        return deleted > 0
    # Backends whose cursor doesn't report rowcount reliably: re-check existence.
    return not _saved_search_exists(user_id, search_id)


def _saved_search_exists(user_id: int, search_id: int) -> bool:
    with db_conn() as conn:
        row = conn.execute(
            "SELECT 1 FROM saved_searches WHERE id = ? AND user_id = ? LIMIT 1",
            (int(search_id), int(user_id)),
        ).fetchone()
    return row is not None
