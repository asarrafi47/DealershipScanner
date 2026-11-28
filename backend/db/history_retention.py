"""Retention windows for search analytics and view and compare history.

Rows older than the window are deleted; nothing newer is ever touched, so the first run after a
deploy removes only rows already older than the documented window.

Owner settings (environment):

* ``SEARCH_EVENTS_RETENTION_DAYS`` -- search analytics (``search_events``). Default 180.
* ``USER_HISTORY_RETENTION_DAYS``  -- view and compare history (``car_view_history``,
  ``car_compare_history``, ``compare_sessions``). Default 365.

Each value is a whole number of days. ``0`` or ``off`` turns that purge off. A value below
:data:`MIN_RETENTION_DAYS` is raised to it, and anything that is not a number falls back to the
default, so a typo can never delete recent rows. A negative value also falls back to the default,
and a value above :data:`MAX_RETENTION_DAYS` (36500) is lowered to it. ``docs/DATA_RETENTION.md`` lists every window.

:func:`purge_expired_history` is run by the in-web maintenance runner
(``backend/maintenance.py``) at most once an hour, and can be run by hand:
``python -m backend.db.history_retention [--dry-run]``.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

_log = logging.getLogger(__name__)

MIN_RETENTION_DAYS = 30
MAX_RETENTION_DAYS = 36500  # 100 years: larger values would overflow the date arithmetic
DEFAULT_SEARCH_EVENTS_DAYS = 180
DEFAULT_USER_HISTORY_DAYS = 365
DEFAULT_BATCH = 1000

SEARCH_EVENTS_ENV = "SEARCH_EVENTS_RETENTION_DAYS"
USER_HISTORY_ENV = "USER_HISTORY_RETENTION_DAYS"

_OFF = {"0", "off", "no", "false", "disabled", "none"}


@dataclass(frozen=True)
class RetentionRule:
    table: str
    column: str
    env: str
    default_days: int


RULES: tuple[RetentionRule, ...] = (
    RetentionRule("search_events", "occurred_at", SEARCH_EVENTS_ENV, DEFAULT_SEARCH_EVENTS_DAYS),
    RetentionRule("car_view_history", "viewed_at", USER_HISTORY_ENV, DEFAULT_USER_HISTORY_DAYS),
    RetentionRule("car_compare_history", "compared_at", USER_HISTORY_ENV, DEFAULT_USER_HISTORY_DAYS),
    RetentionRule("compare_sessions", "compared_at", USER_HISTORY_ENV, DEFAULT_USER_HISTORY_DAYS),
)


def retention_days(env: str, default: int) -> int | None:
    """The window in days for ``env``, or None when the owner turned it off."""
    raw = (os.environ.get(env) or "").strip().lower()
    if not raw:
        return default
    if raw in _OFF:
        return None
    try:
        days = int(raw)
    except ValueError:
        _log.warning("event=retention_setting_invalid name=%s using_default=%s", env, default)
        return default
    if days == 0:
        return None
    if days < 0:
        _log.warning("event=retention_setting_invalid name=%s using_default=%s", env, default)
        return default
    return min(max(days, MIN_RETENTION_DAYS), MAX_RETENTION_DAYS)


def _cutoff(now: datetime, days: int) -> datetime:
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc) - timedelta(days=days)


def _sqlite_purge(conn: Any, rule: RetentionRule, cutoff: datetime, *, dry_run: bool, batch: int) -> int:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (rule.table,)
    ).fetchone()
    if row is None:
        return 0
    # datetime() normalises both stored spellings ('YYYY-MM-DD HH:MM:SS' and ISO with a 'T') and
    # returns NULL for anything unreadable, which is then kept rather than guessed at.
    cond = f"datetime({rule.column}) IS NOT NULL AND datetime({rule.column}) < datetime(?)"
    stamp = cutoff.strftime("%Y-%m-%d %H:%M:%S")
    if dry_run:
        return int(conn.execute(f"SELECT COUNT(*) FROM {rule.table} WHERE {cond}", (stamp,)).fetchone()[0])
    total = 0
    while True:
        cur = conn.execute(
            f"DELETE FROM {rule.table} WHERE id IN (SELECT id FROM {rule.table} WHERE {cond} LIMIT ?)",
            (stamp, batch),
        )
        conn.commit()
        n = max(int(cur.rowcount or 0), 0)
        total += n
        if n < batch:
            return total


def _pg_purge(conn: Any, rule: RetentionRule, cutoff: datetime, *, dry_run: bool, batch: int) -> int:
    row = conn.execute("SELECT to_regclass(%s)", (f"public.{rule.table}",)).fetchone()
    if row is None or row[0] is None:
        return 0
    if dry_run:
        n = conn.execute(
            f"SELECT COUNT(*) FROM public.{rule.table} WHERE {rule.column} < %s", (cutoff,)
        ).fetchone()[0]
        conn.rollback()
        return int(n)
    total = 0
    while True:
        cur = conn.execute(
            f"DELETE FROM public.{rule.table} WHERE id IN (SELECT id FROM public.{rule.table} "
            f"WHERE {rule.column} < %s LIMIT %s FOR UPDATE SKIP LOCKED)",
            (cutoff, batch),
        )
        conn.commit()
        n = max(int(cur.rowcount or 0), 0)
        total += n
        if n < batch:
            return total


def purge_expired_history(
    *, now: datetime | None = None, dry_run: bool = False, batch: int = DEFAULT_BATCH,
    users_conn: Any = None, pg_conn: Any = None, include_postgres: bool = True,
) -> dict[str, int]:
    """Delete (or with ``dry_run`` count) rows past their window. Returns ``{store.table: rows}``.

    Covers the users database and, when this process has Postgres, the V013 copies of the same
    tables. A table whose window is off is skipped.
    """
    if batch < 1:
        raise ValueError("batch must be at least 1")
    now = now or datetime.now(timezone.utc)
    windows = {r.table: retention_days(r.env, r.default_days) for r in RULES}
    out: dict[str, int] = {}

    own_users = users_conn is None
    if own_users:
        from backend.db.users_sqlite import get_users_conn

        users_conn = get_users_conn()
    try:
        for rule in RULES:
            days = windows[rule.table]
            if days is None:
                continue
            out[f"users.{rule.table}"] = _sqlite_purge(
                users_conn, rule, _cutoff(now, days), dry_run=dry_run, batch=batch
            )
    finally:
        if own_users:
            users_conn.close()

    if include_postgres:
        own_pg = pg_conn is None
        if own_pg:
            from backend.db.user_data_lifecycle import _pg_connect

            pg_conn = _pg_connect()
        if pg_conn is not None:
            try:
                for rule in RULES:
                    days = windows[rule.table]
                    if days is None:
                        continue
                    out[f"postgres.{rule.table}"] = _pg_purge(
                        pg_conn, rule, _cutoff(now, days), dry_run=dry_run, batch=batch
                    )
            except Exception:
                try:
                    pg_conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                if own_pg:
                    pg_conn.close()
    _log.info(
        "event=history_retention_purge dry_run=%s %s",
        "yes" if dry_run else "no",
        " ".join(f"{k}={v}" for k, v in out.items()),
    )
    return out


def main(argv: list[str] | None = None) -> int:
    import argparse
    import json

    ap = argparse.ArgumentParser(description="Delete search and history rows past their retention window.")
    ap.add_argument("--dry-run", action="store_true", help="count only, delete nothing")
    args = ap.parse_args(argv)
    print(json.dumps(purge_expired_history(dry_run=args.dry_run), sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
