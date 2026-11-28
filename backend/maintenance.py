"""Periodic data-retention work run from the web process.

The purges below also have owner-scheduled entry points (``backend/scripts/auth_phone_nightly.py``,
``backend/scripts/chat_budget_nightly.py``, ``python -m backend.db.history_retention``). This runner
is the fallback that keeps the documented retention windows true when no cron is scheduled:

* phone sign-in rows (``backend/auth/phone/retention.py``: 7 days, 30 days, 24 hours),
* chat usage counters (``chat_usage_repo.RETENTION_DAYS``),
* search analytics and view and compare history (``backend/db/history_retention.py``).

How it runs: a ``before_request`` hook checks a clock (no I/O). When a run is due -- the first one
:data:`FIRST_RUN_DELAY_S` after the process starts, then every ``WEB_MAINTENANCE_INTERVAL_MINUTES``
(default 60, at least 15) -- it starts one daemon thread, at most one at a time per process. With
Postgres, the thread takes a session advisory lock first, so only one worker of the fleet does the
work in each round; the others skip. Every task is wrapped: an error is logged by class name only
and never reaches a request.

Owner switch: ``WEB_MAINTENANCE_ENABLED=0`` turns the runner off (for example once the nightly crons
are scheduled). It is off under pytest unless a test sets ``WEB_MAINTENANCE_ENABLED=1``.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
from typing import Any, Callable

_log = logging.getLogger(__name__)

ENABLED_ENV = "WEB_MAINTENANCE_ENABLED"
INTERVAL_ENV = "WEB_MAINTENANCE_INTERVAL_MINUTES"
DEFAULT_INTERVAL_MIN = 60
MIN_INTERVAL_MIN = 15
FIRST_RUN_DELAY_S = 300.0
# pg_try_advisory_lock key: any fixed 64-bit number; this one spells "dsmaint".
ADVISORY_LOCK_KEY = 0x64736D61696E74

_state_lock = threading.Lock()
_next_due: float | None = None
_running = False


def enabled() -> bool:
    raw = (os.environ.get(ENABLED_ENV) or "").strip().lower()
    if raw in ("0", "off", "no", "false"):
        return False
    if raw in ("1", "on", "yes", "true"):
        return True
    return "pytest" not in sys.modules


def interval_seconds() -> float:
    raw = (os.environ.get(INTERVAL_ENV) or "").strip()
    try:
        minutes = int(raw) if raw else DEFAULT_INTERVAL_MIN
    except ValueError:
        minutes = DEFAULT_INTERVAL_MIN
    return float(max(minutes, MIN_INTERVAL_MIN) * 60)


def _monotonic() -> float:
    return time.monotonic()


def reset_for_tests() -> None:
    global _next_due, _running
    with _state_lock:
        _next_due = None
        _running = False


# ---------------------------------------------------------------- tasks


def _purge_phone() -> Any:
    from backend.auth.phone import retention

    return retention.purge()


def _purge_chat_usage() -> Any:
    from datetime import datetime, timezone

    from backend.db.repositories import chat_usage_repo

    return chat_usage_repo.delete_older_than(now=datetime.now(timezone.utc))


def _purge_history() -> Any:
    from backend.db.history_retention import purge_expired_history

    return purge_expired_history()


def _tasks(have_pg: bool) -> list[tuple[str, Callable[[], Any]]]:
    tasks: list[tuple[str, Callable[[], Any]]] = [("history", _purge_history)]
    if have_pg:
        tasks.insert(0, ("chat_usage", _purge_chat_usage))
        tasks.insert(0, ("phone", _purge_phone))
    return tasks


def _try_lock() -> tuple[bool, Any]:
    """(go ahead, lock connection or None). No Postgres: go ahead with no lock."""
    from backend.db.user_data_lifecycle import _pg_connect

    conn = _pg_connect()
    if conn is None:
        return True, None
    conn.autocommit = True
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_KEY,)).fetchone()
    if not (row and row[0]):
        conn.close()
        return False, None
    return True, conn


def run_once() -> dict[str, str]:
    """Run every task now (the thread body). Returns ``{task: 'ok' | 'skipped' | error class}``."""
    out: dict[str, str] = {}
    try:
        go, lock_conn = _try_lock()
    except BaseException as exc:  # noqa: BLE001 - never leave the thread with an exception
        if isinstance(exc, (KeyboardInterrupt, GeneratorExit)):
            raise
        _log.warning("event=web_maintenance_lock_failed err=%s", type(exc).__name__)
        return {"lock": type(exc).__name__}
    if not go:
        return {"lock": "skipped"}
    try:
        for name, fn in _tasks(lock_conn is not None):
            try:
                fn()
                out[name] = "ok"
            except BaseException as exc:  # noqa: BLE001
                if isinstance(exc, (KeyboardInterrupt, GeneratorExit)):
                    raise
                out[name] = type(exc).__name__
                _log.warning("event=web_maintenance_task_failed task=%s err=%s", name, type(exc).__name__)
    finally:
        if lock_conn is not None:
            try:
                lock_conn.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
            except Exception:
                pass
            try:
                lock_conn.close()
            except Exception:
                pass
    _log.info("event=web_maintenance_done %s", " ".join(f"{k}={v}" for k, v in out.items()))
    return out


def _thread_body() -> None:
    global _running
    try:
        run_once()
    except BaseException as exc:  # noqa: BLE001
        _log.warning("event=web_maintenance_failed err=%s", type(exc).__name__)
    finally:
        with _state_lock:
            _running = False


def maybe_start(now: float | None = None) -> bool:
    """Start a run when one is due and none is running. Returns True when a thread was started."""
    global _next_due, _running
    if not enabled():
        return False
    t = _monotonic() if now is None else now
    with _state_lock:
        if _next_due is None:
            _next_due = t + FIRST_RUN_DELAY_S
            return False
        if _running or t < _next_due:
            return False
        _next_due = t + interval_seconds()
        _running = True
    try:
        threading.Thread(target=_thread_body, name="web-maintenance", daemon=True).start()
    except Exception as exc:  # noqa: BLE001
        with _state_lock:
            _running = False
        _log.warning("event=web_maintenance_start_failed err=%s", type(exc).__name__)
        return False
    return True


def _web_maintenance_tick() -> None:
    try:
        maybe_start()
    except Exception:  # noqa: BLE001 - never block a request
        pass
    return None


def register_maintenance(app: Any) -> None:
    app.before_request(_web_maintenance_tick)
