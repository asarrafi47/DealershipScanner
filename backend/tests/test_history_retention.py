"""Retention windows for search analytics and view and compare history, and the web runner."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from backend.db import history_retention as hr

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)


def _db(tmp_path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(tmp_path / "users.db"))
    conn.executescript(
        """
        CREATE TABLE search_events (id INTEGER PRIMARY KEY AUTOINCREMENT, occurred_at TEXT NOT NULL,
            user_id INTEGER, source TEXT NOT NULL DEFAULT 'x');
        CREATE TABLE car_view_history (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            car_id INTEGER NOT NULL, viewed_at TEXT NOT NULL);
        CREATE TABLE car_compare_history (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            car_id INTEGER NOT NULL, compared_at TEXT NOT NULL);
        CREATE TABLE compare_sessions (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            car_ids TEXT NOT NULL, compared_at TEXT NOT NULL);
        """
    )
    return conn


def _at(days_ago: float, *, iso: bool = False) -> str:
    t = NOW - timedelta(days=days_ago)
    return t.strftime("%Y-%m-%dT%H:%M:%S+00:00") if iso else t.strftime("%Y-%m-%d %H:%M:%S")


def _seed(conn, table: str, col: str, ages: list[float], *, iso: bool = False) -> None:
    for i, age in enumerate(ages):
        if table == "search_events":
            conn.execute(f"INSERT INTO {table} ({col}, user_id) VALUES (?, ?)", (_at(age, iso=iso), 1))
        elif table == "compare_sessions":
            conn.execute(f"INSERT INTO {table} (user_id, car_ids, {col}) VALUES (1, '1,2', ?)", (_at(age, iso=iso),))
        else:
            conn.execute(f"INSERT INTO {table} (user_id, car_id, {col}) VALUES (1, ?, ?)", (i, _at(age, iso=iso)))
    conn.commit()


def _count(conn, table: str) -> int:
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv(hr.SEARCH_EVENTS_ENV, raising=False)
    monkeypatch.delenv(hr.USER_HISTORY_ENV, raising=False)


def test_defaults_are_documented_values():
    assert hr.retention_days(hr.SEARCH_EVENTS_ENV, hr.DEFAULT_SEARCH_EVENTS_DAYS) == 180
    assert hr.retention_days(hr.USER_HISTORY_ENV, hr.DEFAULT_USER_HISTORY_DAYS) == 365


@pytest.mark.parametrize("raw,expected", [
    ("90", 90), ("off", None), ("0", None), ("-5", 180), ("7", hr.MIN_RETENTION_DAYS),
    ("99999999", hr.MAX_RETENTION_DAYS), ("36500", 36500),
    ("1", hr.MIN_RETENTION_DAYS), ("not-a-number", 180), (" 400 ", 400), ("", 180),
])
def test_owner_setting_is_parsed_safely(monkeypatch, raw, expected):
    monkeypatch.setenv(hr.SEARCH_EVENTS_ENV, raw)
    assert hr.retention_days(hr.SEARCH_EVENTS_ENV, 180) == expected


def test_only_rows_older_than_the_window_are_deleted(tmp_path):
    conn = _db(tmp_path)
    _seed(conn, "search_events", "occurred_at", [1, 179, 181, 400])
    _seed(conn, "car_view_history", "viewed_at", [1, 364, 366])
    _seed(conn, "car_compare_history", "compared_at", [10, 500], iso=True)
    _seed(conn, "compare_sessions", "compared_at", [10, 366])
    out = hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False)
    assert out == {"users.search_events": 2, "users.car_view_history": 1,
                   "users.car_compare_history": 1, "users.compare_sessions": 1}
    assert _count(conn, "search_events") == 2
    assert _count(conn, "car_view_history") == 2
    assert _count(conn, "car_compare_history") == 1
    assert _count(conn, "compare_sessions") == 1


def test_first_run_never_deletes_inside_the_window(tmp_path):
    """Whatever the data, a run deletes nothing younger than the configured window."""
    conn = _db(tmp_path)
    _seed(conn, "search_events", "occurred_at", [0, 30, 100, 179.9])
    _seed(conn, "car_view_history", "viewed_at", [0, 200, 364.9])
    assert hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False)["users.search_events"] == 0
    assert _count(conn, "search_events") == 4 and _count(conn, "car_view_history") == 3


def test_a_tiny_setting_is_raised_to_the_minimum(tmp_path, monkeypatch):
    monkeypatch.setenv(hr.SEARCH_EVENTS_ENV, "1")
    conn = _db(tmp_path)
    _seed(conn, "search_events", "occurred_at", [2, 29, 31])
    hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False)
    assert _count(conn, "search_events") == 2


def test_a_huge_setting_runs_without_overflow(tmp_path, monkeypatch):
    monkeypatch.setenv(hr.SEARCH_EVENTS_ENV, "99999999")
    conn = _db(tmp_path)
    _seed(conn, "search_events", "occurred_at", [400])
    assert hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False)["users.search_events"] == 0
    assert _count(conn, "search_events") == 1


def test_off_skips_the_table(tmp_path, monkeypatch):
    monkeypatch.setenv(hr.USER_HISTORY_ENV, "off")
    conn = _db(tmp_path)
    _seed(conn, "car_view_history", "viewed_at", [1000])
    out = hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False)
    assert "users.car_view_history" not in out and _count(conn, "car_view_history") == 1


def test_unreadable_timestamps_are_kept(tmp_path):
    conn = _db(tmp_path)
    conn.execute("INSERT INTO search_events (occurred_at, user_id) VALUES ('', 1), ('garbage', 1)")
    conn.commit()
    hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False)
    assert _count(conn, "search_events") == 2


def test_batches_and_dry_run(tmp_path):
    conn = _db(tmp_path)
    _seed(conn, "search_events", "occurred_at", [400] * 7)
    assert hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False, dry_run=True)[
        "users.search_events"] == 7
    assert _count(conn, "search_events") == 7
    assert hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False, batch=3)[
        "users.search_events"] == 7
    assert _count(conn, "search_events") == 0


def test_missing_tables_are_skipped(tmp_path):
    conn = sqlite3.connect(str(tmp_path / "empty.db"))
    assert hr.purge_expired_history(now=NOW, users_conn=conn, include_postgres=False) == {
        "users.search_events": 0, "users.car_view_history": 0,
        "users.car_compare_history": 0, "users.compare_sessions": 0,
    }


def test_retention_doc_states_the_defaults():
    from pathlib import Path

    doc = (Path(__file__).resolve().parents[2] / "docs" / "DATA_RETENTION.md").read_text()
    for needle in (hr.SEARCH_EVENTS_ENV, hr.USER_HISTORY_ENV, "180", "365", str(hr.MIN_RETENTION_DAYS),
                   "WEB_MAINTENANCE_ENABLED"):
        assert needle in doc, needle


# ---------------------------------------------------------------- the in-web runner


def test_runner_is_off_under_pytest_unless_asked(monkeypatch):
    from backend import maintenance

    monkeypatch.delenv(maintenance.ENABLED_ENV, raising=False)
    assert maintenance.enabled() is False
    monkeypatch.setenv(maintenance.ENABLED_ENV, "1")
    assert maintenance.enabled() is True
    monkeypatch.setenv(maintenance.ENABLED_ENV, "0")
    assert maintenance.enabled() is False


def test_runner_starts_at_most_once_per_interval(monkeypatch):
    from backend import maintenance

    maintenance.reset_for_tests()
    monkeypatch.setenv(maintenance.ENABLED_ENV, "1")
    monkeypatch.setenv(maintenance.INTERVAL_ENV, "60")
    started = []

    class FakeThread:
        def __init__(self, target, name, daemon):
            self.target = target
            started.append(name)

        def start(self):
            pass

    monkeypatch.setattr(maintenance.threading, "Thread", FakeThread)
    assert maintenance.maybe_start(now=0.0) is False  # first call schedules the first run
    assert maintenance.maybe_start(now=maintenance.FIRST_RUN_DELAY_S - 1) is False
    assert maintenance.maybe_start(now=maintenance.FIRST_RUN_DELAY_S) is True
    assert maintenance.maybe_start(now=maintenance.FIRST_RUN_DELAY_S + 10) is False  # still running
    maintenance.reset_for_tests()
    assert started == ["web-maintenance"]


def test_interval_has_a_floor(monkeypatch):
    from backend import maintenance

    monkeypatch.setenv(maintenance.INTERVAL_ENV, "1")
    assert maintenance.interval_seconds() == maintenance.MIN_INTERVAL_MIN * 60
    monkeypatch.setenv(maintenance.INTERVAL_ENV, "junk")
    assert maintenance.interval_seconds() == maintenance.DEFAULT_INTERVAL_MIN * 60


def test_run_once_without_postgres_runs_history_only_and_never_raises(monkeypatch):
    from backend import maintenance

    monkeypatch.setattr("backend.db.user_data_lifecycle._pg_connect", lambda: None)
    calls = []
    monkeypatch.setattr(maintenance, "_purge_history", lambda: calls.append("history"))
    monkeypatch.setattr(maintenance, "_purge_phone", lambda: calls.append("phone"))
    assert maintenance.run_once() == {"history": "ok"}
    assert calls == ["history"]

    def boom():
        raise RuntimeError("disk full")

    monkeypatch.setattr(maintenance, "_purge_history", boom)
    assert maintenance.run_once() == {"history": "RuntimeError"}


def test_run_once_skips_when_another_worker_holds_the_lock(monkeypatch):
    from backend import maintenance

    class Cur:
        def __init__(self, val):
            self.val = val

        def fetchone(self):
            return (self.val,)

    class Conn:
        autocommit = False
        closed = False

        def execute(self, sql, params=None):
            return Cur(False)

        def close(self):
            Conn.closed = True

    monkeypatch.setattr("backend.db.user_data_lifecycle._pg_connect", lambda: Conn())
    monkeypatch.setattr(maintenance, "_purge_history", lambda: pytest.fail("must not run"))
    assert maintenance.run_once() == {"lock": "skipped"}
    assert Conn.closed


def test_run_once_with_postgres_runs_every_task(monkeypatch):
    from backend import maintenance

    class Cur:
        def fetchone(self):
            return (True,)

    executed = []

    class Conn:
        autocommit = False

        def execute(self, sql, params=None):
            executed.append(sql)
            return Cur()

        def close(self):
            pass

    monkeypatch.setattr("backend.db.user_data_lifecycle._pg_connect", lambda: Conn())
    calls = []
    for name in ("_purge_history", "_purge_phone", "_purge_chat_usage"):
        monkeypatch.setattr(maintenance, name, (lambda n: (lambda: calls.append(n)))(name))
    assert maintenance.run_once() == {"phone": "ok", "chat_usage": "ok", "history": "ok"}
    assert sorted(calls) == ["_purge_chat_usage", "_purge_history", "_purge_phone"]
    assert any("pg_advisory_unlock" in s for s in executed)


def test_the_hook_is_registered_and_harmless(app_factory):
    main = app_factory()
    names = [f.__name__ for f in main.app.before_request_funcs[None]]
    assert "_web_maintenance_tick" in names
    assert main.app.test_client().get("/health").status_code == 200
