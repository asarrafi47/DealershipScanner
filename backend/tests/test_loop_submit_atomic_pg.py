"""Loop store cloud writes on a real Postgres (``pg`` tier): the same cases as the MemStore tests."""
from __future__ import annotations

import pytest

from backend.scanner.loop import store as ls
from backend.tests import loop_submit_cases as cases

pytestmark = pytest.mark.pg


@pytest.fixture()
def store(pg_db):
    return ls.PgStore(connect=pg_db.connect)


@pytest.fixture()
def age(pg_db):
    def _age(path, days):
        with pg_db.connect() as c:
            c.execute("UPDATE public.loop_files SET updated_at = updated_at - make_interval(days => %s) "
                      "WHERE path = %s", (days, path))
    return _age


def test_concurrent_new_request_is_written_once(monkeypatch, store):
    cases.case_concurrent_new_request_is_written_once(monkeypatch, store)


def test_unprocessed_limit_holds_under_concurrency(monkeypatch, store):
    cases.case_unprocessed_limit_holds_under_concurrency(monkeypatch, store)


def test_cloud_quota_leaves_railway_headroom(monkeypatch, store):
    cases.case_cloud_quota_leaves_railway_headroom(monkeypatch, store)


def test_cloud_file_count_cap(monkeypatch, store):
    cases.case_cloud_file_count_cap(monkeypatch, store)


def test_processed_requests_leave_the_cloud_quota(monkeypatch, store):
    cases.case_processed_requests_leave_the_cloud_quota(monkeypatch, store)


def test_cloud_files_past_the_window_leave_the_quota(monkeypatch, store, age):
    cases.case_cloud_files_past_the_window_leave_the_quota(monkeypatch, store, age)


def test_cloud_edit_of_a_railway_note_counts_only_inside_the_window(monkeypatch, store, age):
    cases.case_cloud_edit_of_a_railway_note_counts_only_inside_the_window(monkeypatch, store, age)
