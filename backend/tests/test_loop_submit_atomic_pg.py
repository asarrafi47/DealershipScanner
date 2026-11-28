"""Loop store cloud writes on a real Postgres (``pg`` tier): the same cases as the MemStore tests."""
from __future__ import annotations

import pytest

from backend.scanner.loop import store as ls
from backend.tests import loop_submit_cases as cases

pytestmark = pytest.mark.pg


@pytest.fixture()
def store(pg_db):
    return ls.PgStore(connect=pg_db.connect)


def test_concurrent_new_request_is_written_once(monkeypatch, store):
    cases.case_concurrent_new_request_is_written_once(monkeypatch, store)


def test_unprocessed_limit_holds_under_concurrency(monkeypatch, store):
    cases.case_unprocessed_limit_holds_under_concurrency(monkeypatch, store)


def test_cloud_quota_leaves_railway_headroom(monkeypatch, store):
    cases.case_cloud_quota_leaves_railway_headroom(monkeypatch, store)


def test_cloud_file_count_cap(monkeypatch, store):
    cases.case_cloud_file_count_cap(monkeypatch, store)
