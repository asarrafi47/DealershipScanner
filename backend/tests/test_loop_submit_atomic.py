"""Loop store cloud writes on MemStore: new-file-only, the unprocessed-request limit and the quotas are atomic."""
from __future__ import annotations

import pytest

from backend.scanner.loop import store as ls
from backend.tests import loop_submit_cases as cases


@pytest.fixture()
def store():
    return ls.MemStore()


@pytest.fixture()
def age(store):
    def _age(path, days):
        store.written_at[path] -= days * 86400
    return _age


def test_concurrent_new_request_is_written_once(monkeypatch, store):
    cases.case_concurrent_new_request_is_written_once(monkeypatch, store)


def test_unprocessed_limit_holds_under_concurrency(monkeypatch, store):
    cases.case_unprocessed_limit_holds_under_concurrency(monkeypatch, store)


def test_cloud_quota_leaves_railway_headroom(monkeypatch, store):
    cases.case_cloud_quota_leaves_railway_headroom(monkeypatch, store)


def test_cloud_file_count_cap(monkeypatch, store):
    cases.case_cloud_file_count_cap(monkeypatch, store)


def test_cloud_quota_defaults(monkeypatch):
    monkeypatch.delenv("LOOP_CLOUD_MAX_TOTAL_BYTES", raising=False)
    monkeypatch.delenv("LOOP_CLOUD_MAX_FILES_PER_ROOT", raising=False)
    monkeypatch.delenv("LOOP_CLOUD_QUOTA_WINDOW_DAYS", raising=False)
    assert ls.cloud_quota_window_days() == 30
    assert ls.cloud_max_total_bytes() == 32 * 1024 * 1024
    assert ls.cloud_max_files_per_root() == 2000
    monkeypatch.setenv("LOOP_CLOUD_MAX_TOTAL_BYTES", "1000")
    monkeypatch.setenv("LOOP_CLOUD_MAX_FILES_PER_ROOT", "junk")
    assert ls.cloud_max_total_bytes() == 1000
    assert ls.cloud_max_files_per_root() == 2000


def test_processed_requests_leave_the_cloud_quota(monkeypatch, store):
    cases.case_processed_requests_leave_the_cloud_quota(monkeypatch, store)


def test_cloud_files_past_the_window_leave_the_quota(monkeypatch, store, age):
    cases.case_cloud_files_past_the_window_leave_the_quota(monkeypatch, store, age)


def test_cloud_edit_of_a_railway_note_counts_only_inside_the_window(monkeypatch, store, age):
    cases.case_cloud_edit_of_a_railway_note_counts_only_inside_the_window(monkeypatch, store, age)
