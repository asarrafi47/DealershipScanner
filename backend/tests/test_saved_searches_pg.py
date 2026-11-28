"""Saved searches on a real Postgres (``pg`` tier): concurrent saves get their own ids
and the per-user cap holds under concurrency."""
from __future__ import annotations

import threading

import pytest

pytestmark = pytest.mark.pg


def _run_concurrently(n, fn):
    barrier = threading.Barrier(n)
    out, errs = [], []

    def worker(i):
        barrier.wait()
        try:
            out.append(fn(i))
        except Exception as exc:  # noqa: BLE001
            errs.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    return out, errs


def test_concurrent_saves_return_distinct_ids(pg_db):
    from backend.db.repositories.saved_searches_repo import create_saved_search, list_saved_searches

    ids, errs = _run_concurrently(6, lambda i: create_saved_search(7, {"n": i}))
    assert errs == []
    assert len(set(ids)) == 6
    stored = {s["id"]: s["filters"]["n"] for s in list_saved_searches(7)}
    assert set(stored) == set(ids)


def test_cap_holds_under_concurrent_saves(pg_db, monkeypatch):
    from backend.db.repositories import saved_searches_repo as repo

    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "3")
    ids, errs = _run_concurrently(8, lambda i: repo.create_saved_search(9, {"n": i}))
    assert len(ids) == 3
    assert len(errs) == 5 and all(isinstance(e, repo.SavedSearchLimitReached) for e in errs)
    assert len(repo.list_saved_searches(9)) == 3


def test_create_returns_the_inserted_row_id(pg_db):
    from backend.db.repositories.saved_searches_repo import create_saved_search, list_saved_searches

    a = create_saved_search(5, {"make": "Honda"})
    b = create_saved_search(5, {"make": "Toyota"})
    assert a != b
    assert {s["id"]: s["filters"] for s in list_saved_searches(5)} == {a: {"make": "Honda"}, b: {"make": "Toyota"}}


def test_cap_refuses_once_full_and_frees_up_after_delete(pg_db, monkeypatch):
    from backend.db.repositories import saved_searches_repo as repo

    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "3")
    ids = [repo.create_saved_search(6, {"n": i}) for i in range(3)]
    with pytest.raises(repo.SavedSearchLimitReached) as exc:
        repo.create_saved_search(6, {"n": 99})
    assert exc.value.limit == 3
    assert len(repo.list_saved_searches(6)) == 3
    repo.create_saved_search(1006, {"n": 1})  # the cap is per user
    assert repo.delete_saved_search(6, ids[0])
    repo.create_saved_search(6, {"n": 100})


def test_an_account_above_a_lowered_cap_still_lists_every_search(pg_db, monkeypatch):
    from backend.db.repositories import saved_searches_repo as repo

    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "4")
    for i in range(4):
        repo.create_saved_search(8, {"n": i})
    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "2")
    assert len(repo.list_saved_searches(8)) == 4
    with pytest.raises(repo.SavedSearchLimitReached):
        repo.create_saved_search(8, {"n": 9})
