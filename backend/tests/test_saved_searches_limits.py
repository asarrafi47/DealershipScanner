"""Saved searches: per-user count cap, bounded list, and the id the create call returns."""
from __future__ import annotations

from pathlib import Path

import pytest

CSRF = "saved-search-limits-test-csrf-token-32ch"


@pytest.fixture
def env(monkeypatch, tmp_path: Path, app_factory):
    inv = str(tmp_path / "inventory.db")
    monkeypatch.setattr("backend.db.inventory_pg.is_inventory_postgres", lambda: False)
    from backend.db import inventory_db
    from backend.db.inventory_db import init_inventory_db
    from backend.db.users_db import init_users_db, save_user

    monkeypatch.setattr(inventory_db, "DB_PATH", inv)
    app = app_factory(INVENTORY_DB_PATH=inv, BILLING_STRIPE_ENABLED="0").app
    init_users_db()
    init_inventory_db()
    app.config["TESTING"] = True
    uid = save_user("ssuser", "ss@example.com", "longpassword123", role="general", org_id=None)
    return {"app": app, "uid": int(uid)}


def _client(env):
    client = env["app"].test_client()
    with client.session_transaction() as sess:
        sess["user_id"] = env["uid"]
        sess["username"] = "ssuser"
        sess["mfa_ok"] = True
        sess["_csrf_token"] = CSRF
    return client


def _post(client, body):
    return client.post("/api/saved-searches", json=body, headers={"X-CSRF-Token": CSRF})


def test_create_returns_the_inserted_row_id(env):
    from backend.db.repositories.saved_searches_repo import create_saved_search, list_saved_searches

    a = create_saved_search(env["uid"], {"make": "Honda"})
    b = create_saved_search(env["uid"], {"make": "Toyota"})
    assert a != b
    by_id = {s["id"]: s["filters"] for s in list_saved_searches(env["uid"])}
    assert by_id == {a: {"make": "Honda"}, b: {"make": "Toyota"}}


def test_cap_refuses_once_full_and_frees_up_after_delete(env, monkeypatch):
    from backend.db.repositories import saved_searches_repo as repo

    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "3")
    ids = [repo.create_saved_search(env["uid"], {"n": i}) for i in range(3)]
    with pytest.raises(repo.SavedSearchLimitReached) as exc:
        repo.create_saved_search(env["uid"], {"n": 99})
    assert exc.value.limit == 3
    assert len(repo.list_saved_searches(env["uid"])) == 3
    # the cap is per user
    repo.create_saved_search(env["uid"] + 1000, {"n": 1})
    assert repo.delete_saved_search(env["uid"], ids[0])
    repo.create_saved_search(env["uid"], {"n": 100})


def test_default_cap_is_fifty(monkeypatch):
    from backend.db.repositories import saved_searches_repo as repo

    monkeypatch.delenv("SAVED_SEARCHES_MAX_PER_USER", raising=False)
    assert repo.max_saved_searches_per_user() == 50
    for bad in ("0", "-1", "abc"):
        monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", bad)
        assert repo.max_saved_searches_per_user() == 50
    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "200")
    assert repo.max_saved_searches_per_user() == 200


def test_route_answers_409_with_a_message_when_full(env, monkeypatch):
    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "2")
    client = _client(env)
    for i in range(2):
        rv = _post(client, {"filters": {"make": f"M{i}"}})
        assert rv.status_code == 200, rv.get_json()
    rv = _post(client, {"filters": {"make": "M9"}})
    assert rv.status_code == 409
    body = rv.get_json()
    assert body["error"] == "limit_reached" and body["limit"] == 2
    assert "Delete one" in body["message"]
    rv = client.get("/api/saved-searches")
    assert rv.status_code == 200 and len(rv.get_json()["searches"]) == 2


def test_route_rejects_a_non_object_body(env):
    client = _client(env)
    rv = _post(client, [1, 2])
    assert rv.status_code == 400
