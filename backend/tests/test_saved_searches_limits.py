"""Saved searches (offline): the cap setting and the API answers. The repository itself (cap in the
same statement as the insert, RETURNING id, bounded list) is covered on Postgres in
``test_saved_searches_pg.py``."""
from __future__ import annotations

import pytest

CSRF = "saved-search-limits-test-csrf-token-32ch"


@pytest.fixture
def env(app_factory):
    from backend.db.users_db import init_users_db, save_user

    app = app_factory(BILLING_STRIPE_ENABLED="0").app
    init_users_db()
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
    from backend.db.repositories.saved_searches_repo import SavedSearchLimitReached
    from backend.routes import listings_api

    def full(uid, filters):
        raise SavedSearchLimitReached(2)

    monkeypatch.setattr(listings_api, "create_saved_search", full)
    rv = _post(_client(env), {"filters": {"make": "M9"}})
    assert rv.status_code == 409
    body = rv.get_json()
    assert body["error"] == "limit_reached" and body["limit"] == 2
    assert "Delete one" in body["message"]


def test_route_returns_the_repository_id(env, monkeypatch):
    from backend.routes import listings_api

    monkeypatch.setattr(listings_api, "create_saved_search", lambda uid, filters: 1234)
    rv = _post(_client(env), {"filters": {"make": "Honda"}})
    assert rv.status_code == 200 and rv.get_json()["id"] == 1234


def test_route_rejects_a_non_object_body(env):
    rv = _post(_client(env), [1, 2])
    assert rv.status_code == 400
