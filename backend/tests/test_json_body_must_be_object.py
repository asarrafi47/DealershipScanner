"""JSON endpoints answer 400 (not 500) when the request body is valid JSON but not an object."""
from __future__ import annotations

from pathlib import Path

import pytest

CSRF = "json-object-body-test-csrf-token-32-chars"


@pytest.fixture
def client(monkeypatch, tmp_path: Path, app_factory):
    inv = str(tmp_path / "inventory.db")
    monkeypatch.setattr("backend.db.inventory_pg.is_inventory_postgres", lambda: False)
    from backend.db import inventory_db
    from backend.db.inventory_db import init_inventory_db
    from backend.db.users_db import init_users_db, save_user

    monkeypatch.setattr(inventory_db, "DB_PATH", inv)
    app = app_factory(INVENTORY_DB_PATH=inv, BILLING_STRIPE_ENABLED="0").app
    app.config["TESTING"] = True
    init_users_db()
    init_inventory_db()
    uid = save_user("jsonbody", "jsonbody@example.com", "longpassword123", role="general", org_id=None)
    c = app.test_client()
    with c.session_transaction() as sess:
        sess["user_id"] = int(uid)
        sess["username"] = "jsonbody"
        sess["mfa_ok"] = True
        sess["_csrf_token"] = CSRF
    return c


@pytest.mark.parametrize(
    "path",
    [
        "/api/auth/login",
        "/api/search/smart",
        "/api/profile/hidden-dealers",
        "/api/ai/chat",
        "/api/saved-searches",
    ],
)
@pytest.mark.parametrize("body", [[1, 2], "text", 7])
def test_non_object_json_body_is_a_400(client, path, body):
    rv = client.post(path, json=body, headers={"X-CSRF-Token": CSRF})
    assert rv.status_code == 400, (path, rv.status_code)
