"""Store admin inventory list: page and per_page query values are parsed and clamped."""
from __future__ import annotations

import pytest


@pytest.fixture
def client(monkeypatch, tmp_path, app_factory):
    inv = str(tmp_path / "inventory.db")
    monkeypatch.setattr("backend.db.inventory_pg.is_inventory_postgres", lambda: False)
    from backend.db import inventory_db
    from backend.db.inventory_db import init_inventory_db

    monkeypatch.setattr(inventory_db, "DB_PATH", inv)
    app = app_factory(INVENTORY_DB_PATH=inv).app
    init_inventory_db()
    profile = {"id": 1, "role": "admin", "username": "admin", "email": "a@example.com", "is_active": True}
    monkeypatch.setattr("backend.dealer.admin.routes._session_profile", lambda: dict(profile))
    c = app.test_client()
    with c.session_transaction() as sess:
        sess["user_id"] = 1
        sess["mfa_ok"] = True
    return c


@pytest.mark.parametrize(
    "qs",
    ["per_page=0", "per_page=-3", "per_page=abc", "page=abc", "page=-1", "page=0", "per_page=1e9", "page=99999999"],
)
def test_bad_paging_values_do_not_error(client, qs):
    rv = client.get(f"/admin/inventory?{qs}")
    assert rv.status_code == 200, rv.status_code


def test_export_limit_non_numeric_does_not_error(client):
    rv = client.get("/admin/inventory/export.csv?limit=abc")
    assert rv.status_code == 200


def test_clamp_helpers():
    from backend.dealer.admin import inventory_queries as q

    assert q.clamp_per_page(None) == 40
    assert q.clamp_per_page("0") == 5
    assert q.clamp_per_page("500") == 100
    assert q.clamp_per_page("x") == 40
    assert q.clamp_page("") == 1
    assert q.clamp_page("-4") == 1
    assert q.clamp_page("7") == 7
    assert q.clamp_page(str(10**12)) == q.PAGE_MAX


def test_list_inventory_rows_closes_connection_on_error(monkeypatch):
    from backend.dealer.admin import inventory_queries as q

    closed = []

    class _Conn:
        row_factory = None

        def cursor(self):
            raise RuntimeError("boom")

        def close(self):
            closed.append(True)

    monkeypatch.setattr(q, "get_conn", lambda: _Conn())
    with pytest.raises(RuntimeError):
        q.list_inventory_rows({"role": "admin"}, page=1, per_page=40)
    assert closed == [True]
