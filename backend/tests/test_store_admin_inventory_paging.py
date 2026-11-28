"""Store admin inventory list: page and per_page query values are parsed and clamped."""
from __future__ import annotations

import pytest


@pytest.fixture
def seen():
    return []


@pytest.fixture
def client(monkeypatch, app_factory, seen):
    from backend.dealer.admin import inventory_queries as invq

    def fake_rows(profile, *, page, per_page, **kw):
        seen.append((page, per_page))
        return [], 0

    monkeypatch.setattr(invq, "list_inventory_rows", fake_rows)
    monkeypatch.setattr(invq, "export_inventory_rows", lambda profile, *, limit: seen.append(("limit", limit)) or [])
    app = app_factory().app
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
def test_bad_paging_values_do_not_error(client, seen, qs):
    rv = client.get(f"/admin/inventory?{qs}")
    assert rv.status_code == 200, rv.status_code
    page, per_page = seen[-1]
    assert 1 <= page <= 10_000 and 5 <= per_page <= 100


def test_export_limit_non_numeric_does_not_error(client, seen):
    rv = client.get("/admin/inventory/export.csv?limit=abc")
    assert rv.status_code == 200
    assert seen[-1] == ("limit", 5000)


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
