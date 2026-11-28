"""Owner admin protection, the review flag on public routes, and the URL scheme allowlist
on the store-admin inventory page."""

from __future__ import annotations

import re

import pytest

from backend.db.users_db import (
    admin_reset_user_password,
    admin_update_user,
    authenticate_app_user,
    get_user_admin_record,
    init_users_db,
    owner_admin_protection_error,
    save_user,
    set_user_is_active,
    sync_env_admin_user_row,
)
from backend.utils.roles import ROLE_ADMIN, ROLE_GENERAL

PW = "long-enough-password"
OWNER = "owner@example.com"


# ---------------------------------------------------------------- owner admin protection (store level)


@pytest.fixture()
def users_db(app_factory):
    app_factory(APP_ADMIN_EMAILS=OWNER)  # tmp users store under the shared test env
    init_users_db()
    owner = save_user("owner", OWNER, PW, role=ROLE_ADMIN)
    sync_env_admin_user_row(owner)
    second = save_user("second", "second@example.com", PW, role=ROLE_ADMIN)
    member = save_user("member", "member@example.com", PW, role=ROLE_GENERAL)
    return {"owner": owner, "second": second, "member": member}


def test_second_admin_cannot_reset_owner_password(users_db):
    err = admin_reset_user_password(users_db["owner"], "another-long-password", actor_user_id=users_db["second"])
    assert err and "owner admin" in err
    assert authenticate_app_user(OWNER, PW)
    assert authenticate_app_user(OWNER, "another-long-password") is None


def test_reset_without_actor_is_refused_for_owner(users_db):
    assert admin_reset_user_password(users_db["owner"], "another-long-password")
    assert authenticate_app_user(OWNER, PW)


def test_owner_can_reset_own_password(users_db):
    assert admin_reset_user_password(users_db["owner"], "another-long-password", actor_user_id=users_db["owner"]) is None
    assert authenticate_app_user(OWNER, "another-long-password")


def test_second_admin_cannot_suspend_owner(users_db):
    assert set_user_is_active(users_db["owner"], active=False, actor_user_id=users_db["second"]) is False
    assert get_user_admin_record(users_db["owner"])["is_active"]
    assert authenticate_app_user(OWNER, PW)


def test_second_admin_cannot_rename_owner(users_db):
    for username, email in (("renamed", OWNER), ("owner", "other@example.com")):
        err = admin_update_user(users_db["owner"], username=username, email=email, role=ROLE_ADMIN,
                                actor_user_id=users_db["second"])
        assert err and "owner admin" in err
    rec = get_user_admin_record(users_db["owner"])
    assert rec["username"] == "owner" and rec["email"] == OWNER


def test_owner_edit_without_identity_change_still_works(users_db):
    assert admin_update_user(users_db["owner"], username="owner", email=OWNER, role=ROLE_ADMIN,
                             actor_user_id=users_db["second"]) is None


def test_ordinary_users_can_still_be_reset_and_suspended(users_db):
    m, actor = users_db["member"], users_db["second"]
    assert owner_admin_protection_error(m, actor) is None
    assert admin_reset_user_password(m, "another-long-password", actor_user_id=actor) is None
    assert authenticate_app_user("member@example.com", "another-long-password")
    assert set_user_is_active(m, active=False, actor_user_id=actor) is True
    assert set_user_is_active(m, active=True, actor_user_id=actor) is True
    assert admin_update_user(m, username="member2", email="member2@example.com", role=ROLE_GENERAL,
                             actor_user_id=actor) is None


# ---------------------------------------------------------------- HTTP harness


@pytest.fixture()
def inv(sqlite_inventory):
    return sqlite_inventory


def _app(app_factory, monkeypatch, tmp_path, **env):
    return app_factory(**env).app, None


def _login(client, login, password=PW):
    from flask import session

    client.get("/login")
    client.post("/login", data={"csrf_token": session.get("_csrf_token"), "login": login, "password": password})
    client.get("/admin/inventory")  # sign-in starts a fresh session; a rendered page mints its form token
    return session.get("_csrf_token")


def _add_car(inv, **cols) -> int:
    data = {"vin": "1HGCM82633A004352", "year": 2020, "make": "Honda", "model": "Civic", "price": 18000,
            "dealer_id": "d1", "dealer_name": "Store", "listing_active": 1, "marked_for_review": 0}
    data.update(cols)
    inv.add_cars([data])
    conn = inv.get_conn()
    try:
        row = conn.execute(f"SELECT id FROM cars WHERE vin = '{data['vin']}'").fetchone()
    finally:
        conn.close()
    return int(row[0])


def _flag(inv, car_id) -> int:
    from backend.db.repositories.cars_repo import get_car_by_id

    return int((get_car_by_id(car_id, include_inactive=True) or {}).get("marked_for_review") or 0)


def test_users_hub_refuses_owner_reset_and_suspend(inv, monkeypatch, tmp_path, app_factory):
    app, _inv = _app(app_factory, monkeypatch, tmp_path, APP_ADMIN_EMAILS=OWNER)
    owner = save_user("owner", OWNER, PW, role=ROLE_ADMIN)
    sync_env_admin_user_row(owner)
    save_user("second", "second@example.com", PW, role=ROLE_ADMIN)
    client = app.test_client()
    with client:
        csrf = _login(client, "second@example.com")
        r = client.post(f"/admin/users/{owner}/edit", data={
            "csrf_token": csrf, "action": "reset_password",
            "new_password": "another-long-password", "new_password_confirm": "another-long-password"})
        assert r.status_code in (302, 303)
        r = client.post("/admin/users", data={"csrf_token": csrf, "action": "suspend", "user_id": str(owner)})
        assert r.status_code in (302, 303)
    assert authenticate_app_user(OWNER, PW)
    assert get_user_admin_record(owner)["is_active"]


# ---------------------------------------------------------------- review flag


def test_flagged_car_is_not_served_publicly(inv, monkeypatch, tmp_path, app_factory):
    from backend.db.repositories.cars_repo import get_car_by_id, get_cars_by_ids

    app, _ = _app(app_factory, monkeypatch, tmp_path)
    flagged = _add_car(inv, marked_for_review=1)
    ok = _add_car(inv, vin="2HGCM82633A004353")
    assert get_car_by_id(flagged, include_inactive=False) is None
    assert get_car_by_id(flagged, include_inactive=True)["id"] == flagged
    assert get_car_by_id(ok, include_inactive=False)["id"] == ok
    assert [c["id"] for c in get_cars_by_ids([flagged, ok], public=True)] == [ok]
    assert [c["id"] for c in get_cars_by_ids([flagged, ok])] == [flagged, ok]
    client = app.test_client()
    assert client.get(f"/api/cars/{flagged}").status_code == 404
    assert client.get(f"/car/{flagged}").status_code == 404
    assert client.get(f"/api/cars/{ok}").status_code == 200


def test_dealer_scoped_user_cannot_clear_review_flag(inv, monkeypatch, tmp_path, app_factory):
    app, _ = _app(app_factory, monkeypatch, tmp_path)
    car = _add_car(inv, marked_for_review=1)
    from backend.db.users_db import admin_create_user

    _uid, err = admin_create_user(username="staff", email="staff@example.com", password=PW, role="dealer_staff",
                                  dealer_id="d1")
    assert err is None
    client = app.test_client()
    with client:
        csrf = _login(client, "staff@example.com")
        assert client.get(f"/admin/inventory/{car}").status_code == 200
        r = client.post(f"/admin/inventory/{car}/review", data={"csrf_token": csrf})
        assert r.status_code in (302, 303)
    assert _flag(inv, car) == 1


def test_site_admin_can_change_review_flag(inv, monkeypatch, tmp_path, app_factory):
    app, _ = _app(app_factory, monkeypatch, tmp_path)
    car = _add_car(inv, marked_for_review=1)
    save_user("boss", "boss@example.com", PW, role=ROLE_ADMIN)
    client = app.test_client()
    with client:
        csrf = _login(client, "boss@example.com")
        client.post(f"/admin/inventory/{car}/review", data={"csrf_token": csrf})
        assert _flag(inv, car) == 0
        client.post(f"/admin/inventory/{car}/review", data={"csrf_token": csrf, "marked_for_review": "1"})
        assert _flag(inv, car) == 1


# ---------------------------------------------------------------- URL scheme allowlist


def test_inventory_detail_links_only_http_urls(inv, monkeypatch, tmp_path, app_factory):
    app, _ = _app(app_factory, monkeypatch, tmp_path)
    bad = _add_car(inv, carfax_url="data:text/plain,x",
                   gallery='["ftp://x.example.org/y", "https://img.example.org/a.jpg"]')
    good = _add_car(inv, vin="2HGCM82633A004353", carfax_url="https://www.carfax.com/vhr/example")
    save_user("boss", "boss@example.com", PW, role=ROLE_ADMIN)
    client = app.test_client()
    with client:
        _login(client, "boss@example.com")
        page = client.get(f"/admin/inventory/{bad}").get_data(as_text=True)
        links = re.findall(r'(?:href|src)="([^"]*)"', page)
        assert not [u for u in links if u.startswith(("data:", "ftp:"))]
        assert "No Carfax URL stored." in page
        assert 'href="https://img.example.org/a.jpg"' in page
        page = client.get(f"/admin/inventory/{good}").get_data(as_text=True)
        assert 'href="https://www.carfax.com/vhr/example"' in page


def test_upsert_keeps_only_http_carfax_urls():
    from backend.scanner.upsert.sql import _http_url_or_none

    assert _http_url_or_none("data:text/plain,x") is None
    assert _http_url_or_none(" HTTPS://www.carfax.com/x ") == "HTTPS://www.carfax.com/x"
    assert _http_url_or_none(None) is None


def test_dealer_venom_drops_non_http_carfax_link():
    from backend.scanner.scrapers.dealer_venom import _map_typesense_document

    doc = {"vin": "4T1G11AK6RU876395", "year": 2024, "make": "Toyota", "model": "Camry", "finalPriceInt": 28899,
           "condition": "Used", "carfax": {"url": "data:text/plain,x"}}
    row = _map_typesense_document(doc, "https://dealer.example.org", "d1", "Store", "https://dealer.example.org")
    assert row is not None and not row.get("carfax_url")


# ---------------------------------------------------------------- review flag on Postgres


def _pg_add(env, vin, **cols) -> int:
    data = {"vin": vin, "year": 2020, "make": "Honda", "model": "Civic", "price": 18000, "dealer_id": "d1",
            "dealer_name": "Store", "listing_active": 1, "marked_for_review": 0, **cols}
    with env.connect() as conn:
        cur = conn.execute(
            f"INSERT INTO cars ({','.join(data)}) VALUES ({','.join('%s' for _ in data)}) RETURNING id",
            tuple(data.values()))
        new_id = int(cur.fetchone()[0])
        conn.commit()
    return new_id


@pytest.mark.pg
def test_flagged_car_is_not_served_publicly_pg(pg_db):
    from backend.db.repositories.cars_repo import get_car_by_id, get_cars_by_ids

    flagged = _pg_add(pg_db, "1HGCM82633A004352", marked_for_review=1)
    ok = _pg_add(pg_db, "2HGCM82633A004353")
    assert get_car_by_id(flagged, include_inactive=False) is None
    assert get_car_by_id(flagged, include_inactive=True)["id"] == flagged
    assert get_car_by_id(ok, include_inactive=False)["id"] == ok
    assert [c["id"] for c in get_cars_by_ids([flagged, ok], public=True)] == [ok]
    assert [c["id"] for c in get_cars_by_ids([flagged, ok])] == [flagged, ok]
