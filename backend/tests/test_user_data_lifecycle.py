"""Account deletion removes every user-linked row; export returns the account's own rows.

Three layers:

* a schema scan (migrations, runtime DDL in backend/, and the tables a bootstrapped app really
  creates) that fails when a column referring to an account is in neither
  ``USER_DATA_TABLES`` nor ``NOT_USER_DATA`` -- so a new table cannot be forgotten;
* a fully populated account (one row in every user-linked table) that is deleted, after which no
  row keyed by its id is left and a new account that is given the same id starts empty;
* the self-service export and delete routes.

The Postgres-only tables are covered by test_user_data_lifecycle_pg.py.
"""

from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

import pytest

from backend.db import user_data_lifecycle as lifecycle

REPO = Path(__file__).resolve().parents[2]
CSRF = "lifecycle-test-csrf-token-0123456789abcdef"
PASSWORD = "long-enough-password-1"

# A column refers to an account when its name says so. Kept broad on purpose: a false positive
# only needs a line in NOT_USER_DATA, a miss would be a table nobody deletes from.
_USERISH = re.compile(
    r"^(user_id|[a-z_]+_user_id|user_[a-z_]*id|uid|[a-z_]+_uid|[a-z_]+_by|owner_id|author_id|account_id|"
    r"uploader_id|member_id|reviewer_id|reporter_id|seller_id|buyer_id|(?:[a-z_]+_)?customer_id|"
    r"subject_key|username|email|[a-z_]+_email)$"
)
_REFERENCES_USERS = re.compile(r"\bREFERENCES\s+(?:public\.)?users\s*\(\s*id\s*\)", re.I)
_SKIP_TYPES = {"constraint", "primary", "unique", "foreign", "check", "create", "exclude"}


def _registered() -> set[tuple[str, str]]:
    return {(t.table, t.column) for t in lifecycle.USER_DATA_TABLES}


# Columns declared with REFERENCES users(id) (filled by the DDL scan): candidates whatever their name.
_FK_TO_USERS: set[tuple[str, str]] = set()


def _is_candidate(table: str, column: str) -> bool:
    if (table, column) in _FK_TO_USERS:
        return True
    if table == "users":
        # The account row itself: its id is registered; its other columns go with the row.
        return column == "id"
    return bool(_USERISH.match(column))


def _uncovered(pairs: set[tuple[str, str]]) -> list[tuple[str, str]]:
    known = _registered() | set(lifecycle.NOT_USER_DATA)
    return sorted(p for p in pairs if _is_candidate(*p) and p not in known)


def _ddl_columns(text: str) -> set[tuple[str, str]]:
    """(table, column) pairs from every CREATE TABLE in ``text`` (SQL or Python source)."""
    out: set[tuple[str, str]] = set()
    pattern = re.compile(
        r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:public\.)?([A-Za-z_][A-Za-z0-9_]*)\s*\(",
        re.IGNORECASE,
    )
    for m in pattern.finditer(text):
        table = m.group(1).lower()
        depth, i = 1, m.end()
        while i < len(text) and depth:
            depth += {"(": 1, ")": -1}.get(text[i], 0)
            i += 1
        body = text[m.end(): i - 1]
        items, depth, cur = [], 0, []
        for ch in body:  # split the column list on top-level commas
            if ch == "," and depth == 0:
                items.append("".join(cur))
                cur = []
                continue
            depth += {"(": 1, ")": -1}.get(ch, 0)
            cur.append(ch)
        items.append("".join(cur))
        for item in items:
            item = "\n".join(ln.split("--")[0] for ln in item.splitlines())
            parts = item.strip().split()
            if len(parts) < 2:
                continue
            name = parts[0].strip('",').lower()
            if name in _SKIP_TYPES or not re.match(r"^[a-z_][a-z0-9_]*$", name):
                fk = re.search(r"FOREIGN\s+KEY\s*\(\s*(\w+)\s*\)", item, re.I)
                if fk and _REFERENCES_USERS.search(item):
                    out.add((table, fk.group(1).lower()))
                    _FK_TO_USERS.add((table, fk.group(1).lower()))
                continue
            out.add((table, name))
            if _REFERENCES_USERS.search(item):
                _FK_TO_USERS.add((table, name))
    return out


# ---------------------------------------------------------------- the schema scan


def test_every_user_column_in_the_migrations_is_handled():
    pairs: set[tuple[str, str]] = set()
    for f in sorted((REPO / "migrations").glob("V*.sql")):
        pairs |= _ddl_columns(f.read_text())
    assert ("saved_cars", "user_id") in pairs  # the scan really reads the migrations
    assert _uncovered(pairs) == [], "add these to USER_DATA_TABLES or NOT_USER_DATA"


def test_every_user_column_in_runtime_ddl_is_handled():
    pairs: set[tuple[str, str]] = set()
    for f in sorted((REPO / "backend").rglob("*.py")):
        if "tests" in f.parts:
            continue
        text = f.read_text(errors="replace")
        if "CREATE TABLE" in text.upper():
            pairs |= _ddl_columns(text)
    assert ("search_events", "user_id") in pairs
    assert _uncovered(pairs) == [], "add these to USER_DATA_TABLES or NOT_USER_DATA"


def test_the_scan_catches_a_new_table():
    sql = "CREATE TABLE IF NOT EXISTS public.user_wishlist (id BIGINT, user_id BIGINT NOT NULL);"
    assert _uncovered(_ddl_columns(sql)) == [("user_wishlist", "user_id")]
    sql = "CREATE TABLE IF NOT EXISTS gifts (id BIGINT, giver BIGINT REFERENCES users(id), seller_id BIGINT);"
    assert _uncovered(_ddl_columns(sql)) == [("gifts", "giver"), ("gifts", "seller_id")]
    sql = "CREATE TABLE IF NOT EXISTS notes (id INTEGER, who INTEGER, FOREIGN KEY (who) REFERENCES users(id))"
    assert _uncovered(_ddl_columns(sql)) == [("notes", "who")]


def test_registry_entries_name_known_stores_and_actions():
    stores = {lifecycle.STORE_USERS, lifecycle.STORE_INVENTORY, lifecycle.STORE_PORTAL, lifecycle.STORE_POSTGRES}
    actions = {lifecycle.DELETE, lifecycle.NULLIFY, lifecycle.SCRUB, lifecycle.TOMBSTONE}
    for t in lifecycle.USER_DATA_TABLES:
        assert t.store in stores and t.action in actions and t.note
    for key, why in lifecycle.NOT_USER_DATA.items():
        assert why.strip(), key


# ---------------------------------------------------------------- a fully populated account


def _make_app(app_factory, monkeypatch, tmp_path: Path):
    inv = str(tmp_path / "inventory.db")
    monkeypatch.setattr("backend.db.inventory_pg.is_inventory_postgres", lambda: False)
    from backend.db import inventory_db
    from backend.db.inventory_db import init_inventory_db
    from backend.db.users_db import init_users_db

    monkeypatch.setattr(inventory_db, "DB_PATH", inv)
    monkeypatch.setenv("COMMENT_UPLOAD_DIR", str(tmp_path / "comment-uploads"))
    from backend.db import dealer_portal_db

    monkeypatch.setattr(dealer_portal_db, "DB_PATH", str(tmp_path / "dealer_portal_test.db"))
    import backend.dealer.routes as dealer_routes

    monkeypatch.setattr(dealer_routes, "UPLOAD_ROOT", (tmp_path / "dealer-uploads").resolve())
    main = app_factory(INVENTORY_DB_PATH=inv, BILLING_STRIPE_ENABLED="0")
    init_users_db()
    init_inventory_db()
    # Both tables are created at import time, i.e. in whichever users database was current
    # then; make sure this test's database has them.
    from backend.db.search_analytics_db import ensure_search_analytics_table
    from backend.db.user_history_db import ensure_car_history_table

    ensure_search_analytics_table()
    ensure_car_history_table()
    main.app.config["TESTING"] = True
    return main


def _inv():
    from backend.db.inventory_db import get_conn

    return get_conn()


def _insert_car(dealer_id: str, vin: str) -> int:
    conn = _inv()
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO cars (vin, title, year, make, model, price, mileage, dealer_name, dealer_id, "
            "scraped_at, listing_active, description) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (vin, "2022 Honda Civic", 2022, "Honda", "Civic", 20000, 100, "Seller Name", dealer_id,
             "2026-01-01T00:00:00Z", 1, "call me at home"),
        )
        conn.commit()
        row = conn.execute("SELECT id FROM cars WHERE vin = ?", (vin,)).fetchone()
        return int(row[0])
    finally:
        conn.close()


def _insert_dealership() -> int:
    conn = _inv()
    try:
        conn.execute(
            "INSERT INTO dealerships (name, city, state, website_url, is_active) "
            "VALUES ('Fake Motors', 'Nowhere', 'NC', 'https://fake-motors.test', 1)"
        )
        conn.commit()
        return int(conn.execute("SELECT MAX(id) FROM dealerships").fetchone()[0])
    finally:
        conn.close()


def _populate(uid: int, tmp_path: Path) -> dict:
    """One row (or more) in every user-linked table of the users, inventory and portal stores."""
    from backend.db import comments_db, dealer_portal_db
    from backend.db.inventory_db import (
        create_saved_search,
        hide_dealer,
        record_search_history,
        save_car,
    )
    from backend.db.search_analytics_db import record_search_event
    from backend.db.user_history_db import record_car_view, record_compare_session
    from backend.db.users_sqlite import get_users_conn
    from backend.reviews import store as reviews

    car_id = _insert_car("fake-dealer", "1HGCV1F30LA000001")
    other_car = _insert_car("fake-dealer", "1HGCV1F30LA000002")
    portal_car = _insert_car(f"dealer-portal-{uid}", "1HGCV1F30LA000003")
    dealership_id = _insert_dealership()

    save_car(uid, car_id)
    create_saved_search(uid, {"make": "Honda"})
    hide_dealer(uid, "fake-dealer", "Fake Motors")
    record_search_history(uid, {"make": "Honda"}, query_text="red civic near 00000", result_count=3)
    record_car_view(uid, car_id)
    record_compare_session(uid, [car_id, other_car])
    record_search_event(source="listings", query_text="red civic", user_id=uid, session_key="k" * 32,
                        geo_zip="00000")

    car_comment = comments_db.create_comment("car", car_id, uid, "Nice car")
    dealer_comment = comments_db.create_comment("dealer", dealership_id, uid, "Nice dealer")
    comments_db.flag_comment("car", car_comment["id"], reporter_hash="r1")
    upload_dir = tmp_path / "comment-uploads"
    upload_dir.mkdir(exist_ok=True)
    key = "ab/ab" + "0" * 30 + ".jpg"
    (upload_dir / "ab").mkdir(exist_ok=True)
    (upload_dir / key).write_bytes(b"\xff\xd8fake")
    comments_db.add_attachments("car", car_comment["id"], uid, [
        {"storage_key": key, "mime_type": "image/jpeg", "width": 1, "height": 1, "byte_size": 4},
    ])

    conn = _inv()
    try:
        cur = conn.cursor()
        reviews.ensure_reviews_table(cur)
        reviews.ensure_review_reports_table(cur)
        reviews.upsert_review(conn, "fake-dealer", uid, rating=4, body="Good service", display_name="shopper1")
        review = reviews.get_user_review(conn, "fake-dealer", uid)
        reviews.increment_report(conn, int(review["id"]), reporter_hash="r2")
        conn.commit()
    finally:
        conn.close()

    vehicle_id = dealer_portal_db.insert_vehicle(uid, {"vin": "1HGCV1F30LA000004", "title": "Portal car"})
    upload = lifecycle.dealer_upload_dir(uid)
    (upload / str(vehicle_id)).mkdir(parents=True, exist_ok=True)
    (upload / str(vehicle_id) / "front.jpg").write_bytes(b"\xff\xd8fake")

    conn = _inv()
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS listings_grid_cards (car_id BIGINT PRIMARY KEY, row_ver TEXT, "
            "content_key TEXT NOT NULL, aux_key TEXT NOT NULL, built_day INTEGER NOT NULL, "
            "day_dep INTEGER NOT NULL DEFAULT 0, sort_bucket INTEGER NOT NULL DEFAULT 0, "
            "sort_price DOUBLE PRECISION, card_json TEXT NOT NULL)"
        )
        for cid in (portal_car, car_id):
            conn.execute(
                "INSERT INTO listings_grid_cards (car_id, content_key, aux_key, built_day, card_json) "
                "VALUES (?, 'k', 'a', 1, ?)",
                (cid, '{"dealer_name": "Seller Name"}'),
            )
        conn.commit()
    finally:
        conn.close()

    uconn = get_users_conn()
    try:
        uconn.execute(
            "INSERT INTO orgs (name) VALUES ('Fake Org')"
        )
        org_id = uconn.execute("SELECT MAX(id) FROM orgs").fetchone()[0]
        uconn.execute(
            "INSERT INTO org_invites (org_id, token_hash, used_by_user_id) VALUES (?, ?, ?)",
            (org_id, "h" * 64, uid),
        )
        uconn.commit()
    finally:
        uconn.close()
    return {
        "car_id": car_id, "portal_car": portal_car, "photo": upload_dir / key, "uploads": upload,
        "comments": (car_comment["id"], dealer_comment["id"]), "review_id": int(review["id"]),
    }


def _sqlite_user_columns(conn) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()]
    for t in tables:
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({t})").fetchall()]
        hits = [c for c in cols if _is_candidate(t, c)]
        if hits:
            out[t] = hits
    return out


def _rows_for_uid(conn, uid: int) -> dict[str, int]:
    """Every row in every table of ``conn`` with a user-ish column equal to ``uid``."""
    left: dict[str, int] = {}
    for table, cols in _sqlite_user_columns(conn).items():
        for col in cols:
            if (table, col) in lifecycle.NOT_USER_DATA:
                continue
            n = conn.execute(f"SELECT COUNT(*) FROM {table} WHERE {col} = ?", (uid,)).fetchone()[0]
            if n:
                left[f"{table}.{col}"] = int(n)
    return left


def _raw_sqlite(path: str):
    return sqlite3.connect(path)


def _all_counts(uid: int, tmp_path: Path) -> dict[str, dict[str, int]]:
    from backend.db.users_sqlite import get_users_conn

    u = get_users_conn()
    try:
        users = _rows_for_uid(u, uid)
    finally:
        u.close()
    inv = _raw_sqlite(str(tmp_path / "inventory.db"))
    try:
        inventory = _rows_for_uid(inv, uid)
        portal_cars = inv.execute(
            "SELECT COUNT(*) FROM cars WHERE dealer_id = ? OR (dealer_id LIKE 'dealer-portal-%' AND "
            "(listing_active = 1 OR dealer_name <> ? OR description IS NOT NULL))",
            (f"dealer-portal-{uid}", lifecycle.FORMER_PORTAL_SELLER),
        ).fetchone()[0]
        portal_cards = inv.execute(
            "SELECT COUNT(*) FROM listings_grid_cards WHERE card_json LIKE '%Seller Name%' AND car_id IN "
            "(SELECT id FROM cars WHERE dealer_id LIKE 'dealer-portal-%')"
        ).fetchone()[0]
        flags = inv.execute("SELECT COUNT(*) FROM comment_flags").fetchone()[0]
        reports = inv.execute("SELECT COUNT(*) FROM review_reports").fetchone()[0]
    finally:
        inv.close()
    from backend.db import dealer_portal_db

    portal = _raw_sqlite(dealer_portal_db.DB_PATH)
    try:
        portal_rows = _rows_for_uid(portal, uid)
    finally:
        portal.close()
    return {
        "users": users, "inventory": inventory, "portal": portal_rows,
        "other": {"portal_cars_identifying": int(portal_cars), "comment_flags": int(flags),
                  "review_reports": int(reports), "portal_grid_cards": int(portal_cards)},
    }


def test_deleting_an_account_removes_every_row_keyed_by_its_id(app_factory, monkeypatch, tmp_path):
    _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import delete_user_by_id, save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    seeded = _populate(uid, tmp_path)

    before = _all_counts(uid, tmp_path)
    # Every store really holds the account's rows before the delete (the test would pass
    # vacuously otherwise).
    for table in ("users.id", "car_view_history.user_id", "car_compare_history.user_id",
                  "compare_sessions.user_id", "search_events.user_id", "org_invites.used_by_user_id"):
        assert before["users"].get(table), table
    for table in ("saved_cars.user_id", "saved_searches.user_id", "user_hidden_dealers.user_id",
                  "user_search_history.user_id", "car_comments.user_id", "dealer_comments.user_id",
                  "comment_attachments.user_id", "dealer_reviews.user_id"):
        assert before["inventory"].get(table), table
    assert before["portal"].get("dealer_vehicles.user_id")
    assert before["other"] == {"portal_cars_identifying": 1, "comment_flags": 1, "review_reports": 1,
                               "portal_grid_cards": 1}
    assert seeded["photo"].exists() and any(seeded["uploads"].rglob("*.jpg"))

    assert delete_user_by_id(uid) == (True, None)

    after = _all_counts(uid, tmp_path)
    assert after == {
        "users": {}, "inventory": {}, "portal": {},
        "other": {"portal_cars_identifying": 0, "comment_flags": 0, "review_reports": 0,
                  "portal_grid_cards": 0},
    }
    assert not seeded["photo"].exists()
    assert not seeded["uploads"].exists()
    inv = _raw_sqlite(str(tmp_path / "inventory.db"))
    try:
        dealer_id, active, name = inv.execute(
            "SELECT dealer_id, listing_active, dealer_name FROM cars WHERE id = ?", (seeded["portal_car"],)
        ).fetchone()
        # the other car's card is untouched
        assert inv.execute("SELECT COUNT(*) FROM listings_grid_cards WHERE car_id = ?",
                           (seeded["car_id"],)).fetchone()[0] == 1
    finally:
        inv.close()
    assert dealer_id.startswith(lifecycle.CLOSED_PORTAL_PREFIX) and dealer_id != f"dealer-portal-{uid}"
    assert active == 0 and name == lifecycle.FORMER_PORTAL_SELLER


def test_a_new_account_given_the_same_id_inherits_nothing(app_factory, monkeypatch, tmp_path):
    _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.inventory_db import (
        get_saved_car_ids,
        list_hidden_dealers,
        list_saved_searches,
        list_search_history,
    )
    from backend.db.user_data_lifecycle import export_user_data
    from backend.db.user_history_db import get_recent_history_ids
    from backend.db.users_db import delete_user_by_id, save_user
    from backend.db.users_sqlite import get_users_conn

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    _populate(uid, tmp_path)
    assert delete_user_by_id(uid) == (True, None)

    # A users database restored from an older copy hands the same id out again.
    conn = get_users_conn()
    try:
        conn.execute("DELETE FROM sqlite_sequence WHERE name = 'users'")
        conn.commit()
    finally:
        conn.close()
    new_uid = int(save_user("stranger", "stranger@example.invalid", PASSWORD, role="general_user"))
    assert new_uid == uid

    assert get_saved_car_ids(new_uid) == []
    assert list_saved_searches(new_uid) == []
    assert list_hidden_dealers(new_uid) == []
    assert list_search_history(new_uid) == []
    assert get_recent_history_ids(new_uid) == ([], [])
    exported = export_user_data(new_uid)
    assert exported["account"]["username"] == "stranger"
    assert all(rows == [] for rows in exported["tables"].values()), exported["tables"]


def test_delete_revokes_sessions_for_the_id(app_factory, monkeypatch, tmp_path):
    _make_app(app_factory, monkeypatch, tmp_path)
    from backend.auth.phone import session_epoch
    from backend.db.users_db import delete_user_by_id, save_user

    from backend.db.users_db import get_user_profile

    calls = []

    def revoke(uid, reason):
        # The mark is written while the users row still exists.
        calls.append((uid, reason, get_user_profile(uid) is not None))

    monkeypatch.setattr(session_epoch, "revoke_user_sessions", revoke)
    uid = int(save_user("shopper2", "shopper2@example.invalid", PASSWORD, role="general_user"))
    assert delete_user_by_id(uid) == (True, None)
    assert calls == [(uid, session_epoch.REASON_DELETE, True)]


# ---------------------------------------------------------------- export and self-service routes


def _signed_in(main, uid: int, *, method: str = "password"):
    import time

    client = main.app.test_client()
    with client.session_transaction() as sess:
        sess["user_id"] = uid
        sess["username"] = "shopper1"
        sess["user_role"] = "general_user"
        sess["auth_at"] = time.time()
        sess["auth_seen_at"] = time.time()
        sess["auth_method"] = method
        sess["auth_role"] = "shopper"
        sess["_csrf_token"] = CSRF
    return client


def test_export_returns_the_account_rows_without_secrets(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    _populate(uid, tmp_path)
    resp = _signed_in(main, uid).get("/account/export")
    assert resp.status_code == 200
    assert "attachment" in resp.headers["Content-Disposition"]
    assert "no-store" in resp.headers["Cache-Control"]
    data = json.loads(resp.get_data(as_text=True))
    assert data["account"]["email"] == "shopper1@example.invalid"
    for secret in ("password", "totp_secret", "password_reset_token_hash", "premium_stripe_customer_id"):
        assert secret not in data["account"]
    body = resp.get_data(as_text=True)
    assert "$2" not in body  # no password hash of any scheme prefix
    t = data["tables"]
    for table in ("saved_cars", "saved_searches", "user_hidden_dealers", "user_search_history",
                  "car_view_history", "car_compare_history", "compare_sessions", "search_events",
                  "car_comments", "dealer_comments", "comment_attachments", "dealer_reviews",
                  "dealer_vehicles"):
        assert t.get(table), (table, data["unavailable"], sorted(t))
    assert t["user_search_history"][0]["query_text"] == "red civic near 00000"
    assert "storage_key" not in t["comment_attachments"][0]
    assert "session_key" not in t["search_events"][0]


def test_export_needs_a_signed_in_user(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    resp = main.app.test_client().get("/account/export")
    assert resp.status_code == 302 and "/login" in resp.headers["Location"]


def test_self_service_delete_needs_password_and_confirmation(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_user_profile, save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    client = _signed_in(main, uid)
    # No CSRF token: refused by the CSRF hook, account untouched.
    assert client.post("/account/delete", data={"confirm_delete": "DELETE", "current_password": PASSWORD}).status_code in (400, 403)
    # Missing confirmation word.
    r = client.post("/account/delete", data={"csrf_token": CSRF, "current_password": PASSWORD})
    assert r.status_code == 400 and "Type DELETE" in r.get_data(as_text=True)
    # Wrong password.
    r = client.post("/account/delete", data={"csrf_token": CSRF, "confirm_delete": "DELETE",
                                             "current_password": "not-the-password-99"})
    assert r.status_code == 400 and "incorrect" in r.get_data(as_text=True)
    # No password at all for a password account.
    r = client.post("/account/delete", data={"csrf_token": CSRF, "confirm_delete": "DELETE"})
    assert r.status_code == 400
    assert get_user_profile(uid)


def test_self_service_delete_removes_the_account_and_signs_out(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_user_profile, save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    _populate(uid, tmp_path)
    client = _signed_in(main, uid)
    r = client.post("/account/delete", data={"csrf_token": CSRF, "confirm_delete": "delete",
                                             "current_password": PASSWORD})
    assert r.status_code == 302 and "/login" in r.headers["Location"]
    assert "storage" in r.headers.get("Clear-Site-Data", "")
    with client.session_transaction() as sess:
        assert "user_id" not in sess
    assert get_user_profile(uid) is None
    assert _all_counts(uid, tmp_path)["inventory"] == {}


def test_self_service_delete_refuses_an_env_admin(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    monkeypatch.setenv("APP_ADMIN_EMAILS", "owner@example.invalid")
    from backend.db.users_db import get_user_profile, save_user

    uid = int(save_user("owner", "owner@example.invalid", PASSWORD, role="admin"))
    client = _signed_in(main, uid)
    r = client.post("/account/delete", data={"csrf_token": CSRF, "confirm_delete": "DELETE",
                                             "current_password": PASSWORD})
    assert r.status_code == 400 and "server configuration" in r.get_data(as_text=True)
    assert get_user_profile(uid)


def test_self_service_delete_waits_for_a_paid_plan_to_be_cancelled(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_user_profile, save_user
    from backend.db.users_sqlite import get_users_conn

    uid = int(save_user("payer", "payer@example.invalid", PASSWORD, role="general_user"))
    conn = get_users_conn()
    try:
        conn.execute(
            "UPDATE users SET is_premium = 1, premium_stripe_subscription_id = 'sub_fake' WHERE id = ?", (uid,)
        )
        conn.commit()
    finally:
        conn.close()
    r = _signed_in(main, uid).post("/account/delete", data={
        "csrf_token": CSRF, "confirm_delete": "DELETE", "current_password": PASSWORD})
    assert r.status_code == 400 and "Cancel your plan" in r.get_data(as_text=True)
    assert get_user_profile(uid)


def _org_with(uid: int, status: str) -> int:
    from backend.db.users_sqlite import get_users_conn

    conn = get_users_conn()
    try:
        conn.execute(
            "INSERT INTO orgs (name, stripe_subscription_id, stripe_subscription_status) VALUES (?, 'sub_org', ?)",
            (f"Org {uid} {status}", status),
        )
        org_id = conn.execute("SELECT MAX(id) FROM orgs").fetchone()[0]
        conn.execute("UPDATE users SET org_id = ? WHERE id = ?", (org_id, uid))
        conn.commit()
        return int(org_id)
    finally:
        conn.close()


def test_self_service_delete_waits_for_the_last_member_of_a_billed_org(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_org, get_user_profile, save_user

    uid = int(save_user("orgowner", "orgowner@example.invalid", PASSWORD, role="dealership_owner"))
    org_id = _org_with(uid, "active")
    form = {"csrf_token": CSRF, "confirm_delete": "DELETE", "current_password": PASSWORD}
    r = _signed_in(main, uid).post("/account/delete", data=form)
    assert r.status_code == 400 and "Cancel your plan" in r.get_data(as_text=True)
    assert get_user_profile(uid) and get_org(org_id)

    # Another member remains: the organisation (and its plan) stays, so this member may leave.
    other = int(save_user("orgmember", "orgmember@example.invalid", PASSWORD, role="dealership_member"))
    from backend.db.users_sqlite import get_users_conn

    conn = get_users_conn()
    try:
        conn.execute("UPDATE users SET org_id = ? WHERE id = ?", (org_id, other))
        conn.commit()
    finally:
        conn.close()
    r = _signed_in(main, uid).post("/account/delete", data=form)
    assert r.status_code == 302 and get_user_profile(uid) is None and get_org(org_id)


def test_self_service_delete_allows_a_cancelled_org(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_user_profile, save_user

    uid = int(save_user("orgowner", "orgowner@example.invalid", PASSWORD, role="dealership_owner"))
    _org_with(uid, "canceled")
    r = _signed_in(main, uid).post("/account/delete", data={
        "csrf_token": CSRF, "confirm_delete": "DELETE", "current_password": PASSWORD})
    assert r.status_code == 302 and get_user_profile(uid) is None


def _fail_postgres_purge(monkeypatch):
    """The Postgres-only tables cannot be cleaned (the store does not answer)."""
    calls: list[int] = []

    def failing(uid, **_k):
        calls.append(int(uid))
        return {"postgres.error": 1}

    monkeypatch.setattr(lifecycle, "purge_postgres_store", failing)
    return calls


def test_self_service_delete_keeps_the_account_when_the_postgres_purge_fails(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_user_profile, save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    _populate(uid, tmp_path)
    real_purge = lifecycle.purge_postgres_store
    calls = _fail_postgres_purge(monkeypatch)
    client = _signed_in(main, uid)
    form = {"csrf_token": CSRF, "confirm_delete": "DELETE", "current_password": PASSWORD}
    r = client.post("/account/delete", data=form)
    assert calls == [uid]
    assert r.status_code == 503
    body = r.get_data(as_text=True)
    assert "could not delete your account" in body and "unchanged" in body
    assert "Clear-Site-Data" not in r.headers
    with client.session_transaction() as sess:
        assert sess.get("user_id") == uid  # still signed in, so the same request can be sent again
    assert get_user_profile(uid)

    # Once the store answers again, the same request finishes the deletion.
    monkeypatch.setattr(lifecycle, "purge_postgres_store", real_purge)
    r = client.post("/account/delete", data=form)
    assert r.status_code == 302 and "/login" in r.headers["Location"]
    assert get_user_profile(uid) is None
    assert _all_counts(uid, tmp_path)["inventory"] == {}


def _admin_client(main):
    from flask import session

    from backend.db.users_db import save_user

    save_user("hubadmin", "hubadmin@example.invalid", PASSWORD, role="admin")
    client = main.app.test_client()
    with client:
        client.get("/login")
        csrf = session.get("_csrf_token")
        client.post("/login", data={"csrf_token": csrf, "login": "hubadmin@example.invalid",
                                    "password": PASSWORD})
    with client.session_transaction() as sess:
        assert sess.get("user_id")  # signed in as the site admin
        sess["_csrf_token"] = CSRF
    return client, CSRF


def _flashes(client) -> list[tuple[str, str]]:
    with client.session_transaction() as sess:
        return list(sess.pop("_flashes", []))


@pytest.mark.parametrize("path", ["/admin/users", "/admin/users/{uid}/edit"])
def test_admin_delete_keeps_the_account_when_the_postgres_purge_fails(app_factory, monkeypatch, tmp_path, path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_user_profile, save_user
    from backend.db.users_db.admin import PURGE_FAILED_MESSAGE

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    client, csrf = _admin_client(main)
    _flashes(client)
    real_purge = lifecycle.purge_postgres_store
    calls = _fail_postgres_purge(monkeypatch)
    form = {"csrf_token": csrf, "action": "delete", "user_id": str(uid)}
    r = client.post(path.format(uid=uid), data=form)
    assert r.status_code in (302, 303)
    assert calls == [uid]
    flashed = _flashes(client)
    assert ("error", PURGE_FAILED_MESSAGE) in flashed, flashed
    assert not any("Deleted user" in msg for _cat, msg in flashed)
    assert get_user_profile(uid)

    monkeypatch.setattr(lifecycle, "purge_postgres_store", real_purge)
    r = client.post(path.format(uid=uid), data=form)
    assert r.status_code in (302, 303)
    assert ("success", f"Deleted user #{uid}.") in _flashes(client)
    assert get_user_profile(uid) is None


def test_delete_by_id_reports_a_failed_postgres_purge_and_keeps_the_row(app_factory, monkeypatch, tmp_path):
    _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import delete_user_by_email, delete_user_by_id, get_user_profile, save_user
    from backend.db.users_db.admin import PURGE_FAILED_MESSAGE

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    _fail_postgres_purge(monkeypatch)
    assert delete_user_by_id(uid) == (False, PURGE_FAILED_MESSAGE)
    assert delete_user_by_email("shopper1@example.invalid") is False
    assert get_user_profile(uid)


def test_the_postgres_purge_runs_before_the_users_row_goes(monkeypatch):
    order: list[str] = []
    monkeypatch.setattr(lifecycle, "purge_inventory_store", lambda uid: (order.append("inventory") or ({}, [])))
    monkeypatch.setattr(lifecycle, "purge_portal_store", lambda uid: order.append("portal") or 0)
    monkeypatch.setattr(lifecycle, "_revoke_sessions", lambda uid: order.append("sessions"))
    monkeypatch.setattr(lifecycle, "purge_postgres_store", lambda uid: order.append("postgres") or {"postgres.error": 1})
    with pytest.raises(lifecycle.UserPurgeError) as exc:
        lifecycle.purge_user_data_outside_users_store(7)
    assert exc.value.store == lifecycle.STORE_POSTGRES
    assert order == ["inventory", "portal", "sessions", "postgres"]
    # The step after the users row holds no database work any more.
    monkeypatch.setattr(lifecycle, "purge_postgres_store", lambda uid: pytest.fail("not after the row"))
    lifecycle.finish_user_purge(7, [])


def test_delete_by_id_never_deletes_another_account_with_a_case_twin_email(app_factory, monkeypatch, tmp_path):
    """Deletion is by id: the account named is the one that goes."""
    _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import delete_user_by_email, delete_user_by_id, get_user_profile, save_user

    a = int(save_user("alpha", "alpha@example.invalid", PASSWORD, role="general_user"))
    b = int(save_user("beta", "beta@example.invalid", PASSWORD, role="general_user"))
    assert delete_user_by_id(b) == (True, None)
    assert get_user_profile(b) is None and get_user_profile(a)
    assert delete_user_by_id(b) == (False, "User not found.")
    assert delete_user_by_email("ALPHA@example.invalid") is True and get_user_profile(a) is None


def test_export_includes_org_membership_but_not_other_members(app_factory, monkeypatch, tmp_path):
    _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import save_user

    uid = int(save_user("orgowner", "orgowner@example.invalid", PASSWORD, role="dealership_owner"))
    org_id = _org_with(uid, "active")
    other = int(save_user("orgmember", "orgmember@example.invalid", PASSWORD, role="dealership_member"))
    from backend.db.users_sqlite import get_users_conn

    conn = get_users_conn()
    try:
        conn.execute("UPDATE users SET org_id = ? WHERE id = ?", (org_id, other))
        conn.commit()
    finally:
        conn.close()
    data = lifecycle.export_user_data(uid)
    assert data["organisation"]["id"] == org_id and data["organisation"]["your_role"] == "dealership_owner"
    body = json.dumps(data)
    assert "orgmember" not in body and "sub_org" not in body


def test_a_phone_account_deletes_with_the_confirmation_word(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import get_user_profile, save_user

    uid = int(save_user("phoneuser", "p-12-0a1b2c3d@phone.invalid", PASSWORD, role="general_user"))
    client = _signed_in(main, uid, method="phone")
    r = client.post("/account/delete", data={"csrf_token": CSRF})
    assert r.status_code == 400 and get_user_profile(uid)
    r = client.post("/account/delete", data={"csrf_token": CSRF, "confirm_delete": "DELETE"})
    assert r.status_code == 302 and get_user_profile(uid) is None


def test_profile_page_offers_export_and_delete(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    html = _signed_in(main, uid).get("/account/profile").get_data(as_text=True)
    assert 'href="/account/export"' in html and 'action="/account/delete"' in html


# ---------------------------------------------------------------- logout and the session cookie


def test_logout_asks_the_browser_to_clear_site_storage(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    client = _signed_in(main, uid)
    r = client.post("/logout", data={"csrf_token": CSRF})
    assert r.status_code == 302
    assert r.headers.get("Clear-Site-Data") == '"storage"'
    client = _signed_in(main, uid)
    r = client.post("/api/auth/logout", headers={"X-CSRF-Token": CSRF})
    assert r.headers.get("Clear-Site-Data") == '"storage"'


def _decode_cookie(value: str) -> str:
    import base64
    import zlib

    payload = value.split(".")[0] if not value.startswith(".") else value[1:].split(".")[0]
    raw = base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
    if value.startswith("."):
        raw = zlib.decompress(raw)
    return raw.decode("utf-8", "replace")


def test_session_cookie_after_password_login_holds_no_email(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import save_user, mark_user_email_verified

    uid = int(save_user("shopper9", "shopper9@example.invalid", PASSWORD, role="general_user"))
    mark_user_email_verified(uid)
    client = main.app.test_client()
    with client.session_transaction() as sess:
        sess["_csrf_token"] = CSRF
    r = client.post("/login", data={"csrf_token": CSRF, "login": "shopper9", "password": PASSWORD})
    assert r.status_code in (302, 303), r.get_data(as_text=True)[:500]
    cookie = client.get_cookie("session")
    assert cookie is not None
    decoded = _decode_cookie(cookie.value)
    assert '"user_id"' in decoded
    assert "shopper9@example.invalid" not in decoded and "user_email" not in decoded


def test_a_legacy_cookie_loses_its_email(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.db.users_db import save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    client = _signed_in(main, uid)
    with client.session_transaction() as sess:
        sess["user_email"] = "shopper1@example.invalid"
    client.get("/account/profile")
    with client.session_transaction() as sess:
        assert "user_email" not in sess


def test_session_user_email_reads_the_users_row(app_factory, monkeypatch, tmp_path):
    main = _make_app(app_factory, monkeypatch, tmp_path)
    from backend.auth.session import session_user_email
    from backend.db.users_db import save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    with main.app.test_request_context("/"):
        from flask import session

        assert session_user_email() == ""
        session["user_id"] = uid
        assert session_user_email() == "shopper1@example.invalid"


# ---------------------------------------------------------------- chat text stays out of logs


def test_chat_refusal_and_truncation_logs_carry_no_message_text(monkeypatch, caplog):
    from backend.intelligence.ai import agent

    class Resp:
        text = "partial"
        refused = True
        truncated = True

    monkeypatch.setattr("backend.llm.client.complete", lambda *a, **k: Resp())
    monkeypatch.setattr("backend.utils.llm_client.anthropic_key", lambda: "k")
    secret = "my name is FAKE PERSON and I live at 1 Example St"
    with caplog.at_level("WARNING"):
        agent._claude_reply("sys", secret, max_tokens=10)
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "refused" in text and "truncated" in text
    assert "FAKE PERSON" not in text and "Example St" not in text
    assert f"len={len(secret)}" in text


def test_chat_text_ref_is_stable_and_short():
    from backend.intelligence.ai.agent import chat_text_ref

    a = chat_text_ref("hello there")
    assert a == chat_text_ref("hello there") and a != chat_text_ref("hello there!")
    assert "hello" not in a and a.startswith("len=11 ref=") and len(a.split("ref=")[1]) == 8
    assert chat_text_ref(None).startswith("len=0 ")


def test_no_log_call_formats_raw_chat_text():
    """Guard for the chat modules: no log line passes the message text itself."""
    src = (REPO / "backend" / "intelligence" / "ai" / "agent.py").read_text()
    assert not re.search(r"_logger\.\w+\([^)]*msg\[:", src)
    assert not re.search(r"_logger\.\w+\([^)]*user_message", src)

