"""Account deletion on a real, migration-built Postgres: no row keyed by the account id is left.

Counterpart of test_user_data_lifecycle.py for the production layout (inventory, dealer portal,
phone sign-in, session marks, chat usage and the V013 users-domain copies all in Postgres).
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

import pytest

from backend.db import user_data_lifecycle as lifecycle
from backend.tests import test_user_data_lifecycle as offline

pytestmark = pytest.mark.pg

PASSWORD = offline.PASSWORD


def _columns(pg_db) -> dict[str, list[str]]:
    with pg_db.connect() as conn:
        rows = conn.execute(
            "SELECT c.table_name, c.column_name FROM information_schema.columns c "
            "JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name "
            "WHERE c.table_schema = 'public' AND t.table_type = 'BASE TABLE'"
        ).fetchall()
    out: dict[str, list[str]] = {}
    for table, col in rows:
        out.setdefault(table, []).append(col)
    return out


def _foreign_keys_to_users(pg_db) -> set[tuple[str, str]]:
    with pg_db.connect() as conn:
        rows = conn.execute(
            "SELECT kcu.table_name, kcu.column_name FROM information_schema.referential_constraints rc "
            "JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = rc.constraint_name "
            "AND kcu.constraint_schema = rc.constraint_schema "
            "JOIN information_schema.constraint_column_usage ccu ON ccu.constraint_name = rc.unique_constraint_name "
            "AND ccu.constraint_schema = rc.unique_constraint_schema "
            "WHERE rc.constraint_schema = 'public' AND ccu.table_name = 'users'"
        ).fetchall()
    return {(t, c) for t, c in rows}


def test_every_user_column_in_the_migrated_schema_is_handled(pg_db, monkeypatch):
    cols = _columns(pg_db)
    pairs = {(t, c) for t, cs in cols.items() for c in cs}
    fks = _foreign_keys_to_users(pg_db)
    assert ("org_invites", "used_by_user_id") in fks  # the foreign-key scan really runs
    monkeypatch.setattr(offline, "_FK_TO_USERS", set(offline._FK_TO_USERS) | fks)
    assert ("auth_session_epochs", "user_id") in pairs
    assert offline._uncovered(pairs) == [], "add these to USER_DATA_TABLES or NOT_USER_DATA"


def test_every_registered_postgres_column_exists(pg_db):
    cols = _columns(pg_db)
    for spec in lifecycle.USER_DATA_TABLES:
        if spec.store in (lifecycle.STORE_POSTGRES, lifecycle.STORE_INVENTORY):
            assert spec.column in cols.get(spec.table, []), (spec.table, spec.column)


@pytest.fixture
def pg_app(pg_db, app_factory, monkeypatch, tmp_path):
    monkeypatch.setenv("COMMENT_UPLOAD_DIR", str(tmp_path / "comment-uploads"))
    import backend.dealer.routes as dealer_routes

    monkeypatch.setattr(dealer_routes, "UPLOAD_ROOT", (tmp_path / "dealer-uploads").resolve())
    main = app_factory(BILLING_STRIPE_ENABLED="0", INVENTORY_DATABASE_URL=pg_db.dsn)
    from backend.db.search_analytics_db import ensure_search_analytics_table
    from backend.db.user_history_db import ensure_car_history_table
    from backend.db.users_db import init_users_db

    init_users_db()
    ensure_search_analytics_table()
    ensure_car_history_table()
    main.app.config["TESTING"] = True
    return main


def _pg_insert_car(pg_db):
    def insert(dealer_id: str, vin: str) -> int:
        pg_db.add_cars([{"vin": vin, "dealer_id": dealer_id, "dealer_name": "Seller Name",
                         "description": "call me at home", "make": "Honda", "model": "Civic", "year": 2022}])
        with pg_db.connect() as conn:
            return int(conn.execute("SELECT id FROM cars WHERE vin = %s", (vin,)).fetchone()[0])
    return insert


def _pg_insert_dealership(pg_db):
    def insert() -> int:
        pg_db.add_dealerships([{}])
        with pg_db.connect() as conn:
            return int(conn.execute("SELECT MAX(id) FROM dealerships").fetchone()[0])
    return insert


def _populate_postgres_only(pg_db, uid: int) -> None:
    now = datetime.now(timezone.utc)
    with pg_db.connect() as conn:
        conn.execute(
            "INSERT INTO auth_phone_identities (user_id, phone_e164, phone_hash, country, verified_at, "
            "consent_at, consent_text_version) VALUES (%s, '+12025550109', 'hash-a', 'US', %s, %s, 'v1')",
            (uid, now, now),
        )
        conn.execute(
            "INSERT INTO auth_phone_identities (user_id, phone_e164, phone_hash, country, verified_at, "
            "consent_at, consent_text_version, dormant_user_id) "
            "VALUES (%s, '+12025550108', 'hash-b', 'US', %s, %s, 'v1', %s)",
            (uid + 1000, now, now, uid),
        )
        conn.execute(
            "INSERT INTO auth_phone_challenges (public_id, phone_hash, phone_e164, purpose, user_id, "
            "session_nonce, provider, expires_at) VALUES ('c1', 'hash-a', '+12025550109', 'login', %s, "
            "'n', 'fake', %s)",
            (uid, now + timedelta(minutes=10)),
        )
        conn.execute(
            "INSERT INTO auth_phone_challenges (public_id, phone_hash, purpose, user_id, session_nonce, "
            "provider, expires_at, status, finished_at) VALUES ('c2', 'hash-a', 'login', %s, 'n', 'fake', "
            "%s, 'approved', %s)",
            (uid, now, now),
        )
        conn.execute(
            "INSERT INTO auth_session_epochs (user_id, valid_after, reason) VALUES (%s, %s, 'logout')",
            (uid, now - timedelta(days=1)),
        )
        for kind, key in (("user", str(uid)), ("listing", f"{uid}:55"), ("user", str(uid + 1))):
            conn.execute(
                "INSERT INTO chat_usage_buckets (period, bucket_start, subject_kind, subject_key, messages) "
                "VALUES ('day', %s, %s, %s, 1)",
                (now.replace(hour=0, minute=0, second=0, microsecond=0), kind, key),
            )
        conn.execute(
            "INSERT INTO app_settings (key, value, updated_by) VALUES ('chat.test', '1', %s)", (uid,)
        )
        # V013 copies of the users-domain tables.
        conn.execute(
            "INSERT INTO users (id, username, email, password) OVERRIDING SYSTEM VALUE "
            "VALUES (%s, 'copy', 'copy@example.invalid', 'x')",
            (uid,),
        )
        conn.execute("INSERT INTO car_view_history (user_id, car_id) VALUES (%s, 1)", (uid,))
        conn.execute("INSERT INTO car_compare_history (user_id, car_id) VALUES (%s, 1)", (uid,))
        conn.execute("INSERT INTO compare_sessions (user_id, car_ids) VALUES (%s, '1,2')", (uid,))
        conn.execute("INSERT INTO search_events (user_id, source) VALUES (%s, 'listings')", (uid,))
        conn.commit()


def _left_in_postgres(pg_db, uid: int) -> dict[str, int]:
    left: dict[str, int] = {}
    with pg_db.connect() as conn:
        for table, cols in _columns(pg_db).items():
            for col in cols:
                if not offline._is_candidate(table, col) or (table, col) in lifecycle.NOT_USER_DATA:
                    continue
                if (table, col) == ("auth_session_epochs", "user_id"):
                    continue  # the sign-out mark, checked on its own below
                n = conn.execute(f'SELECT COUNT(*) FROM public."{table}" WHERE "{col}"::text = %s', (str(uid),)).fetchone()[0]
                if n:
                    left[f"{table}.{col}"] = int(n)
        n = conn.execute(
            "SELECT COUNT(*) FROM chat_usage_buckets WHERE (subject_kind = 'user' AND subject_key = %s) "
            "OR (subject_kind = 'listing' AND subject_key LIKE %s)",
            (str(uid), f"{uid}:%"),
        ).fetchone()[0]
        if n:
            left["chat_usage_buckets.subject_key"] = int(n)
        n = conn.execute(
            "SELECT COUNT(*) FROM cars WHERE dealer_id = %s OR (dealer_id LIKE 'dealer-portal-%%' AND "
            "(listing_active = 1 OR dealer_name <> %s OR description IS NOT NULL))",
            (f"dealer-portal-{uid}", lifecycle.FORMER_PORTAL_SELLER),
        ).fetchone()[0]
        n += conn.execute(
            "SELECT COUNT(*) FROM listings_grid_cards WHERE card_json LIKE '%%Seller Name%%' AND car_id IN "
            "(SELECT id FROM cars WHERE dealer_id LIKE 'dealer-portal-%%')"
        ).fetchone()[0]
        if n:
            left["cars.portal_listing_identifying"] = int(n)
    return left


def test_deleting_a_fully_populated_account_leaves_no_row_keyed_by_its_id(pg_app, pg_db, monkeypatch, tmp_path):
    monkeypatch.setattr(offline, "_insert_car", _pg_insert_car(pg_db))
    monkeypatch.setattr(offline, "_insert_dealership", _pg_insert_dealership(pg_db))
    from backend.db.users_db import delete_user_by_id, save_user
    from backend.db.users_sqlite import get_users_conn

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    seeded = offline._populate(uid, tmp_path)
    _populate_postgres_only(pg_db, uid)
    before = _left_in_postgres(pg_db, uid)
    for key in ("saved_cars.user_id", "saved_searches.user_id", "user_hidden_dealers.user_id",
                "user_search_history.user_id", "car_comments.user_id", "dealer_comments.user_id",
                "comment_attachments.user_id", "dealer_reviews.user_id", "dealer_vehicles.user_id",
                "auth_phone_identities.user_id", "auth_phone_identities.dormant_user_id",
                "auth_phone_challenges.user_id", "app_settings.updated_by", "users.id",
                "car_view_history.user_id", "car_compare_history.user_id", "compare_sessions.user_id",
                "search_events.user_id", "chat_usage_buckets.subject_key", "cars.portal_listing_identifying"):
        assert before.get(key), key

    t0 = datetime.now(timezone.utc)
    assert delete_user_by_id(uid) == (True, None)

    assert _left_in_postgres(pg_db, uid) == {}
    u = get_users_conn()
    try:
        assert offline._rows_for_uid(u, uid) == {}
    finally:
        u.close()
    assert not seeded["photo"].exists()
    with pg_db.connect() as conn:
        epoch = conn.execute(
            "SELECT valid_after, reason FROM auth_session_epochs WHERE user_id = %s", (uid,)
        ).fetchone()
        # The other account's counters and its number are untouched.
        assert conn.execute(
            "SELECT COUNT(*) FROM chat_usage_buckets WHERE subject_key = %s", (str(uid + 1),)
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT user_id, dormant_user_id FROM auth_phone_identities WHERE phone_hash = 'hash-b'"
        ).fetchone() == (uid + 1000, None)
        assert conn.execute(
            "SELECT COUNT(*) FROM auth_phone_challenges WHERE phone_e164 IS NOT NULL"
        ).fetchone()[0] == 0
    assert epoch is not None and epoch[1] == "delete" and epoch[0] >= t0 - timedelta(seconds=5)


def test_a_failed_postgres_purge_keeps_the_account_and_a_retry_finishes(pg_app, pg_db, monkeypatch, tmp_path):
    """The Postgres-only tables fail half way (after other stores were cleaned): the account row
    and its phone number stay, the deletion is reported as not done, and running it again
    removes everything."""
    monkeypatch.setattr(offline, "_insert_car", _pg_insert_car(pg_db))
    monkeypatch.setattr(offline, "_insert_dealership", _pg_insert_dealership(pg_db))
    from backend.db.users_db import delete_user_by_id, get_user_profile, save_user
    from backend.db.users_db.admin import PURGE_FAILED_MESSAGE

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    offline._populate(uid, tmp_path)
    _populate_postgres_only(pg_db, uid)

    real_has_table = lifecycle._pg_has_table

    def flaky(cur_exec, table):
        if table == "app_settings":
            raise RuntimeError("connection lost")
        return real_has_table(cur_exec, table)

    monkeypatch.setattr(lifecycle, "_pg_has_table", flaky)
    assert delete_user_by_id(uid) == (False, PURGE_FAILED_MESSAGE)
    assert get_user_profile(uid)
    left = _left_in_postgres(pg_db, uid)
    # The Postgres-only transaction was rolled back as a whole: the number is still there.
    assert left.get("auth_phone_identities.user_id") == 1 and left.get("users.id") == 1
    assert "saved_cars.user_id" not in left  # the inventory step had already run

    monkeypatch.setattr(lifecycle, "_pg_has_table", real_has_table)
    assert delete_user_by_id(uid) == (True, None)
    assert get_user_profile(uid) is None
    assert _left_in_postgres(pg_db, uid) == {}


def test_an_old_cookie_never_signs_in_to_a_new_account_with_the_same_id(pg_app, pg_db):
    from backend.db.users_db import delete_user_by_id, get_user_profile, save_user
    from backend.db.users_sqlite import get_users_conn

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    old = offline._signed_in(pg_app, uid)
    with old.session_transaction() as sess:
        sess["auth_at"] = sess["auth_seen_at"] = time.time() - 5
    assert old.get("/account/profile").status_code == 200

    assert delete_user_by_id(uid) == (True, None)
    conn = get_users_conn()
    try:
        conn.execute("DELETE FROM sqlite_sequence WHERE name = 'users'")
        conn.commit()
    finally:
        conn.close()
    time.sleep(0.01)
    new_uid = int(save_user("stranger", "stranger@example.invalid", PASSWORD, role="general_user"))
    assert new_uid == uid and get_user_profile(uid)["username"] == "stranger"

    r = old.get("/account/profile")
    assert r.status_code == 302 and "/login" in r.headers["Location"]
    with old.session_transaction() as sess:
        assert "user_id" not in sess

    fresh = offline._signed_in(pg_app, new_uid)
    assert fresh.get("/account/profile").status_code == 200


def test_a_reused_id_is_not_grandfathered_by_the_deleted_accounts_listings(pg_app, pg_db, monkeypatch):
    from backend.dealer import portal_sync
    from backend.db.users_db import delete_user_by_id, save_user
    from backend.db.users_sqlite import get_users_conn

    uid = int(save_user("seller1", "seller1@example.invalid", PASSWORD, role="general_user"))
    pg_db.add_cars([{"vin": "1HGCV1F30LA000009", "dealer_id": f"dealer-portal-{uid}", "dealer_name": "Seller",
                     "first_seen_at": "2026-01-01T00:00:00+00:00", "scraped_at": "2026-01-01T00:00:00+00:00"}])
    assert portal_sync._public_rows_say_grandfathered(uid) is True
    assert portal_sync._vin_owner("1HGCV1F30LA000009", uid) == "own"

    assert delete_user_by_id(uid) == (True, None)
    conn = get_users_conn()
    try:
        conn.execute("DELETE FROM sqlite_sequence WHERE name = 'users'")
        conn.commit()
    finally:
        conn.close()
    assert int(save_user("stranger", "stranger@example.invalid", PASSWORD, role="general_user")) == uid
    assert portal_sync._public_rows_say_grandfathered(uid) is False
    assert portal_sync._vin_owner("1HGCV1F30LA000009", uid) != "own"
    with pg_db.connect() as conn:
        (did,) = conn.execute("SELECT dealer_id FROM cars WHERE vin = '1HGCV1F30LA000009'").fetchone()
    assert did.startswith(lifecycle.CLOSED_PORTAL_PREFIX)
    from backend.utils.user_listings import is_dealer_portal_dealer_id

    assert is_dealer_portal_dealer_id(did)  # still a user-posted row: the scanner leaves it alone


def test_export_reads_the_postgres_tables(pg_app, pg_db, monkeypatch, tmp_path):
    monkeypatch.setattr(offline, "_insert_car", _pg_insert_car(pg_db))
    monkeypatch.setattr(offline, "_insert_dealership", _pg_insert_dealership(pg_db))
    from backend.db.users_db import save_user

    uid = int(save_user("shopper1", "shopper1@example.invalid", PASSWORD, role="general_user"))
    offline._populate(uid, tmp_path)
    _populate_postgres_only(pg_db, uid)
    data = lifecycle.export_user_data(uid)
    assert data["unavailable"] == []
    for table in ("saved_cars", "saved_searches", "dealer_reviews", "dealer_vehicles", "chat_usage_buckets"):
        assert data["tables"].get(table), table
    assert "auth_phone_identities" not in data["tables"]
    # the account's own number, never the other account's
    assert data["phone_sign_in"]["phone_e164"] == "+12025550109"
    assert "+12025550108" not in str(data)


def test_history_retention_purges_the_postgres_copies_by_age(pg_db):
    from backend.db import history_retention as hr

    now = datetime(2026, 11, 28, tzinfo=timezone.utc)
    with pg_db.connect() as conn:
        for age in (10, 200, 400):
            conn.execute("INSERT INTO search_events (user_id, source, occurred_at) VALUES (1, 's', %s)",
                         (now - timedelta(days=age),))
            conn.execute("INSERT INTO compare_sessions (user_id, car_ids, compared_at) VALUES (1, '1', %s)",
                         (now - timedelta(days=age),))
        conn.commit()
    with pg_db.connect() as pg:
        import sqlite3

        out = hr.purge_expired_history(now=now, users_conn=sqlite3.connect(":memory:"), pg_conn=pg)
    assert out["postgres.search_events"] == 2 and out["postgres.compare_sessions"] == 1
    with pg_db.connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM search_events").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM compare_sessions").fetchone()[0] == 2


def test_web_runner_takes_the_lock_and_runs_every_purge(pg_db, monkeypatch):
    from backend import maintenance

    monkeypatch.setattr(maintenance, "_purge_history", lambda: None)
    out = maintenance.run_once()
    assert out == {"phone": "ok", "chat_usage": "ok", "history": "ok"}
    with pg_db.connect() as conn:
        conn.autocommit = True
        assert conn.execute("SELECT pg_try_advisory_lock(%s)", (maintenance.ADVISORY_LOCK_KEY,)).fetchone()[0]
        conn.execute("SELECT pg_advisory_unlock(%s)", (maintenance.ADVISORY_LOCK_KEY,))
