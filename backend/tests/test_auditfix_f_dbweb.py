"""Regression tests for the F_dbweb audit bundle (db / web / concurrency findings)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

import backend.db.inventory_db as inventory_db
from backend.db.inventory_db import init_inventory_db, link_cars_to_dealership_registry


# --------------------------------------------------------------------------- DB-02


def _inv_db(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    dbp = tmp_path / "inv.db"
    monkeypatch.setattr(inventory_db, "DB_PATH", str(dbp))
    init_inventory_db()
    return dbp


def _add_car(conn: sqlite3.Connection, vin: str, dealer_url: str, dealer_id: str) -> None:
    conn.execute(
        """
        INSERT INTO cars (vin, title, year, make, model, price, mileage, dealer_url,
                          dealer_id, scraped_at, listing_active)
        VALUES (?, 't', 2024, 'X', 'Y', 1, 0, ?, ?, '2026-01-01T00:00:00Z', 1)
        """,
        (vin, dealer_url, dealer_id),
    )


def _add_registry(conn: sqlite3.Connection, rid: int, name: str, url: str) -> None:
    conn.execute(
        "INSERT INTO dealerships (id, name, website_url, city, state) VALUES (?, ?, ?, 'c', 'ST')",
        (rid, name, url),
    )


def _registry_of(dbp: Path, vin: str):
    conn = sqlite3.connect(str(dbp))
    try:
        row = conn.execute("SELECT dealership_registry_id FROM cars WHERE vin = ?", (vin,)).fetchone()
    finally:
        conn.close()
    return row[0]


def test_link_cars_host_match_is_anchored_not_substring(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dbp = _inv_db(monkeypatch, tmp_path)
    conn = sqlite3.connect(str(dbp))
    _add_registry(conn, 170, "Subaru of America", "https://www.subaru.com")
    _add_car(conn, "IRVINE00000000001", "https://www.irvinesubaru.com", "irvine-subaru")
    _add_car(conn, "SUBARU00000000001", "https://www.subaru.com", "subaru-of-america")
    _add_car(conn, "SUBARU00000000002", "https://subaru.com/inventory", "subaru-of-america")
    conn.commit()
    conn.close()

    n = link_cars_to_dealership_registry(170, "https://www.subaru.com")

    assert n == 2
    assert _registry_of(dbp, "IRVINE00000000001") is None
    assert _registry_of(dbp, "SUBARU00000000001") == 170
    assert _registry_of(dbp, "SUBARU00000000002") == 170


def test_link_cars_shared_host_links_only_by_dealer_id(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dbp = _inv_db(monkeypatch, tmp_path)
    conn = sqlite3.connect(str(dbp))
    _add_registry(conn, 901, "AutoSavvy Woods Cross", "https://www.autosavvy.com")
    _add_registry(conn, 902, "AutoSavvy Salt Lake", "https://www.autosavvy.com")
    _add_car(conn, "AUTOSAVVY000000001", "https://www.autosavvy.com", "autosavvy-com-woods-cross-ut")
    _add_car(conn, "AUTOSAVVY000000002", "https://www.autosavvy.com", "autosavvy-com-salt-lake-ut")
    conn.commit()
    conn.close()

    n = link_cars_to_dealership_registry(
        901, "https://www.autosavvy.com", dealer_id_slug="autosavvy-com-woods-cross-ut"
    )

    assert n == 1
    assert _registry_of(dbp, "AUTOSAVVY000000001") == 901
    assert _registry_of(dbp, "AUTOSAVVY000000002") is None

    # Without a dealer_id there is nothing to tell the sister stores apart: link nothing.
    assert link_cars_to_dealership_registry(902, "https://www.autosavvy.com") == 0
    assert _registry_of(dbp, "AUTOSAVVY000000002") is None


# --------------------------------------------------------------------------- DB-03


@pytest.fixture
def dealerships_conn(tmp_path, monkeypatch):
    from backend.db import dealerships_db as ddb

    path = tmp_path / "dd.db"

    def _conn():
        return sqlite3.connect(path)

    monkeypatch.setattr(ddb, "get_conn", _conn)
    monkeypatch.setattr("backend.db.inventory_pg.is_inventory_postgres", lambda: False)
    c = _conn()
    ddb.ensure_dealerships_table(c.cursor())
    c.commit()
    c.close()
    return ddb, _conn


def _insert_dealership(
    conn_factory, name, url, city, state="CA", *, osm_id=None, street=None
) -> int:
    c = conn_factory()
    cur = c.execute(
        "INSERT INTO dealerships (name, website_url, city, state, osm_id, street_address) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (name, url, city, state, osm_id, street),
    )
    c.commit()
    rid = int(cur.lastrowid)
    c.close()
    return rid


def _dup_of(conn_factory, rid):
    c = conn_factory()
    try:
        return c.execute("SELECT duplicate_of_id FROM dealerships WHERE id = ?", (rid,)).fetchone()[0]
    finally:
        c.close()


def test_dedupe_keeps_same_site_rooftops_in_different_cities(dealerships_conn) -> None:
    ddb, conn = dealerships_conn
    a = _insert_dealership(conn, "Smith Honda", "https://smithhonda.example", "Irvine")
    b = _insert_dealership(conn, "Smith Honda", "https://smithhonda.example", "Tustin")
    out = ddb.deduplicate_dealerships()
    assert out["pairs_flagged"] == 0
    assert _dup_of(conn, a) is None and _dup_of(conn, b) is None


def test_dedupe_keeps_rooftops_with_different_osm_id_or_street_number(dealerships_conn) -> None:
    ddb, conn = dealerships_conn
    a = _insert_dealership(conn, "Ted Russell Ford", "https://trf.example", "Knoxville", street="9235 Parkside Dr")
    b = _insert_dealership(conn, "Ted Russell Ford Parkside", "https://trf.example", "Knoxville", street="12000 Kingston Pike")
    c = _insert_dealership(conn, "Lot Motors", "https://lot.example", "Reno", osm_id="node/1")
    d = _insert_dealership(conn, "Lot Motors", "https://lot.example", "Reno", osm_id="node/2")
    out = ddb.deduplicate_dealerships()
    assert out["pairs_flagged"] == 0
    assert all(_dup_of(conn, r) is None for r in (a, b, c, d))


def test_dedupe_still_flags_true_duplicates(dealerships_conn) -> None:
    ddb, conn = dealerships_conn
    a = _insert_dealership(conn, "Smith Honda", "https://smithhonda.example", "Irvine")
    b = _insert_dealership(conn, "Smith Honda", "https://www.smithhonda.example/", "irvine")
    out = ddb.deduplicate_dealerships()
    assert out["pairs_flagged"] == 1
    assert out["details"][0]["duplicate_id"] == b and out["details"][0]["canonical_id"] == a
    assert _dup_of(conn, b) == a and _dup_of(conn, a) is None


def test_dedupe_does_not_chain_onto_a_flagged_row(dealerships_conn) -> None:
    ddb, conn = dealerships_conn
    # B matches A (94) and C matches B (92), but C does not match A (83): C must not be
    # flagged as a duplicate of B, because B is itself a duplicate of A.
    a = _insert_dealership(conn, "Smith Honda", "https://smithhonda.example", "Irvine")
    b = _insert_dealership(conn, "Smith Honda", "https://smithhonda.com", "Irvine")
    c = _insert_dealership(conn, "Smith Honda", "https://smithhondairvine.com", "Irvine")
    out = ddb.deduplicate_dealerships()
    assert [(d["duplicate_id"], d["canonical_id"]) for d in out["details"]] == [(b, a)]
    assert _dup_of(conn, c) is None


def test_dedupe_does_not_use_a_preexisting_duplicate_as_canonical(dealerships_conn) -> None:
    ddb, conn = dealerships_conn
    a = _insert_dealership(conn, "Smith Honda", "https://smithhonda.example", "Irvine")
    b = _insert_dealership(conn, "Smith Honda", "https://smithhonda.example", "Irvine")
    c = _insert_dealership(conn, "Smith Honda", "https://smithhonda.example", "Irvine")
    cx = conn()
    cx.execute("UPDATE dealerships SET duplicate_of_id = ? WHERE id = ?", (a, b))
    cx.commit()
    cx.close()
    out = ddb.deduplicate_dealerships()
    assert {(d["duplicate_id"], d["canonical_id"]) for d in out["details"]} == {(c, a)}


# --------------------------------------------------------------------------- DB-04


class _FakeGeoConn:
    """psycopg-like abort semantics: after a failed statement every statement fails
    until ``rollback()``."""

    def __init__(self, fail_on: str, rows_by_table: dict[str, list[tuple]]):
        self.fail_on = fail_on
        self.rows_by_table = rows_by_table
        self.aborted = False
        self.rollbacks = 0
        self.statements: list[str] = []

    def rollback(self) -> None:
        self.rollbacks += 1
        self.aborted = False

    def execute(self, sql: str, params=None):
        self.statements.append(sql)
        if self.aborted:
            raise RuntimeError("current transaction is aborted")
        if self.fail_on in sql:
            self.aborted = True
            raise RuntimeError("canceling statement due to statement timeout")
        rows: list[tuple] = []
        for table, table_rows in self.rows_by_table.items():
            if table in sql:
                rows = table_rows
        return _FakeCursor(rows)


class _FakeCursor:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return list(self._rows)


def test_geo_index_logs_failed_read_and_recovers_transaction(caplog) -> None:
    from backend.db.dealer_geo import load_dealer_geo_index, load_registry_coords_map

    conn = _FakeGeoConn(
        "dealer_geopoints",
        {"FROM dealerships": [("https://www.a.com", 33.0, -117.0)]},
    )
    with caplog.at_level("WARNING", logger="backend.db.dealer_geo"):
        geo = load_dealer_geo_index(conn)
    assert any("dealer_geopoints" in r.getMessage() for r in caplog.records)
    assert conn.rollbacks == 1
    # the registry reads that follow still ran and filled the index
    assert geo.get("https://www.a.com") == (33.0, -117.0)

    conn2 = _FakeGeoConn("FROM dealerships", {"FROM dealerships": []})
    caplog.clear()
    with caplog.at_level("WARNING", logger="backend.db.dealer_geo"):
        assert load_registry_coords_map(conn2) == {}
    assert caplog.records and conn2.rollbacks == 1


def test_geo_index_strict_reraises_after_rollback() -> None:
    from backend.db.dealer_geo import load_dealer_geo_index, load_registry_coords_map

    conn = _FakeGeoConn("dealer_geopoints", {})
    with pytest.raises(RuntimeError, match="statement timeout"):
        load_dealer_geo_index(conn, strict=True)
    assert conn.rollbacks == 1
    conn2 = _FakeGeoConn("FROM dealerships", {})
    with pytest.raises(RuntimeError, match="statement timeout"):
        load_registry_coords_map(conn2, strict=True)


def test_fallback_dealer_urls_keeps_previous_list_when_geo_load_fails(monkeypatch) -> None:
    import contextlib
    import time

    from backend.db.repositories import grid_cards_repo as gc

    conn = _FakeGeoConn("dealer_geopoints", {"FROM cars c": [("https://a.com", "a-dealer", 40)]})

    @contextlib.contextmanager
    def _db_conn():
        yield conn

    monkeypatch.setattr(gc, "db_conn", _db_conn)
    previous = [("https://a.com", "a-dealer", 40, (33.0, -117.0))]
    monkeypatch.setattr(gc, "_fallback_urls_cache", (time.monotonic() - 10_000, previous))

    with pytest.raises(RuntimeError, match="statement timeout"):
        gc._load_fallback_dealer_urls()
    with pytest.raises(RuntimeError, match="statement timeout"):
        gc._refresh_fallback_in_background()
    # the old list is kept, not replaced by an all-None-coords list
    assert gc._fallback_urls_cache is not None and gc._fallback_urls_cache[1] == previous


# --------------------------------------------------------------------------- DB-05


def test_scan_counter_concurrent_increments_are_not_lost(tmp_path, monkeypatch) -> None:
    import json
    import threading

    from backend.cron import scan_run_counter as src

    counter_path = tmp_path / "scanner_run_counter.json"
    monkeypatch.setattr(src, "COUNTER_PATH", counter_path)
    errors: list[BaseException] = []
    threads_n, per_thread = 8, 15

    def _work() -> None:
        for _ in range(per_thread):
            try:
                src.record_scanner_batch_finished()
            except BaseException as ex:  # noqa: BLE001 - the test reports every failure
                errors.append(ex)

    threads = [threading.Thread(target=_work) for _ in range(threads_n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    assert json.loads(counter_path.read_text(encoding="utf-8"))["batch_count"] == threads_n * per_thread
    assert [p.name for p in tmp_path.iterdir()] == ["scanner_run_counter.json"]


def test_scan_counter_mark_synced_does_not_clobber_a_concurrent_increment(tmp_path, monkeypatch) -> None:
    import json

    from backend.cron import scan_run_counter as src

    monkeypatch.setattr(src, "COUNTER_PATH", tmp_path / "scanner_run_counter.json")
    src.record_scanner_batch_finished()
    src.mark_dealer_ratings_synced()
    state = json.loads((tmp_path / "scanner_run_counter.json").read_text(encoding="utf-8"))
    assert state["batch_count"] == 1 and state["last_rating_sync_at"]


def test_gas_prices_write_payload_concurrent_writers_do_not_collide(tmp_path, monkeypatch) -> None:
    import json
    import threading

    from backend.cron import sync_gas_prices as sgp

    out_path = tmp_path / "live_gas_prices.json"
    monkeypatch.setattr(sgp, "OUTPUT_PATH", out_path)
    errors: list[BaseException] = []

    def _work(n: int) -> None:
        for i in range(20):
            try:
                sgp.write_payload({"writer": n, "i": i})
            except BaseException as ex:  # noqa: BLE001
                errors.append(ex)

    threads = [threading.Thread(target=_work, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    assert "writer" in json.loads(out_path.read_text(encoding="utf-8"))
    assert [p.name for p in tmp_path.iterdir()] == ["live_gas_prices.json"]


# --------------------------------------------------------------------------- DB-06


def test_facet_rebuild_failure_is_throttled_and_logged(monkeypatch, caplog, request) -> None:
    from backend.db.repositories import listings_repo as lr

    request.addfinalizer(lr.clear_inventory_listings_cache)  # drop the fake-token facets

    class _Clock:
        t = 1000.0

        def __call__(self) -> float:
            return self.t

    clock = _Clock()
    tokens = [("t", 0)]
    attempts: list[int] = []
    fail = [False]

    def _build():
        attempts.append(1)
        if fail[0]:
            raise RuntimeError("statement timeout")
        return {"n": len(attempts)}

    monkeypatch.setattr(lr, "_facet_clock", clock)
    monkeypatch.delenv("FACET_REBUILD_MIN_INTERVAL_S", raising=False)
    monkeypatch.setattr("backend.db.repositories.grid_cards_repo.grid_scope_token", lambda: tokens[0])
    monkeypatch.setattr(lr, "_build_filter_options_uncached", _build)
    lr.clear_inventory_listings_cache()

    def _settle() -> None:
        t = lr._facet_options_rebuild_thread
        if t is not None:
            t.join(timeout=5)

    assert lr.get_filter_options() == {"n": 1}  # cold build (inline, succeeds)
    tokens[0] = ("t", 1)
    fail[0] = True
    clock.t += 301
    before = len(attempts)
    with caplog.at_level("WARNING", logger=lr.__name__):
        for _ in range(6):  # six requests in the same instant
            assert lr.get_filter_options() == {"n": 1}  # old facets keep being served
            _settle()
    assert len(attempts) - before == 1  # one attempt, not one per request
    assert any("facet options rebuild failed" in r.getMessage() for r in caplog.records)

    clock.t += 301  # past the interval again: exactly one more attempt
    for _ in range(3):
        lr.get_filter_options()
        _settle()
    assert len(attempts) - before == 2


# --------------------------------------------------------------------------- DB-07


def test_delete_user_by_id_removes_that_exact_row_on_case_variant_duplicate_emails(
    tmp_path, monkeypatch
) -> None:
    from backend.db.users_db import delete_user_by_id, get_user_admin_record, init_users_db, save_user
    from backend.utils.roles import ROLE_GENERAL

    db_path = tmp_path / "users.db"
    monkeypatch.setenv("USERS_DB_PATH", str(db_path))
    init_users_db()
    first = save_user("bob_a", "bob@x.com", "password123", role=ROLE_GENERAL)
    second = save_user("bob_b", "other@x.com", "password123", role=ROLE_GENERAL)
    # Legacy shape: case-variant duplicate emails coexist because the unique index
    # could not be built on that database.
    raw = sqlite3.connect(str(db_path))
    raw.execute("DROP INDEX IF EXISTS idx_users_email_ci")
    raw.execute("UPDATE users SET email = 'Bob@x.com' WHERE id = ?", (second,))
    raw.commit()
    raw.close()

    ok, err = delete_user_by_id(second)

    assert (ok, err) == (True, None)
    assert get_user_admin_record(second) is None
    assert get_user_admin_record(first) is not None


def test_delete_user_by_email_still_deletes_the_matching_user(tmp_path, monkeypatch) -> None:
    from backend.db.users_db import delete_user_by_email, get_user_admin_record, init_users_db, save_user
    from backend.utils.roles import ROLE_GENERAL

    monkeypatch.setenv("USERS_DB_PATH", str(tmp_path / "users.db"))
    init_users_db()
    uid = save_user("gone2", "gone2@example.com", "password123", role=ROLE_GENERAL)
    assert delete_user_by_email("GONE2@example.com") is True
    assert get_user_admin_record(uid) is None
    assert delete_user_by_email("gone2@example.com") is False


# --------------------------------------------------------------------------- DB-08


def test_purge_old_search_events_and_compare_sessions_remove_only_old_rows(
    tmp_path, monkeypatch
) -> None:
    from backend.db import search_analytics_db as sa
    from backend.db import user_history_db as uh

    db_path = tmp_path / "users.db"
    monkeypatch.setenv("USERS_DB_PATH", str(db_path))
    sa.ensure_search_analytics_table()
    uh.ensure_car_history_table()
    raw = sqlite3.connect(str(db_path))
    for days_ago in (500, 450, 410, 200, 10, 1):
        raw.execute(
            "INSERT INTO search_events (occurred_at, source) "
            "VALUES (datetime('now', ?), 'listings')",
            (f"-{days_ago} days",),
        )
        raw.execute(
            "INSERT INTO compare_sessions (user_id, car_ids, compared_at) "
            "VALUES (1, '1,2', datetime('now', ?))",
            (f"-{days_ago} days",),
        )
    raw.commit()

    # batch=2 forces the loop to run several times (3 old rows), and it must terminate
    assert sa.purge_old_search_events(400, batch=2) == 3
    assert uh.purge_old_compare_sessions(400, batch=2) == 3

    left = [r[0] for r in raw.execute("SELECT COUNT(*) FROM search_events")]
    assert left == [3]
    assert [r[0] for r in raw.execute("SELECT COUNT(*) FROM compare_sessions")] == [3]
    raw.close()

    # nothing left to purge
    assert sa.purge_old_search_events(400) == 0


def test_purge_search_events_never_cuts_into_the_dashboard_window(tmp_path, monkeypatch) -> None:
    from backend.db import search_analytics_db as sa

    db_path = tmp_path / "users.db"
    monkeypatch.setenv("USERS_DB_PATH", str(db_path))
    sa.ensure_search_analytics_table()
    raw = sqlite3.connect(str(db_path))
    raw.execute(
        "INSERT INTO search_events (occurred_at, source) VALUES (datetime('now', '-300 days'), 'x')"
    )
    raw.commit()
    assert sa.purge_old_search_events(days=30) == 0  # floor: the dashboard reads 365 days
    assert raw.execute("SELECT COUNT(*) FROM search_events").fetchone()[0] == 1
    raw.close()


# --------------------------------------------------------------------------- CONC-01

_ENC_KEY = "pytest-auditfix-users-db-key-0123456789abcdef"


@pytest.fixture
def encrypted_users_db(tmp_path, monkeypatch):
    """A real SQLCipher users.db (production shape): its exception classes are not sqlite3's."""
    pytest.importorskip("sqlcipher3")
    from backend.db import users_sqlite

    monkeypatch.setenv("USERS_DB_PATH", str(tmp_path / "users_enc.db"))
    monkeypatch.setenv("USERS_DB_ENCRYPTION_KEY", _ENC_KEY)
    monkeypatch.setenv("ALLOW_UNENCRYPTED_USER_DB", "")
    users_sqlite.reset_users_conn_pool()
    from backend.db.users_db import init_users_db

    init_users_db()
    yield tmp_path / "users_enc.db"
    users_sqlite.reset_users_conn_pool()


def test_error_helpers_match_sqlite3_and_sqlcipher_classes_by_name() -> None:
    import sqlcipher3.dbapi2 as sc

    from backend.db.users_db import is_db_error, is_integrity_error, is_operational_error

    assert not issubclass(sc.IntegrityError, sqlite3.IntegrityError)  # the premise of the bug
    for exc in (sqlite3.IntegrityError("x"), sc.IntegrityError("x")):
        assert is_integrity_error(exc) and is_db_error(exc) and not is_operational_error(exc)
    for exc in (sqlite3.OperationalError("x"), sc.OperationalError("x")):
        assert is_operational_error(exc) and is_db_error(exc) and not is_integrity_error(exc)
    assert not (is_integrity_error(ValueError("x")) or is_db_error(ValueError("x")))


def test_register_duplicate_race_under_sqlcipher_returns_duplicate_user(
    encrypted_users_db, monkeypatch
) -> None:
    from backend.auth import app_registration as reg

    uid, code, _msg, _ = reg.register_general_app_user("dupuser", "dup@example.com", "long-password-1")
    assert uid and code is None
    # Both concurrent requests passed the existence pre-check before either inserted.
    monkeypatch.setattr(reg, "user_exists_by_email", lambda *_a, **_k: False)
    monkeypatch.setattr(reg, "user_exists_by_username", lambda *_a, **_k: False)

    uid2, code2, _msg2, _ = reg.register_general_app_user("dupuser", "dup@example.com", "long-password-1")

    assert uid2 is None and code2 == "duplicate_user"


def test_create_org_duplicate_under_sqlcipher_is_a_recognised_integrity_error(encrypted_users_db) -> None:
    from backend.db.users_db import create_org, is_integrity_error

    create_org("Smith Honda")
    with pytest.raises(Exception) as ei:
        create_org("Smith Honda")
    assert is_integrity_error(ei.value)
    assert not isinstance(ei.value, sqlite3.IntegrityError)


def test_init_users_db_survives_case_duplicate_accounts_under_sqlcipher(encrypted_users_db) -> None:
    from backend.db.users_db import init_users_db

    # Legacy shape: the case-insensitive unique indexes are missing and two accounts
    # differ only by case. Boot must log the collision and carry on, not crash.
    from backend.db.users_db import get_conn

    conn = get_conn()
    conn.execute("DROP INDEX IF EXISTS idx_users_email_ci")
    conn.execute("DROP INDEX IF EXISTS idx_users_username_ci")
    conn.execute("INSERT INTO users (username, email, password) VALUES ('foo1', 'Foo@x.com', 'h')")
    conn.execute("INSERT INTO users (username, email, password) VALUES ('foo2', 'foo@x.com', 'h')")
    conn.commit()
    conn.close()
    init_users_db()  # must not raise


def test_dealer_register_org_name_taken_shows_message_not_500(app_factory, monkeypatch) -> None:
    """A driver whose IntegrityError is not a sqlite3 subclass (SQLCipher) must still be handled."""
    app = app_factory().app
    from backend.auth.phone import turnstile
    from backend.dealer import routes as dealer_routes

    class DatabaseError(Exception):
        pass

    class IntegrityError(DatabaseError):  # same name and shape as sqlcipher3.dbapi2.IntegrityError
        pass

    def _taken(_name):
        raise IntegrityError("UNIQUE constraint failed: orgs.name")

    monkeypatch.setattr(dealer_routes, "create_org", _taken)
    turnstile.set_verifier(turnstile.FakeTurnstileVerifier({"pass"}))
    try:
        with app.test_client() as c:
            from backend.utils.csrf import _SESSION_KEY

            with c.session_transaction() as sess:
                sess[_SESSION_KEY] = "c" * 32
            r = c.post(
                "/dealer/register",
                data={
                    "csrf_token": "c" * 32,
                    "username": "newdealer",
                    "email": "newdealer@example.com",
                    "password": "dealer-password-long-1",
                    "org_name": "Smith Honda",
                    "cf-turnstile-response": "pass",
                },
            )
    finally:
        turnstile.set_verifier(None)
    assert r.status_code == 200
    assert b"already in use" in r.data


def test_save_user_retries_sqlcipher_lock_errors_and_always_returns_the_handle(monkeypatch) -> None:
    sc = pytest.importorskip("sqlcipher3.dbapi2")
    from backend.db.users_db import accounts

    state = {"inserts": 0, "opened": 0, "closed": 0}

    class _Cur:
        lastrowid = 7

        def execute(self, sql, params=()):
            if not sql.startswith("PRAGMA"):
                state["inserts"] += 1
                if state["inserts"] <= 2:
                    raise sc.OperationalError("database is locked")

        def fetchall(self):
            return [(0, "id"), (1, "username"), (2, "email"), (3, "password"), (4, "role")]

    class _Conn:
        def __init__(self):
            state["opened"] += 1

        def cursor(self):
            return _Cur()

        def commit(self):
            pass

        def close(self):
            state["closed"] += 1

    monkeypatch.setattr(accounts, "get_conn", _Conn)
    monkeypatch.setattr(accounts.time, "sleep", lambda _s: None)

    assert accounts.save_user("lockeduser", "locked@example.com", "long-password-1") == 7
    assert state["inserts"] == 3  # two lock errors were retried
    assert state["opened"] == state["closed"] == 3  # every handle handed back

    # a non-lock error is raised at once, and the handle is still handed back
    state.update(inserts=-100, opened=0, closed=0)

    def _boom(self, sql, params=()):
        if not sql.startswith("PRAGMA"):
            raise sc.IntegrityError("UNIQUE constraint failed: index 'idx_users_email_ci'")

    monkeypatch.setattr(_Cur, "execute", _boom)
    with pytest.raises(sc.IntegrityError):
        accounts.save_user("lockeduser", "locked@example.com", "long-password-1")
    assert state["opened"] == state["closed"] == 1


# ---------------------------------------------------------------- CONC-07 / UTIL-14


class _PgCur:
    def __init__(self, log):
        self.log = log

    def execute(self, sql, params=None):
        self.log.append((sql, params))

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _PgRecorder:
    def __init__(self):
        self.log: list[tuple[str, object]] = []
        self.commits = 0

    def cursor(self):
        return _PgCur(self.log)

    def commit(self):
        self.commits += 1


def _inventory_with_cars(active: int, inactive: int = 0):
    inv = sqlite3.connect(":memory:")
    inv.execute("CREATE TABLE cars (id INTEGER PRIMARY KEY, make TEXT, model TEXT, listing_active INTEGER, "
                "dealership_registry_id INTEGER)")
    inv.execute("CREATE TABLE dealerships (id INTEGER PRIMARY KEY, city TEXT, state TEXT)")
    for i in range(1, active + 1):
        inv.execute("INSERT INTO cars VALUES (?, 'Honda', 'Civic', 1, NULL)", (i,))
    for i in range(active + 1, active + inactive + 1):
        inv.execute("INSERT INTO cars VALUES (?, 'Honda', 'Civic', 0, NULL)", (i,))
    inv.commit()
    return inv


class _KeepOpen:
    """Hands a shared in-memory sqlite connection to the code under test, ignoring close()."""

    def __init__(self, inv):
        self.inv = inv

    @property
    def row_factory(self):
        return self.inv.row_factory

    @row_factory.setter
    def row_factory(self, value):
        self.inv.row_factory = value

    def __getattr__(self, name):
        if name == "close":
            return lambda: None
        return getattr(self.inv, name)


def test_reindex_listings_never_truncates_and_keeps_old_rows_when_embedding_fails(monkeypatch) -> None:
    from backend.vector import pgvector_service as svc

    inv = _inventory_with_cars(130)  # 128 + 2: the second embed call (the remainder batch) fails
    monkeypatch.setattr(svc, "inventory_get_conn", lambda: _KeepOpen(inv))
    monkeypatch.setattr(svc, "_model_name", lambda: "m")
    calls = {"n": 0}

    def _embed(docs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("embedding model failed")
        return [[0.0] for _ in docs]

    monkeypatch.setattr(svc, "_embed_texts", _embed)
    pg = _PgRecorder()

    with pytest.raises(RuntimeError, match="embedding model failed"):
        svc._reindex_listings(pg)

    statements = [s for s, _ in pg.log]
    assert not any("TRUNCATE" in s.upper() for s in statements)
    assert not any("DELETE" in s.upper() for s in statements)  # the old index is untouched
    assert sum("INSERT" in s for s in statements) == 128  # the first batch was upserted in place


def test_reindex_listings_success_upserts_active_cars_then_deletes_stale_vectors(monkeypatch) -> None:
    from backend.vector import pgvector_service as svc

    inv = _inventory_with_cars(3, inactive=2)
    monkeypatch.setattr(svc, "inventory_get_conn", lambda: _KeepOpen(inv))
    monkeypatch.setattr(svc, "_model_name", lambda: "m")
    monkeypatch.setattr(svc, "_embed_texts", lambda docs: [[0.0] for _ in docs])
    pg = _PgRecorder()

    assert svc._reindex_listings(pg) == 3

    statements = [s for s, _ in pg.log]
    assert not any("TRUNCATE" in s.upper() for s in statements)
    inserted = [p[0] for s, p in pg.log if "INSERT" in s]
    assert inserted == [1, 2, 3]  # the delisted cars (ids 4, 5) are not embedded
    delete_sql, delete_params = pg.log[-1]
    assert "DELETE" in delete_sql.upper() and delete_params == ([1, 2, 3],)
    assert pg.commits >= 2


def test_reindex_listings_empty_inventory_clears_the_index(monkeypatch) -> None:
    from backend.vector import pgvector_service as svc

    monkeypatch.setattr(svc, "inventory_get_conn", lambda: _KeepOpen(_inventory_with_cars(0)))
    monkeypatch.setattr(svc, "_model_name", lambda: "m")
    pg = _PgRecorder()
    assert svc._reindex_listings(pg) == 0
    delete_sql, delete_params = pg.log[-1]
    assert "DELETE" in delete_sql.upper() and delete_params == ([],)


def test_reindex_dealers_deletes_only_after_all_batches_and_never_truncates(monkeypatch) -> None:
    from backend.vector import pgvector_service as svc

    rows = [(i, f"Dealer {i}", "https://d.example", "Charlotte", "NC", 35.0, -80.0) for i in range(1, 4)]

    class _SqlConn:
        def cursor(self):
            class _C:
                def execute(self, *_a):
                    pass

                def fetchall(self):
                    return rows

            return _C()

        def close(self):
            pass

    monkeypatch.setattr(svc, "inventory_get_conn", _SqlConn)
    monkeypatch.setattr(svc, "_model_name", lambda: "m")
    monkeypatch.setattr(svc, "_embed_texts", lambda docs: [[0.0] for _ in docs])
    pg = _PgRecorder()
    assert svc._reindex_dealers(pg) == 3
    assert not any("TRUNCATE" in s.upper() for s, _ in pg.log)
    assert "DELETE" in pg.log[-1][0].upper() and pg.log[-1][1] == ([1, 2, 3],)


# --------------------------------------------------------------------------- CONC-11


@pytest.fixture
def home_dashboard_state(request):
    from backend.routes import home_dashboard as hd

    def _reset():
        hd._reco_cache.clear()
        hd._reco_refreshers.clear()
        hd._reco_build_locks.clear()

    _reset()
    request.addfinalizer(_reset)
    return hd


def test_reco_build_locks_do_not_accumulate_per_key(home_dashboard_state, monkeypatch) -> None:
    hd = home_dashboard_state
    monkeypatch.setattr(hd, "hidden_dealer_ids_for_user", lambda _uid: set())
    monkeypatch.setattr(
        hd, "_recommendations_for_user_uncached", lambda *a, **k: ([{"id": 1}], {"title": "t"})
    )
    for uid in range(1, 701):
        rows, _heading = hd._recommendations_for_user(uid)
        assert rows == [{"id": 1}]
    assert len(hd._reco_cache) <= 500
    assert len(hd._reco_build_locks) == 0


def test_reco_build_lock_is_dropped_even_when_the_build_fails(home_dashboard_state, monkeypatch) -> None:
    hd = home_dashboard_state
    monkeypatch.setattr(hd, "hidden_dealer_ids_for_user", lambda _uid: set())

    def _boom(*a, **k):
        raise RuntimeError("db down")

    monkeypatch.setattr(hd, "_recommendations_for_user_uncached", _boom)
    with pytest.raises(RuntimeError):
        hd._recommendations_for_user(5)
    assert len(hd._reco_build_locks) == 0


def test_reco_refresher_map_prune_keeps_a_running_refresher(home_dashboard_state, monkeypatch) -> None:
    import threading

    hd = home_dashboard_state
    gate = threading.Event()
    started = threading.Event()
    builds: list[tuple] = []

    def _build_and_store(user_id, limit, geo_kw, key):
        builds.append(key)
        if user_id == 1:
            started.set()
            gate.wait(5)
        return [], {}

    monkeypatch.setattr(hd, "_reco_build_and_store", _build_and_store)
    key1 = hd._reco_key(1, 20, {})
    assert hd._reco_refresh_async(1, 20, {}, key1) is True
    assert started.wait(5)
    try:
        for uid in range(2, 603):  # more than the 500-entry cap, all finishing at once
            hd._reco_refresh_async(uid, 20, {}, hd._reco_key(uid, 20, {}))
            hd._reco_refreshers[hd._reco_key(uid, 20, {})].join(5)
        # the still-running refresher for user 1 was not forgotten by the prune ...
        assert key1 in hd._reco_refreshers
        # ... so a second kick for the same key is a no-op instead of a duplicate build
        assert hd._reco_refresh_async(1, 20, {}, key1) is False
        assert builds.count(key1) == 1
        assert len(hd._reco_refreshers) <= 502
    finally:
        gate.set()
        hd._reco_refreshers[key1].join(5)


def test_session_epoch_cache_is_bounded(monkeypatch) -> None:
    from backend.auth.phone import session_epoch as se

    se.clear_cache()
    monkeypatch.setattr(se, "_CACHE_MAX_ENTRIES", 50)
    monkeypatch.setattr(se, "_store_configured", lambda: True)
    monkeypatch.setattr(se.redis_client, "configured", lambda: False)
    monkeypatch.setattr(se, "_read_row", lambda _uid: None)
    clock = {"t": 1000.0}
    monkeypatch.setattr(se, "_monotonic", lambda: clock["t"])
    try:
        for uid in range(1, 201):
            clock["t"] += 31.0  # every earlier answer is past the 30 s shopper window
            assert se.get_valid_after(uid, strict=False) is None
        assert len(se._cache) <= 50
        # an unexpired answer is still served from the cache after the prune
        assert se.get_valid_after(200, strict=False) is None
        assert 200 in se._cache
    finally:
        se.clear_cache()


# --------------------------------------------------------------------------- CONC-12


def test_ensure_server_running_registers_shutdown_even_when_the_wait_times_out(monkeypatch) -> None:
    import atexit

    from backend.utils import local_llm

    class _FakeProc:
        pid = 4242
        returncode = None

        def __init__(self, *a, **k):
            self.terminated = False

        def poll(self):
            return None

        def terminate(self):
            self.terminated = True

        def wait(self, timeout=None):
            return 0

        def kill(self):
            pass

    registered: list[object] = []
    monkeypatch.setattr(atexit, "register", lambda fn, *a, **k: registered.append(fn))
    monkeypatch.setattr(local_llm.subprocess, "Popen", _FakeProc)
    monkeypatch.setattr("shutil.which", lambda _name: "/usr/bin/ollama")
    monkeypatch.setattr(local_llm, "server_reachable", lambda timeout_s=1.5: False)
    monkeypatch.setattr(local_llm, "_managed_proc", None)
    monkeypatch.setattr(local_llm, "_shutdown_hook_registered", False, raising=False)
    monkeypatch.setenv("LOCAL_LLM_AUTOSTART", "1")
    monkeypatch.setenv("LOCAL_LLM_BASE_URL", "http://127.0.0.1:59999")

    assert local_llm.ensure_server_running(wait_s=0.0) is False  # never became reachable

    assert local_llm.shutdown_managed_server in registered  # the hook exists for the orphan
    proc = local_llm._managed_proc
    assert isinstance(proc, _FakeProc)  # still tracked, so the hook can stop it
    local_llm.shutdown_managed_server()
    assert proc.terminated is True

    # a second start does not register the hook twice
    monkeypatch.setattr(local_llm, "_managed_proc", None)
    local_llm.ensure_server_running(wait_s=0.0)
    assert registered.count(local_llm.shutdown_managed_server) == 1


# ----------------------------------------------------------------- WEB-01 / WEB-02


@pytest.fixture
def admin_inventory_app(app_factory, monkeypatch, tmp_path):
    """The real app on a tmp inventory DB with the store-admin session resolved to an admin."""
    inv = str(tmp_path / "inventory.db")
    monkeypatch.setattr("backend.db.inventory_pg.is_inventory_postgres", lambda: False)
    from backend.db import inventory_db
    from backend.db.inventory_db import init_inventory_db

    monkeypatch.setattr(inventory_db, "DB_PATH", inv)
    app = app_factory(INVENTORY_DB_PATH=inv, BILLING_STRIPE_ENABLED="0").app
    init_inventory_db()
    app.config["TESTING"] = True
    from backend.dealer.admin import routes as admin_routes

    monkeypatch.setattr(
        admin_routes, "_session_profile", lambda: {"role": "admin", "is_active": True, "id": 1}
    )
    return app


def _insert_admin_car(vin, *, gallery, exterior="Black", interior="Tan", description="One owner.",
                      packages='["Tech"]', dealer_id="d-web"):
    from backend.db.inventory_db import get_conn

    conn = get_conn()
    try:
        conn.execute(
            """
            INSERT INTO cars (vin, title, year, make, model, trim, price, mileage, dealer_id, scraped_at,
                              gallery, exterior_color, interior_color, description, packages, listing_active)
            VALUES (?, 'T', 2022, 'Honda', 'Civic', 'EX', 20000, 1000, ?, datetime('now'),
                    ?, ?, ?, ?, ?, 1)
            """,
            (vin, dealer_id, gallery, exterior, interior, description, packages),
        )
        conn.commit()
    finally:
        conn.close()


_GALLERY3 = '["https://x/a.jpg","https://x/b.jpg","https://x/c.jpg"]'


def test_export_rows_carry_the_columns_the_issue_checker_reads(admin_inventory_app) -> None:
    from backend.dealer.admin import inventory_queries as invq
    from backend.dealer.admin.merchandising import merchandising_issue_codes

    _insert_admin_car("1HGBH41JXMN109101", gallery=_GALLERY3)
    rows = invq.export_inventory_rows({"role": "admin"}, limit=10)
    assert len(rows) == 1
    assert merchandising_issue_codes(rows[0]) == []


def test_export_csv_issue_column_matches_the_html_list(admin_inventory_app) -> None:
    import csv
    import io

    _insert_admin_car("1HGBH41JXMN109102", gallery=_GALLERY3)
    _insert_admin_car("1HGBH41JXMN109103", gallery="[]", exterior="", interior="")
    with admin_inventory_app.test_client() as c:
        resp = c.get("/admin/inventory/export.csv")
    assert resp.status_code == 200
    table = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    by_vin = {r["vin"]: r["merchandising_issues"] for r in table}
    assert by_vin["1HGBH41JXMN109102"] == ""  # fully merchandised: no false issues
    assert by_vin["1HGBH41JXMN109103"] == "empty_gallery;missing_exterior_color;missing_interior_color"


def test_admin_inventory_bad_paging_args_do_not_500(admin_inventory_app) -> None:
    _insert_admin_car("1HGBH41JXMN109104", gallery=_GALLERY3)
    with admin_inventory_app.test_client() as c:
        for qs in (
            "per_page=0", "per_page=abc", "page=x", "page=-1", "page=0", "per_page=-3",
            "page=99999999999999999999999",
        ):
            r = c.get(f"/admin/inventory?{qs}")
            assert r.status_code == 200, qs
        assert c.get("/admin/inventory/export.csv?limit=abc").status_code == 200
        assert c.get("/admin/inventory/export.csv?limit=-5").status_code == 200


def test_admin_inventory_total_pages_matches_the_clamped_page_size(admin_inventory_app) -> None:
    for i in range(150):
        _insert_admin_car(f"1HGBH41JXMN1{i:05d}", gallery=_GALLERY3)
    with admin_inventory_app.test_client() as c:
        big = c.get("/admin/inventory?per_page=500").get_data(as_text=True)  # clamped to 100 rows
        default = c.get("/admin/inventory").get_data(as_text=True)  # 40 per page
        neg = c.get("/admin/inventory?page=-1").get_data(as_text=True)
    assert "Page 1 / 2" in big
    assert "Page 1 / 4" in default
    assert "Page 1 / 4" in neg  # a non-positive page is page 1 in the pager too


# --------------------------------------------------------------------------- WEB-03

_CSRF = "hidden-dealers-test-csrf-token-32-chars-long"


@pytest.fixture
def saved_env(monkeypatch, tmp_path, app_factory):
    from backend.tests.test_hidden_dealers import make_account_env

    return make_account_env(monkeypatch, tmp_path, app_factory)


def _login_client(client, uid: int) -> dict:
    with client.session_transaction() as sess:
        sess["user_id"] = int(uid)
        sess["username"] = "hideuser"
        sess["mfa_ok"] = True
        sess["_csrf_token"] = _CSRF
    return {"X-CSRF-Token": _CSRF}


def _delist(car_id: int) -> None:
    from backend.db.inventory_db import get_conn

    conn = get_conn()
    try:
        conn.execute("UPDATE cars SET listing_active = 0 WHERE id = ?", (car_id,))
        conn.commit()
    finally:
        conn.close()


def test_a_delisted_saved_car_can_still_be_unsaved(saved_env) -> None:
    from backend.db.repositories.saved_cars_repo import get_saved_car_ids

    app, uid, car_id = saved_env["app"], saved_env["uid"], saved_env["car_id"]
    with app.test_client() as c:
        hdrs = _login_client(c, uid)
        r = c.post(f"/api/cars/{car_id}/save", headers=hdrs)
        assert r.status_code == 200 and r.get_json()["saved"] is True
        _delist(car_id)  # the dealer sold it

        r = c.post(f"/api/cars/{car_id}/save", headers=hdrs)  # tap the heart to remove it
        assert r.status_code == 200
        assert r.get_json() == {"ok": True, "saved": False}
        assert get_saved_car_ids(uid) == []

        # a delisted car that is NOT saved still cannot be newly saved
        r = c.post(f"/api/cars/{car_id}/save", headers=hdrs)
        assert r.status_code == 404
        assert r.get_json()["error"] == "not_found"


def test_active_car_toggle_is_unchanged(saved_env) -> None:
    app, uid, car_id = saved_env["app"], saved_env["uid"], saved_env["car_id"]
    with app.test_client() as c:
        hdrs = _login_client(c, uid)
        assert c.post(f"/api/cars/{car_id}/save", headers=hdrs).get_json()["saved"] is True
        assert c.post(f"/api/cars/{car_id}/save", headers=hdrs).get_json()["saved"] is False
        assert c.post("/api/cars/987654/save", headers=hdrs).status_code == 404


# --------------------------------------------------------------------------- WEB-04


def _premium_webhook_event(app, monkeypatch, event) -> None:
    from unittest.mock import patch

    monkeypatch.setenv("BILLING_STRIPE_ENABLED", "1")
    monkeypatch.setenv("STRIPE_SECRET_KEY", "sk_test_fake")
    monkeypatch.setenv("STRIPE_PREMIUM_WEBHOOK_SECRET", "whsec_premium")
    with patch("backend.billing.routes.construct_premium_webhook_event", return_value=event):
        rv = app.test_client().post("/billing/premium/webhook", data=b"{}", headers={"Stripe-Signature": "x"})
    assert rv.status_code == 200


def _sub_event(etype, sub_id, uid, plan, status="active"):
    return {
        "type": etype,
        "data": {
            "object": {
                "id": sub_id,
                "status": status,
                "metadata": {"user_id": str(uid), "premium": "1", "plan_id": plan},
            }
        },
    }


def test_renewal_of_another_subscription_does_not_overwrite_the_held_one(monkeypatch, app_factory) -> None:
    app = app_factory().app
    from backend.db.users_db import (
        get_user_billing_snapshot,
        get_user_premium_status,
        grant_user_premium,
        save_user,
    )

    uid = save_user("twosubs", "twosubs@example.com", "long-enough-password")
    grant_user_premium(uid, subscription_id="sub_B", plan_id="complete")

    # the older research subscription (still live) renews
    _premium_webhook_event(app, monkeypatch, _sub_event("customer.subscription.updated", "sub_A", uid, "research"))
    snap = get_user_billing_snapshot(uid) or {}
    assert snap.get("premium_stripe_subscription_id") == "sub_B"
    assert snap.get("subscription_plan_id") == "complete"

    # ... and when it later ends, the held subscription is still premium
    _premium_webhook_event(
        app, monkeypatch, _sub_event("customer.subscription.deleted", "sub_A", uid, "research", "canceled")
    )
    assert get_user_premium_status(uid) is True


def test_renewal_of_the_held_subscription_and_a_first_grant_still_work(monkeypatch, app_factory) -> None:
    app = app_factory().app
    from backend.db.users_db import get_user_billing_snapshot, grant_user_premium, save_user

    uid = save_user("heldsub", "heldsub@example.com", "long-enough-password")
    # no subscription held yet: the first event grants
    _premium_webhook_event(app, monkeypatch, _sub_event("customer.subscription.updated", "sub_B", uid, "complete"))
    assert (get_user_billing_snapshot(uid) or {}).get("premium_stripe_subscription_id") == "sub_B"

    # the held subscription renewing with a new plan updates the plan
    grant_user_premium(uid, subscription_id="sub_B", plan_id="research")
    _premium_webhook_event(app, monkeypatch, _sub_event("customer.subscription.updated", "sub_B", uid, "complete"))
    snap = get_user_billing_snapshot(uid) or {}
    assert snap.get("premium_stripe_subscription_id") == "sub_B"
    assert snap.get("subscription_plan_id") == "complete"


# --------------------------------------------------------------------------- WEB-05


def test_home_recommendation_fill_skips_hidden_dealers_and_delisted_cars(saved_env) -> None:
    from backend.db.user_history_db import record_car_view
    from backend.routes import home_dashboard as hd

    uid, car_id, other_id = saved_env["uid"], saved_env["car_id"], saved_env["other_id"]
    record_car_view(uid, car_id)  # dealer "t-dealer"
    record_car_view(uid, other_id)  # dealer "other-dealer"

    def _ids(**kw):
        rows, _heading = hd._recommendations_for_user_uncached(uid, 20, **kw)
        return {int(r["id"]) for r in rows}

    assert _ids() == {car_id, other_id}  # nothing hidden: both viewed cars fill the row
    assert _ids(exclude_dealer_ids=("t-dealer",)) == {other_id}  # the hidden dealer's car is gone
    _delist(other_id)
    assert _ids() == {car_id}  # a delisted car is not offered (its page is a 404)
    assert _ids(exclude_dealer_ids=("t-dealer",)) == set()


# --------------------------------------------------------------------------- WEB-06


def test_failed_jobs_24h_uses_an_exact_window_and_is_not_limited_to_the_newest_jobs(monkeypatch) -> None:
    import datetime as _dt

    from backend.dealer.admin import platform_stats as ps
    from backend.scanner import job_queue

    fake_now = _dt.datetime(2026, 12, 14, 23, 0, 0, tzinfo=_dt.timezone.utc)

    class _FakeDateTime(_dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return fake_now if tz is None else fake_now.astimezone(tz)

    def _ago(hours):
        return (fake_now - _dt.timedelta(hours=hours)).isoformat()

    # newest first: 60 finished jobs, then three failures 1h, 30h and 46h old
    jobs = [{"id": 100 - i, "status": "done", "finished_at": _ago(0.5)} for i in range(60)]
    jobs += [
        {"id": 30, "status": "failed", "finished_at": _ago(1)},
        {"id": 20, "status": "failed", "finished_at": _ago(30)},
        {"id": 10, "status": "failed", "finished_at": _ago(46)},
    ]

    def _list_recent_jobs(*, limit=30, status=None, dealer_id=None):
        rows = [j for j in jobs if not status or j["status"] == status]
        return rows[: max(1, min(int(limit), 100))]

    monkeypatch.setattr("datetime.datetime", _FakeDateTime)
    monkeypatch.setattr("backend.db.inventory_pg.is_inventory_postgres", lambda: True)
    monkeypatch.setattr(job_queue, "list_recent_jobs", _list_recent_jobs)
    monkeypatch.setattr(job_queue, "list_dealer_catalog", lambda limit=500: [])
    monkeypatch.setattr(ps.invq, "dashboard_summary", lambda _profile: {})

    health = ps.platform_health()

    assert health["postgres"] == "ok"
    # only the 1h-old failure is inside 24h (the 30h and 46h ones are on the cutoff date), and
    # it is found although 60 newer jobs of other statuses push it out of the newest 50
    assert health["failed_jobs_24h"] == 1
    assert ps._iso_day_ago() == _ago(24)


# --------------------------------------------------------------------------- WEB-07


def test_password_reset_enforces_the_configured_minimum_length(tmp_path, monkeypatch) -> None:
    import time

    from backend.auth.password_reset import complete_password_reset, hash_reset_token
    from backend.config import Config
    from backend.db.users_db import (
        authenticate_app_user,
        init_users_db,
        save_user,
        set_user_password_reset_token,
    )

    monkeypatch.setenv("USERS_DB_PATH", str(tmp_path / "users.db"))
    monkeypatch.setenv("PASSWORD_RESET_PEPPER", "test-reset-pepper")
    init_users_db()
    uid = save_user("resetmin", "resetmin@example.com", "oldpassword1", role="general_user")
    monkeypatch.setattr(Config, "MIN_PASSWORD_LENGTH", 12)
    token = "reset-token-min-length"
    set_user_password_reset_token(uid, hash_reset_token(token), int(time.time()) + 3600)

    ok, msg = complete_password_reset(token=token, new_password="8charpwd")
    assert ok is False and msg == "Password must be at least 12 characters."
    assert authenticate_app_user("resetmin@example.com", "oldpassword1")  # old password intact

    ok, _msg = complete_password_reset(token=token, new_password="twelve-chars-ok")
    assert ok is True
    assert authenticate_app_user("resetmin@example.com", "twelve-chars-ok")


# --------------------------------------------------------------------------- WEB-09


def _json_post(client, url: str, payload, headers: dict | None = None):
    """POST *payload* as the JSON body, with the CSRF token the app wants."""
    import json

    from backend.utils.csrf import _SESSION_KEY

    tok = "w" * 40
    with client.session_transaction() as sess:
        sess[_SESSION_KEY] = tok
    hdrs = {"X-CSRF-Token": tok, "Content-Type": "application/json", **(headers or {})}
    return client.post(url, data=json.dumps(payload), headers=hdrs)


@pytest.fixture
def web09_app(app_factory, monkeypatch):
    app = app_factory(BILLING_STRIPE_ENABLED="0", ALLOW_DEFAULT_APP_USER="0").app
    app.config["PROPAGATE_EXCEPTIONS"] = False  # a handler bug is a 500 response, as in production
    return app


@pytest.mark.parametrize("payload", [["x"], [], "text", 5, {"login": 123, "password": "x"},
                                      {"login": "someone", "password": 12345}, {"login": ["a"]}])
def test_login_with_a_malformed_json_body_is_a_400_not_a_500(web09_app, payload) -> None:
    with web09_app.test_client() as c:
        rv = _json_post(c, "/api/auth/login", payload)
    assert rv.status_code == 400, rv.get_data(as_text=True)[:200]
    body = rv.get_json()
    assert body["ok"] is False
    # an empty list or empty body is "nothing submitted", the same answer as {}
    assert body["error"] in {"bad_request", "missing_credentials"}


def test_login_keeps_its_answers_for_ordinary_bodies(web09_app) -> None:
    with web09_app.test_client() as c:
        assert _json_post(c, "/api/auth/login", {}).get_json()["error"] == "missing_credentials"
        assert _json_post(c, "/api/auth/login", {"login": "x"}).get_json()["error"] == "missing_credentials"
        rv = _json_post(c, "/api/auth/login", {"login": "nobody-here", "password": "wrong-password"})
        assert rv.status_code == 401 and rv.get_json()["error"] == "invalid_credentials"


@pytest.mark.parametrize("payload", [["x"], "text", 7])
def test_smart_search_with_a_non_object_body_is_a_400(web09_app, payload) -> None:
    with web09_app.test_client() as c:
        rv = _json_post(c, "/api/search/smart", payload)
    assert rv.status_code == 400, rv.get_data(as_text=True)[:200]
    assert rv.get_json() == {"ok": False, "error": "bad_request"}


def test_smart_search_with_a_non_string_query_does_not_500(web09_app) -> None:
    with web09_app.test_client() as c:
        rv = _json_post(c, "/api/search/smart", {"query": 5})
    assert rv.status_code < 500, rv.get_data(as_text=True)[:200]  # no area set: its normal 4xx answer


def test_car_chat_with_a_non_object_body_is_a_400(web09_app, monkeypatch, chat_gate_open) -> None:
    from backend.routes import cars_pages

    monkeypatch.setattr(
        cars_pages, "get_car_by_id",
        lambda *_a, **_k: {"id": 1, "year": 2020, "make": "Test", "model": "Car", "inactive": 0},
    )
    with web09_app.test_client() as c:
        for payload in (["hello"], "hello", 3):
            rv = _json_post(c, "/api/car/1/chat", payload)
            assert rv.status_code == 400, rv.get_data(as_text=True)[:200]
            assert rv.get_json() == {"ok": False, "error": "bad_request"}
        # a non-string message is read as text instead of crashing; an empty one is still refused
        assert _json_post(c, "/api/car/1/chat", {"message": ""}).get_json()["error"] == "message_required"
        assert _json_post(c, "/api/car/1/chat", {"message": ["a"]}).status_code < 500


def test_hidden_dealers_add_with_a_list_body_is_a_400(saved_env) -> None:
    app, uid = saved_env["app"], saved_env["uid"]
    app.config["PROPAGATE_EXCEPTIONS"] = False
    with app.test_client() as c:
        hdrs = _login_client(c, uid)
        rv = c.post("/api/profile/hidden-dealers", data='["x"]', headers={**hdrs, "Content-Type": "application/json"})
        assert rv.status_code == 400 and rv.get_json() == {"ok": False, "error": "bad_request"}


def test_saved_search_create_with_a_list_body_is_a_400(saved_env) -> None:
    app, uid = saved_env["app"], saved_env["uid"]
    app.config["PROPAGATE_EXCEPTIONS"] = False
    with app.test_client() as c:
        hdrs = _login_client(c, uid)
        rv = c.post("/api/saved-searches", data='["x"]', headers={**hdrs, "Content-Type": "application/json"})
        assert rv.status_code == 400 and rv.get_json() == {"ok": False, "error": "filters_required"}
