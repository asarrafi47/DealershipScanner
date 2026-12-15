"""``pg`` tier: SQL the 2026-12 audit fixes added, run on a real Postgres.

Offline tests run these statements on SQLite or against fakes, but production runs Postgres and the SQL
translation layer (``inventory_pg.adapt_sql_for_postgres_execute``: ``?`` to ``%s``, ``INSERT OR IGNORE``,
literal ``%`` handling) sits between the repositories and the server. Every test here calls the real
repository / service function against the per-test database of the ``pg_db`` fixture, once with a case that
passes and once with the case that hits the cap, the conflict or the boundary the statement exists for.

Groups (ids used in the review report): PG-01 hidden dealers cap, PG-02 saved searches cap, PG-03 saved cars,
PG-04 package observations, PG-05 haiku spec cache, PG-06 comment visibility, PG-07 purge statements of the users
domain, PG-08 registry host linking, PG-09 dealership dedupe, PG-10 pgvector reindex and connect options,
PG-11 portal listing writes, PG-12 dealer geo reads, PG-13 loop store, PG-14 loop API, PG-15 phone challenge
retention, PG-16 car lookups, PG-17 recipe store reads, PG-18 extended specs, PG-19 manifest rosters, PG-20 vPIC
catalog tiebreak read, PG-21 dealer admin export, PG-22 phone send window sums.
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

pytestmark = pytest.mark.pg


def _parallel(fn, args):
    """Run ``fn(arg)`` for every arg at once (a barrier lines the threads up); returns the results in order."""
    barrier = threading.Barrier(len(args))

    def run(arg):
        barrier.wait(timeout=30)
        try:
            return fn(arg)
        except Exception as exc:  # noqa: BLE001 - the test inspects what each racer got
            return exc

    with ThreadPoolExecutor(max_workers=len(args)) as pool:
        return list(pool.map(run, args))


# ---------------------------------------------------------------------------------------------------------------
# PG-01: hidden dealers: advisory lock + INSERT ... SELECT ... WHERE (SELECT COUNT(*) ...) < cap ON CONFLICT
# ---------------------------------------------------------------------------------------------------------------


def test_pg01_hidden_dealers_stop_at_the_cap_and_a_repeat_is_not_a_new_row(pg_db, monkeypatch):
    from backend.db.repositories import hidden_dealers_repo as hd

    monkeypatch.setattr(hd, "MAX_HIDDEN_DEALERS_PER_USER", 3)
    assert hd.hide_dealer(7, "Alpha-Com", "Alpha Motors") is True
    assert hd.hide_dealer(7, "beta-com") is True  # no name: NULL through INSERT ... SELECT
    assert hd.hide_dealer(7, "gamma-com", "G" * 500) is True  # the name is cut to 200 characters
    assert hd.hide_dealer(7, "alpha-com") is False  # already hidden (case-folded): not an error, not a row
    with pytest.raises(ValueError, match="full"):
        hd.hide_dealer(7, "delta-com")  # a fourth
    assert hd.hide_dealer(7, "gamma-com") is False  # at the cap an existing row still answers "already hidden"
    assert hd.hide_dealer(8, "delta-com") is True  # the cap is per user

    rows = hd.list_hidden_dealers(7)
    assert {r["dealer_id"] for r in rows} == {"alpha-com", "beta-com", "gamma-com"}
    by_id = {r["dealer_id"]: r["dealer_name"] for r in rows}
    assert by_id["alpha-com"] == "Alpha Motors" and by_id["beta-com"] is None and len(by_id["gamma-com"]) == 200
    assert hd.hidden_dealer_ids_for_user(7) == {"alpha-com", "beta-com", "gamma-com"}

    assert hd.unhide_dealer(7, "beta-com") is True and hd.unhide_dealer(7, "beta-com") is False
    assert hd.hide_dealer(7, "delta-com") is True  # the freed slot is usable again


def test_pg01_concurrent_hides_of_one_user_never_pass_the_cap(pg_db, monkeypatch):
    from backend.db.repositories import hidden_dealers_repo as hd

    monkeypatch.setattr(hd, "MAX_HIDDEN_DEALERS_PER_USER", 3)
    results = _parallel(lambda i: hd.hide_dealer(21, f"dealer-{i}-com"), list(range(10)))
    assert sum(1 for r in results if r is True) == 3
    assert all(r is True or (isinstance(r, ValueError) and "full" in str(r)) for r in results), results
    assert len(hd.hidden_dealer_ids_for_user(21)) == 3


# ---------------------------------------------------------------------------------------------------------------
# PG-02: saved searches: advisory lock + COUNT + INSERT ... RETURNING id
# ---------------------------------------------------------------------------------------------------------------


def test_pg02_saved_searches_return_the_inserted_id_and_stop_at_the_cap(pg_db, monkeypatch):
    from backend.db.repositories import saved_searches_repo as ss

    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "3")
    ids = [ss.create_saved_search(5, {"make": "Honda", "n": i}) for i in range(3)]
    assert len(set(ids)) == 3 and all(isinstance(i, int) for i in ids) and ids == sorted(ids)
    with pytest.raises(ss.SavedSearchLimitReached):
        ss.create_saved_search(5, {"make": "Ford"})
    other = ss.create_saved_search(6, {"make": "Ford"})  # the cap is per user
    assert other not in ids
    with pytest.raises(ValueError, match="too large"):
        ss.create_saved_search(6, {"q": "x" * 5000})

    rows = ss.list_saved_searches(5)
    assert [r["id"] for r in rows] == sorted(ids, reverse=True)  # newest first
    assert rows[0]["filters"] == {"make": "Honda", "n": 2}

    assert ss.delete_saved_search(6, ids[0]) is False  # someone else's id
    assert ss.delete_saved_search(5, ids[0]) is True and ss.delete_saved_search(5, ids[0]) is False
    again = ss.create_saved_search(5, {"make": "Kia"})  # the freed slot
    assert again not in ids


def test_pg02_concurrent_creates_of_one_user_never_pass_the_cap(pg_db, monkeypatch):
    from backend.db.repositories import saved_searches_repo as ss

    monkeypatch.setenv("SAVED_SEARCHES_MAX_PER_USER", "3")
    users = (31, 32, 33, 34)  # several accounts at once widen the window one account's racers would have
    results = _parallel(lambda arg: ss.create_saved_search(arg[0], {"n": arg[1]}), [(u, i) for u in users for i in range(8)])
    assert all(isinstance(r, (int, ss.SavedSearchLimitReached)) for r in results), results
    assert sum(1 for r in results if isinstance(r, int)) == 3 * len(users)
    assert [len(ss.list_saved_searches(u)) for u in users] == [3] * len(users)


# ---------------------------------------------------------------------------------------------------------------
# PG-03: saved cars: INSERT OR IGNORE mapping, COUNT, LIMIT ?
# ---------------------------------------------------------------------------------------------------------------


def test_pg03_saved_cars_count_cap_and_bounded_reads(pg_db, monkeypatch):
    from backend.db.repositories import saved_cars_repo as sc

    monkeypatch.setenv("SAVED_CARS_MAX_PER_USER", "3")
    assert sc.max_saved_cars_per_user() == 3
    for car in (101, 102, 103, 104):
        sc.save_car(9, car)
    sc.save_car(9, 101)  # INSERT OR IGNORE -> ON CONFLICT (user_id, car_id) DO NOTHING: no error, no second row
    sc.save_car(10, 101)
    assert sc.count_saved_cars(9) == 4 and sc.count_saved_cars(10) == 1 and sc.count_saved_cars(11) == 0
    assert sc.is_car_saved(9, 101) and not sc.is_car_saved(9, 999)

    # newest first; the default bound is the per-user maximum, an explicit limit can lower it
    with pg_db.connect() as conn:
        for i, car in enumerate((101, 102, 103, 104)):
            conn.execute("UPDATE saved_cars SET saved_at = %s WHERE user_id = 9 AND car_id = %s", (f"2026-12-01 10:00:0{i}", car))
        conn.commit()
    assert sc.get_saved_car_ids(9) == [104, 103, 102]
    assert sc.get_saved_car_ids(9, limit=2) == [104, 103]
    assert sc.get_saved_car_ids(9, limit=0) == [104]  # at least one row is asked for, never LIMIT 0 or a negative
    sc.unsave_car(9, 104)
    assert sc.get_saved_car_ids(9) == [103, 102, 101] and sc.count_saved_cars(9) == 3


# ---------------------------------------------------------------------------------------------------------------
# PG-04: package registry: ON CONFLICT DO NOTHING + rowcount, follow-up UPDATE, counters moved by ``+ ?``
# ---------------------------------------------------------------------------------------------------------------

_CAR = {"vin": "1HGCV1F30MA000001", "year": 2024, "make": "Honda", "model": "Accord", "trim": "EX-L"}
_ITEMS = [
    {"kind": "package", "name": "Technology Package", "price": 1500, "category": "tech"},
    {"kind": "option", "name": "Splash Guards", "code": "SG1"},
]


def _package_state(pg_db):
    with pg_db.connect() as conn:
        obs = conn.execute(
            "SELECT name_norm, source, price, code, seen_at FROM package_observations ORDER BY source, name_norm"
        ).fetchall()
        vals = conn.execute(
            "SELECT name_norm, observation_count, sticker_count, msrp, msrp_source, msrp_authority "
            "FROM package_values ORDER BY name_norm"
        ).fetchall()
    return obs, vals


def test_pg04_package_observations_count_only_new_sightings(pg_db):
    from backend.enrichment import package_registry as pr

    pr.clear_lookup_cache()
    assert pr.record_package_observations(_CAR, "dealer_listing", _ITEMS) == 2
    obs, vals = _package_state(pg_db)
    assert len(obs) == 2 and [(v[1], v[2]) for v in vals] == [(1, 0), (1, 0)]

    # the same VIN / name / source again: not a new sighting, no counter moves, the row is refreshed
    assert pr.record_package_observations(_CAR, "dealer_listing", _ITEMS) == 0
    obs2, vals2 = _package_state(pg_db)
    assert len(obs2) == 2 and [(v[1], v[2]) for v in vals2] == [(1, 0), (1, 0)]
    assert all(b[4] >= a[4] for a, b in zip(obs, obs2))  # seen_at only moves forward

    # a replay that brings a price fills the observation (COALESCE keeps the old value when none is sent)
    sticker_car = dict(_CAR)
    assert pr.record_package_observations(sticker_car, "oem_sticker", [{"kind": "package", "name": "Technology Package", "price": 1600}]) == 1
    assert pr.record_package_observations(sticker_car, "oem_sticker", [{"kind": "package", "name": "Technology Package", "price": 1700}]) == 0
    assert pr.record_package_observations(sticker_car, "oem_sticker", [{"kind": "package", "name": "Technology Package"}]) == 0
    obs3, vals3 = _package_state(pg_db)
    sticker_obs = [o for o in obs3 if o[1] == "oem_sticker"]
    assert len(sticker_obs) == 1 and sticker_obs[0][2] == 1700.0  # the priceless replay left the price alone
    tech = next(v for v in vals3 if v[0].startswith("technology"))
    assert (tech[1], tech[2]) == (2, 1)  # dealer sighting + sticker sighting; the two replays moved nothing
    assert (tech[3], tech[4], tech[5]) == (1700.0, "oem_sticker", 3)

    # another car's sighting of the same package IS new
    other = dict(_CAR, vin="1HGCV1F30MA000002")
    assert pr.record_package_observations(other, "dealer_listing", _ITEMS[:1]) == 1
    _, vals4 = _package_state(pg_db)
    assert next(v for v in vals4 if v[0].startswith("technology"))[1] == 3

    # the written rows are what the (memo-cleared) lookup returns
    found = pr.lookup_package_values(2024, "Honda", "Accord", "EX-L")
    assert [p["name"].lower() for p in found["packages"]] == ["technology package"]
    assert found["packages"][0]["msrp"] == 1700.0 and found["packages"][0]["observation_count"] == 3
    assert [o["code"] for o in found["options"]] == ["SG1"]


def test_pg04_concurrent_recording_of_one_car_counts_each_sighting_once(pg_db):
    from backend.enrichment import package_registry as pr

    results = _parallel(lambda _i: pr.record_package_observations(_CAR, "dealer_listing", _ITEMS), list(range(6)))
    assert all(isinstance(r, int) for r in results), results
    assert sum(results) == 2  # two items, each a new sighting for exactly one of the six racers
    obs, vals = _package_state(pg_db)
    assert len(obs) == 2 and [(v[1], v[2]) for v in vals] == [(1, 0), (1, 0)]


# ---------------------------------------------------------------------------------------------------------------
# PG-05: haiku spec cache: INSERT ... ON CONFLICT (cache_key) DO UPDATE instead of INSERT OR REPLACE
# ---------------------------------------------------------------------------------------------------------------


def test_pg05_haiku_cache_insert_then_overwrite_keeps_one_row(pg_db):
    from backend.enrichment import service as svc

    key = svc._haiku_cache_key("Honda", "Accord", 2024, "EX-L")
    assert svc._load_haiku_cache(key) is None
    first = {"engine_l": 1.5, "cylinders": 4, "transmission": "CVT", "drivetrain": "FWD", "fuel_type": "Gasoline",
             "mpg_city": 29, "mpg_highway": 37}
    svc._save_haiku_cache(key, "Honda", "Accord", 2024, "EX-L", first)
    got = svc._load_haiku_cache(key)
    assert got["cylinders"] == 4 and got["drivetrain"] == "FWD" and got["mpg_highway"] == 37
    assert float(got["engine_l"]) == 1.5  # a float lands in the TEXT column

    second = dict(first, engine_l=2.0, cylinders=None, drivetrain="AWD", mpg_city=None)
    svc._save_haiku_cache(key, "Honda", "Accord", 2024, "EX-L", second)  # same key: replaced, not a unique violation
    got = svc._load_haiku_cache(key)
    assert float(got["engine_l"]) == 2.0 and got["cylinders"] is None and got["drivetrain"] == "AWD"
    assert got["mpg_city"] is None and got["transmission"] == "CVT"
    with pg_db.connect() as conn:
        assert conn.execute("SELECT count(*) FROM haiku_spec_cache").fetchone()[0] == 1
        assert conn.execute("SELECT make, model, year, trim FROM haiku_spec_cache").fetchone() == ("Honda", "Accord", 2024, "EX-L")

    svc._save_haiku_cache(svc._haiku_cache_key("Honda", "Accord", 2024, "Sport"), "Honda", "Accord", 2024, "Sport", first)
    with pg_db.connect() as conn:
        assert conn.execute("SELECT count(*) FROM haiku_spec_cache").fetchone()[0] == 2


class _Reply:
    def __init__(self, text):
        self.text = text

    def require_complete(self):
        return self


def _fake_haiku(monkeypatch, text):
    import backend.llm.client as llm

    calls = []
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key-not-used")
    monkeypatch.setattr(llm, "complete", lambda *a, **k: calls.append(1) or _Reply(text))
    return calls


def test_pg05_ask_haiku_specs_caches_the_answer_and_serves_the_second_call_from_the_row(pg_db, monkeypatch):
    from backend.enrichment import service as svc

    calls = _fake_haiku(monkeypatch, '{"engine_l": "2.0 L", "cylinders": 4.0, "drivetrain": "AWD", "mpg_city": 24}')
    first = svc._ask_haiku_specs("Subaru", "Outback", 2024, "Premium")
    assert first["engine_l"] == 2.0 and first["cylinders"] == 4 and first["drivetrain"] == "AWD"
    again = svc._ask_haiku_specs("Subaru", "Outback", 2024, "Premium")
    assert again["cylinders"] == 4 and again["drivetrain"] == "AWD" and again["mpg_city"] == 24
    assert float(again["engine_l"]) == 2.0
    assert len(calls) == 1  # the second call came from haiku_spec_cache


def test_pg05_a_failed_cache_write_does_not_discard_the_answer(pg_db, monkeypatch):
    import psycopg

    from backend.enrichment import service as svc

    with pg_db.connect() as conn:  # the insert violates this check; the read side keeps working
        conn.execute("DROP TABLE haiku_spec_cache")
        conn.execute(
            "CREATE TABLE haiku_spec_cache (cache_key TEXT PRIMARY KEY, make TEXT, model TEXT, year INTEGER, trim TEXT, "
            "engine_l TEXT, cylinders INTEGER, transmission TEXT, drivetrain TEXT, fuel_type TEXT, mpg_city INTEGER, "
            "mpg_highway INTEGER, created_at TEXT DEFAULT CURRENT_TIMESTAMP, CONSTRAINT never CHECK (cylinders < 0))"
        )
        conn.commit()
    with pytest.raises(psycopg.errors.CheckViolation):
        svc._save_haiku_cache("k", "Honda", "Accord", 2024, "EX-L", {"engine_l": 1.5, "cylinders": 4})
    _fake_haiku(monkeypatch, '{"engine_l": 1.5, "cylinders": 4}')
    got = svc._ask_haiku_specs("Honda", "Accord", 2024, "EX-L")
    assert got["cylinders"] == 4 and got["engine_l"] == 1.5
    with pg_db.connect() as conn:
        assert conn.execute("SELECT count(*) FROM haiku_spec_cache").fetchone()[0] == 0


# ---------------------------------------------------------------------------------------------------------------
# PG-06: comment visibility read: SELECT is_hidden, deleted_at FROM <scope table> WHERE id = ?
# ---------------------------------------------------------------------------------------------------------------


def _comment_subject(pg_db, scope):
    """The id of a car or dealership row the comment tables' foreign keys point at."""
    if scope == "car":
        pg_db.add_cars([{"make": "Honda", "model": "Accord"}])
        table = "cars"
    else:
        pg_db.add_dealerships([{}])
        table = "dealerships"
    with pg_db.connect() as conn:
        return conn.execute(f"SELECT max(id) FROM {table}").fetchone()[0]


@pytest.mark.parametrize("scope", ["car", "dealer"])
def test_pg06_comment_is_public_follows_hide_and_delete(pg_db, scope):
    from backend.db import comments_db as cdb

    subject = _comment_subject(pg_db, scope)
    visible = cdb.create_comment(scope, subject, 11, "A fine car, no problems")["id"]
    flagged = cdb.create_comment(scope, subject, 11, "Reported three times")["id"]
    deleted = cdb.create_comment(scope, subject, 12, "Taken back by its author")["id"]
    assert cdb.comment_is_public(scope, visible) is True

    for _ in range(cdb.FLAG_HIDE_THRESHOLD - 1):
        cdb.flag_comment(scope, flagged)
    assert cdb.comment_is_public(scope, flagged) is True  # one report short of the threshold
    cdb.flag_comment(scope, flagged)
    assert cdb.comment_is_public(scope, flagged) is False  # hidden by flags: its photo goes with it

    assert cdb.delete_own_comment(scope, deleted, 12) == "deleted"
    assert cdb.comment_is_public(scope, deleted) is False  # soft-deleted

    assert cdb.comment_is_public(scope, 987654321) is False  # no such row
    assert cdb.comment_is_public("nonsense", visible) is False  # unknown scope


def test_pg06_comment_is_public_keeps_scopes_apart(pg_db):
    from backend.db import comments_db as cdb

    car_comment = cdb.create_comment("car", _comment_subject(pg_db, "car"), 11, "On a car")["id"]
    assert cdb.comment_is_public("car", car_comment) is True
    # the same number in the other scope's table is another row (or none)
    assert cdb.comment_is_public("dealer", car_comment) is False


# ---------------------------------------------------------------------------------------------------------------
# PG-07: purge statements of the users domain (DELETE ... WHERE id IN (SELECT id ... WHERE ts < ? LIMIT ?))
#
# users.db is still SQLite in production (migrations/V013 only prepares its Postgres tables), so these run on
# the V013 tables through the same SQL translation layer the cutover will use: ``get_users_conn`` is pointed
# at an inventory connection.
# ---------------------------------------------------------------------------------------------------------------


def _users_domain_on_pg(monkeypatch):
    from backend.db import inventory_compat, search_analytics_db, user_history_db

    monkeypatch.setattr(search_analytics_db, "get_users_conn", inventory_compat.open_inventory_connection)
    monkeypatch.setattr(user_history_db, "get_users_conn", inventory_compat.open_inventory_connection)
    return search_analytics_db, user_history_db


def test_pg07_purge_old_search_events_deletes_in_batches_and_keeps_the_window(pg_db, monkeypatch):
    sa, _uh = _users_domain_on_pg(monkeypatch)
    with pg_db.connect() as conn:
        for days in (900, 800, 700, 600, 500):
            conn.execute("INSERT INTO search_events (occurred_at, source, filters_json) VALUES (now() - make_interval(days => %s), 'web', '{}')", (days,))
        for days in (390, 200, 1):
            conn.execute("INSERT INTO search_events (occurred_at, source, filters_json) VALUES (now() - make_interval(days => %s), 'web', '{}')", (days,))
        conn.commit()

    def remaining():
        with pg_db.connect() as conn:
            return conn.execute("SELECT count(*) FROM search_events").fetchone()[0]

    assert sa.purge_old_search_events(batch=2) == 5  # the default 400-day window; 5 rows in 3 batches of at most 2
    assert remaining() == 3
    assert sa.purge_old_search_events(batch=2) == 0  # nothing left past the window
    assert remaining() == 3
    # a window below 366 days (the dashboard reads a year) is raised to 366, so the 390-day row goes and 200 stays
    assert sa.purge_old_search_events(days=10, batch=5000) == 1 and remaining() == 2


def test_pg07_purge_old_compare_sessions_deletes_in_batches_and_keeps_the_window(pg_db, monkeypatch):
    _sa, uh = _users_domain_on_pg(monkeypatch)
    with pg_db.connect() as conn:
        for days in (500, 450, 420, 410, 401):
            conn.execute("INSERT INTO compare_sessions (user_id, car_ids, compared_at) VALUES (1, '1,2', now() - make_interval(days => %s))", (days,))
        for days in (399, 30, 0):
            conn.execute("INSERT INTO compare_sessions (user_id, car_ids, compared_at) VALUES (1, '1,2', now() - make_interval(days => %s))", (days,))
        conn.commit()

    def remaining():
        with pg_db.connect() as conn:
            return conn.execute("SELECT count(*) FROM compare_sessions").fetchone()[0]

    assert uh.purge_old_compare_sessions(batch=2) == 5
    assert remaining() == 3
    assert uh.purge_old_compare_sessions(batch=2) == 0
    assert uh.purge_old_compare_sessions(days=20) == 2 and remaining() == 1  # a shorter window reaches the 399 and 30 day rows


# ---------------------------------------------------------------------------------------------------------------
# PG-08: registry host linking: anchored ``LIKE`` patterns, shared-host skip, dealer_id slug UPDATE
# ---------------------------------------------------------------------------------------------------------------


def _registry_id(pg_db, url):
    with pg_db.connect() as conn:
        return conn.execute("SELECT id FROM dealerships WHERE website_url = %s", (url,)).fetchone()[0]


def _stamped(pg_db):
    with pg_db.connect() as conn:
        return {r[0]: r[1] for r in conn.execute("SELECT vin, dealership_registry_id FROM cars").fetchall()}


def test_pg08_link_cars_matches_the_host_not_a_substring_of_it(pg_db):
    from backend.db.repositories import dealers_repo

    pg_db.add_dealerships([
        {"name": "Subaru of America", "website_url": "https://subaru.com"},
        {"name": "Sutherlin Subaru", "website_url": "https://www.sutherlinsubaru.com"},
    ])
    brand, rooftop = _registry_id(pg_db, "https://subaru.com"), _registry_id(pg_db, "https://www.sutherlinsubaru.com")
    pg_db.add_cars([
        {"vin": "V-SUBARU-BARE", "dealer_url": "https://subaru.com/"},
        {"vin": "V-SUBARU-WWW", "dealer_url": "HTTPS://WWW.SUBARU.COM/inventory?x=50%25"},  # case, www, path, a literal %
        {"vin": "V-SUBARU-HOST", "dealer_url": "https://subaru.com"},
        {"vin": "V-SIBLING", "dealer_url": "https://www.sutherlinsubaru.com/used"},  # ends in subaru.com, another host
        {"vin": "V-NOTSUBARU", "dealer_url": "https://notsubaru.com/x"},
        {"vin": "V-SLUG", "dealer_url": None, "dealer_id": "sutherlinsubaru-com"},
        {"vin": "V-STAMPED", "dealer_url": "https://subaru.com/", "dealership_registry_id": rooftop},
    ])
    assert dealers_repo.link_cars_to_dealership_registry(brand, "https://subaru.com") == 3
    stamped = _stamped(pg_db)
    assert sorted(v for v, r in stamped.items() if r == brand) == ["V-SUBARU-BARE", "V-SUBARU-HOST", "V-SUBARU-WWW"]
    assert stamped["V-SIBLING"] is None and stamped["V-NOTSUBARU"] is None  # the sibling is not claimed by the brand row
    assert stamped["V-STAMPED"] == rooftop  # an already stamped car is left alone
    assert dealers_repo.link_cars_to_dealership_registry(brand, "https://subaru.com") == 0  # nothing left to link

    # the rooftop links its own cars by host and by the dealer_id slug (the second UPDATE)
    assert dealers_repo.link_cars_to_dealership_registry(
        rooftop, "https://www.sutherlinsubaru.com/", dealer_id_slug="sutherlinsubaru-com"
    ) == 2
    stamped = _stamped(pg_db)
    assert stamped["V-SIBLING"] == rooftop and stamped["V-SLUG"] == rooftop and stamped["V-NOTSUBARU"] is None


def test_pg08_a_host_shared_by_several_stores_links_only_by_dealer_id(pg_db):
    from backend.db.repositories import dealers_repo

    pg_db.add_dealerships([
        {"name": "AutoSavvy Woods Cross", "website_url": "https://www.autosavvy.com", "city": "Woods Cross", "state": "UT"},
        {"name": "AutoSavvy Salt Lake", "website_url": "https://www.autosavvy.com/", "city": "Salt Lake City", "state": "UT"},
    ])
    with pg_db.connect() as conn:
        woods = conn.execute("SELECT min(id) FROM dealerships").fetchone()[0]
    pg_db.add_cars([
        {"vin": "V-SHARED-URL", "dealer_url": "https://www.autosavvy.com/car/1", "dealer_id": "autosavvy-com-salt-lake-city-ut"},
        {"vin": "V-SHARED-SLUG", "dealer_url": "https://www.autosavvy.com/car/2", "dealer_id": "autosavvy-com-woods-cross-ut"},
        {"vin": "V-NO-SLUG", "dealer_url": "https://www.autosavvy.com/car/3", "dealer_id": None},
    ])
    n = dealers_repo.link_cars_to_dealership_registry(
        woods, "https://www.autosavvy.com", dealer_id_slug="autosavvy-com-woods-cross-ut"
    )
    assert n == 1  # the URL says nothing about the store; only the slug links
    stamped = _stamped(pg_db)
    assert stamped == {"V-SHARED-URL": None, "V-SHARED-SLUG": woods, "V-NO-SLUG": None}
    # without a slug a shared host links nothing at all
    assert dealers_repo.link_cars_to_dealership_registry(woods, "https://www.autosavvy.com") == 0


def test_pg08_a_registry_url_without_a_host_matches_the_exact_url_only(pg_db):
    from backend.db.repositories import dealers_repo

    pg_db.add_dealerships([{"name": "Odd", "website_url": "dealer-without-scheme"}])
    odd = _registry_id(pg_db, "dealer-without-scheme")
    pg_db.add_cars([{"vin": "V-ODD", "dealer_url": " Dealer-Without-Scheme "}, {"vin": "V-OTHER", "dealer_url": "dealer-without-scheme/x"}])
    assert dealers_repo.link_cars_to_dealership_registry(odd, "dealer-without-scheme") == 1
    assert _stamped(pg_db) == {"V-ODD": odd, "V-OTHER": None}


# ---------------------------------------------------------------------------------------------------------------
# PG-09: registry duplicate flags: SELECT of osm_id / street_address, UPDATE ... WHERE id = ? AND duplicate_of_id IS NULL
# ---------------------------------------------------------------------------------------------------------------


def test_pg09_deduplicate_flags_true_duplicates_only_and_never_chains(pg_db):
    from backend.db import dealerships_db as ddb

    base = {"name": "Acme Honda", "website_url": "https://acmehonda.com", "city": "Charlotte", "state": "NC",
            "street_address": "100 Main St"}
    pg_db.add_dealerships([dict(base, osm_id="n1")])
    with pg_db.connect() as conn:
        d1 = conn.execute("SELECT id FROM dealerships").fetchone()[0]
    pg_db.add_dealerships([
        dict(base),                                                 # d2: the same store entered twice
        dict(base, city="Raleigh"),                                 # d3: another city
        dict(base, street_address="200 Other Rd"),                  # d4: another street number
        dict(base, osm_id="n2"),                                    # d5: another osm id
        dict(base, state="SC"),                                     # d6: another state
        dict(base, duplicate_of_id=d1, duplicate_score=1.0),        # d7: already flagged against d1
        dict(base),                                                 # d8: a duplicate; its canonical row is d1, not d7
    ])
    with pg_db.connect() as conn:
        ids = [r[0] for r in conn.execute("SELECT id FROM dealerships ORDER BY id").fetchall()]
    d1, d2, d3, d4, d5, d6, d7, d8 = ids

    out = ddb.deduplicate_dealerships()
    assert out["pairs_flagged"] == 2
    assert sorted((p["duplicate_id"], p["canonical_id"]) for p in out["details"]) == [(d2, d1), (d8, d1)]
    with pg_db.connect() as conn:
        flags = dict(conn.execute("SELECT id, duplicate_of_id FROM dealerships").fetchall())
        scores = dict(conn.execute("SELECT id, duplicate_score FROM dealerships").fetchall())
    assert flags == {d1: None, d2: d1, d3: None, d4: None, d5: None, d6: None, d7: d1, d8: d1}
    assert scores[d2] == 1.0 and scores[d8] == 1.0 and scores[d3] is None
    assert ddb.deduplicate_dealerships() == {"pairs_flagged": 0, "details": []}  # a second pass changes nothing


# ---------------------------------------------------------------------------------------------------------------
# PG-10: pgvector service: connect options, in-place reindex (upsert + DELETE ... NOT EXISTS unnest(%s::int[]))
# ---------------------------------------------------------------------------------------------------------------

_EMBED_DIM = 8


def _fake_embed(texts):
    """One-hot by model name, so a query for a model ranks that model's listings first."""
    out = []
    for t in texts:
        low = t.lower()
        out.append([1.0 if "accord" in low else 0.0, 1.0 if "civic" in low else 0.0] + [0.1] * (_EMBED_DIM - 2))
    return out


@pytest.fixture
def vec(pg_db, monkeypatch):
    from backend.vector import pgvector_service as svc

    monkeypatch.setenv("PGVECTOR_URL", pg_db.dsn)
    monkeypatch.setenv("LISTING_EMBEDDING_DIM", str(_EMBED_DIM))
    monkeypatch.setattr(svc, "_embed_texts", _fake_embed)
    monkeypatch.setattr(svc, "_model_name", lambda: "test-model")
    svc.reset_query_schema_check()
    yield svc
    svc.reset_query_schema_check()


def _indexed_ids(pg_db, table, col):
    with pg_db.connect() as conn:
        return sorted(r[0] for r in conn.execute(f"SELECT {col} FROM {table}").fetchall())


def _show(conn, name):
    return conn.execute(f"SHOW {name}").fetchone()[0]


def test_pg10_interactive_connections_carry_the_request_limits(vec, pg_db, monkeypatch):
    conn = vec._connect(interactive=True)
    try:
        assert _show(conn, "statement_timeout") == "15s"
        assert _show(conn, "lock_timeout") == "5s"
        assert _show(conn, "idle_in_transaction_session_timeout") == "1min"
    finally:
        conn.close()
    conn = vec._connect()  # reindex and ingest keep untimed statements
    try:
        assert _show(conn, "statement_timeout") == "0" and _show(conn, "lock_timeout") == "0"
    finally:
        conn.close()
    # a DSN that sets its own options is left as it is: no second -c list on top of it
    sep = "&" if "?" in pg_db.dsn else "?"
    monkeypatch.setenv("PGVECTOR_URL", pg_db.dsn + sep + "options=-c%20statement_timeout%3D2000&connect_timeout=3")
    conn = vec._connect(interactive=True)
    try:
        assert _show(conn, "statement_timeout") == "2s" and _show(conn, "lock_timeout") == "0"
    finally:
        conn.close()


def test_pg10_reindex_listings_upserts_in_place_and_drops_what_left_the_index(vec, pg_db):
    # 130 active cars: one full batch of 128 and a tail of 2; one delisted car that is never indexed
    pg_db.add_cars(
        [{"make": "Honda", "model": "Accord" if i % 2 else "Civic", "year": 2024, "price": 20000 + i, "dealer_id": "d-com"} for i in range(130)]
        + [{"make": "Honda", "model": "Fit", "year": 2024, "listing_active": 0}]
    )
    with pg_db.connect() as conn:
        active = sorted(r[0] for r in conn.execute("SELECT id FROM cars WHERE listing_active = 1").fetchall())
    conn = vec._connect()
    try:
        vec.ensure_schema(conn)
        assert vec._reindex_listings(conn) == 130
        assert _indexed_ids(pg_db, vec.T_LISTINGS, "car_id") == active

        # a second run is all conflicts: the same rows, refreshed in place (document text follows the car)
        with pg_db.connect() as c2:
            c2.execute("UPDATE cars SET model = 'Pilot' WHERE id = %s", (active[0],))
            c2.execute("UPDATE cars SET listing_active = 0 WHERE id = ANY(%s)", (active[-3:],))  # these leave the index
            c2.commit()
        assert vec._reindex_listings(conn) == 127
        assert _indexed_ids(pg_db, vec.T_LISTINGS, "car_id") == active[:-3]
        with pg_db.connect() as c2:
            doc = c2.execute("SELECT document_text FROM listing_semantic_embeddings WHERE car_id = %s", (active[0],)).fetchone()[0]
        assert "Pilot" in doc

        # nothing active at all: the delete takes everything (an empty id list is a valid ``unnest`` input)
        with pg_db.connect() as c2:
            c2.execute("UPDATE cars SET listing_active = 0")
            c2.commit()
        assert vec._reindex_listings(conn) == 0
        assert _indexed_ids(pg_db, vec.T_LISTINGS, "car_id") == []
    finally:
        conn.close()


def test_pg10_query_cars_ranks_by_similarity_over_an_interactive_connection(vec, pg_db):
    pg_db.add_cars([
        {"make": "Honda", "model": "Civic", "year": 2024},
        {"make": "Honda", "model": "Accord", "year": 2024},
    ])
    with pg_db.connect() as conn:
        civic, accord = (conn.execute("SELECT id FROM cars WHERE model = %s", (m,)).fetchone()[0] for m in ("Civic", "Accord"))
    conn = vec._connect()
    try:
        vec.ensure_schema(conn)
        vec._reindex_listings(conn)
    finally:
        conn.close()
    assert vec.query_cars("accord sedan", 2) == [accord, civic]
    assert vec.query_cars("civic coupe", 1) == [civic]
    assert vec.query_cars("   ") == []


def test_pg10_reindex_dealers_upserts_and_drops_removed_registry_rows(vec, pg_db):
    pg_db.add_dealerships([{"name": f"Dealer {i}", "latitude": 35.0 + i, "longitude": -80.0} for i in range(4)])
    with pg_db.connect() as conn:
        ids = sorted(r[0] for r in conn.execute("SELECT id FROM dealerships").fetchall())
    conn = vec._connect()
    try:
        vec.ensure_schema(conn)
        assert vec._reindex_dealers(conn) == 4
        assert _indexed_ids(pg_db, vec.T_DEALERS, "dealer_id") == ids
        with pg_db.connect() as c2:
            c2.execute("DELETE FROM dealerships WHERE id = %s", (ids[0],))
            c2.execute("UPDATE dealerships SET state = 'SC' WHERE id = %s", (ids[1],))
            c2.commit()
        assert vec._reindex_dealers(conn) == 3
        assert _indexed_ids(pg_db, vec.T_DEALERS, "dealer_id") == ids[1:]
        with pg_db.connect() as c2:
            meta = c2.execute("SELECT meta FROM dealer_semantic_embeddings WHERE dealer_id = %s", (ids[1],)).fetchone()[0]
        assert meta == {"dealer_id": ids[1], "state": "SC"}
    finally:
        conn.close()


def test_pg10_a_failed_registry_read_leaves_the_dealer_index_alone(vec, pg_db):
    pg_db.add_dealerships([{"name": "Dealer 0"}, {"name": "Dealer 1"}])
    conn = vec._connect()
    try:
        vec.ensure_schema(conn)
        assert vec._reindex_dealers(conn) == 2
        with pg_db.connect() as c2:
            c2.execute("ALTER TABLE dealerships RENAME COLUMN latitude TO latitude_gone")  # the registry read now fails
            c2.commit()
        try:
            result = vec._reindex_dealers(conn)
        except Exception:  # noqa: BLE001 - the server's error: either the 0 of a swallowed read or this raise is fine
            result = 0
        assert result == 0
        assert len(_indexed_ids(pg_db, vec.T_DEALERS, "dealer_id")) == 2  # nothing was truncated
    finally:
        conn.close()


# ---------------------------------------------------------------------------------------------------------------
# PG-11: portal listing writes on ``cars``: UPDATE ... SET col = NULL ... WHERE UPPER(TRIM(vin)) = ? AND dealer_id = ?
# ---------------------------------------------------------------------------------------------------------------

_PORTAL_FULL = {
    "year": 2020, "mileage": 1000, "price": 9999.0, "trim": "LE", "transmission": "Automatic", "drivetrain": "FWD",
    "fuel_type": "Gasoline", "exterior_color": "Red", "interior_color": "Black", "cylinders": 4, "body_style": "Sedan",
    "engine_description": "2.5L", "stock_number": "S1", "description": "seller note", "make": "Toyota", "model": "Camry",
}


def _car_row(pg_db, vin, *cols):
    with pg_db.connect() as conn:
        return conn.execute(f"SELECT {', '.join(cols)} FROM cars WHERE vin = %s", (vin,)).fetchone()


def test_pg11_clearing_portal_fields_touches_the_sellers_own_row_and_named_columns_only(pg_db):
    from backend.dealer import portal_sync as ps

    own, other = ps.dealer_portal_dealer_id(41), ps.dealer_portal_dealer_id(42)
    pg_db.add_cars([
        dict(_PORTAL_FULL, vin="PORTALVIN0000000A", dealer_id=own),
        dict(_PORTAL_FULL, vin="PORTALVIN0000000B", dealer_id=other),
    ])
    ps.clear_portal_vehicle_public_fields(41, " portalvin0000000a ", ["price", "notes", "vin", "dealer_id", "make"])
    row = dict(zip(("price", "description", "vin", "dealer_id", "make", "mileage"),
                   _car_row(pg_db, "PORTALVIN0000000A", "price", "description", "vin", "dealer_id", "make", "mileage")))
    assert row["price"] is None and row["description"] is None  # "notes" is the portal's name for the description column
    assert row["vin"] == "PORTALVIN0000000A" and row["dealer_id"] == own and row["make"] == "Toyota"  # not clearable: ignored
    assert row["mileage"] == 1000  # not named
    # the same call about the other seller's VIN does nothing
    ps.clear_portal_vehicle_public_fields(41, "PORTALVIN0000000B", ["price", "mileage"])
    assert _car_row(pg_db, "PORTALVIN0000000B", "price", "mileage") == (9999.0, 1000)
    ps.clear_portal_vehicle_public_fields(41, "PORTALVIN0000000A", [])  # nothing named: no statement at all
    ps.clear_portal_vehicle_public_fields(41, "", ["price"])


def test_pg11_every_clearable_column_accepts_null_on_postgres(pg_db):
    from backend.dealer import portal_sync as ps

    own = ps.dealer_portal_dealer_id(43)
    pg_db.add_cars([dict(_PORTAL_FULL, vin="PORTALVIN0000000C", dealer_id=own)])
    ps.clear_portal_vehicle_public_fields(43, "PORTALVIN0000000C", list(ps._CLEARABLE_PUBLIC_COLUMNS))
    columns = sorted(set(ps._CLEARABLE_PUBLIC_COLUMNS.values()))
    assert _car_row(pg_db, "PORTALVIN0000000C", *columns) == (None,) * len(columns)  # a NOT NULL column would have kept its value
    assert _car_row(pg_db, "PORTALVIN0000000C", "make", "model") == ("Toyota", "Camry")


def test_pg11_retiring_a_portal_user_touches_their_exact_dealer_id_only(pg_db):
    from backend.dealer import portal_sync as ps

    pg_db.add_cars([
        {"vin": "RETIRE00000000001", "dealer_id": ps.dealer_portal_dealer_id(7)},
        {"vin": "RETIRE00000000002", "dealer_id": ps.dealer_portal_dealer_id(7)},
        {"vin": "RETIRE00000000003", "dealer_id": ps.dealer_portal_dealer_id(70)},  # a prefix match would take it
        {"vin": "RETIRE00000000004", "dealer_id": "scanned-dealer-com"},
        {"vin": "RETIRE00000000005", "dealer_id": ps.dealer_portal_dealer_id(7), "listing_active": 0},
    ])
    ps.retire_portal_listings_for_user(7)
    with pg_db.connect() as conn:
        state = {v: (a, r is not None) for v, a, r in
                 conn.execute("SELECT vin, listing_active, listing_removed_at FROM cars").fetchall()}
    assert state["RETIRE00000000001"] == (0, True) and state["RETIRE00000000002"] == (0, True)
    assert state["RETIRE00000000003"] == (1, False) and state["RETIRE00000000004"] == (1, False)
    assert state["RETIRE00000000005"] == (0, False)  # already inactive: its removal time is not rewritten
    # one VIN of the seller, by VIN
    pg_db.add_cars([{"vin": "RETIRE00000000006", "dealer_id": ps.dealer_portal_dealer_id(8)}])
    ps.remove_portal_vehicle_from_public_listings(" retire00000000006", 9)  # another user's call: untouched
    assert _car_row(pg_db, "RETIRE00000000006", "listing_active") == (1,)
    ps.remove_portal_vehicle_from_public_listings(" retire00000000006", 8)
    assert _car_row(pg_db, "RETIRE00000000006", "listing_active") == (0,)


def test_pg11_deleting_an_account_retires_its_public_listings(pg_db, tmp_path, monkeypatch):
    """``delete_user_core`` (users.db, SQLite) reaches the Postgres ``cars`` rows through ``retire_portal_listings_for_user``."""
    from backend.db import dealer_portal_db
    from backend.db.users_db import delete_user_by_id, init_users_db, save_user
    from backend.dealer import portal_sync as ps
    from backend.utils.roles import ROLE_GENERAL

    monkeypatch.setenv("USERS_DB_PATH", str(tmp_path / "users.db"))
    monkeypatch.setattr(dealer_portal_db, "delete_vehicles_for_user", lambda uid: None)  # the portal's own SQLite sidecar
    init_users_db()
    uid = save_user("seller", "seller@example.com", "password123", role=ROLE_GENERAL)
    keeper = save_user("keeper", "keeper@example.com", "password123", role=ROLE_GENERAL)
    pg_db.add_cars([
        {"vin": "DELETE0000000001A", "dealer_id": ps.dealer_portal_dealer_id(uid)},
        {"vin": "DELETE0000000002A", "dealer_id": ps.dealer_portal_dealer_id(keeper)},
    ])
    assert delete_user_by_id(uid) == (True, None)
    assert _car_row(pg_db, "DELETE0000000001A", "listing_active") == (0,)
    assert _car_row(pg_db, "DELETE0000000002A", "listing_active") == (1,)


# ---------------------------------------------------------------------------------------------------------------
# PG-12: dealer geo reads: a failed statement aborts a Postgres transaction, so a best-effort read rolls back
# ---------------------------------------------------------------------------------------------------------------


def _geo_seed(pg_db):
    pg_db.add_dealer_geopoints([{"dealer_url": "https://geo-points.example.com", "lat": 35.5, "lon": -80.5}])
    pg_db.add_dealerships([
        {"name": "Registry One", "website_url": "https://registry-one.example.com", "latitude": 36.0, "longitude": -81.0,
         "dealer_website_url": "https://registry-one-alt.example.com"},
        {"name": "No Coords", "website_url": "https://no-coords.example.com"},
    ])
    with pg_db.connect() as conn:
        return conn.execute("SELECT id FROM dealerships WHERE latitude IS NOT NULL").fetchone()[0]


def _ddl(pg_db, *statements):
    with pg_db.connect() as conn:
        for s in statements:
            conn.execute(s)
        conn.commit()


def test_pg12_geo_index_and_registry_map_read_both_sources(pg_db):
    from backend.db import dealer_geo

    rid = _geo_seed(pg_db)
    conn = pg_db.get_conn()
    try:
        index = dealer_geo.load_dealer_geo_index(conn, strict=True)
        assert index["https://geo-points.example.com"] == (35.5, -80.5)
        assert index["https://registry-one.example.com"] == (36.0, -81.0)
        assert index["https://registry-one-alt.example.com"] == (36.0, -81.0)
        assert dealer_geo.load_registry_coords_map(conn, strict=True) == {str(rid): [36.0, -81.0]}
    finally:
        conn.close()


def test_pg12_a_missing_table_reads_as_an_empty_source_and_the_connection_stays_usable(pg_db):
    from backend.db import dealer_geo

    rid = _geo_seed(pg_db)
    _ddl(pg_db, "DROP TABLE dealer_geopoints")
    for strict in (False, True):
        conn = pg_db.get_conn()
        try:
            index = dealer_geo.load_dealer_geo_index(conn, strict=strict)
            # the registry reads after the failed one still ran: without the rollback the connection would answer
            # "current transaction is aborted" to each of them
            assert index["https://registry-one.example.com"] == (36.0, -81.0)
            assert "https://geo-points.example.com" not in index
            assert dealer_geo.load_registry_coords_map(conn, strict=strict) == {str(rid): [36.0, -81.0]}
        finally:
            conn.close()


def test_pg12_any_other_failure_is_swallowed_by_default_and_raised_when_strict(pg_db):
    from backend.db import dealer_geo

    rid = _geo_seed(pg_db)
    _ddl(pg_db, "ALTER TABLE dealerships RENAME COLUMN dealer_website_url TO dealer_website_url_gone")
    conn = pg_db.get_conn()
    try:
        index = dealer_geo.load_dealer_geo_index(conn)  # best effort: what the earlier reads found
        assert index["https://geo-points.example.com"] == (35.5, -80.5)
        assert index["https://registry-one.example.com"] == (36.0, -81.0)
        assert "https://registry-one-alt.example.com" not in index
        assert conn.execute("SELECT 1").fetchone()[0] == 1  # the aborted transaction was rolled back
        with pytest.raises(Exception, match="dealer_website_url"):
            dealer_geo.load_dealer_geo_index(conn, strict=True)
        assert conn.execute("SELECT 1").fetchone()[0] == 1

        _ddl(pg_db, "ALTER TABLE dealerships RENAME COLUMN latitude TO latitude_gone")
        assert dealer_geo.load_registry_coords_map(conn) == {}
        with pytest.raises(Exception, match="latitude"):
            dealer_geo.load_registry_coords_map(conn, strict=True)
        assert rid and conn.execute("SELECT 1").fetchone()[0] == 1
    finally:
        conn.close()


def test_pg12_an_incomplete_geo_coords_map_is_served_but_not_cached(pg_db):
    from backend.db.repositories import listings_repo

    _geo_seed(pg_db)
    listings_repo.clear_inventory_listings_cache()
    _ddl(pg_db, "ALTER TABLE dealerships RENAME COLUMN dealer_website_url TO dealer_website_url_gone")
    partial = listings_repo.listings_geo_coords_maps()
    assert "https://geo-points.example.com" in partial["dealer_coords"]
    assert "https://registry-one-alt.example.com" not in partial["dealer_coords"]
    _ddl(pg_db, "ALTER TABLE dealerships RENAME COLUMN dealer_website_url_gone TO dealer_website_url")
    whole = listings_repo.listings_geo_coords_maps()  # same listings token, but the partial map was never stored
    assert "https://registry-one-alt.example.com" in whole["dealer_coords"]
    assert listings_repo.listings_geo_coords_maps() is whole  # the complete one is cached


# ---------------------------------------------------------------------------------------------------------------
# PG-13: loop store: put_new, pending_request_count (left/right), quotas, make_interval, LIKE prefixes, export
# ---------------------------------------------------------------------------------------------------------------

_REQ_A = "requests/rq-20261121T110000Z-01"
_REQ_B = "requests/rq-20261121T110000Z-02"


def _stores(pg_db, **limits):
    from backend.scanner.loop import store as ls

    return ls.MemStore(**limits), ls.PgStore(connect=pg_db.connect, **limits)


def _attempt(fn, *args):
    from backend.scanner.loop import store as ls

    try:
        return ("ok", fn(*args))
    except ls.QuotaError as exc:
        return ("quota", str(exc))
    except ls.StoreError as exc:
        return ("refused", str(exc))


def test_pg13_pg_store_decides_like_the_in_memory_store(pg_db):
    """One script of writes against both stores: the same answers, the same files, the same counts."""
    mem, pg = _stores(pg_db, max_total=700, cloud_max_total=300, cloud_max_files=3)
    script = [
        ("put_new", f"{_REQ_A}.json", b"{}" * 20, "cloud"),
        ("put_new", f"{_REQ_A}.json", b"{}" * 21, "cloud"),             # exists
        ("put", f"{_REQ_A}.status.json", b"{}", "railway"),            # answered: no longer pending
        ("put_new", f"{_REQ_B}.json", b"{}", "cloud"),                 # pending
        ("put", "requests/status.json", b"{}", "railway"),             # a request named "status.json"
        ("put", "requests/notes.txt", b"x", "railway"),                # not a request
        ("put", "requests/only-status.status.json", b"{}", "railway"), # a status without its request
        ("put", "findings/a.md", b"a" * 100, "cloud"),
        ("put", "findings/b.md", b"b" * 100, "cloud"),
        ("put", "findings/c.md", b"c" * 150, "cloud"),                 # past the cloud byte quota
        ("put", "findings/b.md", b"b" * 140, "cloud"),                 # a rewrite counts once
        ("put", "findings/d.md", b"d" * 5, "cloud"),                   # the third cloud file of findings/
        ("put", "findings/e.md", b"e", "cloud"),                       # the fourth: past the file quota
        ("put", "findings/rail.md", b"r" * 200, "railway"),            # railway writes use the store limit only
        ("put", "findings/rail2.md", b"r" * 300, "railway"),           # past the store limit
        ("put", "findings/a.md", b"a" * 100, "cloud"),                 # identical content: unchanged
        ("put", "findings/../x.md", b"x", "cloud"),                    # path refused
        ("put", "config/big.json", b"x" * 5000, "railway"),            # file too large for its folder
    ]
    for op, path, data, writer in script:
        assert _attempt(getattr(pg, op), path, data, writer) == _attempt(getattr(mem, op), path, data, writer), (op, path)
    assert [(e.path, e.size, e.sha256) for e in pg.list("")] == [(e.path, e.size, e.sha256) for e in mem.list("")]
    assert pg.total_bytes() == mem.total_bytes()
    assert pg.pending_request_count() == mem.pending_request_count() == 2  # REQ_B and the request named "status.json"
    assert pg.read_prefix("requests/") == mem.read_prefix("requests/")
    assert [e.path for e in pg.cloud_entries("")] == [e.path for e in mem.cloud_entries("")]


def test_pg13_a_race_for_one_new_path_has_exactly_one_winner(pg_db):
    from backend.scanner.loop import store as ls

    pg = ls.PgStore(connect=pg_db.connect)
    path = f"{_REQ_A}.json"
    bodies = [b'{"n": %d}' % i for i in range(8)]
    results = _parallel(lambda body: pg.put_new(path, body, "cloud"), bodies)
    assert sum(1 for r in results if r is True) == 1
    assert all(r is True or (isinstance(r, ls.StoreError) and str(r) == "exists") for r in results), results
    assert pg.get(path) in bodies


def test_pg13_prefix_reads_and_deletes_do_not_treat_underscore_as_a_wildcard(pg_db):
    from backend.scanner.loop import store as ls

    pg = ls.PgStore(connect=pg_db.connect)
    pg.put("workspace/dealer_logs/_learning/lesson.md", b"learned", "railway")
    pg.put("workspace/dealer_logs/xlearning/summary.md", b"a dealer named xlearning", "railway")
    pg.put("findings/a_b.md", b"1", "cloud")
    pg.put("findings/aXb.md", b"2", "cloud")
    assert [e.path for e in pg.list("workspace/dealer_logs/_learning/")] == ["workspace/dealer_logs/_learning/lesson.md"]
    assert [p for p, _b in pg.read_prefix("workspace/dealer_logs/_learning/")] == ["workspace/dealer_logs/_learning/lesson.md"]
    assert [e.path for e in pg.list("findings/a_")] == ["findings/a_b.md"]
    assert [e.path for e in pg.cloud_entries("findings/a_")] == ["findings/a_b.md"]
    assert pg.delete_cloud("findings/a_") == 1 and pg.exists("findings/aXb.md")
    assert pg.delete_prefix("workspace/dealer_logs/_learning/") == 1
    assert pg.exists("workspace/dealer_logs/xlearning/summary.md")  # the lookalike survived
    assert [e.path for e in pg.list("")] == ["findings/aXb.md", "workspace/dealer_logs/xlearning/summary.md"]


def test_pg13_cloud_prune_by_age_uses_the_row_age_and_leaves_railways_files(pg_db):
    from backend.scanner.loop import store as ls

    pg = ls.PgStore(connect=pg_db.connect)
    for name, writer in (("old-cloud", "cloud"), ("new-cloud", "cloud"), ("old-railway", "railway")):
        pg.put(f"findings/{name}.md", name.encode(), writer)
    with pg_db.connect() as conn:
        conn.execute("UPDATE loop_files SET updated_at = now() - interval '10 days' WHERE path IN (%s, %s)",
                     ("findings/old-cloud.md", "findings/old-railway.md"))
        conn.commit()
    assert [e.path for e in pg.cloud_entries("findings/", older_than_days=7)] == ["findings/old-cloud.md"]
    assert [e.path for e in pg.cloud_entries("findings/", older_than_days=30)] == []
    assert [e.path for e in pg.cloud_entries("findings/")] == ["findings/new-cloud.md", "findings/old-cloud.md"]
    assert pg.delete_cloud("findings/", older_than_days=30) == 0
    assert pg.delete_cloud("findings/", older_than_days=7) == 1
    assert [e.path for e in pg.list("findings/")] == ["findings/new-cloud.md", "findings/old-railway.md"]
    assert pg.delete_cloud("findings/") == 1 and pg.exists("findings/old-railway.md")


def test_pg13_export_reads_each_file_once_and_refuses_an_oversized_listing_before_reading(pg_db, monkeypatch):
    import io
    import tarfile

    from backend.scanner.loop import store as ls

    pg = ls.PgStore(connect=pg_db.connect)
    pg.put("findings/a.md", b"alpha", "cloud")
    pg.put("findings/b.md", b"bravo", "cloud")
    pg.put("config/loop.json", b"{}", "railway")
    names = tarfile.open(fileobj=io.BytesIO(ls.export_tar(pg, ["findings/", "findings/a", "config/"])), mode="r:gz").getnames()
    assert names == ["findings/a.md", "findings/b.md", "config/loop.json"]  # a path under two prefixes once

    reads = []
    real = pg.read_prefix
    monkeypatch.setattr(pg, "read_prefix", lambda p: reads.append(p) or real(p))
    monkeypatch.setattr(ls, "MAX_EXPORT_BYTES", 8)
    with pytest.raises(ls.StoreError, match="too large"):
        ls.export_tar(pg, ["findings/"])  # 10 bytes listed: refused from the sizes alone
    assert reads == []


# ---------------------------------------------------------------------------------------------------------------
# PG-14: /api/loop/submit on the Postgres store: pending-request cap, insert-only requests, session quota
# ---------------------------------------------------------------------------------------------------------------

_READ, _SUBMIT = "r" * 32, "s" * 32
_GOOD_REQUEST = {"schema": 1, "kind": "rescan", "dealers": ["abc-com"], "proposal": None, "fix_cycle": 1,
                 "executor": "railway", "note": ""}


def _loop_client(store, monkeypatch):
    from flask import Flask

    from backend.routes import loop_api

    monkeypatch.setattr(loop_api, "_store_override", store)
    monkeypatch.setenv("LOOP_READ_TOKEN", _READ)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", _SUBMIT)
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    return app.test_client()


def _post(client, path, text):
    return client.post("/api/loop/submit", json={"path": path, "text": text}, headers={"Authorization": "Bearer " + _SUBMIT})


def test_pg14_the_unprocessed_request_cap_counts_requests_without_a_status_in_the_database(pg_db, monkeypatch):
    import json

    from backend.scanner.loop import requests as loop_requests, store as ls

    pg = ls.PgStore(connect=pg_db.connect)
    client = _loop_client(pg, monkeypatch)
    monkeypatch.setattr(loop_requests, "MAX_UNPROCESSED", 3)
    body = json.dumps(_GOOD_REQUEST)
    names = [f"requests/rq-20261121T11000{n}Z-01.json" for n in range(5)]
    for path in names[:3]:
        assert _post(client, path, body).status_code == 200
    assert pg.pending_request_count() == 3
    assert _post(client, names[3], body).status_code == 429  # over the cap
    assert _post(client, names[0], body).status_code == 409  # an existing request is "exists", not "too many"
    pg.put(names[0][:-5] + ".status.json", b"{}", "railway")  # the tick answered one
    assert pg.pending_request_count() == 2
    assert _post(client, names[3], body).status_code == 200
    assert _post(client, names[4], body).status_code == 429
    assert sorted(e.path for e in pg.list("requests/")) == sorted(names[:4] + [names[0][:-5] + ".status.json"])


def test_pg14_session_writes_stop_at_the_session_quota_with_a_507(pg_db, monkeypatch):
    from backend.scanner.loop import store as ls

    pg = ls.PgStore(connect=pg_db.connect, cloud_max_total=60, cloud_max_files=2)
    client = _loop_client(pg, monkeypatch)
    assert _post(client, "findings/a.md", "a" * 30).status_code == 200
    assert _post(client, "findings/b.md", "b" * 30).status_code == 200
    over_bytes = _post(client, "findings/c.md", "c")
    assert over_bytes.status_code == 507 and over_bytes.get_json() == {"error": ls.QUOTA_FULL}
    assert _post(client, "findings/a.md", "a" * 31).status_code == 507  # a rewrite is only the 1 byte more, but the quota is full
    assert _post(client, "findings/a.md", "a" * 29).status_code == 200  # a smaller rewrite frees room
    assert pg.get("findings/a.md") == b"a" * 29
    pg.put("findings/railway.md", b"r" * 500, "railway")  # Railway's own files are outside the session quota
    assert _post(client, "findings/b.md", "b" * 31).status_code == 200


# ---------------------------------------------------------------------------------------------------------------
# PG-15: phone challenge retention: UPDATE ... WHERE id IN (SELECT ... LIMIT %(batch)s FOR UPDATE SKIP LOCKED)
# ---------------------------------------------------------------------------------------------------------------

def _phone_now():
    """A fixed instant keeps the boundary rows exact."""
    from datetime import datetime, timezone

    return datetime(2026, 11, 15, 8, 30, tzinfo=timezone.utc)


def _challenge(pg_db, tag, *, status, expires_at, finished_at=None, phone="+12025550142"):
    from datetime import timedelta

    with pg_db.connect() as conn:
        conn.execute(
            "INSERT INTO public.auth_phone_challenges (public_id, phone_hash, phone_e164, purpose, session_nonce, provider, "
            "status, created_at, expires_at, last_send_at, finished_at) VALUES (%s, %s, %s, 'login', 'nonce', 'fake', %s, %s, %s, %s, %s)",
            (f"pid-{tag}", "ab" * 32, phone, status, expires_at - timedelta(minutes=5), expires_at,
             expires_at - timedelta(minutes=5), finished_at),
        )
        conn.commit()


def _challenge_state(pg_db):
    with pg_db.connect() as conn:
        return {r[0]: r[1:] for r in conn.execute(
            "SELECT public_id, status, phone_e164 IS NULL, finished_at = expires_at FROM public.auth_phone_challenges"
        ).fetchall()}


def test_pg15_expired_open_challenges_are_ended_in_batches_and_nothing_else_is_touched(pg_db, caplog):
    import logging
    from datetime import timedelta

    from backend.auth.phone import retention

    now = _phone_now()
    for i in range(5):
        _challenge(pg_db, f"expired{i}", status="open", expires_at=now - timedelta(hours=1 + i))
    _challenge(pg_db, "edge", status="open", expires_at=now)  # expires_at <= now: the code is over
    _challenge(pg_db, "live", status="open", expires_at=now + timedelta(minutes=1))
    done = now - timedelta(hours=2)
    _challenge(pg_db, "approved", status="approved", expires_at=done, finished_at=done + timedelta(minutes=1), phone=None)
    _challenge(pg_db, "failed", status="failed", expires_at=done, finished_at=done + timedelta(minutes=2), phone=None)

    with caplog.at_level(logging.INFO, logger="auth_phone"):
        retention.purge(now=now, batch=2)  # three full batches and an empty one
    assert "challenges_ended=6" in caplog.text
    state = _challenge_state(pg_db)
    for tag in [f"expired{i}" for i in range(5)] + ["edge"]:
        assert state[f"pid-{tag}"] == ("expired", True, True), tag  # status, number cleared, finished_at = expires_at
    assert state["pid-live"] == ("open", False, None)  # finished_at is still NULL
    # an ended row keeps its own finish time: finished_at is not rewritten to the expiry
    assert state["pid-approved"] == ("approved", True, False) and state["pid-failed"] == ("failed", True, False)

    caplog.clear()
    with caplog.at_level(logging.INFO, logger="auth_phone"):
        retention.purge(now=now, batch=2)
    assert "challenges_ended=0" in caplog.text  # a second night ends nothing more


def test_pg15_a_row_another_transaction_holds_is_skipped_not_waited_for(pg_db, caplog):
    from datetime import timedelta

    from backend.auth.phone import retention

    now = _phone_now()
    for i in range(3):
        _challenge(pg_db, f"expired{i}", status="open", expires_at=now - timedelta(hours=1 + i))
    holder = pg_db.connect()
    try:
        holder.execute("SELECT 1 FROM public.auth_phone_challenges WHERE public_id = 'pid-expired1' FOR UPDATE")
        outcome = {}

        def run():
            try:
                retention.purge(now=now, batch=10)
                outcome["done"] = True
            except Exception as exc:  # noqa: BLE001
                outcome["error"] = exc

        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        worker.join(timeout=20)
        assert not worker.is_alive(), "the purge waited on a row lock instead of skipping the locked row"
        assert outcome == {"done": True}
        state = _challenge_state(pg_db)
        assert state["pid-expired0"][0] == "expired" and state["pid-expired2"][0] == "expired"
        assert state["pid-expired1"][0] == "open"  # left for the next night
    finally:
        holder.rollback()
        holder.close()
    retention.purge(now=now)
    assert _challenge_state(pg_db)["pid-expired1"][0] == "expired"


# ---------------------------------------------------------------------------------------------------------------
# PG-16: public car reads: COALESCE(marked_for_review, 0) = 0, id bounds, IN (...) lists
# ---------------------------------------------------------------------------------------------------------------


def test_pg16_public_car_reads_hide_flagged_and_delisted_rows(pg_db):
    from backend.db.repositories import cars_repo

    pg_db.add_cars([
        {"vin": "READ0000000000001", "make": "Honda"},
        {"vin": "READ0000000000002", "make": "Honda", "listing_active": 0},
        {"vin": "READ0000000000003", "make": "Honda", "marked_for_review": 1},
        {"vin": "READ0000000000004", "make": "Honda", "marked_for_review": 0},
        {"vin": "READ0000000000005", "make": "Honda", "marked_for_review": None},
    ])
    with pg_db.connect() as conn:
        ids = {r[0][-1]: r[1] for r in conn.execute("SELECT vin, id FROM cars").fetchall()}
    live, delisted, flagged, unflagged, unset = (ids[n] for n in "12345")

    public = {n: cars_repo.get_car_by_id(i, include_inactive=False) is not None
              for n, i in zip("12345", (live, delisted, flagged, unflagged, unset))}
    assert public == {"1": True, "2": False, "3": False, "4": True, "5": True}
    assert all(cars_repo.get_car_by_id(i) for i in (live, delisted, flagged))  # the default is the unfiltered row

    got = [c["vin"][-1] for c in cars_repo.get_cars_by_ids([unset, flagged, delisted, live, unflagged])]
    assert got == ["5", "2", "1", "4"]  # request order; the flagged row is skipped
    assert [c["vin"][-1] for c in cars_repo.get_cars_by_ids([live, delisted, flagged, unflagged], active_only=True)] == ["1", "4"]
    assert [c["vin"][-1] for c in cars_repo.get_cars_by_ids([flagged, live], include_flagged=True)] == ["3", "1"]


def test_pg16_an_id_beyond_64_bits_is_no_car_and_not_an_error(pg_db):
    from backend.db.repositories import cars_repo

    pg_db.add_cars([{"vin": "BOUND000000000001"}])
    big = 2**63
    assert cars_repo.get_car_by_id(big) is None and cars_repo.get_car_by_id(-big - 1) is None
    assert cars_repo.get_car_by_id(cars_repo.MAX_CAR_ID) is None  # the largest id: a row that does not exist
    assert cars_repo.get_cars_by_ids([big, 0, -3, "x", None]) == []
    with pg_db.connect() as conn:
        real = conn.execute("SELECT id FROM cars").fetchone()[0]
    assert [c["id"] for c in cars_repo.get_cars_by_ids([big, real, real])] == [real]  # out of range dropped, duplicates once


# ---------------------------------------------------------------------------------------------------------------
# PG-17: scan hints and stored recipe hosts, read from dealer_recipes in one query each
# ---------------------------------------------------------------------------------------------------------------


def test_pg17_scan_hints_and_recipe_hosts_are_read_from_dealer_recipes(pg_db, monkeypatch):
    import json

    from backend.scanner import recipes
    from backend.scripts import ops_tick_wiring as wiring

    monkeypatch.setattr(recipes, "egress_tag", lambda: "rw1")
    pg_db.add_recipes([
        {"dealer_id": "a-com", "recipes_json": json.dumps([{"url": "https://API.Feed.example.com/v1?page=1"}, {"url": "https://other.example.net/x"}]),
         "scan_hints": json.dumps({"recipe_status": "blocked:rw1:2026-12-01T00:00:00+00:00"})},
        {"dealer_id": "b-com", "recipes_json": json.dumps([{"url": "https://feed.example.com/b"}, {"nourl": 1}, "junk"]),
         "scan_hints": json.dumps({"recipe_status": "blocked:other-host:2026-12-01"})},
        {"dealer_id": "c-com", "recipes_json": "[]", "scan_hints": None},  # no hints at all
        {"dealer_id": "d-com", "recipes_json": "not json", "scan_hints": "not json"},  # unreadable text reads as nothing
        {"dealer_id": "e-com", "recipes_json": json.dumps({"url": "https://not-a-list.example.com"}), "scan_hints": json.dumps(["not", "a", "dict"])},
    ])
    hints = wiring.read_hints()
    assert set(hints) == {"a-com", "b-com"}  # only the dict-valued, parseable hints
    assert hints["a-com"]["recipe_status"].startswith("blocked:rw1:")
    assert wiring.stored_recipe_hosts() == {"api.feed.example.com", "other.example.net", "feed.example.com"}
    assert wiring.blocked_dealers({"a-com", "b-com", "c-com", "zzz-com"}) == {"a-com"}  # this host's tag only
    assert wiring.blocked_dealers({"b-com", "c-com"}) == set()


def test_pg17_an_unreadable_recipe_table_reads_as_no_hints_and_no_hosts(pg_db):
    from backend.scripts import ops_tick_wiring as wiring

    with pg_db.connect() as conn:
        conn.execute("ALTER TABLE dealer_recipes RENAME TO dealer_recipes_gone")
        conn.commit()
    assert wiring.read_hints() == {} and wiring.stored_recipe_hosts() == set()


# ---------------------------------------------------------------------------------------------------------------
# PG-18: extended specs: count(DISTINCT ...) FILTER (WHERE ...), and a failed read is not remembered
# ---------------------------------------------------------------------------------------------------------------


def _seed_specs(pg_db, rows):
    with pg_db.connect() as conn:
        for i, (year, make, model, trim, hp, tq) in enumerate(rows, start=1):
            conn.execute("INSERT INTO epa_master (id, year, make, model, trim) VALUES (%s, %s, %s, %s, %s)", (i, year, make, model, trim))
            conn.execute(
                "INSERT INTO epa_extended_specs (epa_master_id, year, make, model, trim, horsepower, torque_lb_ft) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (i, year, make, model, trim, hp, tq),
            )
        conn.commit()


def test_pg18_family_spreads_count_trims_and_distinct_values(pg_db):
    from backend.vehicle_facts import extended_specs as es

    es.clear_cache()
    _seed_specs(pg_db, [
        (2011, "Mercedes-Benz", "E-Class", "E350", 375, 350),
        (2011, "Mercedes-Benz", "E-Class", "E550", 375, 391),
        (2011, "Mercedes-Benz", "E-Class", "E63", 375, 516),
        (2011, "Mercedes-Benz", "E-Class", "E400", 375, None),
        (2011, "Honda", "Civic", "LX", 140, 128),
        (2011, "Honda", "Civic", "Si", 201, 170),
    ])
    assert es.family_trim_count(2011, "mercedes-benz", "e-class") == 4  # case-folded; count(DISTINCT trim)
    assert es.family_trim_count(2011, "Honda", "Accord") == 0
    assert es.hp_family_suspicious(2011, "Mercedes-Benz", "E-Class") is True  # four rows, one horsepower
    assert es.hp_family_suspicious(2011, "Honda", "Civic") is False
    assert es.fields_shared_across_trims(2011, "Mercedes-Benz", "E-Class", ("horsepower", "torque_lb_ft")) == frozenset({"horsepower"})
    assert es.fields_shared_across_trims(2011, "Honda", "Civic", ("horsepower", "torque_lb_ft")) == frozenset()
    assert es.fields_shared_across_trims(2011, "Honda", "Accord", ("horsepower",)) == frozenset()  # no rows at all
    assert es.row_by_ymmt(2011, "Honda", "Civic", "Si")["horsepower"] == 201
    assert es.row_by_ymmt(2011, "Honda", "Civic", "Type R")["horsepower"] in (140, 201)  # unknown trim: the family's row


def test_pg18_an_unreadable_table_answers_unknown_once_and_is_read_again_next_time(pg_db):
    from backend.vehicle_facts import extended_specs as es

    es.clear_cache()
    _seed_specs(pg_db, [(2011, "Honda", "Civic", "LX", 140, 128), (2011, "Honda", "Civic", "Si", 201, 170)])
    with pg_db.connect() as conn:
        conn.execute("ALTER TABLE epa_extended_specs RENAME TO epa_extended_specs_gone")
        conn.commit()
    assert es.family_trim_count(2011, "Honda", "Civic") is None
    assert es.fields_shared_across_trims(2011, "Honda", "Civic", ("horsepower",)) is None
    assert es.hp_family_suspicious(2011, "Honda", "Civic") is False
    assert es.row_by_ymmt(2011, "Honda", "Civic", "LX") is None
    with pg_db.connect() as conn:
        conn.execute("ALTER TABLE epa_extended_specs_gone RENAME TO epa_extended_specs")
        conn.commit()
    assert es.family_trim_count(2011, "Honda", "Civic") == 2  # the failure was not stored
    assert es.row_by_ymmt(2011, "Honda", "Civic", "LX")["horsepower"] == 140
    es.clear_cache()


# ---------------------------------------------------------------------------------------------------------------
# PG-19: scan rosters: GROUP BY dealer_id ORDER BY dealer_id; a CTE with UNION, correlated MAX() and LIKE ... || '%'
# ---------------------------------------------------------------------------------------------------------------


def _roster_seed(pg_db):
    pg_db.add_cars([
        {"vin": "ROSTER00000000001", "dealer_id": "zulu-com", "dealer_name": "Zulu Motors", "source_url": "https://www.zulu.com/inv/1"},
        {"vin": "ROSTER00000000002", "dealer_id": "alpha-com", "dealer_name": "Alpha Cars", "source_url": "https://www.alpha.com/inv/2"},
        {"vin": "ROSTER00000000003", "dealer_id": "mike-com", "dealer_name": "Mike Autos", "source_url": "https://www.elsewhere.com/x"},  # a group feed's host
        {"vin": "ROSTER00000000004", "dealer_id": "sold-com", "dealer_name": "Sold Out", "source_url": "https://www.sold.com/", "listing_active": 0},
        {"vin": "ROSTER00000000005", "dealer_id": "dealer-portal-9", "dealer_name": "A seller", "source_url": None},
    ])
    pg_db.add_recipes([
        {"dealer_id": "sold-com", "recipes_json": "[]", "recipe_count": 2, "provider_hint": "dealeron"},  # recipe only
        {"dealer_id": "empty-com", "recipes_json": "[]", "recipe_count": 0},  # no recipe: not scannable
    ])
    pg_db.add_dealerships([{"name": "Registry Alpha", "website_url": "https://www.alpha.com/"}])


def test_pg19_active_inventory_roster_is_sorted_and_skips_portal_sellers(pg_db):
    from backend.scanner import manifest

    _roster_seed(pg_db)
    got = manifest._load_active_inventory_dealers()
    assert [d["dealer_id"] for d in got] == ["alpha-com", "mike-com", "zulu-com"]  # ORDER BY dealer_id; sold-com has no active row
    assert got[0] == {"dealer_id": "alpha-com", "url": "https://www.alpha.com", "name": "Alpha Cars"}


def test_pg19_scannable_roster_adds_recipe_only_dealers_and_trusts_a_stored_url_only_for_its_own_host(pg_db):
    from backend.scanner import manifest

    _roster_seed(pg_db)
    got = manifest._load_scannable_dealers()
    by_id = {d["dealer_id"]: d for d in got}
    assert [d["dealer_id"] for d in got] == sorted(by_id) == ["alpha-com", "mike-com", "sold-com", "zulu-com"]
    assert "empty-com" not in by_id and "dealer-portal-9" not in by_id
    assert by_id["alpha-com"]["url"] == "https://www.alpha.com" and by_id["alpha-com"]["name"] == "Alpha Cars"
    assert by_id["mike-com"]["url"] == "https://www.mike.com"  # the stored URL names another host: the slug wins
    assert by_id["sold-com"]["provider"] == "dealeron" and by_id["sold-com"]["_has_active_inventory"] is False
    assert by_id["zulu-com"]["_has_active_inventory"] is True
    # the registry name is the fallback of a dealer whose cars carry none
    with pg_db.connect() as conn:
        conn.execute("UPDATE cars SET dealer_name = NULL WHERE dealer_id = 'alpha-com'")
        conn.commit()
    assert {d["dealer_id"]: d["name"] for d in manifest._load_scannable_dealers()}["alpha-com"] == "Registry Alpha"


# ---------------------------------------------------------------------------------------------------------------
# PG-20: vPIC heal: the catalog tiebreak reads the car's trim and title (SELECT trim, title FROM cars WHERE id = ?)
# ---------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "stored, trim, title, expect",
    [
        ("2WD", "xDrive40i", "2021 BMW X5 xDrive40i", False),   # the trim names all-wheel drive: the catalog's RWD is vetoed
        ("", "SR5", "2021 Toyota Tacoma SR5", True),              # blank drive, nothing against: the catalog fills it
        ("FWD", "Sport RWD", "2021 Car Sport RWD", True),         # a dealer FWD is corrected when the trim agrees with the catalog
        ("FWD", "LE", "2021 Car LE", False),                      # a dealer FWD is never replaced on the catalog alone
    ],
)
def test_pg20_catalog_tiebreak_reads_trim_and_title_from_the_row(pg_db, stored, trim, title, expect):
    from backend.enrichment import vpic_facts

    pg_db.add_cars([{"vin": "TIEBREAK000000001", "drivetrain": stored, "trim": trim, "title": title}])
    with pg_db.connect() as conn:
        car_id = conn.execute("SELECT id FROM cars").fetchone()[0]
    conn = pg_db.get_conn()
    try:
        cur = conn.cursor()
        row = {"id": car_id, "drivetrain": stored, "spec_source_json": None}
        assert vpic_facts._catalog_tiebreak_allowed(cur, row, None, "RWD") is expect
        assert vpic_facts._catalog_tiebreak_allowed(cur, dict(row, id=car_id + 1000), None, "RWD") is (stored in ("", "2WD"))  # no such row: no trim evidence, a blank or 2WD drive is filled
    finally:
        conn.close()


# ---------------------------------------------------------------------------------------------------------------
# PG-21: dealer admin export: the wider SELECT list, scoped and unscoped, ordered, capped
# ---------------------------------------------------------------------------------------------------------------


def test_pg21_inventory_export_selects_every_column_and_scopes_by_dealer(pg_db):
    from backend.dealer.admin import inventory_queries as iq

    pg_db.add_cars([
        {"vin": "EXPORT00000000001", "dealer_id": "b-dealer", "make": "Kia", "model": "Soul", "year": 2022,
         "gallery": '["a.jpg"]', "exterior_color": "Red", "interior_color": "Black", "description": "One owner",
         "packages": "Tech"},
        {"vin": "EXPORT00000000002", "dealer_id": "a-dealer", "make": "Mazda", "model": "CX-5", "year": 2021},
        {"vin": "EXPORT00000000003", "dealer_id": "a-dealer", "make": "Audi", "model": "A4", "year": 2020},
        {"vin": "EXPORT00000000004", "dealer_id": "a-dealer", "make": "Audi", "model": "A3", "listing_active": 0},
    ])

    rows = iq.export_inventory_rows({"role": "admin"})
    assert [r["vin"][-1] for r in rows] == ["3", "2", "1"]  # dealer_id, make, model order; the delisted row is out
    first = rows[2]
    assert (first["gallery"], first["exterior_color"], first["interior_color"], first["description"], first["packages"]) == (
        '["a.jpg"]', "Red", "Black", "One owner", "Tech")
    assert {"id", "dealer_url", "source_url", "data_quality_score", "last_price_change_at"} <= set(first)

    assert [r["vin"][-1] for r in iq.export_inventory_rows({"role": "dealer_staff", "dealer_id": "a-dealer"})] == ["3", "2"]
    assert len(iq.export_inventory_rows({"role": "admin"}, limit=2)) == 2
    assert len(iq.export_inventory_rows({"role": "admin"}, limit=0)) == 1  # a limit below 1 is raised to 1


def test_pg21_a_profile_without_a_dealer_scope_reads_no_rows_and_an_unfiltered_list_reads_all(pg_db):
    # ``_scope_sql`` answers a never-true predicate for an unlinked staff profile and the list query uses an
    # always-true one when nothing filters; both have to be boolean expressions for Postgres.
    from backend.dealer.admin import inventory_queries as iq

    pg_db.add_cars([
        {"vin": "SCOPE00000000001", "dealer_id": "a-dealer", "dealership_registry_id": 5},
        {"vin": "SCOPE00000000002", "dealer_id": "b-dealer", "listing_active": 0},
    ])
    unlinked = {"role": "dealer_staff", "dealer_id": "", "dealership_registry_id": None}

    assert iq.export_inventory_rows(unlinked) == []
    assert iq.list_inventory_rows(unlinked) == ([], 0)
    assert iq.list_inventory_rows(unlinked, active_only=False) == ([], 0)
    summary = iq.dashboard_summary(unlinked)
    assert (summary["active_units"], summary["inactive_units"], summary["stale_price_units"]) == (0, 0, 0)
    with pg_db.connect() as conn:
        car_id = conn.execute("SELECT id FROM cars WHERE vin = 'SCOPE00000000001'").fetchone()[0]
    assert iq.car_visible_to_profile(unlinked, car_id) is False
    assert iq.car_visible_to_profile({"role": "dealer_staff", "dealership_registry_id": 5}, car_id) is True
    assert iq.car_visible_to_profile({"role": "dealer_staff", "dealership_registry_id": 6}, car_id) is False

    rows, total = iq.list_inventory_rows({"role": "admin"}, active_only=False)  # no scope, no filter at all
    assert total == 2 and len(rows) == 2
    rows, total = iq.list_inventory_rows({"role": "admin"}, q="SCOPE", active_only=False)
    assert total == 2
    admin = iq.dashboard_summary({"role": "admin"})
    assert (admin["active_units"], admin["inactive_units"]) == (1, 1)


# ---------------------------------------------------------------------------------------------------------------
# PG-22: phone send window: cost sums with an outcome filter, the half-open window and IS NULL filters
# ---------------------------------------------------------------------------------------------------------------


def test_pg22_send_window_cost_sums_respect_outcomes_window_and_null_filters(pg_db):
    from datetime import datetime, timedelta, timezone
    from decimal import Decimal

    from backend.db.repositories import auth_phone_repo as repo

    t0 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)

    def send(outcome, est, lookup, at, **kw):
        base = dict(phone_hash="a1" * 32, ip_hash="c3" * 32, ip_prefix_hash="d4" * 32, country="US", purpose="login",
                    pool="new", has_device_cookie=True, device_hash="e5" * 32)
        base.update(kw)
        repo.record_send(repo.SendRow(est_cost_cents=est, lookup_cost_cents=lookup, outcome=outcome, **base), now=at)

    send("sent", 6, 1, t0)
    send("sent", 6, 1, t0 + timedelta(minutes=10), device_hash=None, has_device_cookie=False)
    send("blocked_voip", 0, Decimal("0.5"), t0 + timedelta(minutes=20))
    send("unavailable", 0, 0, t0 + timedelta(minutes=30))

    with pg_db.connect() as conn:
        window = repo.SendWindow(conn)
        since = t0 - timedelta(minutes=1)
        assert window.cost_cents(since=since) == Decimal("14.5")  # every row, refusals with a lookup cost included
        assert window.cost_cents(since=since, outcomes=("sent",)) == Decimal("14")
        assert window.cost_cents(since=since, exclude_outcomes=("sent",)) == Decimal("0.5")
        assert window.cost_cents(since=since, outcomes=("sent", "blocked_voip"), exclude_outcomes=("blocked_voip",)) == Decimal("14")
        assert window.cost_cents(since=since, device_hash=None) == Decimal("7")  # None means "no device", not "any"
        assert window.cost_cents(since=since, device_hash="e5" * 32) == Decimal("7.5")
        # [since, until) is half open: a row exactly at ``until`` is outside, one exactly at ``since`` inside
        assert window.cost_cents(since=t0, until=t0 + timedelta(minutes=10)) == Decimal("7")
        assert window.cost_cents(since=t0 + timedelta(minutes=10), until=t0 + timedelta(minutes=20)) == Decimal("7")
        assert window.cost_cents(since=t0 + timedelta(hours=1)) == Decimal("0")  # an empty window sums to zero
        assert window.count(since=since, exclude_outcomes=repo.LIMIT_FREE_OUTCOMES, device_hash=None) == 1
        with pytest.raises(ValueError, match="unknown send filter"):
            window.cost_cents(since=since, bogus="x")


@pytest.fixture(autouse=True)
def _clean_process_caches():
    """The memos these tests fill belong to one test's database; clear them around each test."""
    from backend.enrichment import package_registry
    from backend.vehicle_facts import extended_specs

    package_registry.clear_lookup_cache()
    extended_specs.clear_cache()
    yield
    package_registry.clear_lookup_cache()
    extended_specs.clear_cache()
