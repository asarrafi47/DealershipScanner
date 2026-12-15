"""Regression tests for the C_enrich audit bundle (enrichment, reference caches, importers).

Every test here fails on the code as audited and passes after the fix. No network, no
real database: SQLite files under ``tmp_path`` stand in for the reference tables.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import types
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

# --------------------------------------------------------------------------- helpers


def _sqlite_factory(path: Path, fail_first: int = 0, error: Exception | None = None):
    """A ``get_conn``-style factory: raises *error* on its first *fail_first* calls, then
    opens a fresh connection to the SQLite file *path* (callers close each connection).
    ``factory.calls`` counts how often it was asked."""

    def factory(*_a: Any, **_k: Any):
        factory.calls += 1
        if factory.calls <= fail_first:
            raise error or sqlite3.OperationalError("connection lost")
        return sqlite3.connect(str(path))

    factory.calls = 0  # type: ignore[attr-defined]
    return factory


def _make_db(path: Path, script: str) -> Path:
    c = sqlite3.connect(str(path))
    try:
        c.executescript(script)
        c.commit()
    finally:
        c.close()
    return path


# ================================================================== ENR-02 / CONC-02
# knowledge_engine._VPIC_MEMO: a VIN with no decode yet (or a failed read) must not
# stay empty for the life of the process.

VPIC_VIN = "1HGCM82633A004352"
_DECODE = json.dumps({"Results": [{"DriveType": "AWD/All-Wheel Drive", "FuelTypePrimary": "Gasoline",
                                   "EngineCylinders": "6"}]})


@pytest.fixture
def vpic_db(tmp_path, monkeypatch):
    from backend.enrichment import knowledge_engine as ke

    path = _make_db(tmp_path / "vpic.db", "CREATE TABLE nhtsa_vpic_cache (vin TEXT PRIMARY KEY, response_json TEXT);")
    factory = _sqlite_factory(path)
    monkeypatch.setattr(ke, "_conn", factory)
    # No negative caching: the decode is seen the moment it lands (raising=False so the
    # test fails on the assertions, not on a missing attribute, against the old code).
    monkeypatch.setattr(ke, "_VPIC_MISS_TTL_S", 0.0, raising=False)
    ke.clear_vpic_lookup_cache()
    yield ke, path, factory
    ke.clear_vpic_lookup_cache()


def _store_decode(path: Path, vin: str = VPIC_VIN, payload: str = _DECODE) -> None:
    c = sqlite3.connect(str(path))
    try:
        c.execute("INSERT INTO nhtsa_vpic_cache VALUES (?, ?)", (vin, payload))
        c.commit()
    finally:
        c.close()


def test_vpic_lookup_sees_a_decode_that_lands_after_an_empty_lookup(vpic_db):
    ke, path, _ = vpic_db
    assert ke.lookup_vpic_from_cache(VPIC_VIN)["drivetrain"] is None
    _store_decode(path)
    got = ke.lookup_vpic_from_cache(VPIC_VIN)
    assert got["drivetrain"] == "AWD" and got["cylinders"] == 6


def test_vpic_prime_sees_a_decode_that_lands_after_an_empty_prime(vpic_db):
    ke, path, _ = vpic_db
    ke.prime_vpic_cache([VPIC_VIN])
    assert ke.lookup_vpic_from_cache(VPIC_VIN)["drivetrain"] is None
    _store_decode(path)
    ke.prime_vpic_cache([VPIC_VIN])
    assert ke.lookup_vpic_from_cache(VPIC_VIN)["drivetrain"] == "AWD"


def test_vpic_failed_read_is_not_pinned(tmp_path, monkeypatch):
    from backend.enrichment import knowledge_engine as ke

    path = _make_db(tmp_path / "vpic.db", "CREATE TABLE nhtsa_vpic_cache (vin TEXT PRIMARY KEY, response_json TEXT);")
    _store_decode(path)
    factory = _sqlite_factory(path, fail_first=1)
    monkeypatch.setattr(ke, "_conn", factory)
    monkeypatch.setattr(ke, "_VPIC_MISS_TTL_S", 0.0, raising=False)
    ke.clear_vpic_lookup_cache()
    try:
        assert ke.lookup_vpic_from_cache(VPIC_VIN)["drivetrain"] is None  # the read failed
        assert ke.lookup_vpic_from_cache(VPIC_VIN)["drivetrain"] == "AWD"  # and was not remembered
    finally:
        ke.clear_vpic_lookup_cache()


def test_vpic_real_decode_is_memoized_and_a_recent_miss_is_not_requeried(vpic_db, monkeypatch):
    ke, path, factory = vpic_db
    _store_decode(path)
    assert ke.lookup_vpic_from_cache(VPIC_VIN)["drivetrain"] == "AWD"
    calls = factory.calls
    assert ke.lookup_vpic_from_cache(VPIC_VIN)["drivetrain"] == "AWD"
    assert factory.calls == calls  # a real decode never changes: served from memory

    # a VIN with no decode: asked once, then believed for the TTL, then asked again
    clock = {"t": 1000.0}
    monkeypatch.setattr(ke.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(ke, "_VPIC_MISS_TTL_S", 60.0, raising=False)
    other = "2HGCM82633A004353"
    ke.lookup_vpic_from_cache(other)
    calls = factory.calls
    ke.lookup_vpic_from_cache(other)
    assert factory.calls == calls
    _store_decode(path, other)
    assert ke.lookup_vpic_from_cache(other)["drivetrain"] is None  # still inside the TTL
    clock["t"] += 61
    assert ke.lookup_vpic_from_cache(other)["drivetrain"] == "AWD"


def test_vpic_memo_is_bounded(vpic_db, monkeypatch):
    ke, path, _ = vpic_db
    monkeypatch.setattr(ke, "_VPIC_MAX_ENTRIES", 2, raising=False)
    for n in range(5):
        vin = f"1HGCM82633A00435{n}"
        _store_decode(path, vin)
        ke.lookup_vpic_from_cache(vin)
    assert len(ke._VPIC_MEMO) <= 2


# ================================================================== ENR-04 / CONC-03
# Reference-data lru_caches must not memoize a swallowed database failure.

_EPA_SCHEMA = """
CREATE TABLE epa_master (id INTEGER PRIMARY KEY, year INT, make TEXT, model TEXT, trim TEXT,
    cylinders INT, drive TEXT, trany TEXT, displacement REAL, city08 REAL, highway08 REAL,
    city_e REAL, highway_e REAL, atv_type TEXT, fuel_type TEXT, body_style TEXT, engine_description TEXT);
INSERT INTO epa_master (id, year, make, model, trim, cylinders, drive, trany, displacement, city08, highway08,
    atv_type, fuel_type)
VALUES (7, 2024, 'Zzmake', 'Zzmodel', 'Base', 4, 'Front-Wheel Drive', 'Automatic (S8)', 2.0, 28, 36, '', 'Regular Gasoline');
"""


@pytest.fixture
def epa_db(tmp_path):
    from backend.enrichment import knowledge_engine as ke

    path = _make_db(tmp_path / "epa.db", _EPA_SCHEMA)
    ke.clear_epa_aggregate_lookup_cache()
    ke.clear_epa_trim_lookup_cache()
    ke._lookup_epa_master_by_id_cached.cache_clear()
    ke._epa_master_ymm.cache_clear()
    ke.catalog_model_is_trimless.cache_clear()
    yield ke, path
    ke.clear_epa_aggregate_lookup_cache()
    ke.clear_epa_trim_lookup_cache()
    ke._lookup_epa_master_by_id_cached.cache_clear()
    ke._epa_master_ymm.cache_clear()
    ke.catalog_model_is_trimless.cache_clear()


def test_epa_aggregate_failed_read_is_not_cached(epa_db, monkeypatch):
    ke, path = epa_db
    factory = _sqlite_factory(path, fail_first=2)  # the primary query AND its fallback fail
    monkeypatch.setattr(ke, "_conn", factory)
    first = ke.lookup_epa_aggregate(2024, "Zzmake", "Zzmodel")
    assert first["cylinders"] is None
    second = ke.lookup_epa_aggregate(2024, "Zzmake", "Zzmodel")
    assert second["cylinders"] == 4 and second["city08"] == 28.0


def test_epa_aggregate_partial_fallback_answer_is_not_cached(epa_db, monkeypatch):
    ke, path = epa_db
    factory = _sqlite_factory(path, fail_first=1)  # only the primary query fails
    monkeypatch.setattr(ke, "_conn", factory)
    partial = ke.lookup_epa_aggregate(2024, "Zzmake", "Zzmodel")
    assert partial["cylinders"] == 4 and partial["city08"] is None  # reduced fallback query
    full = ke.lookup_epa_aggregate(2024, "Zzmake", "Zzmodel")
    assert full["city08"] == 28.0 and full["displacement"] == 2.0


def test_epa_aggregate_successful_read_is_still_cached(epa_db, monkeypatch):
    ke, path = epa_db
    factory = _sqlite_factory(path)
    monkeypatch.setattr(ke, "_conn", factory)
    ke.lookup_epa_aggregate(2024, "Zzmake", "Zzmodel")
    calls = factory.calls
    ke.lookup_epa_aggregate(2024, "Zzmake", "Zzmodel")
    assert factory.calls == calls


def test_epa_by_trim_failed_read_is_not_cached(epa_db, monkeypatch):
    ke, path = epa_db
    monkeypatch.setattr(ke, "_conn", _sqlite_factory(path, fail_first=1))
    assert ke.lookup_epa_by_trim(2024, "Zzmake", "Zzmodel", "Base").get("cylinders") is None
    assert ke.lookup_epa_by_trim(2024, "Zzmake", "Zzmodel", "Base")["cylinders"] == 4


def test_epa_master_by_id_failed_read_is_not_cached(epa_db, monkeypatch):
    ke, path = epa_db
    monkeypatch.setattr(ke, "_conn", _sqlite_factory(path, fail_first=1))
    assert ke.lookup_epa_master_by_id(7) == {}
    assert ke.lookup_epa_master_by_id(7)["cylinders"] == 4


def test_catalog_model_is_trimless_failed_read_is_not_cached(epa_db, monkeypatch):
    ke, path = epa_db
    c = sqlite3.connect(str(path))
    c.execute("UPDATE epa_master SET trim = 'Zzmodel' WHERE id = 7")
    c.commit()
    c.close()
    monkeypatch.setattr(ke, "_conn", _sqlite_factory(path, fail_first=1))
    assert ke.catalog_model_is_trimless(2024, "Zzmake", "Zzmodel") is False  # unreadable: "can't tell"
    assert ke.catalog_model_is_trimless(2024, "Zzmake", "Zzmodel") is True
    assert ke.catalog_model_is_trimless("not a year", "Zzmake", "Zzmodel") is False


_CATALOG_SCHEMA = """
CREATE TABLE catalog_trims (id INTEGER PRIMARY KEY, year INT, make TEXT, model TEXT, trim TEXT);
CREATE TABLE catalog_packages (vehicle_id INT, package_name TEXT, package_msrp REAL, is_required INT, sort_order INT);
CREATE TABLE catalog_options (vehicle_id INT, option_name TEXT, option_msrp REAL, category TEXT);
INSERT INTO catalog_trims VALUES (5, 2024, 'Zzmake', 'Zzmodel', 'Sport');
INSERT INTO catalog_packages VALUES (5, 'Sport Pkg', 1200, 0, 1);
"""


def test_catalog_lookup_failed_reads_are_not_cached(tmp_path, monkeypatch):
    from backend.enrichment import catalog_lookup as cl

    path = _make_db(tmp_path / "cat.db", _CATALOG_SCHEMA)
    cl.clear_catalog_lookup_cache()
    try:
        monkeypatch.setattr(cl, "_conn", _sqlite_factory(path, fail_first=1))
        assert cl.lookup_catalog_options_and_packages(2024, "Zzmake", "Zzmodel", "Sport") == {}
        got = cl.lookup_catalog_options_and_packages(2024, "Zzmake", "Zzmodel", "Sport")
        assert [p["name"] for p in got["packages"]] == ["Sport Pkg"]

        cl.clear_catalog_lookup_cache()
        # the vehicle id resolves, then the packages read fails once
        calls = {"n": 0}
        real = _sqlite_factory(path)

        def flaky():
            calls["n"] += 1
            if calls["n"] == 2:
                raise sqlite3.OperationalError("lost")
            return real()

        monkeypatch.setattr(cl, "_conn", flaky)
        assert cl.lookup_catalog_options_and_packages(2024, "Zzmake", "Zzmodel", "Sport") == {}
        assert cl.lookup_catalog_options_and_packages(2024, "Zzmake", "Zzmodel", "Sport")["packages"]
    finally:
        cl.clear_catalog_lookup_cache()


_EXTENDED_SCHEMA = """
CREATE TABLE epa_extended_specs (epa_master_id INT, year INT, make TEXT, model TEXT, trim TEXT,
    horsepower INT, torque_lb_ft INT, torque_nm INT, curb_weight_lb INT, curb_weight_kg INT,
    zero_to_60_sec REAL, fuel_tank_gal REAL, ev_range_miles INT, battery_kwh REAL, tow_capacity_lb INT,
    specs_json TEXT);
INSERT INTO epa_extended_specs (epa_master_id, year, make, model, trim, horsepower) VALUES
    (7, 2024, 'Zzmake', 'Zzmodel', 'A', 300), (8, 2024, 'Zzmake', 'Zzmodel', 'B', 300),
    (9, 2024, 'Zzmake', 'Zzmodel', 'C', 300), (10, 2024, 'Zzmake', 'Zzmodel', 'D', 300);
"""


def test_extended_specs_failed_reads_are_not_cached(tmp_path, monkeypatch):
    from backend.vehicle_facts import extended_specs as xs

    path = _make_db(tmp_path / "ext.db", _EXTENDED_SCHEMA)
    xs.clear_cache()
    try:
        # row_by_master_id / row_by_ymmt
        monkeypatch.setattr(xs, "_get_conn", _sqlite_factory(path, fail_first=1))
        assert xs.row_by_master_id(7) is None
        assert xs.row_by_master_id(7)["horsepower"] == 300
        monkeypatch.setattr(xs, "_get_conn", _sqlite_factory(path, fail_first=1))
        assert xs.row_by_ymmt(2024, "Zzmake", "Zzmodel", "A") is None
        assert xs.row_by_ymmt(2024, "Zzmake", "Zzmodel", "A")["trim"] == "A"
        # the three readers with a documented "cannot read" answer
        monkeypatch.setattr(xs, "_get_conn", _sqlite_factory(path, fail_first=1))
        assert xs.family_trim_count(2024, "Zzmake", "Zzmodel") is None
        assert xs.family_trim_count(2024, "Zzmake", "Zzmodel") == 4
        monkeypatch.setattr(xs, "_get_conn", _sqlite_factory(path, fail_first=1))
        assert xs.hp_family_suspicious(2024, "Zzmake", "Zzmodel") is False
        assert xs.hp_family_suspicious(2024, "Zzmake", "Zzmodel") is True
        monkeypatch.setattr(xs, "_get_conn", _sqlite_factory(path, fail_first=1))
        assert xs.fields_shared_across_trims(2024, "Zzmake", "Zzmodel", ("horsepower",)) is None
        assert xs.fields_shared_across_trims(2024, "Zzmake", "Zzmodel", ("horsepower",)) == frozenset({"horsepower"})
        # and a good read is still cached, with the old cache_clear handle intact
        assert callable(xs.family_trim_count.cache_clear)
    finally:
        xs.clear_cache()


def test_generation_rows_failed_read_is_not_cached(tmp_path, monkeypatch):
    from backend.catalog import generations as gen

    path = _make_db(
        tmp_path / "gen.db",
        "CREATE TABLE model_generations (make TEXT, model TEXT, generation TEXT, year_start INT, year_end INT, notes TEXT);"
        "INSERT INTO model_generations VALUES ('zzmake', 'Zzmodel', 'G2', 2020, NULL, 'n');",
    )
    gen.clear_generation_cache()
    try:
        monkeypatch.setattr(gen, "get_conn", _sqlite_factory(path, fail_first=1))
        assert gen.generation_for("Zzmake", "Zzmodel", 2024) is None
        assert gen.generation_for("Zzmake", "Zzmodel", 2024)["generation"] == "G2"
    finally:
        gen.clear_generation_cache()


def test_trim_ladder_evidence_failed_reads_are_not_cached(tmp_path, monkeypatch):
    from backend.db import inventory_db
    from backend.enrichment import trim_ladder as tl

    path = _make_db(
        tmp_path / "inv.db",
        "CREATE TABLE cars (vin TEXT, year INT, make TEXT, model TEXT, trim TEXT, listing_active INT);"
        "INSERT INTO cars VALUES ('V1', 2023, 'Ram', '1500', 'Limited', 1);",
    )
    state = {"calls": 0}

    @contextmanager
    def flaky_db_conn(*_a: Any, **_k: Any):
        state["calls"] += 1
        if state["calls"] == 1:
            raise sqlite3.OperationalError("connection lost")
        conn = sqlite3.connect(str(path))
        try:
            yield conn
        finally:
            conn.close()

    tl._active_make_spellings.cache_clear()
    tl._active_trims_by_make_year.cache_clear()
    monkeypatch.setattr(inventory_db, "db_conn", flaky_db_conn)
    try:
        assert tl._inventory_rung_evidence("Ram", "1500", 2023) == ()  # unreadable: no evidence
        assert tl._inventory_rung_evidence("Ram", "1500", 2023) == (("Limited", 1),)
    finally:
        tl._active_make_spellings.cache_clear()
        tl._active_trims_by_make_year.cache_clear()


# ===================================================================== ENR-05 / ENR-08
# package_registry: write-invalidated lookups, and counters that survive a replay.

_PKG_SCHEMA = """
CREATE TABLE package_observations (id INTEGER PRIMARY KEY, vin TEXT, year INT, make TEXT, model TEXT,
    trim TEXT, kind TEXT NOT NULL, code TEXT, raw_name TEXT, name_norm TEXT NOT NULL, price REAL,
    category TEXT, source TEXT NOT NULL, seen_at TEXT NOT NULL, UNIQUE (vin, kind, name_norm, source));
CREATE TABLE package_values (id INTEGER PRIMARY KEY, year INT, make TEXT NOT NULL, model TEXT NOT NULL,
    trim TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL, match_key TEXT NOT NULL, name_display TEXT NOT NULL,
    name_norm TEXT NOT NULL, code TEXT, msrp REAL, msrp_source TEXT, msrp_authority INT NOT NULL DEFAULT 0,
    category TEXT, observation_count INT NOT NULL DEFAULT 0, sticker_count INT NOT NULL DEFAULT 0,
    confidence REAL NOT NULL DEFAULT 0, first_seen_at TEXT, last_seen_at TEXT,
    UNIQUE (year, make, model, trim, kind, match_key));
"""

CAR = {"vin": "5YJ3E1EA7KF000001", "year": 2022, "make": "Zzmake", "model": "Zzmodel", "trim": "SE"}


class _GreatestShim:
    """SQLite has MAX(a, b) where Postgres has GREATEST(a, b)."""

    def __init__(self, cur: sqlite3.Cursor) -> None:
        self._c = cur

    def execute(self, sql: str, params: Any = ()):
        self._c.execute(sql.replace("GREATEST(", "MAX("), params)
        return self

    def __getattr__(self, name: str) -> Any:
        return getattr(self._c, name)


class _ShimConn:
    def __init__(self, raw: sqlite3.Connection) -> None:
        self._raw = raw

    def cursor(self) -> _GreatestShim:
        return _GreatestShim(self._raw.cursor())

    def commit(self) -> None:
        self._raw.commit()

    def close(self) -> None:
        self._raw.close()


@pytest.fixture
def pkg_db(tmp_path, monkeypatch):
    from backend.enrichment import package_registry as pr

    path = _make_db(tmp_path / "pkg.db", _PKG_SCHEMA)
    monkeypatch.setattr(pr, "_conn", lambda: _ShimConn(sqlite3.connect(str(path))))
    pr.clear_lookup_cache()
    yield pr, path
    pr.clear_lookup_cache()


def _pkg_counts(path: Path) -> tuple:
    c = sqlite3.connect(str(path))
    try:
        return c.execute("SELECT observation_count, sticker_count, msrp FROM package_values").fetchone()
    finally:
        c.close()


_STICKER = [{"kind": "package", "name": "Convenience Package", "price": 1250}]


def test_a_cached_price_miss_does_not_hide_a_later_sticker_write(pkg_db):
    pr, _ = pkg_db
    assert pr.price_for_package("Zzmake", "Zzmodel", 2022, "SE", "Convenience Package")["price"] is None
    assert pr.lookup_package_values(2022, "Zzmake", "Zzmodel", "SE")["packages"] == []
    assert pr.record_package_observations(CAR, "oem_sticker", _STICKER) == 1
    got = pr.price_for_package("Zzmake", "Zzmodel", 2022, "SE", "Convenience Package")
    assert got["price"] == 1250 and got["from_sticker"] is True
    assert [p["name"] for p in pr.lookup_package_values(2022, "Zzmake", "Zzmodel", "SE")["packages"]] == [
        "Convenience Package"
    ]


def test_package_lookup_memo_expires_so_other_processes_writes_are_seen(pkg_db, monkeypatch):
    pr, path = pkg_db
    clock = {"t": 5000.0}
    monkeypatch.setattr(pr.time, "monotonic", lambda: clock["t"])
    assert pr.price_for_package("Zzmake", "Zzmodel", 2022, "SE", "Convenience Package")["price"] is None
    # another process (scanner post-scan) writes the row
    c = sqlite3.connect(str(path))
    c.execute(
        "INSERT INTO package_values (year, make, model, trim, kind, match_key, name_display, name_norm, msrp,"
        " msrp_source, msrp_authority, observation_count, sticker_count, confidence) VALUES"
        " (2022, 'Zzmake', 'Zzmodel', 'SE', 'package', 'convenience', 'Convenience Package', 'convenience',"
        " 900, 'oem_sticker', 3, 1, 1, 0.95)"
    )
    c.commit()
    c.close()
    assert pr.price_for_package("Zzmake", "Zzmodel", 2022, "SE", "Convenience Package")["price"] is None
    clock["t"] += pr._LOOKUP_TTL_S + 1
    assert pr.price_for_package("Zzmake", "Zzmodel", 2022, "SE", "Convenience Package")["price"] == 900


def test_a_failed_package_lookup_is_not_cached(pkg_db, monkeypatch):
    pr, path = pkg_db
    pr.record_package_observations(CAR, "oem_sticker", _STICKER)
    pr.clear_lookup_cache()
    real = pr._conn
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] <= 2:
            raise sqlite3.OperationalError("lost")
        return real()

    monkeypatch.setattr(pr, "_conn", flaky)
    assert pr.price_for_package("Zzmake", "Zzmodel", 2022, "SE", "Convenience Package")["price"] is None
    assert pr.lookup_package_values(2022, "Zzmake", "Zzmodel", "SE")["packages"] == []
    assert pr.price_for_package("Zzmake", "Zzmodel", 2022, "SE", "Convenience Package")["price"] == 1250
    assert pr.lookup_package_values(2022, "Zzmake", "Zzmodel", "SE")["packages"]


def test_record_package_observations_is_idempotent_for_the_counters(pkg_db):
    pr, path = pkg_db
    assert pr.record_package_observations(CAR, "oem_sticker", _STICKER) == 1
    assert pr.record_package_observations(CAR, "oem_sticker", _STICKER) == 0  # a replay
    assert pr.record_package_observations(CAR, "oem_sticker", _STICKER) == 0
    assert _pkg_counts(path) == (1, 1, 1250.0)
    c = sqlite3.connect(str(path))
    assert c.execute("SELECT COUNT(*) FROM package_observations").fetchone()[0] == 1
    c.close()


def test_a_second_car_still_counts_and_a_replay_still_refreshes_the_price(pkg_db):
    pr, path = pkg_db
    pr.record_package_observations(CAR, "oem_sticker", _STICKER)
    other = dict(CAR, vin="5YJ3E1EA7KF000002")
    assert pr.record_package_observations(other, "oem_sticker", _STICKER) == 1
    assert _pkg_counts(path)[:2] == (2, 2)
    # same car re-analysed with a corrected price: counters stay, msrp follows the authority rule
    changed = [{"kind": "package", "name": "Convenience Package", "price": 1300}]
    assert pr.record_package_observations(CAR, "oem_sticker", changed) == 0
    assert _pkg_counts(path) == (2, 2, 1300.0)
    c = sqlite3.connect(str(path))
    assert c.execute("SELECT price FROM package_observations WHERE vin = ?", (CAR["vin"],)).fetchone()[0] == 1300
    c.close()


def test_a_dealer_listing_sighting_does_not_count_as_a_sticker(pkg_db):
    pr, path = pkg_db
    items = [{"kind": "package", "name": "Convenience Package"}]
    pr.record_package_observations(CAR, "dealer_listing", items)
    pr.record_package_observations(CAR, "dealer_listing", items)
    assert _pkg_counts(path)[:2] == (1, 0)


# ============================================================================ ENR-06


def test_a_rejected_engine_family_row_loses_its_transmission_and_gears():
    from backend.enrichment.verified_specs import plausibility as pl

    car = {"engine_description": "4.4L V8 Twin Turbo"}
    epa = {"displacement": 3.0, "cylinders": 6, "city08": 22.0, "fuel_type": "Premium",
           "transmission": "Automatic (S8)", "gears": 8, "drivetrain": "RWD", "body_style": "SUV"}
    kept, reason = pl.drop_fuzzy_engine_family_mismatch(car, dict(epa), linked_exact=False)
    assert reason
    for key in ("displacement", "cylinders", "city08", "fuel_type", "transmission", "gears"):
        assert key not in kept, key
    # the model-level values the engine family does not change are still lent
    assert kept == {"drivetrain": "RWD", "body_style": "SUV"}
    # an exact catalog link is never second-guessed here
    assert pl.drop_fuzzy_engine_family_mismatch(car, dict(epa), linked_exact=True) == (epa, None)


# ============================================================================ ENR-07


def _enricher():
    from backend.enrichment import service

    e = service.InventoryEnricher.__new__(service.InventoryEnricher)
    e._catalog_lock = threading.Lock()
    e._db_write_lock = threading.Lock()
    e._write_buffer = []
    e._prefetch_cache = None
    return e


@pytest.mark.parametrize("answer,expected", [("2.0L", 2.0), ("2.0 L", 2.0), (" 3.5 liters", 3.5), (1.6, 1.6),
                                              ("Electric", "Electric"), ("n/a", None), ("0L", None)])
def test_haiku_engine_displacement_is_parsed_not_passed_through(monkeypatch, answer, expected):
    from backend.enrichment import service

    class _Res:
        text = json.dumps({"engine_l": answer, "cylinders": 4})

        def require_complete(self):
            return self

    monkeypatch.setenv("ANTHROPIC_API_KEY", "k")
    monkeypatch.setattr(service, "_load_haiku_cache", lambda key: None)
    saved: list[dict] = []
    monkeypatch.setattr(service, "_save_haiku_cache", lambda *a: saved.append(a[-1]))
    monkeypatch.setattr("backend.llm.client.complete", lambda *a, **k: _Res())
    specs = service._ask_haiku_specs("Toyota", "Camry", 2025, "LE")
    assert specs["engine_l"] == expected
    assert saved and saved[0]["engine_l"] == expected


def test_apply_catalog_best_never_writes_a_placeholder_displacement():
    e = _enricher()
    row = {"id": 1, "year": 2025, "make": "Toyota", "model": "Camry", "trim": "LE", "transmission": "x",
           "drivetrain": "FWD", "cylinders": 4, "engine_l": None, "mpg_city": 28, "mpg_highway": 39}

    def ask(best):
        e.catalog = types.SimpleNamespace(lookup_car=lambda *a, **k: {"ok": True, "best": best})
        return e.apply_catalog_best(dict(row))

    out, heal = ask({"engine_l": "abc"})
    assert "engine_l" not in out and not heal
    out, heal = ask({"engine_l": "2.0L"})
    assert out["engine_l"] == 2.0 and heal == ["2.0L engine"]
    out, heal = ask({"engine_l": "Electric"})
    assert out["engine_l"] == "Electric"
    out, _ = ask({"engine_l": 0})
    assert "engine_l" not in out


# ============================================================================= DB-01


def test_haiku_cache_save_is_portable_sql(monkeypatch):
    from backend.db.inventory_pg import adapt_sql_for_postgres_execute
    from backend.enrichment import service

    sent: list[str] = []

    class _Rec:
        def execute(self, sql, params=()):
            sent.append(sql)
            return self

        def commit(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(service, "get_conn", _Rec)
    monkeypatch.setattr(service, "_ensure_haiku_cache_table", lambda conn: None)
    service._save_haiku_cache("k", "Toyota", "Camry", 2025, "LE", {"engine_l": 2.5})
    pg_sql = adapt_sql_for_postgres_execute(sent[-1])
    assert "INSERT OR REPLACE" not in pg_sql
    assert "ON CONFLICT (cache_key) DO UPDATE" in pg_sql
    assert pg_sql.count("%s") == 12


def test_haiku_cache_save_upserts_on_sqlite(tmp_path, monkeypatch):
    from backend.enrichment import service

    path = tmp_path / "haiku.db"
    monkeypatch.setattr(service, "get_conn", lambda: sqlite3.connect(str(path)))
    service._save_haiku_cache("k", "Toyota", "Camry", 2025, "LE", {"engine_l": 2.5, "cylinders": 4})
    service._save_haiku_cache("k", "Toyota", "Camry", 2025, "LE", {"engine_l": 3.0, "cylinders": 6})
    c = sqlite3.connect(str(path))
    assert c.execute("SELECT engine_l, cylinders FROM haiku_spec_cache").fetchall() == [("3.0", 6)]
    c.close()


def test_a_failed_haiku_cache_write_does_not_discard_the_answer(monkeypatch):
    from backend.enrichment import service

    class _Res:
        text = json.dumps({"engine_l": 2.5, "cylinders": 4})

        def require_complete(self):
            return self

    def boom(*a):
        raise RuntimeError('syntax error at or near "OR"')

    monkeypatch.setenv("ANTHROPIC_API_KEY", "k")
    monkeypatch.setattr(service, "_load_haiku_cache", lambda key: None)
    monkeypatch.setattr(service, "_save_haiku_cache", boom)
    monkeypatch.setattr("backend.llm.client.complete", lambda *a, **k: _Res())
    assert service._ask_haiku_specs("Toyota", "Camry", 2025, "LE")["engine_l"] == 2.5


# ============================================================================ CONC-04


class _FlakyPgConn:
    """A fake Postgres connection whose UPDATEs raise a real psycopg DeadlockDetected."""

    def __init__(self, store: dict) -> None:
        self.store = store
        self.pending: list[tuple] = []

    def execute(self, sql, params=()):
        if self.store["fail"] > 0:
            self.store["fail"] -= 1
            import psycopg

            raise psycopg.errors.DeadlockDetected("deadlock detected")
        self.pending.append(tuple(params))

    def commit(self):
        self.store["written"].extend(self.pending)
        self.pending = []

    def close(self):
        pass


@pytest.fixture
def flaky_pg(monkeypatch):
    pytest.importorskip("psycopg")
    from backend.enrichment import service
    from backend.db import incomplete_listings_db as ild

    store = {"fail": 0, "written": []}
    monkeypatch.setattr(service, "get_conn", lambda: _FlakyPgConn(store))
    monkeypatch.setattr(service.time, "sleep", lambda s: None)
    monkeypatch.setattr(ild, "sync_incomplete_listing_for_car_id", lambda cid: None)
    return service, store


def test_a_batch_that_fails_to_write_stays_in_the_buffer(flaky_pg):
    service, store = flaky_pg
    e = _enricher()
    store["fail"] = 99  # every attempt, including the retries, deadlocks
    for vid in range(1, service.BATCH_COMMIT_SIZE):
        e.save_enriched_data(vid, {"cylinders": 4})
    with pytest.raises(Exception, match="deadlock"):
        e.save_enriched_data(service.BATCH_COMMIT_SIZE, {"cylinders": 4})
    assert len(e._write_buffer) == service.BATCH_COMMIT_SIZE  # nothing was lost
    store["fail"] = 0
    e._flush_write_buffer()
    assert sorted(p[-1] for p in store["written"]) == list(range(1, service.BATCH_COMMIT_SIZE + 1))
    assert e._write_buffer == []


def test_a_deadlock_on_the_batch_write_is_retried(flaky_pg):
    service, store = flaky_pg
    e = _enricher()
    store["fail"] = 1  # the first UPDATE of the first attempt only
    for vid in range(1, service.BATCH_COMMIT_SIZE + 1):
        e.save_enriched_data(vid, {"cylinders": 4})
    assert len(store["written"]) == service.BATCH_COMMIT_SIZE
    assert e._write_buffer == []


def test_the_final_flush_failing_does_not_lose_the_run_stats(flaky_pg, monkeypatch):
    service, store = flaky_pg
    e = _enricher()
    monkeypatch.setattr(service, "ensure_enrichment_columns", lambda conn: None)
    monkeypatch.setattr(service, "fetch_enrichment_candidate_ids", lambda conn, **k: [1, 2])
    monkeypatch.setattr(service, "_fetch_vision_urls_for_ids", lambda conn, ids: {})

    class _NoPrefetch:
        def warm(self, *a):
            pass

        def shutdown(self):
            pass

    monkeypatch.setattr(service, "_PrefetchCache", _NoPrefetch)
    monkeypatch.setattr(e, "_enrich_one_job", lambda cid, vision_only: {"ok": True})
    e._write_buffer.append((1, {"cylinders": 4}))  # one unflushed update
    store["fail"] = 99
    stats = e.run_all(max_workers=1)
    assert stats["ok"] == 2 and stats["processed"] == 2
    assert e._write_buffer  # kept, not dropped


# ============================================================================ ENR-03


@pytest.fixture
def rated_dealer(sqlite_inventory):
    conn = sqlite_inventory.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS dealerships (
                id INTEGER PRIMARY KEY, name TEXT, city TEXT, state TEXT, latitude REAL, longitude REAL,
                website_url TEXT, dealer_website_url TEXT, is_active INTEGER NOT NULL DEFAULT 1,
                duplicate_of_id INTEGER, google_place_id TEXT)
            """
        )
        cur.execute("INSERT INTO dealerships (id, name, city, state, website_url, is_active) "
                    "VALUES (7, 'Bogus Motors', 'Las Vegas', 'NV', 'https://bogusmotors.com', 1)")
        cur.execute("INSERT INTO dealerships (id, name, city, state, website_url, is_active) "
                    "VALUES (8, 'Smoky Auto Group', 'Henderson', 'NV', 'https://smokyauto.com', 1)")
        conn.commit()
    finally:
        conn.close()
    return sqlite_inventory


def test_a_refresh_miss_keeps_the_stored_rating(rated_dealer, monkeypatch):
    from backend.db import comments_db
    from backend.enrichment import dealer_ratings as dr

    stale = "2020-01-01T00:00:00+00:00"
    comments_db.upsert_dealer_rating(7, place_id="ChIJabc", rating=4.6, review_count=812, fetched_at=stale)
    monkeypatch.setattr(dr, "fetch_rating_for_dealer", lambda dealer, **k: dr.FetchResult(error="no_result"))
    stats = dr.sync_dealer_ratings(limit=10, refresh_after_days=30, dry_run=False, delay_seconds=0,
                                   session=object(), api_key="x")
    row = comments_db.get_dealer_rating(7)
    assert row["google_rating"] == 4.6 and row["google_review_count"] == 812
    assert row["google_place_id"] == "ChIJabc"
    # the kept rating is re-stamped, so the dealer leaves the head of the refresh queue
    assert row["fetched_at"] > stale
    queue = comments_db.list_dealerships_needing_rating(limit=10, refresh_after_days=30)
    assert all(d["id"] != 7 for d in queue)
    assert stats.no_result >= 1
    # the never-rated dealer still gets its miss row, so it is not re-asked every run
    miss = comments_db.get_dealer_rating(8)
    assert miss is not None and miss["google_rating"] is None


# ============================================================================ ENR-01


@pytest.fixture
def heal_conn():
    from backend.enrichment import vpic_facts as vf  # noqa: F401

    c = sqlite3.connect(":memory:")
    c.executescript(
        "CREATE TABLE cars (id INTEGER PRIMARY KEY, drivetrain TEXT, trim TEXT, title TEXT, spec_source_json TEXT);"
    )
    return c


def _heal(conn, drivetrain, catalog_drive, *, trim="", title="", flat=None):
    from backend.enrichment import vpic_facts as vf
    from backend.utils.spec_provenance import merge_spec_source_json

    conn.execute("INSERT INTO cars (id, drivetrain, trim, title) VALUES (1, ?, ?, ?)", (drivetrain, trim, title))
    row = {"id": 1, "vin": "3TYLB5JNXRT022195", "drivetrain": drivetrain, "fuel_type": "Gasoline", "cylinders": 4,
           "spec_source_json": None, "catalog_drive": catalog_drive, "engine_description": "2.4L I4",
           "body_style": "Truck"}
    stats = {"decoded": 0, "drivetrain": 0, "fuel_type": 0, "cylinders": 0, "engine_description": 0,
             "body_style": 0, "examples": []}
    vf._heal_chunk(conn.cursor(), [row], {row["vin"]: flat} if flat else {}, stats, False,
                   lambda vin: {"fuel_type": "Gasoline", "cylinders": 4}, merge_spec_source_json)
    stored = conn.execute("SELECT drivetrain, spec_source_json FROM cars WHERE id = 1").fetchone()
    return stored[0], (json.loads(stored[1]) if stored[1] else {}), stats


def test_heal_does_not_overwrite_a_dealer_rwd_or_fwd_when_the_decode_is_silent(heal_conn):
    # dealer FWD, vPIC says nothing about the end, linked catalog row says RWD, trim text silent
    drive, prov, stats = _heal(heal_conn, "FWD", "Rear-Wheel Drive", trim="LE")
    assert drive == "FWD" and "drivetrain" not in prov
    assert stats["drivetrain"] == 0


def test_heal_fills_a_two_wheel_drive_from_the_catalog_with_honest_provenance(heal_conn):
    drive, prov, stats = _heal(heal_conn, "2WD", "Rear-Wheel Drive", trim="SR",
                               flat={"DriveType": "4x2/2-Wheel Drive"})
    assert drive == "RWD" and stats["drivetrain_catalog_tiebreak"] == 1
    assert prov["drivetrain"]["source"] == "epa_catalog_tiebreak"
    assert "DecodeVINValuesBatch" not in prov["drivetrain"]["detail"]


def test_heal_trim_badge_vetoes_the_catalog_tiebreak(heal_conn):
    # an all-wheel-drive trim badge outranks an RWD catalog row (D-PR4 veto)
    drive, prov, _ = _heal(heal_conn, "2WD", "Rear-Wheel Drive", trim="xDrive40i")
    assert drive == "2WD" and "drivetrain" not in prov
    c2 = sqlite3.connect(":memory:")
    c2.executescript("CREATE TABLE cars (id INTEGER PRIMARY KEY, drivetrain TEXT, trim TEXT, title TEXT, spec_source_json TEXT);")
    drive, _, _ = _heal(c2, "", "Rear-Wheel Drive", trim="", title="2024 Mercedes-Benz C300 4MATIC")
    assert drive == ""


def test_heal_replaces_a_dealer_end_only_when_the_trim_agrees_with_the_catalog(heal_conn):
    drive, prov, _ = _heal(heal_conn, "FWD", "Rear-Wheel Drive", trim="Limited RWD")
    assert drive == "RWD" and prov["drivetrain"]["source"] == "epa_catalog_tiebreak"


# ================================================================== MYPYRUFF-01


def test_brochure_injection_is_idempotent(tmp_path, monkeypatch):
    import csv

    from backend.scripts import import_brochures_to_dictionary as m

    path = tmp_path / "2024_Kia_Telluride_Complete_Options.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=m.DICT_COLUMNS)
        w.writeheader()
        w.writerow({"Year": "2024", "Make": "Kia", "Model": "Telluride", "Trim": "SX"})
    monkeypatch.setattr(m, "_csv_path", lambda *a: path)
    result = {"year": "2024", "make": "Kia", "model": "Telluride",
              "specs": {"screens": ['12.3" display'], "audio_brands": ["JBL"]}, "trim_specs": {}}

    def cells():
        with path.open(newline="", encoding="utf-8") as f:
            r = next(csv.DictReader(f))
        return r["Options"], r["optionDetails"]

    m.inject_brochure_data(result)
    first = cells()
    assert first == ('12.3" display | JBL audio', '[Brochure] 12.3" display | JBL audio')
    m.inject_brochure_data(result)
    m.inject_brochure_data(result)
    assert cells() == first


# ================================================================== MYPYRUFF-02


def _classify(monkeypatch, reply: list[dict]):
    from backend.vision import claude_vision as cv

    class _Res:
        text = json.dumps(reply)

        def require_complete(self):
            return self

    monkeypatch.setattr(cv, "_fetch_image_b64", lambda url, referer: "b64")
    monkeypatch.setattr("backend.llm.client.complete", lambda *a, **k: _Res())
    return cv._classify_batch([(2, "u2"), (5, "u5"), (9, "u9")], None, "key")


_ANSWERS = [("badge", False), ("exterior", True), ("interior", True)]


def _reply(ids):
    return [{"idx": i, "keep": keep, "category": cat, "quality": "good"} for i, (cat, keep) in zip(ids, _ANSWERS)]


def test_classifier_reply_in_original_gallery_indices(monkeypatch):
    got = _classify(monkeypatch, _reply([2, 5, 9]))
    assert got == [(2, "u2", False, "badge"), (5, "u5", True, "exterior"), (9, "u9", True, "interior")]


def test_classifier_reply_in_batch_positions_lands_on_the_right_images(monkeypatch):
    got = _classify(monkeypatch, _reply([0, 1, 2]))
    assert got == [(2, "u2", False, "badge"), (5, "u5", True, "exterior"), (9, "u9", True, "interior")]


def test_classifier_unmatched_replies_keep_the_image(monkeypatch):
    got = _classify(monkeypatch, [{"idx": 40, "keep": False, "category": "badge", "quality": "good"}])
    assert got == [(2, "u2", True, "unknown"), (5, "u5", True, "unknown"), (9, "u9", True, "unknown")]


# ================================================================== MYPYRUFF-03


def test_bmw_package_only_ladder_is_flagged_and_a_motor_trim_ladder_is_not(monkeypatch):
    from backend.scripts import audit_trim_ladders as atl

    def run(step_names, trim):
        monkeypatch.setattr(atl, "_pick_ladder_def", lambda *a, **k: None)
        monkeypatch.setattr(atl, "resolve_trim_ladder", lambda **k: {
            "steps": [{"name": n} for n in step_names], "matched": True, "source": "curated"})
        return atl._audit_car({"make": "BMW", "model": "X5", "year": 2022, "trim": trim})["issues"]

    assert "bmw_package_lines_not_motor_trims" in run(["M Sport", "Luxury Line"], "xDrive40i")
    assert "bmw_package_lines_not_motor_trims" in run(["M Sport", "Luxury Line"], "M Sport")
    assert "bmw_package_lines_not_motor_trims" not in run(["xDrive40i", "M Sport"], "xDrive40i")
