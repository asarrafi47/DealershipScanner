"""Regression tests for the "S2_search_dos" bundle: unbounded work behind public search inputs.

One section per finding id. Nothing here touches the network or a real database: the place
table, the parser vocabulary, the cohort loaders and the pgvector driver are stubbed.
"""

from __future__ import annotations

import re
import sys
import time
import types

import pandas as pd
import pytest

import backend.utils.query_parser as qp
from backend.config import Config

# --- DOS-01 / SQL-01: a city is literal text, never a pattern -------------------------------


@pytest.fixture
def places(monkeypatch):
    """A tiny US place table in the shape pgeocode serves (no data download)."""
    from backend.db import dealerships_db

    df = pd.DataFrame(
        [
            ("Charlotte", "NC", 35.2271, -80.8431),
            ("Charlotte", "NC", 35.2000, -80.8000),
            ("Port Charlotte", "FL", 26.9922, -82.1260),
            ("Charlotte", "MI", 42.5636, -84.8358),
            ("St. Louis", "MO", 38.6270, -90.1994),
            ("Stx Louis", "MO", 10.0, 10.0),
            ("Winston-Salem", "NC", 36.0999, -80.2442),
            ("Cañon City", "CO", 38.4410, -105.2424),
            ("Coeur d'Alene", "ID", 47.6777, -116.7805),
            (None, "NC", 1.0, 1.0),
        ],
        columns=["place_name", "state_code", "latitude", "longitude"],
    )
    dealerships_db._us_place_index.cache_clear()
    monkeypatch.setattr(dealerships_db, "_us_place_index", lambda: (df, df["place_name"].str.lower()))
    return df


def test_geocode_city_state_still_resolves_a_city(places):
    from backend.db.dealerships_db import geocode_city_state

    lat, lon = geocode_city_state("Charlotte", "NC")
    assert lat == pytest.approx((35.2271 + 35.2000) / 2)
    assert lon == pytest.approx((-80.8431 - 80.8000) / 2)
    # Case and surrounding space do not matter, the state still narrows the rows.
    assert geocode_city_state("  charlotte ", "nc") == (lat, lon)
    assert geocode_city_state("Charlotte", "MI") == (pytest.approx(42.5636), pytest.approx(-84.8358))
    assert geocode_city_state("Charlotte", "TX") is None


@pytest.mark.parametrize("city", ["(", "(.*", "[a-", "*", "a**", "(?P<", "\\"])
def test_geocode_city_state_pattern_text_is_not_an_error(places, city):
    from backend.db.dealerships_db import geocode_city_state

    assert geocode_city_state(city, "NC") is None


def test_geocode_city_state_pattern_heavy_city_returns_fast(places):
    from backend.db.dealerships_db import geocode_city_state

    start = time.perf_counter()
    for groups in (2, 8, 14, 40):
        assert geocode_city_state("(.*)" * groups + "z", "NC") is None
        assert geocode_city_state("(.*)*" * groups + "zzz", "NC") is None
    assert time.perf_counter() - start < 0.5


def test_geocode_city_state_matches_the_city_text_literally(places):
    from backend.db.dealerships_db import geocode_city_state

    # "." is a period, not "any character": "St. Lou" finds St. Louis only, not Stx Louis.
    assert geocode_city_state("St. Lou", "MO") == (pytest.approx(38.6270), pytest.approx(-90.1994))
    # A bare period matches only names that contain one.
    assert geocode_city_state(".", "NC") is None
    assert geocode_city_state("Winston-Salem", "NC") == (pytest.approx(36.0999), pytest.approx(-80.2442))
    assert geocode_city_state("Coeur d'Alene", "ID") == (pytest.approx(47.6777), pytest.approx(-116.7805))
    assert geocode_city_state("Cañon City", "CO") == (pytest.approx(38.4410), pytest.approx(-105.2424))


def test_geocode_city_state_rejects_overlong_or_odd_input(places):
    from backend.db.dealerships_db import geocode_city_state

    assert geocode_city_state("a" * 65, "NC") is None
    assert geocode_city_state("Charlotte" + " " * 5 + "x" * 60, "NC") is None
    assert geocode_city_state("Charlotte", "N") is None
    assert geocode_city_state("Charlotte", "NCX") is None
    assert geocode_city_state("Charlotte", "1 ") is None
    assert geocode_city_state("Char\nlotte", "NC") is None
    assert geocode_city_state("", "NC") is None
    assert geocode_city_state(None, "NC") is None  # type: ignore[arg-type]


def test_us_place_index_is_built_once_and_reuses_the_geo_table(monkeypatch):
    from backend.db import dealerships_db, geo

    df = pd.DataFrame({"place_name": ["Abc", None]})
    monkeypatch.setattr(geo, "_nomi", types.SimpleNamespace(_data=df))
    dealerships_db._us_place_index.cache_clear()
    try:
        first = dealerships_db._us_place_index()
        assert first[0] is df
        assert dealerships_db._us_place_index() is first
        assert list(first[1].fillna("")) == ["abc", ""]
    finally:
        dealerships_db._us_place_index.cache_clear()


def test_dealer_locator_api_pattern_city_is_a_client_error_not_a_500(places):
    import backend.main as main

    cities = ["(", "(.*)" * 8 + "z", "(.*)*" * 5 + "zzz", "x" * 500]
    with main.app.test_client() as client:
        for city in cities:
            start = time.perf_counter()
            rv = client.get(
                "/api/dealer-locator",
                query_string={"city": city, "state": "NC", "include_google": "0"},
            )
            assert rv.status_code == 400, city
            assert rv.get_json()["error"] == "location_not_found"
            assert time.perf_counter() - start < 1.0


# --- DOS-02 / SQL-02 / LLM-01: parser work does not grow with the clause count --------------


def _big_vocab(monkeypatch, *, makes=55, per_make=18, trims=7000):
    pairs = tuple((f"Make{m:02d}", f"Model{m:02d}{k:02d}") for m in range(makes) for k in range(per_make))
    pairs += (("BMW", "X5"), ("BMW", "X3"), ("Honda", "Accord"), ("Toyota", "Camry"))
    trim_rows = tuple(sorted((f"Trim{i:05d} Edition Pkg" for i in range(trims)), key=len, reverse=True))
    monkeypatch.setattr(qp, "_load_inventory_keywords", lambda key: (pairs, (), (), (), trim_rows))
    monkeypatch.setattr(qp, "_load_package_names", lambda key: ())


@pytest.fixture
def big_vocab(monkeypatch):
    _big_vocab(monkeypatch)


def _count_identity_calls(monkeypatch) -> list[str]:
    seen: list[str] = []
    real = qp._parse_single_vehicle_identity

    def counting(segment_raw, **kw):
        seen.append(segment_raw)
        return real(segment_raw, **kw)

    monkeypatch.setattr(qp, "_parse_single_vehicle_identity", counting)
    return seen


@pytest.mark.parametrize(
    "query",
    [
        ";".join(["a"] * 100),
        ";".join(["abc"] * 50),
        " | ".join(["a"] * 50),
        "a | " * 50,
        " or ".join(["abc"] * 40),
        ",".join(["2020"] * 40),
        " or ".join(["bmw x5"] * 30),
    ],
)
def test_vehicle_clauses_are_bounded_per_query(big_vocab, monkeypatch, query):
    seen = _count_identity_calls(monkeypatch)
    start = time.perf_counter()
    qp.parse_natural_query(query)
    elapsed = time.perf_counter() - start
    assert 0 < len(seen) <= qp._MAX_VEHICLE_SEGMENTS
    # Unbounded, a 200-character query of clauses took 5-20 s against a vocabulary this size.
    assert elapsed < 3.0, elapsed


def test_split_vehicle_segments_caps_and_drops_empty_clauses():
    makes = ["Honda", "BMW"]
    models = ["Accord", "X5", "X3"]
    cap = qp._MAX_VEHICLE_SEGMENTS
    assert len(qp._split_vehicle_segments("a | " * 50, makes, models)) <= cap
    assert len(qp._split_vehicle_segments(";".join(["bmw x5"] * 50), makes, models)) == cap
    assert len(qp._split_vehicle_segments(", ".join(["bmw x5"] * 50), makes, models)) == cap
    # One-character clauses name no vehicle and do not use up the allowance.
    assert qp._split_vehicle_segments("a | bmw x5 | b | honda accord", makes, models) == [
        "bmw x5",
        "honda accord",
    ]
    # Two-character model names are real clauses.
    assert qp._split_vehicle_segments("bmw x5 or x3", makes, models) == ["bmw x5", "x3"]
    assert qp._split_vehicle_segments("bmw x5; honda accord", makes, models) == ["bmw x5", "honda accord"]
    assert qp._split_vehicle_segments("bmw x5, honda accord", makes, models) == ["bmw x5", "honda accord"]
    # Nothing to split: the whole text is the one clause, as before.
    assert qp._split_vehicle_segments("bmw x5", makes, models) == ["bmw x5"]
    assert qp._split_vehicle_segments("honda, nothing here", makes, models) == ["honda, nothing here"]
    assert qp._split_vehicle_segments("", makes, models) == []
    # Clauses that are all too short fall back to the clauses as given (bounded).
    assert qp._split_vehicle_segments("a | b", makes, models) == ["a", "b"]


def test_multi_vehicle_queries_still_produce_an_or_filter(monkeypatch):
    _big_vocab(monkeypatch, makes=3, per_make=3, trims=20)
    out = qp.parse_natural_query("bmw x5 or honda accord")
    assert out["vehicle_or"] == [
        {"make": "BMW", "model": "X5"},
        {"make": "Honda", "model": "Accord"},
    ]
    out = qp.parse_natural_query("bmw x5 | toyota camry | honda accord")
    assert {(b["make"], b["model"]) for b in out["vehicle_or"]} == {
        ("BMW", "X5"),
        ("Toyota", "Camry"),
        ("Honda", "Accord"),
    }


def _old_extract_trim_hint(working_stripped, trims, make):
    """The per-trim scan this function used before the substring pre-check (reference)."""
    if not working_stripped or not trims:
        return None
    low = working_stripped.lower().strip()
    if not low:
        return None
    seen: set[str] = set()
    candidates: list[str] = []
    for t in trims:
        tl = t.strip().lower()
        if tl not in seen:
            seen.add(tl)
            candidates.append(t)
    for t in candidates:
        tl = t.strip().lower()
        tlen = len(tl)
        if tlen < 3:
            continue
        if re.search(rf"\b{re.escape(tl)}\b", low):
            if tlen < 5 and tl in qp._TRIM_SKIP_ALONE and not make:
                continue
            return tl
    trim_lowers = {t.strip().lower() for t in candidates}
    for tok in re.split(r"\s+", low):
        if len(tok) < 3 or tok in qp._TRIM_SKIP_ALONE:
            continue
        if re.match(r"^\d+\.?\d*$", tok):
            continue
        if any(re.search(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", tl) for tl in trim_lowers):
            return tok
    return None


_PARITY_TRIMS = sorted(
    [
        "xDrive40i",
        "M50i",
        "M Sport",
        "M Sport Package",
        "Sport",
        "SE",
        "XLE",
        "XLE Premium",
        "Limited",
        "Touring",
        "Type R",
        "GT-Line",
        "S 580",
        "Laredo X",
        "4xe",
        "3.5L",
        "LX",
        "Premium Plus",
        "  Base  ",
        "",
        "AMG GT 63 S",
        "e-tron 55",
        "Trail Boss",
        "Z71",
    ],
    key=len,
    reverse=True,
)

_PARITY_QUERIES = [
    "xdrive40i",
    "40i",
    "50i blue",
    "m sport package",
    "sport",
    "premium",
    "premium plus",
    "limited touring",
    "type r",
    "gt line",
    "gt-line",
    "580",
    "s 580",
    "laredo",
    "4xe hybrid",
    "5.0",
    "3.5l v6",
    "trail boss z71",
    "z71 trail",
    "amg gt 63 s",
    "e-tron",
    "e-tron 55 sportback",
    "no match here",
    "se le xle",
    "x" * 40,
    "base",
    "  ",
    "",
    "xle  xle  xle",
    "tour ing",
    "ouring",
    "port",
]


@pytest.mark.parametrize("make", [None, "BMW"])
@pytest.mark.parametrize("query", _PARITY_QUERIES)
def test_trim_hint_matches_the_per_trim_scan(query, make):
    assert qp._extract_trim_hint(query, list(_PARITY_TRIMS), make) == _old_extract_trim_hint(
        query, list(_PARITY_TRIMS), make
    )


def test_trim_hint_regex_work_does_not_grow_with_the_trim_list(monkeypatch):
    trims = [f"Trim{i:05d} Edition" for i in range(9000)]
    compiled: list[str] = []
    real_search = qp.re.search

    def counting_search(pattern, string, flags=0):
        compiled.append(pattern)
        return real_search(pattern, string, flags)

    monkeypatch.setattr(qp.re, "search", counting_search)
    assert qp._extract_trim_hint("zzq " * 50, trims, None) is None
    assert qp._extract_trim_hint("trim00042 edition", trims, None) == "trim00042 edition"
    # Only trims (or tokens) that the query actually contains reach the regex engine.
    assert len(compiled) < 10


def test_fuzzy_token_match_runs_once_per_distinct_candidate(monkeypatch):
    calls: list[str] = []

    class _Process:
        @staticmethod
        def extractOne(query, choices):  # noqa: N802 - mirrors thefuzz
            calls.append(query)
            return ("Camry", 90) if query == "camry" else ("Other", 10)

    monkeypatch.setattr(qp, "_fuzz_module", lambda: (None, _Process))
    assert qp._extract_best_token(["zzq"] * 50 + ["camry"], ["Camry", "Other"], threshold=80) == "Camry"
    assert sorted(calls) == sorted({"zzq", "camry", "zzq zzq", "zzq camry"})


def test_trim_hint_scan_of_a_long_repeated_query_is_fast(big_vocab):
    start = time.perf_counter()
    qp.parse_natural_query("zzq " * 50)
    # Before the change this was ~1 s for a vocabulary this size (the trim scan alone).
    assert time.perf_counter() - start < 2.0


# --- DOS-03: the equipment needle count is bounded ------------------------------------------


def test_equipment_needles_are_capped_per_list():
    from backend.db.repositories.search.where import MAX_EQUIPMENT_NEEDLES, _normalize_equipment_needles

    many = [f"package {i}" for i in range(100)]
    single, or_list, and_list = _normalize_equipment_needles(None, many, None)
    assert single is None and and_list == []
    assert or_list == many[:MAX_EQUIPMENT_NEEDLES]

    single, or_list, and_list = _normalize_equipment_needles(None, None, many)
    assert (single, or_list) == (None, [])
    assert and_list == many[:MAX_EQUIPMENT_NEEDLES]

    # A single needle plus a list shares the allowance of the OR list.
    single, or_list, _ = _normalize_equipment_needles("first", many, None)
    assert or_list[0] == "first" and len(or_list) == MAX_EQUIPMENT_NEEDLES
    # Few needles are untouched: deduped, lower-cased, in the order given.
    assert _normalize_equipment_needles(None, ["Sunroof", "sunroof", " Leather "], None) == (
        None,
        ["sunroof", "leather"],
        [],
    )
    assert _normalize_equipment_needles("Sunroof", None, None) == ("sunroof", [], [])


def test_equipment_where_clause_has_a_bounded_parameter_count():
    from backend.db.repositories.search.query import SearchQuery
    from backend.db.repositories.search.where import (
        _EQUIPMENT_SEARCH_COLUMNS,
        MAX_EQUIPMENT_NEEDLES,
        build_where,
    )

    cols = len(_EQUIPMENT_SEARCH_COLUMNS)
    many = [f"package {i}" for i in range(100)]
    for field in ("packages_json_contains_list", "packages_json_contains_all"):
        w = build_where(SearchQuery(**{field: many}))
        needle_params = [p for p in w.params if isinstance(p, str) and p.startswith("package ")]
        assert len(needle_params) == MAX_EQUIPMENT_NEEDLES * cols, field
        assert w.sql.count("INSTR(") == MAX_EQUIPMENT_NEEDLES * cols, field


def test_listings_request_package_filters_are_capped():
    from flask import Flask

    from backend.db.repositories.search.where import MAX_EQUIPMENT_NEEDLES
    from backend.utils.hybrid_search import flask_request_to_search_cars_kwargs

    app = Flask(__name__)
    qs = "&".join(f"package=p{i}" for i in range(100))
    with app.test_request_context(f"/listings?zip_code=28173&{qs}"):
        from flask import request

        kwargs = flask_request_to_search_cars_kwargs(request)
    assert kwargs["packages_json_contains_list"] == [f"p{i}" for i in range(MAX_EQUIPMENT_NEEDLES)]
    with app.test_request_context("/listings?package=a&package=b"):
        from flask import request

        assert flask_request_to_search_cars_kwargs(request)["packages_json_contains_list"] == ["a", "b"]


# --- SQL-03: a non-numeric cylinders value drops the filter, it does not fail the search ----


def test_cylinder_filter_skips_values_that_are_not_whole_numbers():
    from backend.db.repositories.search.query import SearchQuery
    from backend.db.repositories.search.where import _cylinder_counts, build_where

    assert _cylinder_counts(["abc"]) is None
    assert _cylinder_counts([]) is None
    assert _cylinder_counts(None) is None
    assert _cylinder_counts(["4", "abc", " 6 ", "8.0", "nan", "inf", "1e30", "-3", None]) == [4, 6, 8]
    assert _cylinder_counts([4, 6.0]) == [4, 6]

    w = build_where(SearchQuery(cylinders=["abc"]))
    assert "cylinders" not in w.sql
    w = build_where(SearchQuery(cylinders=["4", "abc"]))
    assert "cylinders IN (?)" in w.sql and 4 in w.params
    w = build_where(SearchQuery(cylinders=["4", "6"]))
    assert "cylinders IN (?,?)" in w.sql.replace(" ", "") or "cylinders IN (?, ?)" in w.sql


# --- SQL-08: a NaN / non-positive radius on the nearby-dealers picker --------------------------


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("nan", 50.0),
        ("NaN", 50.0),
        ("-5", 50.0),
        ("0", 50.0),
        ("inf", 50.0),
        ("-inf", 50.0),
        ("1e9", 50.0),
        ("abc", 50.0),
        ("", 50.0),
        ("10", 10.0),
        ("25.5", 25.5),
        ("50", 50.0),
    ],
)
def test_nearby_dealers_radius_is_always_a_finite_positive_scope(monkeypatch, raw, expected):
    import backend.main as main

    seen: dict[str, float] = {}

    def fake_resolve(*, zip_code, radius_miles, search_query=None, cap=None, exclude_dealer_ids=None):
        seen["radius"] = radius_miles
        return {"ok": True, "dealers": []}

    monkeypatch.setattr("backend.listings.nearby_dealers.resolve_nearby_dealers_for_listings", fake_resolve)
    with main.app.test_client() as client:
        rv = client.get("/api/nearby-dealers", query_string={"zip_code": "37405", "radius": raw, "q": "toyota"})
    assert rv.status_code == 200
    assert seen["radius"] == expected


# --- DOS-08: the market cohort cache key space is bounded; the signed-in routes are limited --


@pytest.fixture
def cohort_env(monkeypatch):
    from backend.utils import market_price as mp

    loads: list[int] = []
    monkeypatch.setattr(mp, "_load_active_listing_rows", lambda: loads.append(1) or [])
    monkeypatch.setattr(mp, "_filter_cars_by_geo", lambda rows, **kw: (rows, "label"))
    monkeypatch.setattr(mp, "_inventory_version", lambda: 1.0)
    valid = {"28173", "90210", "02108"}
    monkeypatch.setattr(
        "backend.db.geo.zip_to_coords",
        lambda z: (35.0, -80.0) if "".join(ch for ch in str(z) if ch.isdigit())[:5].zfill(5) in valid else None,
    )
    mp._cohort_cache.clear()
    yield mp, loads
    mp._cohort_cache.clear()


def test_cohort_index_distinct_fractional_radii_share_one_entry(cohort_env):
    mp, loads = cohort_env
    for i in range(1, 41):
        mp.get_cohort_index(zip_code="28173", radius_miles=10 + i / 100)
    assert len(loads) == 1
    assert len(mp._cohort_cache) == 1


def test_cohort_index_unknown_zips_and_zero_radius_share_the_nationwide_entry(cohort_env):
    mp, loads = cohort_env
    mp.get_cohort_index()
    for z in ("00000", "99999", "12345", "abcde", "1"):
        mp.get_cohort_index(zip_code=z, radius_miles=50)
    mp.get_cohort_index(zip_code="28173", radius_miles=0)
    mp.get_cohort_index(zip_code="28173", radius_miles=-4)
    mp.get_cohort_index(zip_code="", radius_miles=33.3)
    assert len(loads) == 1
    assert len(mp._cohort_cache) == 1


def test_cohort_index_one_zip_spelled_several_ways_shares_one_entry(cohort_env):
    mp, loads = cohort_env
    for z in ("28173", " 28173 ", "28173.0", "28173-1234", "28173 1234"):
        mp.get_cohort_index(zip_code=z, radius_miles=50)
    mp.get_cohort_index(zip_code="2108", radius_miles=50)
    mp.get_cohort_index(zip_code="02108", radius_miles=50)
    assert len(loads) == 2


def test_cohort_radius_is_clamped_to_a_sane_range(cohort_env):
    mp, _ = cohort_env
    assert mp._canonical_geo_scope("28173", 0.4) == ("28173", 5.0)
    assert mp._canonical_geo_scope("28173", 49.6) == ("28173", 50.0)
    assert mp._canonical_geo_scope("28173", 1e9) == ("28173", 250.0)
    assert mp._canonical_geo_scope("28173", 100.0) == ("28173", 100.0)
    assert mp._canonical_geo_scope("28173", 0.0) == ("", 0.0)
    assert mp._canonical_geo_scope("", 50.0) == ("", 0.0)


@pytest.fixture
def client():
    from backend.main import app

    app.config["TESTING"] = True
    with app.test_client() as c:
        yield c


def test_market_stats_is_rate_limited(client, monkeypatch):
    from backend.utils import ip_rate_limit

    ip_rate_limit.clear_rate_limit_state()
    monkeypatch.setattr(Config, "RATE_LIMIT_MARKET_STATS_PER_MIN", 3)
    monkeypatch.setattr(
        "backend.utils.market_price.trim_price_stats_for_client",
        lambda **kw: {"geo_label": "x", "region_listing_count": 0, "cohorts": {}},
    )
    codes = [client.get("/api/listings/market-stats?zip_code=28173&radius=50").status_code for _ in range(5)]
    assert codes[:3] == [200, 200, 200]
    assert codes[3:] == [429, 429]
    ip_rate_limit.clear_rate_limit_state()


def test_nearby_dealers_is_rate_limited(client, monkeypatch):
    from backend.utils import ip_rate_limit

    ip_rate_limit.clear_rate_limit_state()
    monkeypatch.setattr(Config, "RATE_LIMIT_NEARBY_DEALERS_PER_MIN", 2)
    monkeypatch.setattr(
        "backend.listings.nearby_dealers.resolve_nearby_dealers_for_listings",
        lambda **kw: {"ok": True, "dealers": []},
    )
    codes = [client.get("/api/nearby-dealers?zip_code=37405&radius=10").status_code for _ in range(4)]
    assert codes == [200, 200, 429, 429]
    ip_rate_limit.clear_rate_limit_state()


# --- DOS-11: ids outside the integer range are "no such car", not a 500 -------------------------


def test_compare_ids_drop_values_beyond_the_car_id_range():
    from backend.db.repositories.cars_repo import MAX_CAR_ID
    from backend.utils.compare_specs import parse_compare_car_ids

    assert parse_compare_car_ids("1,2,3") == [1, 2, 3]
    assert parse_compare_car_ids("²,7") == [7]
    assert parse_compare_car_ids("9" * 30 + ",5") == [5]
    assert parse_compare_car_ids(f"{MAX_CAR_ID + 1},{MAX_CAR_ID}") == [MAX_CAR_ID]
    assert parse_compare_car_ids("0,-4,abc,8") == [8]


def test_car_lookups_by_id_answer_none_for_out_of_range_ids(monkeypatch):
    from backend.db.repositories import cars_repo

    def boom(*a, **kw):
        raise AssertionError("the database must not be asked for an id it cannot hold")

    monkeypatch.setattr(cars_repo, "db_conn", boom)
    for cid in (10**30, 2**63, -(2**63) - 1):
        assert cars_repo.get_car_by_id(cid) is None
        assert cars_repo.get_car_by_id(cid, include_inactive=False) is None
    assert cars_repo.get_cars_by_ids([10**30, 2**63]) == []


def test_car_pages_answer_404_for_huge_ids(client):
    for path in ("/compare?ids=%C2%B2", "/compare?ids=" + "9" * 30):
        assert client.get(path).status_code < 500, path
    for path in ("/car/" + "9" * 30, "/api/cars/" + "9" * 30):
        assert client.get(path).status_code == 404, path


# --- DOS-09 / SQL-04: interactive pgvector connections carry timeouts ---------------------------


@pytest.fixture
def fake_psycopg(monkeypatch):
    calls: list[tuple[tuple, dict]] = []

    class _Conn:
        def close(self):
            pass

    mod = types.ModuleType("psycopg")
    mod.connect = lambda *a, **kw: calls.append((a, kw)) or _Conn()
    pgv = types.ModuleType("pgvector")
    pgv_psycopg = types.ModuleType("pgvector.psycopg")
    pgv_psycopg.register_vector = lambda conn: None
    pgv.psycopg = pgv_psycopg
    monkeypatch.setitem(sys.modules, "psycopg", mod)
    monkeypatch.setitem(sys.modules, "pgvector", pgv)
    monkeypatch.setitem(sys.modules, "pgvector.psycopg", pgv_psycopg)
    return calls


def test_interactive_pgvector_connection_has_connect_and_statement_timeouts(monkeypatch, fake_psycopg):
    from backend.vector import pgvector_service as pv

    monkeypatch.setenv("PGVECTOR_URL", "postgresql://u:p@db.invalid:5432/vectors")
    pv._connect(interactive=True)
    (args, kwargs), = fake_psycopg
    assert args == ("postgresql://u:p@db.invalid:5432/vectors",)
    assert kwargs["connect_timeout"] > 0
    assert "statement_timeout=" in kwargs["options"]
    assert "lock_timeout=" in kwargs["options"]
    assert "idle_in_transaction_session_timeout=" in kwargs["options"]


def test_untimed_pgvector_connection_is_unchanged_for_reindex_and_ingest(monkeypatch, fake_psycopg):
    from backend.vector import pgvector_service as pv

    monkeypatch.setenv("PGVECTOR_URL", "postgresql://u:p@db.invalid:5432/vectors")
    pv._connect()
    assert fake_psycopg == [(("postgresql://u:p@db.invalid:5432/vectors",), {})]


def test_interactive_pgvector_connection_keeps_limits_the_dsn_sets(monkeypatch, fake_psycopg):
    from backend.vector import pgvector_service as pv

    monkeypatch.setenv(
        "PGVECTOR_URL", "postgresql://u:p@db.invalid/v?connect_timeout=3&options=-c%20statement_timeout%3D1"
    )
    pv._connect(interactive=True)
    (_, kwargs), = fake_psycopg
    assert kwargs == {}


def test_request_paths_open_interactive_connections(monkeypatch):
    from backend.vector import pgvector_service as pv

    modes: list[bool] = []

    class _Cur:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a):
            pass

        def fetchall(self):
            return []

        def fetchone(self):
            return None

    class _Conn:
        def cursor(self):
            return _Cur()

        def close(self):
            pass

    monkeypatch.setattr(pv, "_connect", lambda *, interactive=False: modes.append(interactive) or _Conn())
    monkeypatch.setattr(pv, "ensure_schema", lambda conn: None)
    monkeypatch.setattr(pv, "_embed_texts", lambda texts: [[0.0]])
    monkeypatch.setenv("PGVECTOR_URL", "postgresql://a/one")
    pv.reset_query_schema_check()
    pv.query_cars("red suv")
    pv.get_model_knowledge(2020, "Toyota", "Camry")
    pv.master_catalog_query([0.0])
    assert modes == [True, True, True]
    pv.reset_query_schema_check()


def test_knowledge_and_catalog_reads_ensure_the_schema_once_per_dsn(monkeypatch):
    from backend.vector import pgvector_service as pv

    ensured: list[int] = []

    class _Cur:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a):
            pass

        def fetchall(self):
            return []

        def fetchone(self):
            return None

    class _Conn:
        def cursor(self):
            return _Cur()

        def close(self):
            pass

    monkeypatch.setattr(pv, "_connect", lambda **kw: _Conn())
    monkeypatch.setattr(pv, "ensure_schema", lambda conn: ensured.append(1))
    monkeypatch.setattr(pv, "_embed_texts", lambda texts: [[0.0]])
    monkeypatch.setenv("PGVECTOR_URL", "postgresql://a/one")
    pv.reset_query_schema_check()
    for _ in range(3):
        pv.get_model_knowledge(2020, "Toyota", "Camry")
        pv.master_catalog_query([0.0])
        pv.query_cars("red suv")
    assert len(ensured) == 1
    monkeypatch.setenv("PGVECTOR_URL", "postgresql://a/two")
    pv.get_model_knowledge(2020, "Toyota", "Camry")
    assert len(ensured) == 2
    pv.reset_query_schema_check()
