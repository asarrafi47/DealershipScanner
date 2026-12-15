"""Regression tests for the "A_search" audit bundle (search parsing, market price, geo, locator).

One section per audit finding id. Nothing here touches the network or a real database:
the parser vocabulary, the cohort loaders and the dealer registry are stubbed.
"""

from __future__ import annotations

import logging

import pytest

import backend.utils.query_parser as qp
from backend.utils import market_price as mp
from backend.utils.compare_specs import parse_compare_car_ids
from backend.utils.hybrid_search import _parse_listings_car_id_query


@pytest.fixture
def parser_vocab(monkeypatch):
    """Small fixed vocabulary, so parse_natural_query does not read the inventory DB."""
    pairs = (
        ("Toyota", "Camry"),
        ("Toyota", "RAV4"),
        ("Honda", "Civic"),
        ("Honda", "CR-V"),
        ("BMW", "X5"),
    )
    trims = ("LX", "XLE", "M Sport")
    packages = ("M Sport Package", "Sunroof", "Backup Camera", "Panoramic Roof")
    monkeypatch.setattr(qp, "_load_inventory_keywords", lambda key: (pairs, (), (), (), trims))
    monkeypatch.setattr(qp, "_load_package_names", lambda key: packages)


def _needles(f: dict) -> list[str]:
    out: list[str] = []
    if f.get("packages_json_contains"):
        out.append(f["packages_json_contains"])
    out.extend(f.get("packages_json_contains_all") or [])
    return out


# --- NUM-01 / UTIL-03: a mileage cap is not a price cap ------------------------------------


@pytest.mark.parametrize(
    "query",
    [
        "honda civic under 30,000 miles",
        "toyota camry less than 50,000 miles",
        "bmw x5 max 100,000 miles",
        "bmw under 30,000 miles",
        "under 50,000 miles toyota",
        "honda civic under 25000 mi",
        "under 45,000 mi",
        "under 60k mi",
        "under 20k mi",
        "under 1.5k miles",
        "toyota camry under 30000 miles",
        "honda civic under 30k miles",
    ],
)
def test_mileage_cap_never_becomes_a_price_cap(parser_vocab, query):
    assert qp._extract_max_price(query)[0] is None
    assert "max_price" not in qp.parse_natural_query(query)


@pytest.mark.parametrize(
    "query,miles",
    [
        ("honda civic under 30,000 miles", 30000),
        ("toyota camry less than 50,000 miles", 50000),
        ("bmw x5 max 100,000 miles", 100000),
        ("bmw x5 at most 80,000 miles", 80000),
        ("under 45,000 mi", 45000),
        ("honda civic under 25000 mi", 25000),
        ("honda civic under 30k miles", 30000),
        ("honda civic under 30k mi", 30000),
    ],
)
def test_mileage_cap_is_read_as_mileage(parser_vocab, query, miles):
    f = qp.parse_natural_query(query)
    assert f["max_mileage"] == miles
    assert "max_price" not in f


def test_price_caps_still_parse_next_to_mileage(parser_vocab):
    assert qp.parse_natural_query("civic under $30,000")["max_price"] == 30000
    assert qp.parse_natural_query("civic under 30k")["max_price"] == 30000
    assert qp.parse_natural_query("civic under $1.5k")["max_price"] == 1500
    assert qp.parse_natural_query("civic max 20 thousand")["max_price"] == 20000
    assert qp.parse_natural_query("civic under 30,000, honda")["max_price"] == 30000
    f = qp.parse_natural_query("used toyota under 30k")
    assert f["max_price"] == 30000
    f = qp.parse_natural_query("honda civic under $25,000 with under 40,000 miles")
    assert f["max_price"] == 25000
    assert f["max_mileage"] == 40000


def test_mileage_phrase_does_not_leak_into_vehicle_identity_text():
    # "under 30,000 miles" and "under 45k mi" go out whole, unit included
    assert qp._strip_price_and_year_segments("honda civic under 30,000 miles") == "honda civic"
    assert qp._strip_price_and_year_segments("honda civic under 45k mi") == "honda civic"
    assert qp._strip_price_and_year_segments("honda civic under 30k") == "honda civic"


# --- UTIL-05: equipment phrases ------------------------------------------------------------


def test_article_is_not_part_of_the_equipment_needle(parser_vocab):
    assert qp.parse_natural_query("honda civic with a sunroof")["packages_json_contains"] == "sunroof"
    assert qp.parse_natural_query("honda civic with the sunroof")["packages_json_contains"] == "sunroof"
    assert _needles(qp.parse_natural_query("honda civic with a backup camera")) == ["backup camera"]
    assert _needles(qp.parse_natural_query("bmw x5 with a panoramic roof")) == ["panoramic roof"]


def test_named_package_needle_is_the_package_not_the_query_echo(parser_vocab):
    f = qp.parse_natural_query("bmw x5 with an m sport package")
    assert _needles(f) == ["m sport"]
    f = qp.parse_natural_query("BMW X5 with M Sport package")
    assert _needles(f) == ["m sport"]
    assert f["make"] == "BMW"
    # no 'with': the leading make / model words are still not part of the package
    f = qp.parse_natural_query("bmw x5 m sport package")
    assert _needles(f) == ["m sport"]
    f = qp.parse_natural_query("beamer x5 m sport package")
    assert _needles(f) == ["m sport"]


@pytest.mark.parametrize(
    "query",
    [
        "honda civic with low miles",
        "honda civic with no accidents",
        "honda civic with clean title",
        "honda civic with 40,000 miles or less",
        "toyota camry with less than 50,000 miles",
    ],
)
def test_condition_and_mileage_talk_is_not_an_equipment_needle(parser_vocab, query):
    assert _needles(qp.parse_natural_query(query)) == []


def test_real_equipment_after_with_still_becomes_a_needle(parser_vocab):
    f = qp.parse_natural_query("honda civic with heated seats under 30k")
    assert f["packages_json_contains"] == "heated"
    assert f["max_price"] == 30000


# --- UTIL-11: ranges, lower bounds and payment amounts are not price caps -------------------


@pytest.mark.parametrize(
    "query,cap",
    [
        ("honda civic between 15k and 20k", 20000),
        ("$25k to $35k honda civic", 35000),
        ("honda civic $15,000 - $20,000", 20000),
        ("honda civic between $15,000 and $20,000", 20000),
        ("honda civic between 15,000 and 20,000", 20000),
        ("honda civic 15k-20k", 20000),
        ("honda civic between 15k and 20k under 18k", 18000),
    ],
)
def test_price_range_uses_its_upper_end(parser_vocab, query, cap):
    assert qp.parse_natural_query(query)["max_price"] == cap


@pytest.mark.parametrize(
    "query",
    [
        "toyota camry over 50k",
        "toyota camry over $50,000",
        "toyota camry above 40k",
        "toyota camry more than 30k",
        "toyota camry at least 20k",
        "$1000 down honda civic",
        "honda civic $300/mo",
        "honda civic $350 per month",
        "honda civic $2,000 down payment",
        "honda civic 2018 to 2022",
        "honda civic between 2018 and 2022",
        "honda civic between 15k and 20k miles",
    ],
)
def test_lower_bounds_and_payments_are_not_a_cap(parser_vocab, query):
    assert "max_price" not in qp.parse_natural_query(query)


def test_cap_next_to_a_lower_bound_or_payment_is_kept(parser_vocab):
    assert qp.parse_natural_query("camry over 10k under 20k")["max_price"] == 20000
    assert qp.parse_natural_query("$1000 down camry under $25k")["max_price"] == 25000
    # a year after "and" is not the top of a price range
    f = qp.parse_natural_query("honda civic under $20k and 2020 or newer")
    assert f["max_price"] == 20000
    assert f["min_year"] == 2020


# --- UTIL-12: open-ended year forms ---------------------------------------------------------


@pytest.mark.parametrize(
    "text,expected",
    [
        ("camry 2020+", (2020, None)),
        ("camry 2020 or newer", (2020, None)),
        ("camry since 2018", (2018, None)),
        ("camry after 2018", (2018, None)),
        ("camry newer than 2018", (2018, None)),
        ("camry 2020 or older", (None, 2020)),
        ("camry 2015 or earlier", (None, 2015)),
        ("camry before 2020", (None, 2020)),
        ("camry older than 2012", (None, 2012)),
        ("camry 2020", (2020, 2020)),
        ("camry 2018-2022", (2018, 2022)),
        ("camry", (None, None)),
    ],
)
def test_extract_years_open_ended_forms(text, expected):
    assert qp._extract_years(text) == expected


def test_year_plus_reaches_the_filters(parser_vocab):
    f = qp.parse_natural_query("toyota camry 2020+")
    assert f["min_year"] == 2020
    assert "max_year" not in f


# --- UTIL-10: ASCII digits only in car-id parsing -------------------------------------------


def test_superscript_digits_are_not_car_ids():
    assert parse_compare_car_ids("²") == []
    assert parse_compare_car_ids("²,5") == [5]
    assert _parse_listings_car_id_query("²") is None
    assert _parse_listings_car_id_query("#²") is None


def test_non_ascii_decimal_digits_are_not_car_ids():
    assert parse_compare_car_ids("٣,5") == [5]
    assert _parse_listings_car_id_query("٣") is None
    assert _parse_listings_car_id_query("#٣") is None


def test_ascii_car_ids_still_parse():
    assert parse_compare_car_ids("12, 7,12,x,0,-3") == [12, 7]
    assert _parse_listings_car_id_query("12345") == [12345]
    assert _parse_listings_car_id_query("#77") == [77]
    assert _parse_listings_car_id_query("id: 8") == [8]
    assert _parse_listings_car_id_query("2020") is None


def test_compare_page_survives_a_superscript_id():
    from backend import main

    r = main.app.test_client().get("/compare?ids=%C2%B2")
    assert r.status_code == 200


# --- UTIL-16: non-finite numbers in saved-search filters ------------------------------------


@pytest.mark.parametrize("bad", ["nan", "inf", "-inf", "1e999", float("nan"), float("inf")])
def test_describe_search_filters_ignores_non_finite_numbers(bad):
    from backend.utils.search_history_format import describe_search_filters

    assert describe_search_filters({"max_price": bad}) == "All listings"
    assert describe_search_filters({"min_year": bad, "max_mileage": bad, "radius": bad}) == "All listings"
    assert describe_search_filters({"make": "Honda", "max_price": bad}) == "Honda"


def test_describe_search_filters_still_formats_finite_numbers():
    from backend.utils.search_history_format import describe_search_filters

    assert describe_search_filters({"max_price": "30,000"}) == "under $30,000"
    assert describe_search_filters({"min_price": "$10000", "max_price": 20000}) == "$10,000–$20,000"


def test_one_bad_row_does_not_break_the_batch(monkeypatch, caplog):
    from backend.utils import search_history_format as shf

    real = shf.describe_search_filters

    def flaky(filters, query_text=None):
        if filters.get("make") == "Boom":
            raise ValueError("bad stored row")
        return real(filters, query_text)

    monkeypatch.setattr(shf, "describe_search_filters", flaky)
    rows = [
        {"id": 1, "filters": {"make": "Boom"}, "created_at": None},
        {"id": 2, "filters": {"make": "Honda"}, "created_at": None},
    ]
    with caplog.at_level(logging.WARNING, logger=shf.logger.name):
        out = shf.decorate_search_rows(rows)
    assert [r["label"] for r in out] == ["Saved search", "Honda"]
    assert out[0]["url"] == "/listings"
    assert out[1]["url"] == "/listings?make=Honda"
    assert "could not be formatted" in caplog.text


def test_decorate_search_rows_with_a_nan_filter_row():
    from backend.utils.search_history_format import decorate_search_rows

    out = decorate_search_rows(
        [
            {"id": 1, "filters": {"max_price": "nan"}},
            {"id": 2, "filters": {"max_price": "25000"}},
        ]
    )
    assert [r["label"] for r in out] == ["All listings", "under $25,000"]


# --- NUM-04 / UTIL-08: "any year" fallback tiers actually drop the year ---------------------


def _cohort_index(groups):
    return mp.CohortIndex(dict(groups), geo_label="nationwide inventory", region_count=0)


def test_any_year_tier_reaches_other_model_years():
    idx = _cohort_index({("honda", "civic", "lx", 2018, "25-50k"): [20000.0, 21000.0, 22000.0, 23000.0]})
    stats, desc = idx.lookup("Honda", "Civic", "LX", 2022, 40000)
    assert stats is not None
    assert stats["count"] == 4
    assert stats["avg_price"] == 21500.0
    assert "any year" in desc


def test_same_trim_tier_reaches_other_years_and_mileage_bands():
    # 2018 / 2019 rows in a different mileage band than the 2022 car: only the
    # "same trim (any year / mileage)" tier can see them.
    idx = _cohort_index(
        {
            ("honda", "civic", "lx", 2018, "50-75k"): [15000.0, 16000.0],
            ("honda", "civic", "lx", 2019, "75-100k"): [17000.0, 18000.0],
        }
    )
    stats, desc = idx.lookup("Honda", "Civic", "LX", 2022, 40000)
    assert stats is not None
    assert stats["count"] == 4
    assert "same trim (any year / mileage)" in desc


def test_same_year_cohort_still_wins_over_the_wider_tiers():
    idx = _cohort_index(
        {
            ("honda", "civic", "lx", 2022, "25-50k"): [30000.0, 31000.0, 32000.0],
            ("honda", "civic", "lx", 2018, "25-50k"): [10000.0, 11000.0, 12000.0],
        }
    )
    stats, desc = idx.lookup("Honda", "Civic", "LX", 2022, 40000)
    assert stats["avg_price"] == 31000.0
    assert "same year" in desc


def test_other_trims_never_leak_into_the_wider_tiers():
    idx = _cohort_index({("honda", "civic", "ex", 2018, "25-50k"): [20000.0, 21000.0, 22000.0]})
    assert idx.lookup("Honda", "Civic", "LX", 2022, 40000) == (None, "")


# --- NUM-09: a NaN radius must not defeat the cohort cache ----------------------------------


@pytest.fixture
def cohort_loads(monkeypatch):
    mp._cohort_cache.clear()
    state = {"calls": 0}

    def fake_load():
        state["calls"] += 1
        return [
            {
                "make": "Toyota",
                "model": "Camry",
                "trim": "SE",
                "year": 2022,
                "mileage": 10000,
                "price": 30000.0 + i * 1000,
                "zip_code": "28202",
                "dealer_url": "",
            }
            for i in range(4)
        ]

    monkeypatch.setattr(mp, "_load_active_listing_rows", fake_load)
    monkeypatch.setattr(mp, "_load_dealer_geo", lambda: {})
    monkeypatch.setattr(mp, "_load_registry_coords", lambda: {})
    monkeypatch.setattr("backend.db.geo.zip_to_coords", lambda z: (35.2271, -80.8431))
    yield state
    mp._cohort_cache.clear()


def test_nan_radius_falls_back_to_the_default_radius(cohort_loads):
    default = mp.trim_price_stats_for_client(zip_code="28202")
    nan = mp.trim_price_stats_for_client(zip_code="28202", radius_miles=float("nan"))
    assert nan["geo_label"] == default["geo_label"]
    assert nan["region_listing_count"] == default["region_listing_count"] == 4
    assert "nan" not in nan["geo_label"].lower()


def test_nan_radius_does_not_add_unreachable_cache_entries(cohort_loads):
    for _ in range(3):
        mp.trim_price_stats_for_client(zip_code="28202", radius_miles=float("nan"))
    assert cohort_loads["calls"] == 1
    assert len(mp._cohort_cache) == 1


def test_nan_radius_straight_into_get_cohort_index_hits_the_cache(cohort_loads):
    first = mp.get_cohort_index(zip_code="28202", radius_miles=float("nan"))
    second = mp.get_cohort_index(zip_code="28202", radius_miles=float("nan"))
    assert first is second
    assert cohort_loads["calls"] == 1


def test_nan_radius_in_the_per_car_helpers(cohort_loads):
    car = {"make": "Toyota", "model": "Camry", "trim": "SE", "year": 2022, "mileage": 10000, "price": 31500}
    intel = mp.market_price_for_car(car, zip_code="28202", radius_miles=float("nan"))
    assert intel is not None
    assert "nan" not in intel["geo_label"].lower()
    cars = [dict(car)]
    mp.attach_market_to_listing_cars(cars, zip_code="28202", radius_miles=float("nan"))
    assert cars[0]["market"] is not None
    assert cohort_loads["calls"] == 1


# --- NUM-06: zip_to_coords normalisation ----------------------------------------------------


def test_zip_to_coords_normalises_zip_forms():
    from backend.db.geo import zip_to_coords

    boston = zip_to_coords("02108")
    assert boston is not None
    assert zip_to_coords("2108") == boston
    assert zip_to_coords(2108) == boston
    assert zip_to_coords(2108.0) == boston
    assert zip_to_coords(" 02108 ") == boston
    assert zip_to_coords("90210-1234") == zip_to_coords("90210") is not None
    assert zip_to_coords("28173.0") == zip_to_coords("28173") is not None
    assert zip_to_coords(28173) == zip_to_coords("28173")


@pytest.mark.parametrize("bad", ["abcde", "", None, "K1A 0B1", "nan", "123456", "12"])
def test_zip_to_coords_still_rejects_non_zips(bad):
    from backend.db.geo import zip_to_coords

    assert zip_to_coords(bad) is None


# --- UTIL-17: distance 0.0 sorts first -------------------------------------------------------


def test_nearby_dealer_at_zero_miles_sorts_first(monkeypatch):
    def reg(rid, name, miles):
        return {
            "id": rid,
            "name": name,
            "city": "Charlotte",
            "state": "NC",
            "latitude": 35.1,
            "longitude": -80.7,
            "distance_miles": miles,
            "street_address": "",
            "zip_code": "28217",
            "website_url": f"https://reg{rid}.example",
            "dealer_website_url": f"https://reg{rid}.example",
        }

    rows = [reg(11, "Two Miles", 2.0), reg(10, "At Centre", 0.0), reg(12, "No Distance", None)]
    monkeypatch.setattr("backend.db.geo.zip_to_coords", lambda _z: (35.1, -80.7))
    monkeypatch.setattr("backend.db.dealerships_db.search_dealerships_by_radius", lambda *_a, **_k: rows)
    monkeypatch.setattr("backend.listings.nearby_dealers.attach_listing_counts", lambda dealers: None)
    monkeypatch.setattr("backend.listings.nearby_dealers.attach_last_synced_at", lambda dealers: None)
    monkeypatch.delenv("GOOGLE_MAPS_API_KEY", raising=False)

    from backend.listings.dealer_locator import find_nearby_dealers

    out = find_nearby_dealers(zip_code="28173", radius_miles=25, include_google=False)
    assert [d["name"] for d in out["dealers"]] == ["At Centre", "Two Miles", "No Distance"]
