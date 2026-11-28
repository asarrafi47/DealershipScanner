"""Price direction, ranges, money suffixes and mileage units in the search parser."""
from __future__ import annotations

import pytest

import backend.utils.query_parser as qp
from backend.db.inventory_db import search_cars
from backend.routes.ai_chat_bp import _summarize_filters
from backend.utils.hybrid_search import _has_structured_filters, filters_dict_to_search_cars_kwargs

_KEYS = ("min_price", "max_price", "max_mileage", "min_year", "max_year")


@pytest.fixture(autouse=True)
def _fixture_inventory(monkeypatch):
    pairs = (("Honda", "Civic"), ("Toyota", "Camry"), ("BMW", "X5"))

    def _vocab(key):
        return pairs, (), (), (), ()

    def _packages(key):
        return ()

    for fn in (_vocab, _packages):
        fn.cache_clear = lambda: None  # the pg fixtures clear the real lru caches
    monkeypatch.setattr(qp, "_load_inventory_keywords", _vocab)
    monkeypatch.setattr(qp, "_load_package_names", _packages)


def _bounds(q: str) -> dict:
    return {k: v for k, v in qp.parse_natural_query(q).items() if k in _KEYS}


@pytest.mark.parametrize(
    "query,expected",
    [
        # floors
        ("over $40k", {"min_price": 40000}),
        ("honda civic over $40k", {"min_price": 40000}),
        ("at least $20k", {"min_price": 20000}),
        ("more than $40,000", {"min_price": 40000}),
        ("cars from $20k", {"min_price": 20000}),
        ("over 40000 dollars", {"min_price": 40000}),
        # ranges
        ("$25,000-$30,000", {"min_price": 25000, "max_price": 30000}),
        ("between 20k and 30k", {"min_price": 20000, "max_price": 30000}),
        ("20k-30k", {"min_price": 20000, "max_price": 30000}),
        ("20-30k", {"min_price": 20000, "max_price": 30000}),
        ("$30k to $45k suv", {"min_price": 30000, "max_price": 45000}),
        ("price under 25000 and over $15k", {"min_price": 15000, "max_price": 25000}),
        # millions
        ("under 1.5m", {"max_price": 1500000}),
        ("under $1.5m", {"max_price": 1500000}),
        ("under 2 million", {"max_price": 2000000}),
        # mileage units are never a price
        ("under 40,000 mi", {"max_mileage": 40000}),
        ("under 40,000 miles", {"max_mileage": 40000}),
        ("under 50,000 miles", {"max_mileage": 50000}),
        ("under 50k km", {"max_mileage": 31069}),
        ("40k miles", {}),
    ],
)
def test_price_bounds(query, expected):
    assert _bounds(query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        ("under 30k", {"max_price": 30000}),
        ("under $30,000", {"max_price": 30000}),
        ("under 30000", {"max_price": 30000}),
        ("honda civic $20k", {"max_price": 20000}),
        ("max 25k", {"max_price": 25000}),
        ("budget 30k", {"max_price": 30000}),
        ("40k", {"max_price": 40000}),
        ("awd suv under $35,000", {"max_price": 35000}),
        ("under 50k miles", {"max_mileage": 50000}),
        ("under 15k miles under 20k", {"max_price": 20000, "max_mileage": 15000}),
        ("bmw x5 under 60k with less than 30k miles", {"max_price": 60000, "max_mileage": 30000}),
        ("toyota camry 2019 under 20k", {"max_price": 20000, "min_year": 2019, "max_year": 2019}),
        ("2020-2023 honda civic", {"min_year": 2020, "max_year": 2023}),
        ("between 2018 and 2021 camry", {"min_year": 2018, "max_year": 2021}),
        ("over 2018", {"min_year": 2018, "max_year": 2018}),
        ("from 2019", {"min_year": 2019, "max_year": 2019}),
        # A floor or range needs a money amount: these numbers are not prices.
        ("above 20000", {}),
        ("price under 25000 and over 15000", {"max_price": 25000}),
        ("over 500 hp", {}),
        ("over 300 horsepower", {}),
        ("at least 300 hp under 50k", {"max_price": 50000}),
        ("at least 8 seats", {}),
        ("at least 4 doors", {}),
        ("more than 6 cylinders", {}),
        ("more than 3 rows", {}),
        ("over 20 mpg", {}),
        ("at least 30 mpg under 25k", {"max_price": 25000}),
        ("at least 2 years old", {}),
        ("towing at least 7000 lbs under 50k", {"max_price": 50000}),
        ("up to 7 seats", {}),
        # A year or a bare high side never makes a range.
        ("civic under 30k and 2019 or newer", {"max_price": 30000, "min_year": 2019}),
        ("under 30k and 2019", {"max_price": 30000, "min_year": 2019, "max_year": 2019}),
        ("50k - 80 suv", {"max_price": 50000}),
        ("$20,000 - 30,000", {"max_price": 20000}),
    ],
)
def test_existing_phrases_parse_as_before(query, expected):
    assert _bounds(query) == expected


def test_floor_reaches_search_kwargs_and_counts_as_a_filter():
    f = qp.parse_natural_query("honda civic over $40k")
    assert _has_structured_filters({"min_price": 40000})
    kw = filters_dict_to_search_cars_kwargs(f)
    assert kw["min_price"] == 40000 and "max_price" not in kw


def test_chat_summary_names_the_floor():
    assert _summarize_filters({"min_price": 20000, "max_price": 30000}) == "over $20,000, under $30,000"


@pytest.mark.pg
def test_search_cars_applies_the_price_floor(pg_db):
    pg_db.add_cars([
        {"vin": vin, "title": "2024 Acme A", "year": 2024, "make": "Acme", "model": "A", "price": price,
         "dealer_id": "acme", "dealer_name": "Dealer", "dealer_url": "https://d.test/"}
        for vin, price in (("ZZZZZZZZZZZZZZZZ1", 15_000), ("ZZZZZZZZZZZZZZZZ2", 45_000), ("ZZZZZZZZZZZZZZZZ3", 0))
    ])
    floor = search_cars(makes=["Acme"], min_price=40_000, include_incomplete=True)
    # Unpriced rows stay, exactly as the cap keeps them.
    assert {c["vin"] for c in floor} == {"ZZZZZZZZZZZZZZZZ2", "ZZZZZZZZZZZZZZZZ3"}
    both = search_cars(makes=["Acme"], min_price=10_000, max_price=20_000, include_incomplete=True)
    assert {c["vin"] for c in both} == {"ZZZZZZZZZZZZZZZZ1", "ZZZZZZZZZZZZZZZZ3"}
    assert {c["vin"] for c in search_cars(makes=["Acme"], include_incomplete=True)} == {
        "ZZZZZZZZZZZZZZZZ1", "ZZZZZZZZZZZZZZZZ2", "ZZZZZZZZZZZZZZZZ3"}
