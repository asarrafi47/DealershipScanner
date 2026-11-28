"""Price direction, ranges, money suffixes and mileage units in the search parser."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

import backend.db.inventory_db as inventory_db
import backend.utils.query_parser as qp
from backend.db.inventory_db import init_inventory_db, search_cars
from backend.routes.ai_chat_bp import _summarize_filters
from backend.utils.hybrid_search import _has_structured_filters, filters_dict_to_search_cars_kwargs

_KEYS = ("min_price", "max_price", "max_mileage", "min_year", "max_year")


@pytest.fixture(autouse=True)
def _fixture_inventory(monkeypatch):
    pairs = (("Honda", "Civic"), ("Toyota", "Camry"), ("BMW", "X5"))
    monkeypatch.setattr(qp, "_load_inventory_keywords", lambda key: (pairs, (), (), (), ()))
    monkeypatch.setattr(qp, "_load_package_names", lambda key: ())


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
        ("above 20000", {"min_price": 20000}),
        ("cars from $20k", {"min_price": 20000}),
        # ranges
        ("$25,000-$30,000", {"min_price": 25000, "max_price": 30000}),
        ("between 20k and 30k", {"min_price": 20000, "max_price": 30000}),
        ("20k-30k", {"min_price": 20000, "max_price": 30000}),
        ("20-30k", {"min_price": 20000, "max_price": 30000}),
        ("$30k to $45k suv", {"min_price": 30000, "max_price": 45000}),
        ("price under 25000 and over 15000", {"min_price": 15000, "max_price": 25000}),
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


def test_search_cars_applies_the_price_floor(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    dbp = tmp_path / "inv_minp.db"
    monkeypatch.setattr(inventory_db, "DB_PATH", str(dbp))
    init_inventory_db()
    conn = sqlite3.connect(str(dbp))
    for vin, price in (("ZZZZZZZZZZZZZZZZ1", 15_000), ("ZZZZZZZZZZZZZZZZ2", 45_000), ("ZZZZZZZZZZZZZZZZ3", 0)):
        conn.execute(
            """
            INSERT INTO cars (
                vin, title, year, make, model, trim, price, mileage, image_url, dealer_name,
                dealer_url, dealer_id, scraped_at, fuel_type, cylinders, transmission, drivetrain,
                exterior_color, interior_color, stock_number, gallery, listing_active
            ) VALUES (?, 'T', 2024, 'Acme', 'A', 'L', ?, 0, 'https://x/a.jpg', 'Dealer',
                      'https://d.test/', 'acme', '2026-01-01T00:00:00Z', 'Gas', 4, 'Automatic',
                      'FWD', 'Black', 'Black', 'S1', '[]', 1)
            """,
            (vin, price),
        )
    conn.commit()
    conn.close()
    floor = search_cars(makes=["Acme"], min_price=40_000, include_incomplete=True)
    # Unpriced rows stay, exactly as the cap keeps them.
    assert {c["vin"] for c in floor} == {"ZZZZZZZZZZZZZZZZ2", "ZZZZZZZZZZZZZZZZ3"}
    both = search_cars(makes=["Acme"], min_price=10_000, max_price=20_000, include_incomplete=True)
    assert {c["vin"] for c in both} == {"ZZZZZZZZZZZZZZZZ1", "ZZZZZZZZZZZZZZZZ3"}
