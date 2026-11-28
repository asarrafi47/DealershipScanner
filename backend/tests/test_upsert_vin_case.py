"""upsert_vehicles keys rows on the storage form of the VIN (stripped, upper-case)."""

from __future__ import annotations

import sqlite3

import pytest

from backend.scanner.database import upsert_vehicles
from backend.scanner.upsert.rows import dedupe_sorted_by_vin, storage_vin

VIN = "19UUB5F30NA000001"


def _row(vin: str, price: float) -> dict:
    return {
        "vin": vin,
        "dealer_id": "dealer-a",
        "dealer_name": "Dealer A",
        "dealer_url": "https://dealer-a.example",
        "title": "2022 Acura TLX",
        "year": 2022,
        "make": "Acura",
        "model": "TLX",
        "price": price,
    }


@pytest.fixture()
def inv_db(tmp_path, monkeypatch):
    db_path = tmp_path / "inv.db"
    monkeypatch.setenv("INVENTORY_DB_PATH", str(db_path))
    from backend.db import inventory_db as inv

    monkeypatch.setattr(inv, "DB_PATH", str(db_path))
    return db_path


def test_storage_vin_strips_and_upper_cases():
    assert storage_vin(" 19uub5f30na000001 ") == VIN
    assert storage_vin(None) == ""


def test_dedupe_merges_case_variants_and_keeps_upper_case_rows_unchanged():
    upper = _row(VIN, 1.0)
    lower = _row(VIN.lower(), 2.0)
    by_vin, rows = dedupe_sorted_by_vin([upper, lower])
    assert list(by_vin) == [VIN]
    assert rows[0]["vin"] == VIN and rows[0]["price"] == 2.0
    assert lower["vin"] == VIN.lower(), "the caller's dict is not mutated"
    _, rows = dedupe_sorted_by_vin([upper])
    assert rows[0] is upper, "a row already in storage form passes through as-is"


def test_lower_case_vin_updates_the_existing_row(inv_db):
    upsert_vehicles([_row(VIN, 18499.0)])
    upsert_vehicles([_row(VIN.lower(), 12345.0)])
    conn = sqlite3.connect(str(inv_db))
    rows = conn.execute("SELECT vin, price FROM cars ORDER BY vin").fetchall()
    conn.close()
    assert rows == [(VIN, 12345.0)]


def test_lower_case_vin_is_stored_upper_case(inv_db):
    upsert_vehicles([_row(" " + VIN.lower() + " ", 20000.0)])
    conn = sqlite3.connect(str(inv_db))
    rows = conn.execute("SELECT vin FROM cars").fetchall()
    conn.close()
    assert rows == [(VIN,)]
