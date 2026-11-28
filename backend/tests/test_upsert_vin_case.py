"""upsert_vehicles keys rows on the storage form of the VIN (stripped, upper-case)."""

from __future__ import annotations

import pytest

from backend.scanner import database as sdb
from backend.scanner.database import upsert_vehicles
from backend.scanner.upsert.rows import dedupe_sorted_by_vin, storage_vin

VIN = "19UUB5F30NA000001"


def _row(vin: str, price: float) -> dict:
    return {
        "vin": vin,
        "dealer_id": "dealer-a",
        "dealer_name": "Dealer A",
        "dealer_url": "https://dealer-a.example.test",
        "title": "2022 Acura TLX",
        "year": 2022,
        "make": "Acura",
        "model": "TLX",
        "price": price,
    }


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


@pytest.fixture()
def upsert_env(pg_db, monkeypatch):
    """Real Postgres write path; the network post-write steps stubbed."""
    monkeypatch.setattr("backend.utils.project_env.load_project_dotenv", lambda *a, **k: None)
    monkeypatch.setattr(sdb, "_vin_owner_table_ready", False)
    monkeypatch.delenv("SCANNER_VIN_OWNER_GUARD_HOURS", raising=False)
    monkeypatch.setattr(
        "backend.enrichment.spec_structured_backfill.apply_structured_spec_backfill_for_car",
        lambda *a, **k: {},
    )
    monkeypatch.setattr("backend.catalog.linker.link_cars_by_vins", lambda vins: 0)
    return pg_db


def _cars(env) -> list[tuple]:
    with env.connect() as conn:
        return conn.execute("SELECT vin, price FROM cars ORDER BY vin").fetchall()


@pytest.mark.pg
def test_lower_case_vin_updates_the_existing_row(upsert_env):
    upsert_vehicles([_row(VIN, 18499.0)])
    upsert_vehicles([_row(VIN.lower(), 12345.0)])
    assert [(v, float(p)) for v, p in _cars(upsert_env)] == [(VIN, 12345.0)]


@pytest.mark.pg
def test_lower_case_vin_is_stored_upper_case(upsert_env):
    upsert_vehicles([_row(" " + VIN.lower() + " ", 20000.0)])
    assert [v for v, _p in _cars(upsert_env)] == [VIN]
