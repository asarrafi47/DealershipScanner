"""``cards_page_near`` against a real Postgres (``pg`` tier).

The offline tests (test_listings_first_page.py) run the page statements on SQLite. What only
Postgres can show: the window ``COUNT(*) OVER ()`` total, the ``xmin`` row versions the card
freshness check reads, and the incomplete index as a subquery of the same database (off Postgres
it is a sidecar file, so the page declines there). Each page must be the same slice of the same
area the whole-area body serves, byte for byte, with the incomplete cars hidden the way
production hides them.
"""

from __future__ import annotations

import json

import pytest

pytestmark = pytest.mark.pg

ORIGIN = (33.55, -117.64)  # 92694
NEAR = (33.56, -117.66)
MID = (33.75, -117.87)
FAR = (36.17, -115.14)     # Las Vegas, ~230 mi

N_CARS = 130


@pytest.fixture
def area(pg_db, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc
    from backend.db.repositories import listings_repo as lr
    from backend.routes import listings_api

    monkeypatch.setenv("LISTINGS_INCLUDE_INCOMPLETE_CARS", "1")
    pg_db.add_dealerships([
        {"id": 1, "name": "near-motors", "website_url": "https://near-motors.test", "latitude": NEAR[0], "longitude": NEAR[1], "is_active": 1},
        {"id": 2, "name": "mid-motors", "website_url": "https://mid-motors.test", "latitude": MID[0], "longitude": MID[1], "is_active": 1},
        {"id": 3, "name": "far-motors", "website_url": "https://far-motors.test", "latitude": FAR[0], "longitude": FAR[1], "is_active": 1},
    ])
    pg_db.add_dealer_geopoints([
        {"dealer_url": "https://geo-only.test", "lat": NEAR[0] + 0.02, "lon": NEAR[1]},
    ])
    dealers = (
        ("near-motors", 1), ("mid-motors", 2), ("far-motors", 3),
        ("geo-only", None), ("nowhere-motors", None),
    )
    rows = []
    for i in range(N_CARS):
        dealer, rid = dealers[i % len(dealers)]
        rows.append({
            "title": f"2022 Toyota Camry #{i}",
            "year": 2022,
            "make": "Toyota" if i % 3 else "Ford",
            "model": "Camry" if i % 3 else "F-150",
            "trim": "LE",
            "price": None if i % 11 == 0 else 15000 + 500 * (i // 4),  # ties and unpriced cars
            "mileage": 1000 + i,
            "image_url": None if i % 13 == 0 else f"https://cdn.example.com/{i}.jpg",
            "dealer_name": dealer,
            "dealer_url": f"https://{dealer}.test",
            "dealer_id": f"{dealer}-test",
            "dealership_registry_id": rid,
            "body_style": "Sedan",
            "fuel_type": "Gasoline",
        })
    pg_db.add_cars(rows)
    lr.clear_inventory_listings_cache()
    gc.reset_grid_cards_state()
    listings_api.clear_cars_scope_cache()
    yield pg_db
    lr.clear_inventory_listings_cache()


def _body(radius=50.0, **kw):
    from backend.db.repositories import grid_cards_repo as gc

    res = gc.cards_near(ORIGIN[0], ORIGIN[1], radius, **kw)
    assert res.entries, "the seed must put cars in range"
    return res


def test_pages_are_byte_identical_slices_of_the_body(area):
    from backend.db.repositories import grid_cards_repo as gc

    body = _body()
    expected = body.cards_json()
    for per_page in (12, 24, 48):
        pages = -(-len(expected) // per_page)
        assert pages >= 2
        for page in range(1, pages + 1):
            got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=(page - 1) * per_page, limit=per_page)
            assert got is not None
            assert got.total == len(expected)
            assert got.cards_json() == expected[(page - 1) * per_page: page * per_page]
            assert got.missing_coords == body.missing_coords
    # geo-only dealers (dealer_geopoints fallback) are in the pages like they are in the body
    whole = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=len(expected))
    assert whole.cards_json() == expected
    assert any('"dealer_id":"geo-only-test"' in c for c in whole.cards_json())


@pytest.mark.parametrize("radius", [10.0, 25.0, 250.0])
def test_other_radii_match_the_body(area, radius):
    from backend.db.repositories import grid_cards_repo as gc

    body = _body(250.0)  # fills the store for every radius
    del body
    body = _body(radius)
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], radius, offset=0, limit=500)
    assert got.total == len(body.entries)
    assert got.cards_json() == body.cards_json()


def test_hidden_dealers_are_left_out(area):
    from backend.db.repositories import grid_cards_repo as gc

    _body()
    hidden = ("near-motors-test", "GEO-ONLY-TEST")
    body = _body(exclude_dealer_ids=hidden)
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=500, exclude_dealer_ids=hidden)
    assert got.total == len(body.entries) > 0
    assert got.cards_json() == body.cards_json()


def _mark_incomplete(area, monkeypatch, *, incomplete: int, pending: int):
    from backend.db import incomplete_listings_db as ild
    from backend.db.repositories import data_quality_repo as dq
    from backend.db.repositories import grid_cards_repo as gc

    monkeypatch.setenv("LISTINGS_INCLUDE_INCOMPLETE_CARS", "0")
    ild.ensure_incomplete_index_built()
    with area.connect() as conn:
        ids = [r[0] for r in conn.execute("SELECT id FROM cars ORDER BY id LIMIT %s", (incomplete + pending,)).fetchall()]
        conn.execute("DELETE FROM incomplete_listings")
        for n, cid in enumerate(ids):
            conn.execute(
                "INSERT INTO incomplete_listings (car_id, vin, missing_fields_json, updated_at, pending) "
                "VALUES (%s, %s, '[]', 'now', %s)",
                (cid, f"INCVIN{cid:08d}", 0 if n < incomplete else 1),
            )
        conn.commit()
    dq._incomplete_index_snapshot_cache = None
    gc.reset_grid_cards_state()
    return ids[:incomplete], ids[incomplete:]


def test_incomplete_cars_are_hidden_like_the_body_hides_them(area, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    gone, arrivals = _mark_incomplete(area, monkeypatch, incomplete=9, pending=4)
    body = _body()
    served = {json.loads(c)["id"] for c in body.cards_json()}
    assert not (set(gone) & served)
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=500)
    assert got is not None
    assert got.total == len(body.entries)
    assert got.cards_json() == body.cards_json()
    # A new arrival (pending=1) is shown, exactly as in the body.
    seen = {json.loads(c)["id"] for c in got.cards_json()}
    assert not (set(gone) & seen)
    assert set(arrivals) & seen == set(arrivals) & served


def test_a_changed_car_is_refreshed_on_its_page_like_the_body_does(area):
    """``xmin`` moves on any UPDATE of the row: the page re-reads and rewrites that card."""
    from backend.db.repositories import grid_cards_repo as gc

    body = _body()
    victim = json.loads(body.cards_json()[0])["id"]
    with area.connect() as conn:
        conn.execute("UPDATE cars SET mileage = 4242 WHERE id = %s", (victim,))
        conn.commit()
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert any(json.loads(c)["id"] == victim and json.loads(c)["mileage"] == 4242 for c in got.cards_json())
    # and the next whole-area read agrees with it
    assert gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0).cards_json()[:24] == got.cards_json()


def test_first_page_document_and_api_on_postgres(area):
    from backend.main import app

    _body()
    from backend.routes import listings_api

    listings_api.clear_cars_scope_cache()
    app.config["TESTING"] = True
    with app.test_client() as c:
        r = c.get("/api/listings/page?zip=92694&radius=50")
        assert r.status_code == 200
        d = json.loads(r.get_data())
        assert d["ok"] and d["count"] > 24 and len(d["cars"]) == 24 and d["total_pages"] > 1
        html = c.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
        assert 'data-ssr="1"' in html and f"1–24 of {d['count']}" in html
