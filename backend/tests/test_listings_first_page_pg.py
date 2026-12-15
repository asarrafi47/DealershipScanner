"""``cards_page_near`` against a real Postgres (``pg`` tier).

The offline tests (test_listings_first_page.py) run the page statements on SQLite. What only
Postgres can show: the window ``COUNT(*) OVER ()`` total, the ``xmin`` row versions the card
freshness check reads, and the incomplete index as a subquery of the same database (off Postgres
it is a sidecar file, so the page declines there). Each page must be the same slice of the same
area the whole-area body serves (the cards are the body's own strings), with the incomplete
cars hidden the way production hides them, and the cases that make a page decline or re-read.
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


def _mark_incomplete(area, monkeypatch, pool, *, incomplete: int, pending: int):
    """Mark the first ``incomplete`` cars of *pool* incomplete and the next ``pending`` as new
    arrivals (shown). Pool = the front of the body, so the first page depends on the rule."""
    from backend.db import incomplete_listings_db as ild
    from backend.db.repositories import data_quality_repo as dq
    from backend.db.repositories import grid_cards_repo as gc

    monkeypatch.setenv("LISTINGS_INCLUDE_INCOMPLETE_CARS", "0")
    ild.ensure_incomplete_index_built()
    ids = [int(i) for i in pool[: incomplete + pending]]
    with area.connect() as conn:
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


def _stored_cards(area, ids) -> int:
    with area.connect() as conn:
        return int(conn.execute(
            "SELECT COUNT(*) FROM listings_grid_cards WHERE car_id = ANY(%s)", (list(ids),)
        ).fetchone()[0])


def test_incomplete_cars_are_hidden_like_the_body_hides_them(area, monkeypatch):
    """The incomplete cars HAVE stored cards (the store was filled before they were marked), so
    what keeps them off the page is the page's own incomplete subquery, not an empty store."""
    from backend.db.repositories import grid_cards_repo as gc

    pool = [json.loads(c)["id"] for c in _body().cards_json()]  # every car gets a card
    gone, arrivals = _mark_incomplete(area, monkeypatch, pool, incomplete=9, pending=4)
    assert _stored_cards(area, gone) == len(gone)
    body = _body()  # now with incomplete cars hidden
    served = {json.loads(c)["id"] for c in body.cards_json()}
    assert not (set(gone) & served)
    assert set(pool[:9]) == set(gone) and not (set(gone) & set(json.loads(c)["id"] for c in body.cards_json()[:24]))
    assert _stored_cards(area, gone) == len(gone)  # still stored: the page must filter them
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=500)
    assert got is not None
    assert got.total == len(body.entries)
    assert got.cards_json() == body.cards_json()
    # A new arrival (pending=1) is shown, exactly as in the body.
    seen = {json.loads(c)["id"] for c in got.cards_json()}
    assert not (set(gone) & seen)
    assert set(arrivals) <= seen and set(arrivals) <= served
    # Page by page too: the total counts only what the body counts.
    first = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert first.total == len(body.entries) and first.cards_json() == body.cards_json()[:24]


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


def test_a_price_change_on_the_page_moves_the_car_where_the_body_puts_it(area):
    """The rebuilt card sorts elsewhere than its stored key: the page is read again from the
    rewritten store (one retry), so it is exactly the body's first page."""
    from backend.db.repositories import grid_cards_repo as gc

    body = _body()
    victim = json.loads(body.cards_json()[0])["id"]
    with area.connect() as conn:
        conn.execute("UPDATE cars SET price = 99999 WHERE id = %s", (victim,))
        conn.commit()
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert got is not None
    fresh = gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0)
    assert got.cards_json() == fresh.cards_json()[:24]
    assert victim not in [json.loads(c)["id"] for c in got.cards_json()]


def test_cars_without_a_card_are_counted_and_a_thin_store_is_declined(area):
    from backend.db.repositories import grid_cards_repo as gc

    body = _body()
    ids = [json.loads(c)["id"] for c in body.cards_json()]
    with area.connect() as conn:
        conn.execute("DELETE FROM listings_grid_cards WHERE car_id = ANY(%s)", (ids[:3],))
        conn.commit()
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert got.total == len(ids) and got.missing_cards == 3
    assert [json.loads(c)["id"] for c in got.cards_json()] == ids[3:27]
    with area.connect() as conn:
        conn.execute("DELETE FROM listings_grid_cards WHERE car_id = ANY(%s)", (ids[:gc._PAGE_MISSING_MIN + 5],))
        conn.commit()
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24) is None


@pytest.mark.parametrize("include_incomplete", ["1", "0"])
def test_first_page_document_and_api_on_postgres(area, monkeypatch, include_incomplete):
    """The endpoint and the document agree with the body in both incomplete modes (production
    hides incomplete cars)."""
    from backend.main import app
    from backend.routes import listings_api

    pool = [json.loads(c)["id"] for c in _body().cards_json()]
    gone = []
    if include_incomplete == "0":
        gone, _arrivals = _mark_incomplete(area, monkeypatch, pool, incomplete=9, pending=4)
    monkeypatch.setenv("LISTINGS_INCLUDE_INCOMPLETE_CARS", include_incomplete)
    body = _body()
    ids = [json.loads(c)["id"] for c in body.cards_json()]
    listings_api.clear_cars_scope_cache()
    app.config["TESTING"] = True
    with app.test_client() as c:
        r = c.get("/api/listings/page?zip=92694&radius=50")
        assert r.status_code == 200
        d = json.loads(r.get_data())
        assert d["ok"] and d["count"] == len(ids) > 24 and d["total_pages"] > 1
        assert [car["id"] for car in d["cars"]] == ids[:24]
        assert not (set(gone) & {car["id"] for car in d["cars"]})
        html = c.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
        assert 'data-ssr="1"' in html and f"1–24 of {d['count']}" in html
        grid = html.split('id="results-grid"', 1)[1].split('id="empty-state"', 1)[0]
        import re

        assert [int(x) for x in re.findall(r'<a href="/car/(\d+)[^"]*" class="result-card-link"', grid)] == ids[:24]
