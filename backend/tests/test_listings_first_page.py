"""The first page of an area, straight from the card store (web speed 2026-12).

A shopper's first cars used to wait for the whole-area body: SQL for every car in the metro,
string concatenation, gzip and a facet index, 1 to 14 s in production for a cold area (every
deploy, and every data change beyond the stale window), plus a 1.8 MB download. The page of cards
the shopper actually sees is 24 of them. ``cards_page_near`` reads exactly those from the store
with one ordered, LIMITed query, and ``GET /api/listings/page`` and the server-rendered
``/listings`` document serve it without building the area.

What is pinned here: the page is the SAME slice of the SAME area the body serves (cars, order,
distances, total) for every page size and page, with hidden dealers, the dealer_url fallback and
the incomplete index; it never builds an area; it falls back (None) whenever it could not answer
exactly (a thin card store, a window past the cap, a page whose cards keep moving); its HTTP shape
and caching; and that the /listings document goes through the same cache and miss budget.

Seeding goes through the inventory connection with plain formatted statements (this file adds no
SQLite construct to the frozen list in sqlite_allowlist.txt).
"""

from __future__ import annotations

import gzip
import json
import re

import pytest

# pgeocode centroid for 92694 (Ladera Ranch, CA) is ~(33.55, -117.64).
NEAR = (33.56, -117.66)      # ~1 mi
MID = (33.75, -117.87)       # ~18 mi
FAR = (36.17, -115.14)       # Las Vegas, ~230 mi
ORIGIN = (33.55, -117.64)

N_CARS = 130  # ~78 in range: two pages even at 48, with price ties and unpriced cars


def _run(inv, *statements):
    """Plain statements on the inventory connection (values are fixed test constants)."""
    conn = inv.get_conn()
    try:
        for sql in statements:
            conn.execute(sql)
        conn.commit()
    finally:
        conn.close()


def _ids(inv, where):
    conn = inv.get_conn()
    try:
        return {int(r[0]) for r in conn.execute(f"SELECT id FROM cars WHERE {where}").fetchall()}
    finally:
        conn.close()


def _seed(inv, *, n=N_CARS):
    for rid, (lat, lon), host in (
        (1, NEAR, "near-motors"),
        (2, MID, "mid-motors"),
        (3, FAR, "far-motors"),
    ):
        _run(
            inv,
            "INSERT INTO dealerships (id, name, website_url, city, state, latitude, longitude, is_active) "
            f"VALUES ({rid}, '{host}', 'https://{host}.test', 'X', 'CA', {lat!r}, {lon!r}, 1)",
        )
    _run(
        inv,
        "CREATE TABLE IF NOT EXISTS dealer_geopoints (dealer_url TEXT PRIMARY KEY, dealer_name TEXT, "
        "lat REAL, lon REAL, zip_code TEXT, city TEXT, state TEXT, geocode_source TEXT, geocoded_at TEXT)",
        "INSERT INTO dealer_geopoints (dealer_url, lat, lon) "
        f"VALUES ('https://geo-only.test', {NEAR[0] + 0.02!r}, {NEAR[1]!r})",
    )
    dealers = (
        ("near-motors", 1),
        ("mid-motors", 2),
        ("far-motors", 3),
        ("geo-only", None),          # located only through dealer_geopoints
        ("nowhere-motors", None),    # no coordinates anywhere: counted in missing_coords
    )
    rows = []
    for i in range(n):
        dealer, rid = dealers[i % len(dealers)]
        rows.append({
            "title": f"2022 Toyota Camry #{i}",
            "year": 2022,
            "make": "Toyota" if i % 3 else "Ford",
            "model": "Camry" if i % 3 else "F-150",
            "trim": "LE",
            # Ties (i // 4) and a few unpriced cars: the order must come out the same either way.
            "price": None if i % 11 == 0 else 15000 + 500 * (i // 4),
            "mileage": 1000 + i,
            "image_url": None if i % 13 == 0 else f"https://cdn.example.com/{i}.jpg",
            "gallery": json.dumps([f"https://cdn.example.com/{i}-{k}.jpg" for k in range(3)]),
            "dealer_name": dealer,
            "dealer_url": f"https://{dealer}.test",
            "dealer_id": f"{dealer}-test",
            "dealership_registry_id": rid,
            "body_style": "Sedan",
            "fuel_type": "Gasoline",
        })
    inv.add_cars(rows)


@pytest.fixture
def area(sqlite_inventory, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc
    from backend.db.repositories import listings_repo as lr
    from backend.listings.facets_payload import reset_facets_payload
    from backend.routes import listings_api

    monkeypatch.setenv("LISTINGS_INCLUDE_INCOMPLETE_CARS", "1")
    lr.clear_inventory_listings_cache()
    gc.reset_grid_cards_state()
    listings_api.clear_cars_scope_cache()
    reset_facets_payload()
    _seed(sqlite_inventory)
    yield sqlite_inventory
    lr.clear_inventory_listings_cache()
    reset_facets_payload()


@pytest.fixture
def client():
    from backend.main import app

    app.config["TESTING"] = True
    with app.test_client() as c:
        yield c


def _json(resp):
    body = resp.get_data()
    if resp.headers.get("Content-Encoding") == "gzip":
        body = gzip.decompress(body)
    return json.loads(body)


def _fill_store():
    """The whole-area build writes every card into the store, as the nightly builder does."""
    from backend.db.repositories import grid_cards_repo as gc

    res = gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0)
    assert res.entries, "seed must put cars in range"
    return res


def _card_ids(html: str) -> list[int]:
    grid = html.split('id="results-grid"', 1)[1].split('id="empty-state"', 1)[0]
    return [int(x) for x in re.findall(r'<a href="/car/(\d+)[^"]*" class="result-card-link"', grid)]


# ── the page is a slice of the body ─────────────────────────────────────


@pytest.mark.parametrize("per_page", [12, 24, 48])
def test_every_page_is_the_same_slice_of_the_same_area_as_the_body(area, per_page):
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    expected = body.cards_json()
    pages = -(-len(expected) // per_page)
    assert pages >= 2
    for page in range(1, pages + 1):
        got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=(page - 1) * per_page, limit=per_page)
        assert got is not None
        assert got.total == len(expected)
        # Byte-identical cards (distance included), in the same order.
        assert got.cards_json() == expected[(page - 1) * per_page: page * per_page]
        assert got.missing_coords == body.missing_coords


def test_the_dealer_url_fallback_dealers_are_in_the_page_like_the_body(area):
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    assert any('"dealer_id":"geo-only-test"' in c for c in body.cards_json())
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=len(body.entries))
    assert got.cards_json() == body.cards_json()
    assert any('"dealer_id":"geo-only-test"' in c for c in got.cards_json())
    # Nothing without coordinates is ever paged in (the body counts them in missing_coords).
    assert not any("nowhere-motors-test" in c for c in got.cards_json())


@pytest.mark.parametrize("radius", [10.0, 25.0, 250.0])
def test_other_radii_match_the_body(area, radius):
    from backend.db.repositories import grid_cards_repo as gc

    gc.cards_near(ORIGIN[0], ORIGIN[1], 250.0)  # fills the store
    body = gc.cards_near(ORIGIN[0], ORIGIN[1], radius)
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], radius, offset=0, limit=500)
    assert got.total == len(body.entries)
    assert got.cards_json() == body.cards_json()


def test_hidden_dealers_are_left_out_of_total_and_pages(area):
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()
    hidden = ("near-motors-test", "GEO-ONLY-TEST")  # case-insensitive like the body
    body = gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0, exclude_dealer_ids=hidden)
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=100, exclude_dealer_ids=hidden)
    assert got.total == len(body.entries) > 0
    assert got.cards_json() == body.cards_json()
    assert not any('"dealer_id":"near-motors-test"' in c for c in got.cards_json())


def test_off_postgres_a_page_declines_when_incomplete_cars_must_be_hidden(area, monkeypatch):
    """The incomplete index is a sidecar SQLite file off Postgres: it cannot be a subquery of
    the inventory statement, so the page declines (the body filters by id set) rather than
    guess. Production (Postgres) answers; test_listings_first_page_pg pins that."""
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()
    monkeypatch.setenv("LISTINGS_INCLUDE_INCOMPLETE_CARS", "0")
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24) is None


def test_a_page_past_the_end_is_empty_but_still_reports_the_total(area):
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=900, limit=24)
    assert got.entries == []
    assert got.total == len(body.entries)


def test_it_declines_what_it_cannot_answer_exactly(area, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()
    # A window past the cap is the body's job.
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=gc.PAGE_WINDOW_MAX, limit=1) is None
    # No usable card store.
    monkeypatch.setattr(gc, "ensure_grid_cards_table", lambda: False)
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24) is None


def test_an_empty_or_thin_card_store_is_declined_not_served_as_a_short_area(area):
    """The page reads the store; the whole-area build is what fills it. A store that lacks many
    of the area's cars cannot describe it (its total would be short, its first page would skip
    cars), so the caller gets None and waits for the body, which builds them."""
    from backend.db.repositories import grid_cards_repo as gc

    gc.ensure_grid_cards_table()
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24) is None

    body = _fill_store()
    ids = [json.loads(c)["id"] for c in body.cards_json()]
    over = gc._PAGE_MISSING_MIN + 1
    gone = ", ".join(str(i) for i in ids[:over])
    _run(area, f"DELETE FROM listings_grid_cards WHERE car_id IN ({gone})")
    assert len(ids) // gc._PAGE_MISSING_SHARE < over
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24) is None


def test_a_small_area_missing_most_of_its_cards_is_declined(area):
    """The 20-car allowance must not describe a 26-car area whose cards are mostly absent."""
    from backend.db.repositories import grid_cards_repo as gc

    ids = [json.loads(c)["id"] for c in _fill_store().cards_json()]
    # radius 10 holds near-motors + geo-only; hiding geo-only leaves near-motors' 26 cars
    hidden = ("geo-only-test",)
    small = gc.cards_near(ORIGIN[0], ORIGIN[1], 10.0, exclude_dealer_ids=hidden)
    small_ids = [json.loads(c)["id"] for c in small.cards_json()]
    assert 20 < len(small_ids) < 40
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 10.0, offset=0, limit=24, exclude_dealer_ids=hidden) is not None
    gone = ", ".join(str(i) for i in small_ids[: len(small_ids) // 2 + 2])
    _run(area, f"DELETE FROM listings_grid_cards WHERE car_id IN ({gone})")
    assert len(small_ids) // 2 + 2 <= gc._PAGE_MISSING_MIN  # under the flat allowance, over half the area
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 10.0, offset=0, limit=24, exclude_dealer_ids=hidden) is None
    assert ids  # the rest of the store is untouched


def test_a_page_that_comes_back_short_is_read_again_then_declined(area, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()
    real = gc._resolve
    drops = []

    def drop_one(cands, ctx, **kw):
        res = real(cands, ctx, **kw)
        if len(drops) < drop_one.limit and res.entries:
            drops.append(1)
            res.entries = res.entries[:-1]
        return res

    monkeypatch.setattr(gc, "_resolve", drop_one)
    drop_one.limit = 1  # a car vanished once: the second read is whole
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert got is not None and len(got.entries) == 24 and len(drops) == 1
    drops.clear()
    drop_one.limit = 5  # it keeps coming back short: the body's job
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24) is None


def test_a_few_cars_without_a_card_are_counted_in_the_total_and_marked(area):
    """New arrivals between builder runs have no card yet: the total still counts them (as the
    body will), the page shows the next cars in order, and the page says it is incomplete."""
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    ids = [json.loads(c)["id"] for c in body.cards_json()]
    gone = ids[:3]
    _run(area, f"DELETE FROM listings_grid_cards WHERE car_id IN ({', '.join(str(i) for i in gone)})")
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert got is not None
    assert got.total == len(ids)
    assert got.missing_cards == 3
    assert [json.loads(c)["id"] for c in got.cards_json()] == ids[3:27]


def test_a_stale_stored_card_is_refreshed_like_the_body_does(area):
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    victim = json.loads(body.cards_json()[0])["id"]
    _run(area, f"UPDATE cars SET mileage = 4242 WHERE id = {int(victim)}")
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=100)
    fresh_body = gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0)
    assert got.cards_json() == fresh_body.cards_json()
    assert any(json.loads(c)["id"] == victim and json.loads(c)["mileage"] == 4242 for c in got.cards_json())


def test_a_price_change_on_the_page_moves_the_car_where_the_body_puts_it(area):
    """A card rebuilt for the page can sort elsewhere than its stored key said: the page is read
    again from the rewritten store, so the first page is exactly the body's first page."""
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    first_ids = [json.loads(c)["id"] for c in body.cards_json()]
    victim = first_ids[0]
    _run(area, f"UPDATE cars SET price = 99999 WHERE id = {int(victim)}")
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert got is not None
    fresh_body = gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0)
    assert got.cards_json() == fresh_body.cards_json()[:24]
    assert victim not in [json.loads(c)["id"] for c in got.cards_json()]


def test_a_stale_card_outside_the_page_is_seen_once_the_area_has_been_built(area):
    """The known window (documented on cards_page_near): a car far down the order whose price
    dropped since its card was stored ranks higher in the body than in the page, until the next
    area build (or the builder) rewrites its card. Pinned so a change to it is deliberate."""
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    ids = [json.loads(c)["id"] for c in body.cards_json()]
    conn = area.get_conn()
    try:
        bucket = {int(r[0]): int(r[1]) for r in conn.execute("SELECT car_id, sort_bucket FROM listings_grid_cards").fetchall()}
    finally:
        conn.close()
    # the last priced car in the first car's relevance bucket: far down the order, and a price
    # of 5000 (the rest start at 15000) puts it at the very top of that bucket
    victim = [i for i in ids if bucket[i] == bucket[ids[0]]][-1]
    assert ids.index(victim) > 24
    _run(area, f"UPDATE cars SET price = 5000 WHERE id = {int(victim)}")
    before = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert victim not in [json.loads(c)["id"] for c in before.cards_json()]
    gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0)  # the body rebuilds (and stores) the card
    after = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert json.loads(after.cards_json()[0])["id"] == victim


def test_a_page_whose_cards_keep_moving_is_declined(area, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()
    calls = []

    def always_drifting(*a, **k):
        calls.append(1)
        return gc.PageResult(), True

    monkeypatch.setattr(gc, "_page_once", always_drifting)
    assert gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24) is None
    assert len(calls) == 2  # one retry, then the body's job


def test_page_never_runs_a_whole_area_build(area, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()

    def boom(*_a, **_k):
        raise AssertionError("whole-area build on a page request")

    monkeypatch.setattr(gc, "cards_near", boom)
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert got is not None and len(got.entries) == 24


# ── GET /api/listings/page ──────────────────────────────────────────────


def test_api_page_is_the_matching_slice_of_the_cars_api(area, client):
    full = _json(client.get("/api/listings/cars?zip=92694&radius=50", headers={"Accept-Encoding": "gzip"}))
    for page, pp in ((1, 24), (2, 24), (3, 24), (1, 12), (2, 48)):
        r = client.get(f"/api/listings/page?zip=92694&radius=50&page={page}&per_page={pp}")
        assert r.status_code == 200, r.get_data(as_text=True)
        d = _json(r)
        assert d["ok"] is True and d["api_version"] == 2
        assert (d["zip"], d["radius"], d["page"], d["per_page"]) == ("92694", 50.0, page, pp)
        assert d["count"] == full["count"] == len(full["cars"])
        assert d["total_pages"] == -(-full["count"] // pp)
        assert d["missing_coords"] == full["missing_coords"]
        assert d["cars"] == full["cars"][(page - 1) * pp: page * pp]


def test_api_page_validates_the_area_like_the_cars_api(area, client):
    r = client.get("/api/listings/page")
    assert r.status_code == 400
    assert r.get_json() == {"ok": False, "error": "zip_required", "area_required": True, "api_version": 2, "cars": []}
    assert client.get("/api/listings/page?zip=12").status_code == 400
    r = client.get("/api/listings/page?zip=00000&radius=50")
    assert r.status_code == 400 and r.get_json()["error"] == "zip_not_found"


def test_api_page_snaps_the_radius_like_the_cars_api_and_bounds_per_page(area, client):
    _fill_store()
    d = _json(client.get("/api/listings/page?zip=92694&radius=5&per_page=7"))
    assert d["radius"] == 10 and d["per_page"] == 24  # 7 is not a page size
    d = _json(client.get("/api/listings/page?zip=92694&radius=50&per_page=48&page=0"))
    assert d["page"] == 1 and d["per_page"] == 48
    _fill_store()
    d = _json(client.get("/api/listings/page?zip=92694&radius=50&page=20"))
    assert d["cars"] == [] and d["count"] > 0  # past the end is empty, the total still honest
    # A window the store cannot answer exactly (deep paging) is the body's job.
    assert client.get("/api/listings/page?zip=92694&radius=50&page=9999").status_code == 503


def test_api_page_cache_headers_and_etag(area, client):
    _fill_store()
    r = client.get("/api/listings/page?zip=92694&radius=50")
    assert r.headers["Cache-Control"] == "public, max-age=0, s-maxage=30, stale-while-revalidate=30"
    assert r.headers["Vary"].startswith("Accept-Encoding")
    etag = r.headers["ETag"]
    assert etag.startswith('W/"lp-92694-50-1-24-')
    r2 = client.get("/api/listings/page?zip=92694&radius=50", headers={"If-None-Match": etag})
    assert r2.status_code == 304 and r2.get_data() == b""
    # Another page or scope never shares a validator.
    assert client.get("/api/listings/page?zip=92694&radius=50&page=2", headers={"If-None-Match": etag}).status_code == 200
    assert client.get("/api/listings/page?zip=92694&radius=25", headers={"If-None-Match": etag}).status_code == 200


def test_api_page_for_a_user_with_hidden_dealers_is_never_shared_cached(area, client, monkeypatch):
    from backend.routes import listings_api

    _fill_store()
    monkeypatch.setattr(listings_api, "hidden_dealer_ids_for_user", lambda _uid: {"near-motors-test"})
    r = client.get("/api/listings/page?zip=92694&radius=50")
    d = _json(r)
    assert r.headers["Cache-Control"] == "private, no-cache"
    assert "Cookie" in r.headers["Vary"]
    assert d["cars"] and not [c for c in d["cars"] if c["dealer_id"] == "near-motors-test"]


def test_api_page_for_the_sessions_remembered_area_is_never_shared_cached(area, client):
    """No ZIP on the URL: the answer depends on the cookie's remembered area, so a shared cache
    must not keep it."""
    from backend.listings.geo_session import LISTINGS_GEO_RADIUS_SESSION_KEY, LISTINGS_GEO_ZIP_SESSION_KEY

    _fill_store()
    with client.session_transaction() as s:
        s[LISTINGS_GEO_ZIP_SESSION_KEY] = "92694"
        s[LISTINGS_GEO_RADIUS_SESSION_KEY] = 50.0
    r = client.get("/api/listings/page")
    assert r.status_code == 200, r.get_data(as_text=True)
    assert r.headers["Cache-Control"] == "private, no-cache"
    assert "Cookie" in r.headers["Vary"]
    d = _json(r)
    assert (d["zip"], d["radius"]) == ("92694", 50.0) and d["cars"]
    # The same area asked for by URL is shareable.
    r = client.get("/api/listings/page?zip=92694&radius=50")
    assert r.headers["Cache-Control"].startswith("public")


def test_api_page_is_answered_from_a_memory_cache_until_the_data_moves(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()
    monkeypatch.setattr(gc, "grid_scope_token", lambda: "t1")
    first = client.get("/api/listings/page?zip=92694&radius=50")
    assert first.status_code == 200
    real = gc.cards_page_near
    calls = []

    def counting(*a, **k):
        calls.append(1)
        return real(*a, **k)

    monkeypatch.setattr(gc, "cards_page_near", counting)
    again = client.get("/api/listings/page?zip=92694&radius=50")
    assert again.status_code == 200 and again.get_data() == first.get_data()
    assert calls == []  # same data token: no query

    # A scan write moves the token: the page is read again, and what changed shows.
    victim = _json(first)["cars"][0]["id"]
    _run(area, f"UPDATE cars SET mileage = 4343 WHERE id = {int(victim)}")
    monkeypatch.setattr(gc, "grid_scope_token", lambda: "t2")
    moved = client.get("/api/listings/page?zip=92694&radius=50")
    assert calls == [1]
    assert moved.headers["ETag"] != first.headers["ETag"]
    assert [c for c in _json(moved)["cars"] if c["id"] == victim][0]["mileage"] == 4343


def test_api_page_with_cars_still_missing_their_card_is_never_kept(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    ids = [json.loads(c)["id"] for c in _fill_store().cards_json()]
    _run(area, f"DELETE FROM listings_grid_cards WHERE car_id IN ({', '.join(str(i) for i in ids[:2])})")
    monkeypatch.setattr(gc, "grid_scope_token", lambda: "t1")
    r = client.get("/api/listings/page?zip=92694&radius=50")
    d = _json(r)
    assert r.status_code == 200 and d["partial"] is True and d["count"] == len(ids)
    assert r.headers["X-Listings-Partial"] == "1"
    assert r.headers["Cache-Control"] == "public, no-cache"  # a shared cache must revalidate
    # Not in the memory cache either: once the store is whole, the next request shows it.
    gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0)
    healed = _json(client.get("/api/listings/page?zip=92694&radius=50"))
    assert healed["partial"] is False and [c["id"] for c in healed["cars"]] == ids[:24]


def test_api_page_with_an_empty_store_says_503_and_is_never_kept(area, client):
    r = client.get("/api/listings/page?zip=92694&radius=50")
    assert r.status_code == 503
    _fill_store()
    assert client.get("/api/listings/page?zip=92694&radius=50").status_code == 200


def test_api_page_never_builds_the_area(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc
    from backend.routes import listings_api

    _fill_store()
    listings_api.clear_cars_scope_cache()

    def boom(*_a, **_k):
        raise AssertionError("area built on /api/listings/page")

    monkeypatch.setattr(gc, "cards_near", boom)
    monkeypatch.setattr(listings_api, "_build_cars_scope_entry", boom)
    r = client.get("/api/listings/page?zip=92694&radius=50")
    assert r.status_code == 200 and len(_json(r)["cars"]) == 24


def test_api_page_says_503_when_the_store_cannot_answer(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    monkeypatch.setattr(gc, "cards_page_near", lambda *_a, **_k: None)
    r = client.get("/api/listings/page?zip=92694&radius=50")
    assert r.status_code == 503
    assert r.get_json() == {"ok": False, "error": "page_unavailable", "api_version": 2, "cars": []}


def test_api_page_misses_are_rate_limited_per_ip_but_hits_are_not(area, client, monkeypatch):
    from backend.config import Config

    _fill_store()
    monkeypatch.setattr(Config, "RATE_LIMIT_LISTINGS_PAGE_PER_MIN", 2)
    resps = [client.get(f"/api/listings/page?zip=92694&radius=50&page={p}") for p in (1, 2, 3, 4)]
    assert [r.status_code for r in resps] == [200, 200, 429, 429]
    assert resps[2].headers["Retry-After"] == "30"
    assert resps[2].get_json() == {"ok": False, "error": "rate_limited"}
    # A page already in the memory cache costs no budget.
    assert client.get("/api/listings/page?zip=92694&radius=50&page=1").status_code == 200


def test_concurrent_misses_for_one_page_run_one_query(area, monkeypatch):
    """Visitors from many addresses opening the same cold area together share one store query."""
    import threading
    import time

    from backend.db.repositories import grid_cards_repo as gc
    from backend.main import app
    from backend.routes import listings_api

    _fill_store()
    real = gc.cards_page_near
    calls = []

    def slow(*a, **k):
        calls.append(1)
        time.sleep(0.3)
        return real(*a, **k)

    monkeypatch.setattr(gc, "cards_page_near", slow)
    out = []

    def one():
        with app.test_request_context("/"):
            out.append(listings_api.store_page_answer("92694", ORIGIN, 50.0, (), 1, 24))

    threads = [threading.Thread(target=one) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(calls) == 1
    assert [a.status for a in out] == ["ok"] * 4
    assert len({a.etag for a in out}) == 1


# ── the /listings document ─────────────────────────────────────────────


def test_a_cold_area_document_carries_its_first_page_without_building_the_area(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc
    from backend.routes import listings_api

    full_ids = [json.loads(c)["id"] for c in _fill_store().cards_json()]
    listings_api.clear_cars_scope_cache()  # the body is gone (deploy, or behind the data token)

    def boom(*_a, **_k):
        raise AssertionError("area built on the /listings request")

    monkeypatch.setattr(gc, "cards_near", boom)
    monkeypatch.setattr(listings_api, "_build_cars_scope_entry", boom)
    html = client.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
    assert _card_ids(html) == full_ids[:24]
    assert 'data-ssr="1"' in html
    assert f"1–24 of {len(full_ids)}" in html
    assert 'rel="next" href="/listings?zip_code=92694&amp;radius=50&amp;page=2"' in html

    p3 = client.get("/listings?zip_code=92694&radius=50&page=3").get_data(as_text=True)
    assert _card_ids(p3) == full_ids[48:72]
    assert 'rel="prev"' in p3

    # ?page=999 clamps to the last page like the client pager and the warm-body path.
    last = client.get("/listings?zip_code=92694&radius=50&page=999").get_data(as_text=True)
    assert _card_ids(last) == full_ids[-(len(full_ids) % 24 or 24):]
    assert 'rel="next"' not in last


def test_the_document_shares_the_page_cache_with_the_endpoint(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc
    from backend.routes import listings_api

    _fill_store()
    listings_api.clear_cars_scope_cache()
    monkeypatch.setattr(gc, "grid_scope_token", lambda: "t1")
    api = _json(client.get("/api/listings/page?zip=92694&radius=50"))

    def boom(*_a, **_k):
        raise AssertionError("the page was asked for again")

    monkeypatch.setattr(gc, "cards_page_near", boom)
    html = client.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
    assert _card_ids(html) == [c["id"] for c in api["cars"]]


def test_the_document_spends_the_same_per_address_budget_as_the_endpoint(area, client, monkeypatch):
    from backend.config import Config
    from backend.routes import listings_api

    _fill_store()
    listings_api.clear_cars_scope_cache()
    monkeypatch.setattr(Config, "RATE_LIMIT_LISTINGS_PAGE_PER_MIN", 1)
    first = client.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
    assert _card_ids(first)  # the first miss is served
    # A different page is another miss: over budget, so the document carries no server page
    # (the client loads the area itself) instead of hammering the store.
    second = client.get("/listings?zip_code=92694&radius=50&page=2")
    assert second.status_code == 200
    assert _card_ids(second.get_data(as_text=True)) == []
    # ... and the endpoint is over budget for that address too.
    assert client.get("/api/listings/page?zip=92694&radius=50&page=3").status_code == 429
    # A page already cached costs nothing, whoever asks.
    assert _card_ids(client.get("/listings?zip_code=92694&radius=50").get_data(as_text=True))


def test_the_document_page_is_for_the_area_the_client_will_load(area, client):
    """No radius on the URL: the client loads the session's remembered radius, so the server
    page must be drawn for that area, not for the default one."""
    from backend.db.repositories import grid_cards_repo as gc
    from backend.listings.geo_session import LISTINGS_GEO_RADIUS_SESSION_KEY, LISTINGS_GEO_ZIP_SESSION_KEY
    from backend.routes import listings_api

    n50 = len(_fill_store().entries)
    n10 = len(gc.cards_near(ORIGIN[0], ORIGIN[1], 10.0).entries)
    assert n10 < n50
    listings_api.clear_cars_scope_cache()
    with client.session_transaction() as s:
        s[LISTINGS_GEO_ZIP_SESSION_KEY] = "92694"
        s[LISTINGS_GEO_RADIUS_SESSION_KEY] = 10.0
    html = client.get("/listings?zip_code=92694").get_data(as_text=True)
    assert 'data-ssr="1"' in html
    assert f"of {n10}" in html and f"of {n50}" not in html


def test_a_short_page_is_not_drawn_by_the_document(area, client, monkeypatch):
    """"1-24 of N" over fewer cards must not be server-rendered: the client draws it instead."""
    from backend.routes import listings_api

    _fill_store()
    listings_api.clear_cars_scope_cache()
    real = listings_api.store_page_answer

    def short(*a, **k):
        ans = real(*a, **k)
        data = json.loads(ans.body)
        data["cars"] = data["cars"][:5]
        return listings_api.StorePageAnswer("ok", ans.etag, json.dumps(data).encode(), ans.volatile)

    monkeypatch.setattr(listings_api, "store_page_answer", short)
    html = client.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
    assert _card_ids(html) == [] and 'data-ssr="1"' not in html


def test_the_cold_document_page_equals_the_warm_body_page(area, client):
    from backend.routes import listings_api

    for _ in range(2):
        assert client.get("/api/listings/cars?zip=92694&radius=50").status_code == 200
    warm = client.get("/listings?zip_code=92694&radius=50&page=2").get_data(as_text=True)
    listings_api.clear_cars_scope_cache()
    cold = client.get("/listings?zip_code=92694&radius=50&page=2").get_data(as_text=True)
    assert _card_ids(cold) == _card_ids(warm) and _card_ids(cold)
    strip = lambda h: re.sub(r'nonce="[^"]*"|name="csrf-token" content="[^"]*"', "", h)  # noqa: E731
    assert strip(cold) == strip(warm)


def test_a_cold_document_with_hidden_dealers_leaves_them_out(area, client, monkeypatch):
    from backend.routes import listings_api

    _fill_store()
    listings_api.clear_cars_scope_cache()
    monkeypatch.setattr(listings_api, "hidden_dealer_ids_for_user", lambda _uid: {"near-motors-test"})
    # listings_page reads the hidden set through its own import of the same accessor.
    import backend.listings.routes as lr_routes

    monkeypatch.setattr(lr_routes, "hidden_dealer_ids_for_user", lambda _uid: {"near-motors-test"})
    html = client.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
    ids = _card_ids(html)
    assert ids
    hidden = _ids(area, "dealer_id = 'near-motors-test'")
    assert hidden
    assert not (set(ids) & hidden)


def test_a_cold_filtered_deep_link_still_renders_client_side(area, client):
    from backend.routes import listings_api

    _fill_store()
    listings_api.clear_cars_scope_cache()
    for qs in ("make=Ford", "max_price=25000", "body_style=Sedan", "exterior_color=black", "sort=price_desc"):
        html = client.get(f"/listings?zip_code=92694&radius=50&{qs}").get_data(as_text=True)
        assert _card_ids(html) == [], qs
        assert 'data-search-started="1"' in html


def test_an_empty_store_renders_no_server_page_and_no_phantom_zero(area, client):
    html = client.get("/listings?zip_code=92694&radius=50").get_data(as_text=True)
    assert _card_ids(html) == []
    assert 'data-ssr="1"' not in html
    assert " of 0" not in html


def test_the_document_falls_back_to_the_client_when_the_page_query_fails(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc
    from backend.routes import listings_api

    _fill_store()
    listings_api.clear_cars_scope_cache()

    def boom(*_a, **_k):
        raise RuntimeError("database went away")

    monkeypatch.setattr(gc, "cards_page_near", boom)
    r = client.get("/listings?zip_code=92694&radius=50")
    assert r.status_code == 200
    assert _card_ids(r.get_data(as_text=True)) == []
