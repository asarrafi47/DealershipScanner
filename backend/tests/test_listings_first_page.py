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
exactly; and its HTTP shape and caching.
"""

from __future__ import annotations

import gzip
import json
import re
import sqlite3

import pytest

# pgeocode centroid for 92694 (Ladera Ranch, CA) is ~(33.55, -117.64).
NEAR = (33.56, -117.66)      # ~1 mi
MID = (33.75, -117.87)       # ~18 mi
FAR = (36.17, -115.14)       # Las Vegas, ~230 mi
ORIGIN = (33.55, -117.64)

N_CARS = 130  # ~78 in range: two pages even at 48, with price ties and unpriced cars


def _seed(inv, *, n=N_CARS):
    conn = sqlite3.connect(str(inv.path))
    try:
        for rid, (lat, lon), host in (
            (1, NEAR, "near-motors"),
            (2, MID, "mid-motors"),
            (3, FAR, "far-motors"),
        ):
            conn.execute(
                "INSERT INTO dealerships (id, name, website_url, city, state, latitude, longitude, is_active) "
                "VALUES (?, ?, ?, 'X', 'CA', ?, ?, 1)",
                (rid, host, f"https://{host}.test", lat, lon),
            )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS dealer_geopoints (dealer_url TEXT PRIMARY KEY, dealer_name TEXT, "
            "lat REAL, lon REAL, zip_code TEXT, city TEXT, state TEXT, geocode_source TEXT, geocoded_at TEXT)"
        )
        conn.execute(
            "INSERT INTO dealer_geopoints (dealer_url, lat, lon) VALUES (?, ?, ?)",
            ("https://geo-only.test", NEAR[0] + 0.02, NEAR[1]),
        )
        conn.commit()
    finally:
        conn.close()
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


def test_a_car_with_no_stored_card_is_not_paged_until_the_body_builds_it(area):
    """The page reads the store; the whole-area build is what fills it. With an empty store
    the page is empty (total 0) and callers treat that as "no first page", not as "no cars"."""
    from backend.db.repositories import grid_cards_repo as gc

    gc.ensure_grid_cards_table()
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=24)
    assert got is not None and got.total == 0 and got.entries == []


def test_a_stale_stored_card_is_refreshed_like_the_body_does(area):
    from backend.db.repositories import grid_cards_repo as gc

    body = _fill_store()
    victim = json.loads(body.cards_json()[0])["id"]
    conn = sqlite3.connect(str(area.path))
    try:
        conn.execute("UPDATE cars SET mileage = 4242 WHERE id = ?", (victim,))
        conn.commit()
    finally:
        conn.close()
    fresh_body = gc.cards_near(ORIGIN[0], ORIGIN[1], 50.0)
    got = gc.cards_page_near(ORIGIN[0], ORIGIN[1], 50.0, offset=0, limit=100)
    assert got.cards_json() == fresh_body.cards_json()
    assert any(json.loads(c)["id"] == victim and json.loads(c)["mileage"] == 4242 for c in got.cards_json())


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


def test_api_page_for_a_signed_in_user_or_a_session_area_is_never_shared_cached(area, client, monkeypatch):
    from backend.routes import listings_api

    _fill_store()

    monkeypatch.setattr(listings_api, "hidden_dealer_ids_for_user", lambda _uid: {"near-motors-test"})
    r = client.get("/api/listings/page?zip=92694&radius=50")
    d = _json(r)
    assert r.headers["Cache-Control"] == "private, no-cache"
    assert "Cookie" in r.headers["Vary"]
    assert d["cars"] and not [c for c in d["cars"] if c["dealer_id"] == "near-motors-test"]
    monkeypatch.undo()

    # The session's remembered area (no ZIP on the URL) depends on the cookie too.
    with client.session_transaction() as s:
        s["listings_geo_zip"] = "92694"
        s["listings_geo_radius"] = 50
    from backend.listings.geo_session import listings_geo_kwargs_from_session

    with client.session_transaction() as s:
        remembered = listings_geo_kwargs_from_session(s)
    if remembered.get("zip_code"):
        r = client.get("/api/listings/page")
        assert r.status_code == 200 and r.headers["Cache-Control"] == "private, no-cache"


def test_api_page_is_answered_from_a_memory_cache_until_the_data_moves(area, client, monkeypatch):
    from backend.db.repositories import grid_cards_repo as gc

    _fill_store()
    first = client.get("/api/listings/page?zip=92694&radius=50")
    assert first.status_code == 200

    def boom(*_a, **_k):
        raise AssertionError("second identical request must not query")

    monkeypatch.setattr(gc, "cards_page_near", boom)
    again = client.get("/api/listings/page?zip=92694&radius=50")
    assert again.status_code == 200 and again.get_data() == first.get_data()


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
    from backend.utils import ip_rate_limit

    _fill_store()
    ip_rate_limit._events.clear()  # earlier tests' page requests share this IP's window
    monkeypatch.setattr(Config, "RATE_LIMIT_LISTINGS_PAGE_PER_MIN", 2)
    codes = [client.get(f"/api/listings/page?zip=92694&radius=50&page={p}").status_code for p in (1, 2, 3, 4)]
    assert codes[:2] == [200, 200] and 429 in codes[2:]
    # A page already in the memory cache costs no budget.
    assert client.get("/api/listings/page?zip=92694&radius=50&page=1").status_code == 200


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
    conn = sqlite3.connect(str(area.path))
    try:
        hidden = {r[0] for r in conn.execute("SELECT id FROM cars WHERE dealer_id = 'near-motors-test'")}
    finally:
        conn.close()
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
