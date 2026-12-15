"""Connector tools: filters, paging, caps, the area cache, get_vehicle eligibility (offline: the data layer is faked)."""

from __future__ import annotations

import json
import socket
import threading
import time

import pytest

from backend.config import Config
from backend.connector import tools
from backend.utils import ip_rate_limit
from backend.tests.test_connector_fields import make_card, make_row, sentinel_card_and_row


class FakeScope:
    def __init__(self, cards, partial=False):
        self._cards = cards
        self.partial = partial

    def cards_json(self):
        return [json.dumps(c) for c in self._cards]


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    tools.SCOPE_CACHE.clear()
    ip_rate_limit.clear_rate_limit_state()
    monkeypatch.setattr("backend.db.geo.zip_to_coords", lambda z: (35.2, -80.8) if z != "00000" else None)
    monkeypatch.setattr(tools, "_slots", threading.BoundedSemaphore(tools.MAX_INFLIGHT))  # a leaked slot must not cross tests
    yield
    tools.SCOPE_CACHE.clear()
    ip_rate_limit.clear_rate_limit_state()


@pytest.fixture
def area(monkeypatch):
    """Install a fake ``cards_near``; the test sets ``area.cards``. Counts builds in ``area.calls``."""
    state = type("Area", (), {})()
    state.cards, state.calls, state.partial = [], [], False

    def fake_cards_near(lat, lon, radius, **kw):
        state.calls.append((lat, lon, radius, kw))
        return FakeScope(list(state.cards), state.partial)

    monkeypatch.setattr("backend.db.repositories.grid_cards_repo.cards_near", fake_cards_near)
    return state


def cars(n=30):
    out = []
    for i in range(1, n + 1):
        out.append(make_card(i, distance_miles=float(i), price=10000 + i * 100))
    return out


def search(**args):
    args.setdefault("zip", "28173")
    return tools.run_tool("search_vehicles", args)


# --- validation -----------------------------------------------------------------------------------------------


@pytest.mark.parametrize("args", [
    {}, {"zip": 28173}, {"zip": "2817"}, {"zip": "28173-1"}, {"zip": "abcde"}, {"zip": None},
    {"zip": "28173", "bogus": 1},
    {"zip": "28173", "radius_miles": "far"}, {"zip": "28173", "radius_miles": True},
    {"zip": "28173", "radius_miles": float("nan")}, {"zip": "28173", "radius_miles": float("inf")},
    {"zip": "28173", "limit": float("nan")}, {"zip": "28173", "max_price": True},
    {"zip": "28173", "makes": "x" * 41}, {"zip": "28173", "makes": ["a"] * 11}, {"zip": "28173", "makes": [1]},
    {"zip": "28173", "makes": {"a": 1}}, {"zip": "28173", "makes": [""]},
    {"zip": "28173", "condition": "salvage"}, {"zip": "28173", "trim_contains": 5},
    {"zip": "28173", "cursor": "not-a-cursor"}, {"zip": "28173", "cursor": 5},
    {"zip": "28173", "makes": ["???"]}, {"zip": "28173", "makes": ["Honda", "---"]}, {"zip": "28173", "models": ["/"]},
    {"zip": "28173", "fuel_types": ["."]}, {"zip": "28173", "trim_contains": "-"},
])
def test_bad_search_arguments_are_tool_errors(area, args):
    with pytest.raises(tools.ToolError):
        tools.run_tool("search_vehicles", args)
    assert area.calls == [], "validation must happen before any data is read"


@pytest.mark.parametrize("key", ["radius_miles", "limit", "max_price", "max_mileage", "min_year", "max_year"])
@pytest.mark.parametrize("huge", [10**400, -(10**400), float("1e999"), float("-inf")], ids=["bigint", "neg-bigint", "inf", "neg-inf"])
def test_huge_numbers_are_clamped_or_refused_never_an_unexpected_error(area, key, huge):
    area.cards = cars(30)
    try:
        out = search(**{key: huge})
    except tools.ToolError:
        return  # a non-finite float is refused with a message the model can read
    assert out["count"] <= tools.MAX_PAGE and out["area"]["radius_miles"] <= tools.RADIUS_MAX


def test_unknown_zip_is_a_tool_error(area):
    with pytest.raises(tools.ToolError, match="not found"):
        search(zip="00000")


def test_arguments_must_be_an_object():
    with pytest.raises(tools.ToolError):
        tools.run_tool("search_vehicles", ["zip"])
    with pytest.raises(KeyError):
        tools.run_tool("nope", {})


# --- search ---------------------------------------------------------------------------------------------------


def test_search_is_nearest_first_and_pages(area):
    area.cards = list(reversed(cars(30)))  # the store's order must not matter
    out = search(limit=10)
    assert [v["id"] for v in out["vehicles"]] == list(range(1, 11))
    assert out["has_more"] and out["count"] == 10 and out["ordering"] == "nearest first"
    out2 = search(limit=10, cursor=out["next_cursor"])
    assert [v["id"] for v in out2["vehicles"]] == list(range(11, 21))
    out3 = search(limit=10, cursor=out2["next_cursor"])
    assert [v["id"] for v in out3["vehicles"]] == list(range(21, 26))  # 25 miles is the default radius
    assert not out3["has_more"] and out3["next_cursor"] is None
    assert len(area.calls) == 1, "one area build serves every page"


def test_radius_is_exact_but_the_scope_is_snapped_up(area):
    area.cards = cars(60)
    out = search(radius_miles=12, limit=25)
    assert max(v["distance_miles"] for v in out["vehicles"]) <= 12 and out["count"] == 12
    assert area.calls[0][2] == 25.0, "a 12 mile radius reads the 25 mile scope"
    assert out["area"] == {"zip": "28173", "radius_miles": 12.0}


def test_radius_is_clamped_to_fifty(area):
    area.cards = cars(80)
    out = search(radius_miles=500, limit=25)
    assert out["area"]["radius_miles"] == 50.0 and area.calls[0][2] == 50.0
    assert search(radius_miles=1)["area"]["radius_miles"] == 5.0


def test_limit_is_clamped_and_total_window_is_one_hundred(area):
    area.cards = [make_card(i, distance_miles=(i % 49) + 0.5) for i in range(1, 400)]
    out = search(radius_miles=50, limit=9999)
    assert out["count"] == 25
    seen, cursor, pages = [], None, 0
    while True:
        out = search(radius_miles=50, limit=25, **({"cursor": cursor} if cursor else {}))
        seen += [v["id"] for v in out["vehicles"]]
        pages += 1
        cursor = out["next_cursor"]
        if not cursor:
            break
    assert len(seen) == 100 and len(set(seen)) == 100 and pages == 4
    assert "limit_note" in out


@pytest.mark.parametrize("change", [
    {"zip": "28203"}, {"radius_miles": 10}, {"makes": ["Honda"]}, {"models": ["CRV"]}, {"trim_contains": "xle"},
    {"min_year": 2020}, {"max_year": 2022}, {"max_price": 30000}, {"max_mileage": 90000}, {"fuel_types": ["Hybrid"]},
    {"body_styles": ["SUV"]}, {"drivetrains": ["AWD"]}, {"condition": "new"},
])
def test_a_cursor_is_bound_to_every_part_of_its_search(area, change):
    area.cards = cars(30)
    out = search(limit=5)
    with pytest.raises(tools.ToolError, match="cursor"):
        search(limit=5, cursor=out["next_cursor"], **change)
    assert search(limit=5, cursor=out["next_cursor"])["count"] == 5, "the same search accepts its own cursor"


@pytest.mark.parametrize("payload", [
    {"o": -1}, {"o": True}, {"o": 100}, {"o": 10**9}, {"o": "5"}, {"o": 1.5}, {"o": 1, "h": "wrong"}, [], "x", {"h": "x"}, 5, None,
])
def test_tampered_cursors_are_refused(area, payload):
    import base64

    area.cards = cars(30)
    digest = tools._digest("28173", 25.0, tools._filters({}))
    body = payload if not isinstance(payload, dict) or "h" in payload else {**payload, "h": digest}
    raw = base64.urlsafe_b64encode(json.dumps(body).encode()).decode()
    with pytest.raises(tools.ToolError, match="cursor"):
        search(cursor=raw)


def test_oversized_and_malformed_cursors_are_refused(area):
    area.cards = cars(5)
    for raw in ("A" * 81, "!!!", "", "e30="):
        with pytest.raises(tools.ToolError, match="cursor"):
            search(cursor=raw)


def test_filters(area):
    area.cards = [
        make_card(1, distance_miles=1, make="Toyota", model="RAV4", year=2021, price=25000, mileage=30000),
        make_card(2, distance_miles=2, make="Honda", model="CR-V", year=2019, price=21000, mileage=60000, fuel_type="Gasoline", drivetrain="FWD", body_style="SUV"),
        make_card(3, distance_miles=3, make="Toyota", model="Camry", year=2022, price=None, mileage=None, body_style="Sedan", condition="New", is_cpo=False),
        make_card(4, distance_miles=4, make="Toyota", model="RAV4", year=2023, price=33000, mileage=9000, condition="Certified Pre-Owned", is_cpo=True, trim="Limited"),
        make_card(5, distance_miles=5, make="Mercedes-Benz", model="GLC 300", year=2020, price=30000, mileage=1000, price_note=None),
    ]
    ids = lambda **kw: [v["id"] for v in search(**kw)["vehicles"]]
    assert ids(makes=["toyota"]) == [1, 3, 4]
    assert ids(makes=["Mercedes Benz"]) == [5]
    assert ids(makes=["Toyota"], models=["rav4"]) == [1, 4]
    assert ids(min_year=2021, max_year=2022) == [1, 3]
    assert ids(max_price=25000) == [1, 2], "a car with no price never matches a price cap"
    assert ids(max_mileage=30000) == [1, 4, 5], "a car with no mileage never matches a mileage cap"
    assert ids(fuel_types=["gasoline"]) == [2]
    assert ids(drivetrains=["FWD"]) == [2]
    assert ids(body_styles=["sedan"]) == [3]
    assert ids(trim_contains="limit") == [4]
    assert ids(condition="new") == [3]
    assert ids(condition="cpo") == [4]
    assert ids(condition="used") == [1, 2, 4, 5], "used includes certified"
    assert ids(makes=["Toyota"], max_price=30000, min_year=2021) == [1]


def test_fuel_body_and_drivetrain_filters_match_the_vocabulary_exactly(area):
    area.cards = [
        make_card(1, distance_miles=1, fuel_type="Hybrid", body_style="Minivan", drivetrain="AWD"),
        make_card(2, distance_miles=2, fuel_type="Plug-In Hybrid", body_style="Van", drivetrain="4WD"),
        make_card(3, distance_miles=3, fuel_type="Electric", body_style="SUV", drivetrain="FWD"),
    ]
    ids = lambda **kw: [v["id"] for v in search(**kw)["vehicles"]]
    assert ids(fuel_types=["Hybrid"]) == [1], "Hybrid must not return Plug-In Hybrid"
    assert ids(fuel_types=["plug-in hybrid"]) == [2]
    assert ids(body_styles=["Van"]) == [2], "Van must not return Minivan"
    assert ids(body_styles=["Minivan", "SUV"]) == [1, 3]
    assert ids(drivetrains=["WD"]) == [] and ids(drivetrains=["AWD", "4WD"]) == [1, 2]


def test_certified_follows_the_listing_condition_in_search_results(area):
    area.cards = [
        make_card(1, distance_miles=1, condition="Certified", is_cpo=False),
        make_card(2, distance_miles=2, condition="Used", is_cpo=False),
    ]
    assert [v["id"] for v in search(condition="cpo")["vehicles"]] == [1]
    assert [v["certified"] for v in search()["vehicles"]] == [True, False]


def test_filters_fold_accents_and_fullwidth_letters_on_both_sides(area):
    area.cards = [
        make_card(1, distance_miles=1, make="Škoda", model="Fabia"),
        make_card(2, distance_miles=2, make="Toyota", model="Café"),
    ]
    ids = lambda **kw: [v["id"] for v in search(**kw)["vehicles"]]
    assert ids(makes=["Skoda"]) == [1] and ids(makes=["Škoda"]) == [1]
    assert ids(makes=["Ｔoyota"]) == [2], "a fullwidth T is still a T"
    assert ids(models=["cafe"]) == [2] and ids(models=["Café"]) == [2]


def test_payment_listed_price_never_satisfies_a_price_cap(area):
    area.cards = [make_card(1, distance_miles=1, price=122, payment_listed=True)]
    out = search(max_price=30000)
    assert out["vehicles"] == []


def test_ineligible_cards_never_appear(area):
    area.cards = [make_card(1, distance_miles=1), make_card(2, distance_miles=2, dealer_id="dealer-portal-9"),
                  make_card(3, distance_miles=3, public_incomplete=True)]
    assert [v["id"] for v in search()["vehicles"]] == [1]


def test_partial_scope_is_flagged_and_cached_briefly(area, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(tools, "_clock", lambda: now[0])
    area.cards, area.partial = cars(3), True
    assert search()["results_may_be_incomplete"] is True
    now[0] += tools.PARTIAL_TTL_S + 1
    area.partial = False
    assert "results_may_be_incomplete" not in search()
    assert len(area.calls) == 2


def test_area_cache_ttl_and_per_key(area, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(tools, "_clock", lambda: now[0])
    area.cards = cars(3)
    search(); search(); search(zip="28203")
    assert len(area.calls) == 2
    now[0] += tools.SCOPE_TTL_S + 1
    search()
    assert len(area.calls) == 3


def test_area_cache_is_bounded(area, monkeypatch):
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_BUILD_PER_MIN", 1000)
    area.cards = cars(2)
    for z in range(10000, 10000 + tools.SCOPE_MAX_ENTRIES + 3):
        search(zip=str(z))
    assert len(tools.SCOPE_CACHE._items) <= tools.SCOPE_MAX_ENTRIES


def test_area_builds_are_rate_limited_and_cached_hits_are_free(area, monkeypatch):
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_BUILD_PER_MIN", 2)
    area.cards = cars(2)
    search(zip="10001"); search(zip="10002")
    with pytest.raises(tools.ToolError, match="busy"):
        search(zip="10003")
    search(zip="10001")  # cached: no build, no error


def test_a_slow_search_becomes_a_tool_error(area, monkeypatch):
    area.cards = [make_card(i, distance_miles=1.0, make="Ford") for i in range(1, 5000)]
    ticks = iter(range(0, 10_000_000, 5))
    monkeypatch.setattr(tools, "_clock", lambda: float(next(ticks)))
    with pytest.raises(tools.ToolError, match="too long"):
        search(makes=["Toyota"])


def test_bad_card_json_is_skipped(monkeypatch):
    class Scope(FakeScope):
        def cards_json(self):
            return ["{not json", json.dumps(make_card(1, distance_miles=1)), json.dumps([1, 2])]

    monkeypatch.setattr("backend.db.repositories.grid_cards_repo.cards_near", lambda *a, **k: Scope([]))
    assert [v["id"] for v in search()["vehicles"]] == [1]


def test_the_area_cache_is_capped_by_total_cars_too(monkeypatch):
    monkeypatch.setattr(tools, "SCOPE_MAX_CARS", 10)
    cache = tools._ScopeCache()
    for n, zip_code in enumerate(("10001", "10002", "10003")):
        cache.get(zip_code, 25.0, lambda z, r: ([{"id": i} for i in range(6)], False))
    assert sum(len(e[2]) for e in cache._items.values()) <= 10 and len(cache._items) == 1, "the newest area stays, older ones go"


def test_one_build_per_area_when_two_threads_ask_at_once():
    calls: list[int] = []
    release = threading.Event()

    def slow_loader(zip_code, radius):
        calls.append(1)
        release.wait(5)
        return [{"id": 1}], False

    cache = tools._ScopeCache()
    results: list = []
    threads = [threading.Thread(target=lambda: results.append(cache.get("28173", 25.0, slow_loader))) for _ in range(2)]
    for t in threads:
        t.start()
    time.sleep(0.3)  # both are now inside get(); without the per-key lock the second would be building too
    release.set()
    for t in threads:
        t.join(5)
    assert len(calls) == 1 and len(results) == 2


# --- concurrency ----------------------------------------------------------------------------------------------


def _slots_all_free() -> bool:
    got = 0
    try:
        while tools._slots.acquire(blocking=False):
            got += 1
        return got == tools.MAX_INFLIGHT
    finally:
        for _ in range(got):
            tools._slots.release()


def test_a_slot_is_released_after_a_tool_error_and_after_an_unexpected_failure(area, monkeypatch):
    for _ in range(tools.MAX_INFLIGHT + 2):
        with pytest.raises(tools.ToolError):
            tools.run_tool("search_vehicles", {"zip": "bad"})
    assert _slots_all_free()

    def boom(args):
        raise RuntimeError("unexpected")

    monkeypatch.setitem(tools.TOOLS["list_makes_models"], "fn", boom)
    for _ in range(tools.MAX_INFLIGHT + 2):
        with pytest.raises(RuntimeError):
            tools.run_tool("list_makes_models", {})
    assert _slots_all_free()




def test_a_third_concurrent_call_is_refused_without_waiting(area):
    area.cards = cars(2)
    for _ in range(tools.MAX_INFLIGHT):
        assert tools._slots.acquire(blocking=False)
    try:
        with pytest.raises(tools.Busy):
            search()
    finally:
        for _ in range(tools.MAX_INFLIGHT):
            tools._slots.release()
    assert search()["count"] == 2


# --- get_vehicle ----------------------------------------------------------------------------------------------


@pytest.fixture
def one_car(monkeypatch):
    state = type("One", (), {})()
    state.rows, state.calls = [make_row()], []

    def fake_search_cars(**kw):
        state.calls.append(kw)
        return list(state.rows)

    monkeypatch.setattr("backend.db.repositories.search_repo.search_cars", fake_search_cars)
    monkeypatch.setattr("backend.db.repositories.listings_repo.serialize_cars_for_listings_grid",
                        lambda rows: [make_card(int(r["id"]), dealer_id=r.get("dealer_id", "acmetoyota-com")) for r in rows])
    return state


def test_get_vehicle_by_id_hides_flagged_and_incomplete(one_car):
    out = tools.run_tool("get_vehicle", {"id": 1})
    assert out["vehicle"]["id"] == 1 and out["vehicle"]["vin"] == "1HGCM82633A004352"
    kw = one_car.calls[0]
    assert kw["candidate_ids"] == [1] and kw["include_flagged"] is False and kw["include_incomplete"] is False and kw["limit"] == 1
    assert "vin" not in kw and "zip_code" not in kw


def test_get_vehicle_by_vin_lowercase_ok(one_car):
    out = tools.run_tool("get_vehicle", {"vin": " 1hgcm82633a004352 "})
    assert out["vehicle"]["vin"] == "1HGCM82633A004352"
    kw = one_car.calls[0]
    assert kw["vin"] == "1HGCM82633A004352" and "candidate_ids" not in kw
    assert kw["include_flagged"] is False and kw["include_incomplete"] is False and kw["limit"] == 1


@pytest.mark.parametrize("args", [
    {}, {"id": 1, "vin": "1HGCM82633A004352"}, {"id": 0}, {"id": -3}, {"id": True}, {"id": "7"}, {"id": 1.5},
    {"id": 2**60}, {"vin": "short"}, {"vin": "1HGCM82633A00435I"}, {"vin": 12345678901234567}, {"vin": ""},
    {"id": 1, "extra": 1},
])
def test_get_vehicle_bad_arguments_never_query(one_car, args):
    with pytest.raises(tools.ToolError):
        tools.run_tool("get_vehicle", args)
    assert one_car.calls == []


def test_get_vehicle_not_found_cases(one_car):
    one_car.rows = []
    with pytest.raises(tools.ToolError, match="No active listing"):
        tools.run_tool("get_vehicle", {"id": 1})
    one_car.rows = [make_row(id=2)]  # a row that is not the one asked for is never served
    with pytest.raises(tools.ToolError, match="No active listing"):
        tools.run_tool("get_vehicle", {"id": 1})
    one_car.rows = [make_row(vin="2HGCM82633A004352")]
    with pytest.raises(tools.ToolError, match="No active listing"):
        tools.run_tool("get_vehicle", {"vin": "1HGCM82633A004352"})


def test_get_vehicle_refuses_seller_posted_rows(one_car):
    one_car.rows = [make_row(dealer_id="dealer-portal-7")]
    with pytest.raises(tools.ToolError, match="No active listing"):
        tools.run_tool("get_vehicle", {"id": 1})
    with pytest.raises(tools.ToolError, match="No active listing"):
        tools.run_tool("get_vehicle", {"vin": "1HGCM82633A004352"})


def _db_car(i, **kw):
    row = dict(
        id=i, vin=f"1HGCM82633A0043{i:02d}", year=2021, make="Toyota", model="RAV4", trim="XLE", price=25000, mileage=30000,
        dealer_id="acme-com", dealer_name="Acme", dealer_url="https://www.acme.com", image_url="https://img.example.com/a.jpg",
        condition="Used", body_style="SUV", fuel_type="Gasoline", drivetrain="AWD", title="2021 Toyota RAV4 XLE",
        description="DESCSENTINEL", internal_notes="NOTESENTINEL", carfax_url="https://carfax.example/x", stock_number="S1",
        listing_active=1,
    )
    row.update(kw)
    return row


def test_get_vehicle_against_the_real_search_layer(sqlite_inventory, monkeypatch):
    """The real ``search_cars``, no fakes for it: a seller-posted, flagged, inactive and publicly incomplete listing
    are each refused by id and by VIN. (Which rows count as incomplete comes from a separate index; row 5 is put in
    it here, and a control call proves the row is otherwise visible.)"""
    from backend.db.repositories import data_quality_repo as dq
    from backend.db.repositories.search_repo import search_cars

    sqlite_inventory.add_cars([
        _db_car(1),
        _db_car(2, dealer_id="dealer-portal-7"),
        _db_car(3, marked_for_review=1),
        _db_car(4, listing_active=0),
        _db_car(5),
    ])
    monkeypatch.setattr(dq, "_incomplete_index_snapshot_for_listings", lambda: dq._IncompleteIndexSnapshot(ids=frozenset({5})))
    # Controls: without the connector's flags the search layer would serve the flagged and the incomplete rows.
    assert [r["id"] for r in search_cars(candidate_ids=[3], include_flagged=True, include_incomplete=False, limit=1)] == [3]
    assert [r["id"] for r in search_cars(candidate_ids=[5], include_flagged=False, include_incomplete=True, limit=1)] == [5]

    served = tools.run_tool("get_vehicle", {"id": 1})["vehicle"]
    assert served["id"] == 1 and served["vin"] == "1HGCM82633A004301" and served["stock_number"] == "S1"
    assert tools.run_tool("get_vehicle", {"vin": "1HGCM82633A004301"})["vehicle"]["id"] == 1
    blob = json.dumps(served)
    assert "DESCSENTINEL" not in blob and "NOTESENTINEL" not in blob and "carfax" not in blob
    for i in (2, 3, 4, 5):
        with pytest.raises(tools.ToolError, match="No active listing"):
            tools.run_tool("get_vehicle", {"id": i})
        with pytest.raises(tools.ToolError, match="No active listing"):
            tools.run_tool("get_vehicle", {"vin": f"1HGCM82633A0043{i:02d}"})
    with pytest.raises(tools.ToolError, match="No active listing"):
        tools.run_tool("get_vehicle", {"id": 999})


def test_no_tool_returns_a_value_it_may_not_copy(area, one_car, facets, monkeypatch):
    """Design section 10: run every tool on rows whose every non-allowlisted column holds a unique sentinel and walk
    the whole JSON response."""
    card, row, banned = sentinel_card_and_row()
    area.cards = [dict(card, distance_miles=1.0)]
    one_car.rows = [row]
    monkeypatch.setattr("backend.db.repositories.listings_repo.serialize_cars_for_listings_grid", lambda rows: [dict(card) for _ in rows])
    blob = "\n".join(json.dumps(out) for out in (
        search(),
        tools.run_tool("get_vehicle", {"id": 1}),
        tools.run_tool("get_vehicle", {"vin": "1HGCM82633A004352"}),
        tools.run_tool("list_makes_models", {"make": "Toyota"}),
    ))
    assert "SENTINELZQ" not in blob, sorted(k for k, v in banned.items() if v in blob)
    assert "VIN-SHOULD-NOT-APPEAR" not in blob


# --- list_makes_models ----------------------------------------------------------------------------------------


@pytest.fixture
def facets(monkeypatch):
    data = {
        "makes": ["Honda", "Toyota", "Mercedes-Benz"], "fuel_types": ["Gasoline", "Hybrid"],
        "body_styles": ["SUV", "Sedan"], "drivetrains": ["AWD", "FWD"],
        "model_rows": [("Toyota", "RAV4"), ("Toyota", "Camry"), ("Honda", "CR-V")],
        "car_rows": [("Toyota", "RAV4", "XLE", "VIN-SHOULD-NOT-APPEAR")],
    }
    monkeypatch.setattr("backend.db.repositories.listings_repo.get_filter_options", lambda: dict(data))
    return data


def test_list_makes_models(facets):
    out = tools.run_tool("list_makes_models", {})
    assert out["makes"] == ["Honda", "Toyota", "Mercedes-Benz"] and out["drivetrains"] == ["AWD", "FWD"]
    assert "models" not in out and "VIN-SHOULD-NOT-APPEAR" not in json.dumps(out)
    out = tools.run_tool("list_makes_models", {"make": "toyota"})
    assert out["models"] == ["RAV4", "Camry"] and out["make"] == "toyota"
    assert tools.run_tool("list_makes_models", {"make": "Zzz"})["models"] == []
    with pytest.raises(tools.ToolError):
        tools.run_tool("list_makes_models", {"make": 3})
    with pytest.raises(tools.ToolError):
        tools.run_tool("list_makes_models", {"bogus": 1})


# --- registry and egress --------------------------------------------------------------------------------------


def test_tool_definitions_are_read_only_and_closed():
    defs = tools.tool_definitions()
    assert [d["name"] for d in defs] == ["search_vehicles", "get_vehicle", "list_makes_models"]
    for d in defs:
        assert d["annotations"]["readOnlyHint"] is True and d["annotations"]["destructiveHint"] is False
        assert d["inputSchema"]["type"] == "object" and d["inputSchema"]["additionalProperties"] is False
        assert "untrusted" in d["description"]
    assert tools.TOOLS["search_vehicles"]["inputSchema"]["required"] == ["zip"]


def test_tools_make_no_network_connection(area, one_car, facets, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("a connector tool opened a socket")

    import urllib.request

    monkeypatch.setattr(socket, "socket", boom)
    monkeypatch.setattr(socket, "create_connection", boom)
    monkeypatch.setattr(socket, "getaddrinfo", boom)
    monkeypatch.setattr(urllib.request, "urlopen", boom)
    area.cards = cars(3)
    assert search()["count"] == 3
    assert tools.run_tool("get_vehicle", {"id": 1})["vehicle"]["id"] == 1
    assert tools.run_tool("list_makes_models", {})["makes"]
