"""A recipe replay that stops paginating early must not retire the cars it never reached.

The replay keeps the VINs it collected (they are real and still get upserted), but
it reports the stop through ``replay_out["truncated"]``; both scan paths carry that
to reconcile as ``feed_truncated`` and reconcile then retires nothing for that run.
A replay that reaches the end of the lot (total reached, an empty page, a 404 past
the last page) behaves exactly as before.
"""
from __future__ import annotations

import asyncio

import pytest

import backend.scanner.delta_scan as ds
import backend.scanner.recipes as rec
from backend.scanner import inventory_reconcile as ir
from backend.scanner.network_observer import CapturedEndpoint
from backend.scanner.recipes import load_recipes, promote_from_ledger

PER_PAGE = 20
TOTAL = 100


@pytest.fixture(autouse=True)
def _env(tmp_path, monkeypatch):
    monkeypatch.setattr(rec, "RECIPES_DIR", tmp_path / "recipes")
    # File-side recipes only: the dealer_recipes mirror is shared across tests.
    monkeypatch.setenv("RECIPES_DB_DISABLED", "1")
    monkeypatch.setattr(ir, "ensure_cars_table_columns", lambda cur: None)
    monkeypatch.delenv("SCANNER_RECONCILE_MIN_COVERAGE", raising=False)
    monkeypatch.setenv("SCANNER_RECONCILE", "1")


def _vin(i: int) -> str:
    return f"1HGBH41JXMN1{i:05d}"


def _vehicle(i: int) -> dict:
    return {"vin": _vin(i), "year": 2024, "make": "Honda", "model": "Civic",
            "price": 30000 + i, "condition": "Used"}


def _recipe(dealer_id: str, total: int | None = TOTAL) -> None:
    ep = CapturedEndpoint(
        url="https://websites-search.api.carscommerce.inc/api/v1/listings/1/search",
        method="POST", content_type="application/json",
        post_data_sample='{"page":1,"perPage":20}', reason="legacy", sniffed=False,
        vehicle_rows=PER_PAGE, total_count=total, auth_headers={"authorization": "Bearer k"},
    )
    promote_from_ledger(dealer_id, "dealer_dot_com", [ep])
    assert load_recipes(dealer_id)


def _feed(monkeypatch, *, stop_page: int | None, stop_status: int, total_in_payload: bool = True):
    """Pages 1..5 hold 20 cars each; page ``stop_page`` answers ``stop_status``."""
    def fake_request(recipe, body, base_url, url=None):
        page = body["page"]
        if stop_page is not None and page >= stop_page:
            return stop_status, None
        rows = [_vehicle((page - 1) * PER_PAGE + i) for i in range(PER_PAGE)] if page <= 5 else []
        payload = {"inventory": rows}
        if total_in_payload:
            payload["totalCount"] = TOTAL
        return 200, payload

    monkeypatch.setattr(rec, "_replay_request", fake_request)


def _replay(dealer_id: str, **kw):
    out: dict = {}
    hit = asyncio.run(rec.try_fetch_via_recipes(
        dealer_id, "dealer_dot_com", "https://dealer.example", "Dealer", replay_out=out, **kw))
    return hit, out


class _NoDb:
    """A reconcile that must not touch the database gets this as its connection."""

    def __getattr__(self, name):
        raise AssertionError(f"reconcile used the database ({name}) on a truncated feed")


@pytest.fixture()
def lot(pg_db, monkeypatch):
    """TOTAL active used cars for dealer ``d`` on a real Postgres."""
    from backend.scanner import database as sdb

    monkeypatch.setattr(sdb, "_vin_owner_table_ready", False)
    pg_db.add_cars([
        {"vin": _vin(i), "dealer_id": "d", "dealer_url": "https://d.example", "condition": "Used",
         "title": "2024 Honda Civic"}
        for i in range(TOTAL)
    ])
    return pg_db


def _active(env) -> int:
    with env.connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM cars WHERE dealer_id = 'd' AND listing_active = 1").fetchone()[0]


def _seen(records) -> set[str]:
    return {v["vin"] for _u, body in records for v in body["inventory"]}


@pytest.mark.parametrize("status", [429, 503, 500, 408, 0, 403, 401])
@pytest.mark.parametrize("union", [False, True])
def test_replay_cut_short_by_a_transient_failure_is_flagged(monkeypatch, status, union):
    _recipe("partial-replay-d1")
    _feed(monkeypatch, stop_page=4, stop_status=status)
    hit, out = _replay("partial-replay-d1", union=union)
    assert hit is not None, "the VINs already collected are still returned"
    records, n = hit
    assert n == 60 and len(records) == 3
    assert out["truncated"] == f"http_{status} after 3 page(s)"


@pytest.mark.parametrize("union", [False, True])
def test_complete_replay_is_not_flagged_and_unchanged(monkeypatch, union):
    _recipe("partial-replay-d2")
    _feed(monkeypatch, stop_page=None, stop_status=200)
    hit, out = _replay("partial-replay-d2", union=union)
    assert out == {}
    records, n = hit
    assert n == TOTAL and len(records) == 5
    # The same call without replay_out returns the same thing.
    again = asyncio.run(rec.try_fetch_via_recipes("partial-replay-d2", "dealer_dot_com", "https://dealer.example",
                                                  "Dealer", union=union))
    assert again == hit


@pytest.mark.parametrize("status", [404, 400, 410])
def test_pagination_ending_on_a_client_error_is_the_normal_end(monkeypatch, status):
    """Several platforms answer 404/400 past the last page: that is not a truncation."""
    _recipe("partial-replay-d3", total=None)
    _feed(monkeypatch, stop_page=6, stop_status=status, total_in_payload=False)
    hit, out = _replay("partial-replay-d3")
    assert out == {}
    assert hit[1] == TOTAL


@pytest.mark.parametrize("status", [503, 429, 403])
def test_error_after_a_short_last_page_is_the_normal_end(monkeypatch, status):
    """Some platforms answer an error past their last page; a short page before it
    shows the lot ended there, so the replay is complete."""
    _recipe("partial-replay-d6", total=None)

    def fake_request(recipe, body, base_url, url=None):
        page = body["page"]
        if page >= 4:
            return status, None
        n = PER_PAGE if page < 3 else 5
        return 200, {"inventory": [_vehicle((page - 1) * PER_PAGE + i) for i in range(n)]}

    monkeypatch.setattr(rec, "_replay_request", fake_request)
    hit, out = _replay("partial-replay-d6", union=True)
    assert out == {}
    assert hit[1] == 2 * PER_PAGE + 5


def test_error_after_full_pages_is_still_a_truncation(monkeypatch):
    _recipe("partial-replay-d7", total=None)
    _feed(monkeypatch, stop_page=3, stop_status=503, total_in_payload=False)
    _hit, out = _replay("partial-replay-d7")
    assert out["truncated"] == "http_503 after 2 page(s)"


def test_failure_on_page_one_is_not_a_partial_success(monkeypatch):
    _recipe("partial-replay-d4")
    _feed(monkeypatch, stop_page=1, stop_status=429)
    hit, out = _replay("partial-replay-d4")
    assert hit is None and out == {}


def test_reconcile_skips_a_truncated_feed_without_touching_the_database():
    seen = {_vin(i) for i in range(60)}
    stats = {"deduped_rows": 60, "feed_truncated": "http_429 after 3 page(s)"}
    res = ir.reconcile_dealer_inventory_after_scan("d", "https://d.example", seen, stats,
                                                   scraped_conditions={"used"}, _conn=_NoDb())
    assert res["ran"] is False and res["marked_inactive"] == 0
    assert res["skipped_reason"].startswith("truncated_feed")
    assert stats["reconcile"]["skipped_reason"] == res["skipped_reason"]


@pytest.mark.pg
def test_reconcile_of_a_complete_feed_still_retires_unseen_cars(lot):
    seen = {_vin(i) for i in range(60)}
    res = ir.reconcile_dealer_inventory_after_scan("d", "https://d.example", seen, {"deduped_rows": 60},
                                                   scraped_conditions={"used"})
    assert res["ran"] is True and res["marked_inactive"] == 40
    assert _active(lot) == 60


@pytest.mark.pg
@pytest.mark.parametrize("stop_page,expect_active", [(4, TOTAL), (None, TOTAL)])
def test_replay_then_reconcile_end_to_end(monkeypatch, lot, stop_page, expect_active):
    """Real replay + real reconcile: page 4 of 5 answers 429 (nothing retired), or the
    whole lot is replayed (nothing missing, so nothing retired either)."""
    _recipe("partial-replay-d5")
    _feed(monkeypatch, stop_page=stop_page, stop_status=429)
    hit, out = _replay("partial-replay-d5", union=True)
    records, n = hit
    stats = {"deduped_rows": n}
    if out.get("truncated"):
        stats["feed_truncated"] = out["truncated"]
    res = ir.reconcile_dealer_inventory_after_scan("d", "https://d.example", _seen(records), stats,
                                                   scraped_conditions={"used"})
    assert res["marked_inactive"] == 0
    assert _active(lot) == expect_active


def _patch_delta(monkeypatch, *, truncated: str | None, upserts: list):
    rows = [_vehicle(i) for i in range(90)]

    async def _fetch(dealer_id, provider, base_url, dealer_name, **kw):
        if truncated and kw.get("replay_out") is not None:
            kw["replay_out"]["truncated"] = truncated
        return [("https://d.example/api", {"x": 1})], len(rows)

    monkeypatch.setattr("backend.scanner.recipes.try_fetch_via_recipes", _fetch)
    monkeypatch.setattr("backend.parsers.parse", lambda *a, **k: [dict(r) for r in rows])
    monkeypatch.setattr(ds, "_active_count", lambda dealer_id: TOTAL)
    monkeypatch.setenv("SCANNER_VDP_DB_MERGE", "0")
    monkeypatch.setenv("SCANNER_POST_LISTING_GAP_FILL", "0")

    class _FakeCoordinator:
        async def upsert_vehicles(self, vehicles, stats=None):
            upserts.append(list(vehicles))
            return len(vehicles)

    monkeypatch.setattr("backend.scanner.inventory_write.InventoryWriteCoordinator", _FakeCoordinator)


def _delta_dealer() -> dict:
    return {"dealer_id": "d", "url": "https://d.example", "name": "D", "provider": "dealer_dot_com"}


@pytest.mark.pg
def test_delta_scan_upserts_a_truncated_replay_but_retires_nothing(monkeypatch, lot):
    upserts: list = []
    _patch_delta(monkeypatch, truncated="http_429 after 4 page(s)", upserts=upserts)
    out = asyncio.run(ds.delta_scan_dealer(_delta_dealer()))
    assert out["upserted"] == 90 and len(upserts[0]) == 90
    assert out["feed_truncated"] == "http_429 after 4 page(s)"
    assert out["reconcile"]["skipped_reason"].startswith("truncated_feed")
    assert _active(lot) == TOTAL


@pytest.mark.pg
def test_delta_scan_complete_replay_reconciles_as_before(monkeypatch, lot):
    upserts: list = []
    _patch_delta(monkeypatch, truncated=None, upserts=upserts)
    out = asyncio.run(ds.delta_scan_dealer(_delta_dealer()))
    assert "feed_truncated" not in out
    assert out["reconcile"]["marked_inactive"] == 10
    assert _active(lot) == 90


def test_full_scan_feed_step_carries_the_truncation_to_the_result(monkeypatch):
    from backend.scanner.phases.dealer_run_steps.feed import fetch_recipe_feed
    from backend.scanner.phases.dealer_run_steps.state import DealerRun, new_result

    async def _fetch(dealer_id, provider, base_url, dealer_name, **kw):
        kw["replay_out"]["truncated"] = "http_503 after 2 page(s)"
        return [("https://d.example/api", {"inventory": []})], 40

    monkeypatch.setattr(rec, "try_fetch_via_recipes", _fetch)
    monkeypatch.setattr(rec, "last_known_vin_count", lambda d: 100)
    run = DealerRun(dealer={"dealer_id": "d", "url": "https://d.example", "name": "D"},
                    name="D", url="https://d.example", provider="dealer_dot_com", dealer_id="d",
                    result=new_result("d", "D", "dealer_dot_com"), t0=0.0)
    asyncio.run(fetch_recipe_feed(run))
    assert run.result["feed_truncated"] == "http_503 after 2 page(s)"
    assert run.intercept_records, "the collected pages are still the scan's feed"
