"""Regression tests for the D_scanner audit bundle (scanner write path, specials, locks, fleet roster).

One section per finding id. Each test fails on the code as it was before the fix.
"""
from __future__ import annotations

import sqlite3

import pytest

from backend.scanner import database as sdb
from backend.scanner.database import upsert_vehicles
from backend.scanner.identifier_gate import drop_ungated_vehicles, gate_reason

# ---------------------------------------------------------------------------
# SCAN-07 / NUM-02: non-finite and out-of-range numerics never raise
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad", ["inf", "-inf", "Infinity", "1e400", "1e999", float("inf"), float("-inf"), "nan"])
def test_coerce_mileage_non_finite_is_none(bad):
    from backend.scanner.upsert.rows import coerce_mileage

    assert coerce_mileage(bad) is None


@pytest.mark.parametrize("bad", ["inf", "-inf", "Infinity", "1e400", float("inf"), "nan"])
def test_coerce_msrp_non_finite_is_none(bad):
    from backend.scanner.upsert.rows import coerce_msrp

    assert coerce_msrp(bad) is None


def test_coerce_mileage_int4_ceiling_and_unchanged_values():
    from backend.scanner.upsert.rows import coerce_mileage, coerce_msrp

    assert coerce_mileage(9999999999) is None
    assert coerce_mileage("12345678901") is None
    assert coerce_mileage(2_147_483_648) is None
    assert coerce_mileage(2_147_483_647) == 2_147_483_647
    assert coerce_mileage("-5") is None
    # correct inputs are unchanged
    assert coerce_mileage("12,345") == 12345
    assert coerce_mileage(0) == 0
    assert coerce_mileage("45000.7") == 45000
    assert coerce_mileage(None) is None
    assert coerce_mileage("  ") is None
    assert coerce_msrp("31,5") is None  # unparseable stays NULL
    assert coerce_msrp("31500.4") == 31500


def test_norm_int_and_field_clean_and_mileage_band_survive_non_finite():
    from backend.parsers.base import norm_int
    from backend.utils.field_clean import clean_car_row_dict
    from backend.utils.market_price import mileage_band

    assert norm_int("1e999") == 0
    assert norm_int(float("inf")) == 0
    assert norm_int("1,234") == 1234
    assert mileage_band("inf") == "unknown"
    assert mileage_band(float("inf")) == "unknown"
    assert mileage_band(30000) == "25-50k"
    out = clean_car_row_dict({"mpg_city": "inf", "mpg_highway": "1e999", "cylinders": float("inf")})
    assert out["mpg_city"] is None and out["mpg_highway"] is None and out["cylinders"] is None
    assert clean_car_row_dict({"mpg_city": "25", "cylinders": "6"})["cylinders"] == 6


# ---------------------------------------------------------------------------
# SCAN-02 / NUM-03: the VIN is canonical (upper-case, real characters) at the write choke point
# ---------------------------------------------------------------------------

UP = "1HGCM82633A004352"
LOW = UP.lower()


@pytest.fixture()
def db(tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    monkeypatch.setenv("INVENTORY_DB_PATH", str(db_path))
    from backend.db import inventory_db as inv

    monkeypatch.setattr(inv, "DB_PATH", str(db_path))
    monkeypatch.setattr(sdb, "_vin_owner_table_ready", False)
    monkeypatch.delenv("SCANNER_VIN_OWNER_GUARD_HOURS", raising=False)
    return str(db_path)


def _car(vin, dealer_id="a-com", **kw):
    return {
        "vin": vin, "title": "t", "year": 2003, "make": "Honda", "model": "Accord", "price": 20000,
        "dealer_id": dealer_id, "dealer_name": dealer_id, "dealer_url": f"https://{dealer_id}", **kw,
    }


def _rows(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute("SELECT vin, dealer_id FROM cars ORDER BY vin").fetchall()
    finally:
        conn.close()


def test_same_vin_in_two_cases_is_one_row(db):
    upsert_vehicles([_car(UP)])
    upsert_vehicles([_car(LOW, price=19000)])
    assert _rows(db) == [(UP, "a-com")]


def test_same_vin_in_two_cases_within_one_batch_is_one_row(db):
    n = upsert_vehicles([_car(UP), _car(f" {LOW} ", price=19000)])
    assert n == 1
    assert _rows(db) == [(UP, "a-com")]


def test_lowercase_vin_of_another_dealer_hits_the_owner_guard(db):
    upsert_vehicles([_car(UP, "dealer-a")])
    stats: dict = {}
    upsert_vehicles([_car(LOW, "dealer-b")], stats)
    assert stats["vin_owner_conflicts"] == 1
    assert _rows(db) == [(UP, "dealer-a")]


@pytest.mark.parametrize(
    "vin, reason",
    [
        ("unknown-123456789", "vin_invalid_chars"),
        ("unknown1234567890", "vin_placeholder"),
        ("UNKNOWN1234567890", "vin_placeholder"),
        ("1HGCM826 3A004352", "vin_invalid_chars"),
        ("1HGCM82633A00435-", "vin_invalid_chars"),
        ("00000000000000000", "vin_placeholder"),
        ("1HGCM82633A00435٣", "vin_invalid_chars"),
    ],
)
def test_placeholder_and_junk_vins_are_refused_with_a_reason(db, vin, reason):
    assert gate_reason(_car(vin)) == reason
    stats: dict = {}
    upsert_vehicles([_car(UP)])  # creates the table; only this row may be stored
    assert upsert_vehicles([_car(vin)], stats) == 0
    assert stats["identifier_gate_refused"] == {reason: 1}
    assert _rows(db) == [(UP, "a-com")]


def test_gate_canonicalizes_vin_in_place_and_still_keeps_i_o_q():
    v = _car(f"  {LOW}\n")
    assert gate_reason(v) is None
    assert v["vin"] == UP
    assert gate_reason(_car("1HGCM8263IA004352")) is None  # D-N17b: I/O/Q kept on purpose
    kept, refused = drop_ungated_vehicles([_car(LOW), _car("short")])
    assert [k["vin"] for k in kept] == [UP]
    assert refused == {"vin_length_not_17": 1}


# ---------------------------------------------------------------------------
# SCAN-03: manifest roster dealer_id is the same canonical id the cars table uses
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url, expected",
    [
        ("https://www.FordOfX.com/", "fordofx-com"),
        ("http://foo.com:8080/inv", "foo-com"),
        ("www.foo.com", "foo-com"),
        ("foo.com?x=1", "foo-com"),
        ("foo.com#frag", "foo-com"),
        ("https://WWW.FORDHAWAII.COM", "fordhawaii-com"),
        ("  https://www.longotoyota.com/new-inventory/index.htm  ", "longotoyota-com"),
        ("HTTPS://Sub.Dealer.Co.uk/x", "sub-dealer-co-uk"),
        ("", ""),
        (None, ""),
    ],
)
def test_manifest_host_to_dealer_id_is_canonical(url, expected):
    from backend.scanner.manifest import _host_to_dealer_id

    assert _host_to_dealer_id(url) == expected


def test_manifest_host_to_dealer_id_matches_the_dealership_page_twin_on_every_roster_url():
    import json
    from pathlib import Path

    from backend.routes.dealership_page import _host_to_dealer_id as page_id
    from backend.scanner.manifest import _host_to_dealer_id as manifest_id

    dealers = json.loads((Path(__file__).resolve().parents[2] / "dealers.json").read_text(encoding="utf-8"))
    assert len(dealers) > 1000
    bad = [d["url"] for d in dealers if d.get("url") and manifest_id(d["url"]) != (page_id(d["url"]) or "")]
    assert bad == [], bad[:5]


# ---------------------------------------------------------------------------
# OPS-08: DB rosters come back in dealer_id order, so index-modulo shards agree between processes
# ---------------------------------------------------------------------------


class _CapturingConn:
    def __init__(self):
        self.sql: list[str] = []

    def cursor(self):
        outer = self

        class _Cur:
            def execute(self, sql, *a, **k):
                outer.sql.append(sql)

            def fetchall(self):
                return []

        return _Cur()

    def close(self):
        pass


@pytest.mark.parametrize("loader", ["_load_active_inventory_dealers", "_load_scannable_dealers"])
def test_db_rosters_are_ordered_by_dealer_id(monkeypatch, loader):
    import backend.db.inventory_db as inv
    import backend.scanner.manifest as m

    conn = _CapturingConn()
    monkeypatch.setattr(inv, "get_conn", lambda: conn)
    monkeypatch.setattr(m, "_attach_shared_host_identity", lambda entries: entries)
    getattr(m, loader)()
    (roster_sql,) = [s for s in conn.sql if "FROM cars" in s]
    assert "ORDER BY" in roster_sql.upper()
    assert roster_sql.upper().rstrip().rstrip(";").split("ORDER BY")[-1].split(",")[0].strip().endswith("DEALER_ID")


# ---------------------------------------------------------------------------
# OPS-05: a dealer named twice in SCAN_DEALERS is scanned in one shard only
# ---------------------------------------------------------------------------


def test_scan_dealers_duplicates_are_dropped_keeping_order(monkeypatch):
    from backend.scripts import fleet_scan

    monkeypatch.setenv("SCAN_DEALERS", "a-com, b-com ,a-com,,c-com,b-com")
    monkeypatch.delenv("SCAN_FLEET", raising=False)
    assert fleet_scan.load_roster() == ["a-com", "b-com", "c-com"]


def test_make_shards_never_places_a_dealer_in_two_shards():
    from backend.scripts.fleet_scan import make_shards

    shards = make_shards(["a", "a", "b"], 8, {})
    flat = [d for s in shards for d in s]
    assert sorted(flat) == ["a", "b"]
    assert make_shards([], 4, {}) == []


# ---------------------------------------------------------------------------
# SCAN-04 / NUM-07: a bare comma before "miles per year" never raises; one bad card never drops the page
# ---------------------------------------------------------------------------

_LONE_COMMA_CARD = (
    '<div class="special-offer"><h3>New 2026 Kia K4 LXS</h3>'
    "<p>Lease for $199 per month for 36 months, miles per year apply. $2,999 due at signing</p></div>"
)


def test_specials_lone_comma_miles_per_year_gives_none_not_a_crash():
    from backend.scanner.specials.extract import extract_offers_from_html

    offers = extract_offers_from_html(_LONE_COMMA_CARD, "https://x.com/specials")
    assert len(offers) == 1
    assert offers[0]["mileage_per_year"] is None
    assert offers[0]["payment"] == 199.0
    assert offers[0]["due_at_signing"] == 2999.0


def test_specials_fine_print_taxes_comma_miles_per_year():
    from backend.scanner.specials.extract import extract_offers_from_html

    html = (
        '<div class="special-offer"><h3>New 2026 Kia K4 LXS</h3>'
        "<p>Lease offer for $299 per month. Plus taxes, miles per year apply. $3,999 due at signing.</p></div>"
    )
    (o,) = extract_offers_from_html(html, "u")
    assert o["mileage_per_year"] is None and o["payment"] == 299.0


@pytest.mark.parametrize(
    "text, expected",
    [("10,000 miles per year", 10000), ("12000 miles/year", 12000), ("7,500 mi a year", None), ("15,000 miles annually", 15000)],
)
def test_specials_mileage_per_year_still_parses(text, expected):
    from backend.scanner.specials.extract import extract_offers_from_html

    html = f'<div class="special-offer"><h3>New 2026 Kia K4</h3><p>Lease $199 per month for 36 months. {text}.</p></div>'
    (o,) = extract_offers_from_html(html, "u")
    assert o["mileage_per_year"] == expected


def test_specials_one_bad_card_does_not_drop_the_other_cards(monkeypatch):
    import backend.scanner.specials.extract as ex

    real = ex._offer_from_card
    calls = {"n": 0}

    def flaky(card, source_url):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ValueError("boom")
        return real(card, source_url)

    monkeypatch.setattr(ex, "_offer_from_card", flaky)
    html = (
        '<div class="special-offer"><h3>New 2026 Kia K4</h3><p>Lease $199 per month for 36 months.</p></div>'
        '<div class="special-offer"><h3>New 2026 Kia EV6</h3><p>Lease $299 per month for 36 months.</p></div>'
    )
    offers = ex.extract_offers_from_html(html, "u")
    assert [o["payment"] for o in offers] == [299.0]


def test_scan_dealer_specials_reports_an_extract_failure_instead_of_raising(monkeypatch):
    from backend.scanner.specials import scan as sc
    from backend.scanner.specials.fetch import SpecialsFetchResult, SpecialsPage

    page = SpecialsPage(url="https://x.com/specials", status=200, html="<html></html>")
    monkeypatch.setattr(sc, "fetch_specials_pages", lambda *a, **k: SpecialsFetchResult("d-com", "https://x.com", [page]))

    def boom(*a, **k):
        raise ValueError("invalid literal")

    monkeypatch.setattr(sc, "extract_offers_from_html", boom)
    res = sc.scan_dealer_specials("d-com", "https://x.com", store=False)
    assert res.pages_ok == 1 and res.offers == []
    assert res.error and res.error.startswith("ValueError")


# ---------------------------------------------------------------------------
# SCAN-08: ShopperExpress VDP builder takes an ImageObject / list image
# ---------------------------------------------------------------------------

_SE_VIN = "1HGCM82633A004352"


def _se_vehicle(**extra):
    from backend.scanner.scrapers.shopperexpress import _build_vehicle_from_vdp_schemas

    schema = {"@type": "Vehicle", "vehicleIdentificationNumber": _SE_VIN, "model": "Accord", **extra}
    return _build_vehicle_from_vdp_schemas([schema], "https://d.example/vdp/1", "d-com", "D", "https://d.example")


@pytest.mark.parametrize(
    "image",
    [
        "https://x/y.jpg",
        ["https://x/y.jpg", "https://x/z.jpg"],
        {"@type": "ImageObject", "url": "https://x/y.jpg"},
        {"@type": "ImageObject", "contentUrl": "https://x/y.jpg"},
        [{"@type": "ImageObject", "url": "https://x/y.jpg"}],
        ["", {"@type": "ImageObject", "url": "https://x/y.jpg"}],
    ],
)
def test_shopperexpress_image_shapes(image):
    v = _se_vehicle(image=image)
    assert v["image_url"] == "https://x/y.jpg"
    assert v["gallery"] == ["https://x/y.jpg"]


@pytest.mark.parametrize("image", [None, "", [], {}, {"@type": "ImageObject"}, 12])
def test_shopperexpress_no_usable_image(image):
    v = _se_vehicle(image=image)
    assert v["image_url"] is None and v["gallery"] == []


def test_shopperexpress_vdp_build_failure_is_logged_and_does_not_raise(monkeypatch, caplog):
    import asyncio

    import backend.scanner.scrapers.shopperexpress as se

    class _Resp:
        status = 200

        async def text(self, **_kw):
            return '<script type="application/ld+json">{"@type":"Vehicle","vehicleIdentificationNumber":"%s"}</script>' % _SE_VIN

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class _Session:
        def get(self, *a, **k):
            return _Resp()

    def boom(*a, **k):
        raise KeyError(0)

    monkeypatch.setattr(se, "_build_vehicle_from_vdp_schemas", boom)

    async def run():
        return await se._fetch_vdp_page(_Session(), asyncio.Semaphore(1), "https://d.example/vdp/9", "d-com", "D", "https://d.example")

    with caplog.at_level("WARNING", logger="scanner"):
        assert asyncio.run(run()) is None
    assert any("https://d.example/vdp/9" in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------
# CONC-05: one VIN's failure does not abort the listing gap-fill stage
# ---------------------------------------------------------------------------


def test_gap_fill_continues_past_a_failing_vin(monkeypatch):
    import backend.scanner.post_scan.gap_fill as gf

    visited: list[str] = []

    def fake_get(vin):
        visited.append(vin)
        if vin == "VIN3":
            raise RuntimeError("bad row / transient db error")
        return None

    monkeypatch.setattr(gf, "get_car_by_vin", fake_get)
    monkeypatch.setenv("SCANNER_HEAL_WORKERS", "1")
    stats = gf.run_listing_gap_fill_for_vins([f"VIN{i}" for i in range(1, 7)])
    assert stats["errors"] == 1
    assert visited == [f"VIN{i}" for i in range(1, 7)]
    assert stats["vins_input"] == 6


# ---------------------------------------------------------------------------
# CONC-06: team_velocity recover_dealer survives a truncated VDP response
# ---------------------------------------------------------------------------


class _FakeTvConn:
    def __init__(self, fail_on_update: int | None = None):
        self.updates = 0
        self.commits = 0
        self.fail_on_update = fail_on_update

    def cursor(self):
        outer = self

        class _Cur:
            def execute(self, sql, params=()):
                outer.updates += 1
                if outer.fail_on_update and outer.updates == outer.fail_on_update:
                    raise RuntimeError("db error")

        return _Cur()

    def commit(self):
        self.commits += 1

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _tv_setup(monkeypatch, conn, n_rows, fetched, fail_url=None, delay=0.0):
    import http.client
    import time

    import backend.db.incomplete_listings_db as ild
    import backend.db.inventory_db as inv
    import backend.parsers.team_velocity as tv

    rows = [(i, f"VIN{i}", f"https://tv.example/vdp/{i}", None, None, None) for i in range(1, n_rows + 1)]
    monkeypatch.setattr(tv, "_rows_needing_completion", lambda dealer_id, limit: rows)

    def fake_complete(url):
        fetched.append(url)
        if delay:
            time.sleep(delay)
        if url == fail_url:
            raise http.client.IncompleteRead(b"abc", 100)
        return {"gallery": [f"{url}/1.jpg", f"{url}/2.jpg"], "carfax_url": None}

    monkeypatch.setattr(tv, "complete_from_vdp", fake_complete)
    monkeypatch.setattr(inv, "db_conn", lambda *a, **k: conn)
    monkeypatch.setattr(ild, "sync_incomplete_listing_for_car_id", lambda cid: None)
    return tv


def test_recover_dealer_counts_an_incomplete_read_as_one_error(monkeypatch):
    conn = _FakeTvConn()
    fetched: list[str] = []
    tv = _tv_setup(monkeypatch, conn, 5, fetched, fail_url="https://tv.example/vdp/3")
    stats = tv.recover_dealer("tv-com", workers=1, pace_seconds=0)
    assert stats["errors"] == 1 and stats["fetched"] == 4 and stats["rows_patched"] == 4
    assert len(fetched) == 5
    assert conn.updates == 4 and conn.commits >= 1  # the patches around the bad fetch were committed


def test_recover_dealer_db_error_commits_pending_patches_and_stops_the_queue(monkeypatch):
    conn = _FakeTvConn(fail_on_update=3)
    fetched: list[str] = []
    tv = _tv_setup(monkeypatch, conn, 12, fetched, delay=0.05)
    with pytest.raises(RuntimeError, match="db error"):
        tv.recover_dealer("tv-com", workers=1, pace_seconds=0)
    assert conn.commits == 1  # patches made before the failure are kept
    assert len(fetched) <= 6, f"the queued fetches kept running: {len(fetched)}"


# ---------------------------------------------------------------------------
# SCAN-06 / CONC-09 / OPS-07: the scan lock never lets two processes both hold it
# ---------------------------------------------------------------------------


def _dead_pid() -> int:
    import subprocess
    import sys

    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    return p.pid


def test_fresh_empty_lock_file_counts_as_held(tmp_path):
    import backend.scanner.scan_lock as sl

    lock = tmp_path / "scanner.lock"
    lock.write_text("")  # a starter that has created the file and not written its pid yet
    assert sl.acquire_scan_lock(lock) is False
    assert lock.exists() and lock.read_text() == ""


def test_old_empty_or_garbage_lock_file_is_reclaimed(tmp_path):
    import os
    import time

    import backend.scanner.scan_lock as sl

    for content in ("", "not-a-pid"):
        lock = tmp_path / "scanner.lock"
        lock.write_text(content)
        old = time.time() - 60
        os.utime(lock, (old, old))
        assert sl.acquire_scan_lock(lock) is True
        assert sl.current_lock_holder(lock) == os.getpid()
        sl.release_scan_lock(lock)
        assert not lock.exists()


def test_dead_holder_is_reclaimed_and_live_holder_is_not(tmp_path):
    import os

    import backend.scanner.scan_lock as sl

    lock = tmp_path / "scanner.lock"
    lock.write_text(str(_dead_pid()))
    assert sl.acquire_scan_lock(lock) is True
    assert sl.current_lock_holder(lock) == os.getpid()
    lock.write_text(str(os.getppid()))  # a live process that is not us
    assert sl.acquire_scan_lock(lock) is False
    assert lock.read_text() == str(os.getppid())


def test_lock_file_is_published_with_its_pid_already_written(tmp_path, monkeypatch):
    import os

    import backend.scanner.scan_lock as sl

    seen: list[tuple[str, str]] = []
    real_link = os.link

    def spying_link(src, dst, **kw):
        seen.append((str(dst), open(src).read()))
        return real_link(src, dst, **kw)

    monkeypatch.setattr(sl.os, "link", spying_link)
    lock = tmp_path / "scanner.lock"
    assert sl.acquire_scan_lock(lock) is True
    assert seen == [(str(lock), str(os.getpid()))], "the lock must never be visible empty"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["scanner.lock"], "no temp file may be left behind"


def test_stale_reclaim_is_serialized_by_the_reclaim_guard(tmp_path, monkeypatch):
    import fcntl
    import os

    import backend.scanner.scan_lock as sl

    lock = tmp_path / "scanner.lock"
    dead = _dead_pid()
    lock.write_text(str(dead))
    monkeypatch.setattr(sl, "_RECLAIM_GUARD_WAIT_SEC", 0.2)
    fd = os.open(tmp_path / "scanner.lock.reclaim", os.O_CREAT | os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)  # another process is mid-reclaim
        assert sl.acquire_scan_lock(lock) is False
        assert lock.read_text() == str(dead), "the stale file must be left for the reclaimer that holds the guard"
    finally:
        os.close(fd)
    assert sl.acquire_scan_lock(lock) is True


def test_only_one_of_several_racing_processes_gets_the_lock(tmp_path):
    import subprocess
    import sys
    from pathlib import Path

    repo = Path(__file__).resolve().parents[2]
    lock = tmp_path / "scanner.lock"
    lock.write_text(str(_dead_pid()))
    go, done = tmp_path / "go", tmp_path / "done"
    script = (
        "import sys, time, pathlib\n"
        "from backend.scanner.scan_lock import acquire_scan_lock\n"
        "go, done, lock = (pathlib.Path(a) for a in sys.argv[1:4])\n"
        "print('READY', flush=True)\n"
        "while not go.exists():\n"
        "    time.sleep(0.005)\n"
        "print('ACQ', acquire_scan_lock(lock), flush=True)\n"
        "t0 = time.time()\n"
        "while not done.exists() and time.time() - t0 < 30:\n"
        "    time.sleep(0.02)\n"
    )
    procs = [
        subprocess.Popen([sys.executable, "-c", script, str(go), str(done), str(lock)], cwd=str(repo),
                         stdout=subprocess.PIPE, text=True)
        for _ in range(5)
    ]
    try:
        for p in procs:
            assert p.stdout.readline().strip() == "READY"
        go.write_text("1")
        results = [p.stdout.readline().strip() for p in procs]
    finally:
        done.write_text("1")
        for p in procs:
            p.wait(timeout=30)
    assert sorted(results) == ["ACQ False"] * 4 + ["ACQ True"], results


def test_pipeline_lock_holder_check_treats_permission_error_as_alive(tmp_path, monkeypatch):
    import backend.scanner.pipeline.runner as runner

    lock = tmp_path / "scanner.lock"
    lock.write_text("4242")
    monkeypatch.setattr(runner, "LOCK_FILE", lock)

    def kill(pid, sig):
        raise PermissionError(1, "Operation not permitted")

    monkeypatch.setattr(runner.os, "kill", kill)
    assert runner._lock_holder_alive() == 4242

    def gone(pid, sig):
        raise ProcessLookupError(3, "No such process")

    monkeypatch.setattr(runner.os, "kill", gone)
    assert runner._lock_holder_alive() is None


# ---------------------------------------------------------------------------
# OPS-10: run_discovery_capture only believes a capture report written by THIS probe run
# ---------------------------------------------------------------------------


@pytest.fixture()
def capture_env(tmp_path, monkeypatch):
    import importlib.util
    from types import SimpleNamespace

    import backend.scanner.pipeline.runner as runner

    monkeypatch.setattr(runner, "LOG_ROOT", tmp_path / "logs")
    real_find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util, "find_spec", lambda name, *a, **k: SimpleNamespace() if name == "playwright" else real_find_spec(name, *a, **k)
    )
    d = tmp_path / "logs" / "abc-com"
    d.mkdir(parents=True)
    (d / "capture_20261213T030000+0000.json").write_text('{"recipes_after": 3, "records": 120, "endpoints": [1, 2, 3]}')
    return runner, d


def _fake_probe(monkeypatch, runner, *, rc, writes=None):
    from types import SimpleNamespace

    def run(cmd, **kw):
        if writes:
            name, body = writes
            (runner.LOG_ROOT / "abc-com" / name).write_text(body)
        return SimpleNamespace(returncode=rc, stdout="Traceback (most recent call last):\nRuntimeError: browser crashed\n")

    monkeypatch.setattr(runner.subprocess, "run", run)


def test_capture_ignores_a_stale_report_when_the_probe_wrote_none(capture_env, monkeypatch):
    runner, _ = capture_env
    _fake_probe(monkeypatch, runner, rc=1)
    out = runner.run_discovery_capture("abc-com")
    assert out["recipes_after"] == 0
    assert "records" not in out and "endpoints" not in out
    assert out["rc"] == 1 and "without a capture report" in out["error"]


def test_capture_reads_the_report_this_probe_wrote(capture_env, monkeypatch):
    runner, _ = capture_env
    _fake_probe(monkeypatch, runner, rc=0, writes=("capture_20261214T030000+0000.json",
                                                   '{"recipes_after": 2, "records": 40, "endpoints": [1]}'))
    out = runner.run_discovery_capture("abc-com")
    assert out["recipes_after"] == 2 and out["records"] == 40 and out["endpoints"] == 1
    assert "error" not in out


# ---------------------------------------------------------------------------
# SCAN-01: a recipe walk that ends on a failed page is retried, then flagged incomplete,
# and an incomplete feed retires nothing
# ---------------------------------------------------------------------------

_D = "walk-dealer-com"


@pytest.fixture()
def walk_env(tmp_path, monkeypatch):
    """A tmp recipe dir, dict-backed scan hints and no retry sleeps."""
    import backend.scanner.recipes as rec
    from backend.scanner import recipe_store

    monkeypatch.setattr(rec, "RECIPES_DIR", tmp_path / "recipes")
    monkeypatch.setattr(rec, "_REPLAY_RETRY_BACKOFF_S", 0.0)
    store: dict[str, dict] = {}
    monkeypatch.setattr(recipe_store, "get_scan_hints", lambda d: dict(store.get(d) or {}))

    def _set(d, hints, *, merge=True):
        base = dict(store.get(d) or {}) if merge else {}
        base.update({k: v for k, v in hints.items() if v is not None})
        store[d] = base
        return True

    monkeypatch.setattr(recipe_store, "set_scan_hints", _set)
    monkeypatch.setattr(recipe_store, "db_load_recipes", lambda *a, **k: [])
    monkeypatch.setattr(recipe_store, "db_save_recipes", lambda *a, **k: None)
    return rec


def _walk_recipe(total=200):
    from backend.scanner.network_observer import CapturedEndpoint
    from backend.scanner.recipes import load_recipes, promote_from_ledger

    ep = CapturedEndpoint(
        url="https://websites-search.api.carscommerce.inc/api/v1/listings/1/search", method="POST",
        content_type="application/json", post_data_sample='{"page":1,"perPage":20}', reason="legacy",
        sniffed=False, vehicle_rows=20, total_count=total, auth_headers={"authorization": "Bearer k"},
    )
    promote_from_ledger(_D, "dealer_dot_com", [ep])
    return load_recipes(_D)[0]


def _walk_vehicle(i):
    return {"vin": f"1HGBH41JXMN10{i:04d}", "year": 2024, "make": "Honda", "model": "Civic", "price": 30000 + i}


def _page_payload(p, per_page=20, last_page=10, total=200):
    if p > last_page:
        return 200, {"inventory": []}
    out = {"inventory": [_walk_vehicle((p - 1) * per_page + i) for i in range(per_page)]}
    if total:
        out["pageInfo"] = {"totalCount": total}
    return 200, out


def _walk(rec, cov=None):
    import asyncio

    return asyncio.run(
        rec.try_fetch_via_recipes(_D, "dealer_dot_com", "https://dealer.example", "Dealer", union=True, coverage_out=cov)
    )


def test_walk_failing_on_page_7_is_flagged_incomplete(walk_env, monkeypatch):
    rec = walk_env
    _walk_recipe()
    calls: list[int] = []

    def fake(recipe, body, base_url, url=None):
        calls.append(body["page"])
        return (503, None) if body["page"] == 7 else _page_payload(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(rec, cov)
    assert hit is not None and hit[1] == 120  # the rows seen are still returned
    assert cov["incomplete"] == 1.0
    assert calls.count(7) == 1 + rec._REPLAY_PAGE_RETRIES  # retried before giving up


def test_a_transient_503_is_retried_to_a_complete_walk(walk_env, monkeypatch):
    rec = walk_env
    _walk_recipe()
    calls: list[int] = []

    def fake(recipe, body, base_url, url=None):
        calls.append(body["page"])
        if body["page"] == 7 and calls.count(7) == 1:
            return 503, None
        return _page_payload(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(rec, cov)
    assert hit is not None and hit[1] == 200
    assert "incomplete" not in cov
    assert calls.count(7) == 2


def test_a_cdn_html_page_is_retried_and_flagged(walk_env, monkeypatch):
    rec = walk_env
    _walk_recipe()
    monkeypatch.setattr(rec, "_replay_request", lambda recipe, body, base_url, url=None: (
        (200, None) if body["page"] == 4 else _page_payload(body["page"])))
    cov: dict = {}
    hit = _walk(rec, cov)
    assert hit[1] == 60 and cov["incomplete"] == 1.0


def test_page_cap_with_more_lot_remaining_is_flagged(walk_env, monkeypatch):
    rec = walk_env
    _walk_recipe(total=200)
    monkeypatch.setattr(rec, "_MAX_REPLAY_PAGES", 3)
    monkeypatch.setattr(rec, "_replay_request", lambda recipe, body, base_url, url=None: _page_payload(body["page"]))
    cov: dict = {}
    hit = _walk(rec, cov)
    assert hit[1] == 60 and cov["incomplete"] == 1.0


def test_a_complete_walk_is_not_flagged(walk_env, monkeypatch):
    rec = walk_env
    _walk_recipe()
    monkeypatch.setattr(rec, "_replay_request", lambda recipe, body, base_url, url=None: _page_payload(body["page"]))
    cov: dict = {}
    hit = _walk(rec, cov)
    assert hit[1] == 200 and "incomplete" not in cov


@pytest.mark.parametrize("end_status", [404, 400, 422])
def test_a_feed_that_ends_with_a_4xx_page_is_not_flagged(walk_env, monkeypatch, end_status):
    """No total in the payload: the walk ends on the server's "no such page" answer, which is normal."""
    rec = walk_env
    _walk_recipe(total=0)

    def fake(recipe, body, base_url, url=None):
        return _page_payload(body["page"], last_page=3, total=0) if body["page"] <= 3 else (end_status, None)

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(rec, cov)
    assert hit[1] == 60 and "incomplete" not in cov


def test_feed_step_records_the_flag_and_does_not_let_a_partial_walk_replace_the_browser(monkeypatch):
    import asyncio

    import backend.scanner.recipes as rec
    from backend.scanner.phases.dealer_run_steps.feed import fetch_recipe_feed
    from backend.scanner.phases.dealer_run_steps.state import DealerRun, new_result

    monkeypatch.setenv("SCANNER_ALLOW_BROWSER", "1")

    async def _fetch(dealer_id, provider, base_url, dealer_name, *, union=False, coverage_out=None, **kw):
        coverage_out.update({"price": 1.0, "trim": 1.0, "exterior_color": 1.0, "n": 120, "incomplete": 1.0})
        return [("https://dealer.example/api", {"inventory": []})], 120

    monkeypatch.setattr(rec, "try_fetch_via_recipes", _fetch)
    monkeypatch.setattr(rec, "last_known_vin_count", lambda d: 120)
    run = DealerRun(
        dealer={"dealer_id": _D}, name="Walk Dealer", url="https://dealer.example", provider="dealer_dot_com",
        dealer_id=_D, result=new_result(_D, "Walk Dealer", "dealer_dot_com"), t0=0.0,
    )
    asyncio.run(fetch_recipe_feed(run))
    assert run.result["recipe_incomplete"] is True
    assert run.result["recipe_fetch"] == "partial"  # 120/120 known would otherwise be "full"
    assert "incomplete" not in run.result["recipe_coverage"]
    assert run.intercept_records  # the rows seen are still written


def test_scanner_reconcile_retires_nothing_on_an_incomplete_feed():
    from backend.scanner.inventory_reconcile import reconcile_dealer_inventory_after_scan

    stats = {"deduped_rows": 120, "recipe_incomplete": True}
    out = reconcile_dealer_inventory_after_scan("walk-dealer-com", "https://dealer.example", {"1HGBH41JXMN100001"}, stats)
    assert out["ran"] is False and out["marked_inactive"] == 0
    assert out["skipped_reason"] == "partial_feed"
    assert stats["reconcile"]["skipped_reason"] == "partial_feed"


def test_pipeline_reconcile_retires_nothing_on_an_incomplete_feed():
    from backend.scanner.pipeline.reconcile import reconcile_dealer

    class _NoDb:
        def __getattr__(self, name):
            raise AssertionError("an incomplete feed must not touch the database")

    out = reconcile_dealer(_NoDb(), _D, "2026-12-01T00:00:00+00:00", 200, 120, "ok", feed_incomplete=True)
    assert out["eligible"] is False and out["retired"] == 0
    assert "partial_feed" in out["reason"]


def test_incomplete_flag_travels_through_the_scan_summary_to_assess(tmp_path, monkeypatch):
    import json

    from backend.db.repositories import dealers_repo

    captured: list[tuple] = []

    class _Cur:
        def execute(self, sql, params=()):
            if "INSERT INTO scan_runs" in sql:
                captured.append(params)

    class _Conn:
        def cursor(self):
            return _Cur()

        def commit(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(dealers_repo, "db_conn", lambda *a, **k: _Conn())
    monkeypatch.setattr(dealers_repo, "ensure_scan_runs_table", lambda cur: None)
    dealers_repo.record_scan_outcomes(
        [{"dealer_id": _D, "recipe_incomplete": True}, {"dealer_id": "other-com"}], finished_at="2026-12-15T00:00:00+00:00"
    )
    summaries = [json.loads(p[-1]) for p in captured]
    assert [s["recipe_incomplete"] for s in summaries] == [True, False]
