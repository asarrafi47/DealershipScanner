"""Review fixes, bundle R_A_scanner: the scrubber, the run kind of a published run, the cloud client, recipe replay
retries and incomplete walks, the apply canary and the data-vin card regex.

One section per finding id. All offline: a memory store, stubbed replay requests, fake tar exports.
"""

from __future__ import annotations

import asyncio
import importlib.util
import io
import json
import shutil
import tarfile
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.parsers import html_cards
from backend.scanner import recipes as rec
from backend.scanner.loop import bundle, scrub, store as loop_store
from backend.scripts import fleet_scan, ops_publisher, ops_tick as tick, ops_tick_wiring as wiring
from backend.tests.test_auditfix_e_loopops import FakeIO, NAME, NEW, OLD

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "ops_publish"
SHARDS = {"s0": "scan_2026_11_03_s0", "s1": "scan_2026_11_03_s3", "s2": "scan_2026_11_03_s6"}
STAMP = "2026-11-03T12:00:00Z"


# --- SCANNER-01: the JWT pattern is linear -----------------------------------------------------------------------------


def test_scanner01_a_600_kib_body_of_eyj_repeats_is_scrubbed_in_linear_time():
    body = "eyJaaaa-" * (600 * 1024 // 8)
    start = time.perf_counter()
    out, counts = scrub.scrub_text(body, {})
    assert time.perf_counter() - start < 0.5
    assert out == body and counts["header_value"] == 0


@pytest.mark.parametrize("body", [
    pytest.param(("eyJaaaa-" * 500 + ".") * 150, id="a dot at the end of every long run"),
    pytest.param(("eyJaaaa-" * 500 + "." + "eyJaaaa-" * 500 + " ") * 75, id="two runs, the second without a closing dot"),
    pytest.param("eyJ" * 200_000, id="bare eyJ repeats"),
    pytest.param("eyJaaaa-" * 74_000 + ".bbbbbbb.cccc", id="a long run with a token-looking tail"),
])
def test_scanner01_other_hostile_shapes_stay_fast(body):
    start = time.perf_counter()
    scrub.scrub_text(body, {})
    assert time.perf_counter() - start < 0.5


def test_scanner01_tokens_are_still_redacted_including_long_payloads_and_glued_prefixes():
    token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl"
    big = "eyJhbGciOiJIUzI1NiJ9." + "eyJ" + "a" * 6000 + "." + "sig" * 20
    for text in (f"error {token} end", f'{{"t":"{token}"}}', f"x-{token}", f"a-b-c-{token}", f"body {big} end"):
        out, counts = scrub.scrub_text(text, {})
        assert "eyJ" not in out and counts["header_value"] == 1, text
    assert scrub.scrub_text(f"x-{token}", {})[0] == "x-" + scrub.PARAM_MARK  # the glued prefix is kept


# --- SCANNER-08: ordinary words after a header-like name are not credentials ---------------------------------------


@pytest.mark.parametrize("line", [
    "- dealer-auth: dead (HTTP 401) since 2026-11-02",
    "primary_key=vin",
    "price-key: 12",
    "Cookie: consent banner blocks page 1",
    "x-session: 1",
    "dealer_sid: gone",
    "auth: none required; session=expired; max_tokens: 100",
])
def test_scanner08_diagnostic_prose_is_left_alone(line):
    out, counts = scrub.scrub_text(line, {})
    assert out == line and sum(counts.values()) == 0


@pytest.mark.parametrize("line, leaked", [
    ("x-session: abcdef0123456789abcdef", "abcdef0123456789abcdef"),
    ("dealer-auth: Basic dXNlcjpwYXNzd29yZA", "dXNlcjpwYXNzd29yZA"),
    ('{"dealer_sid": "0123456789abcdef0123"}', "0123456789abcdef0123"),
    ("Cookie: sid=111; other=222", "sid=111"),
    ("Set-Cookie: session=333; Path=/", "session=333"),
    ("secret_key: abc", "abc"),
    ("api_key=abc", "abc"),
    ("Cookie: [redacted:param]SECRETVALUE12345", "SECRETVALUE12345"),
])
def test_scanner08_values_that_look_like_credentials_are_still_redacted(line, leaked):
    out, counts = scrub.scrub_text(line, {})
    assert leaked not in out and counts["header_value"] == 1
    again, more = scrub.scrub_text(out, {})
    assert again == out and sum(more.values()) == 0


def test_scanner08_a_credential_after_a_prose_value_on_the_same_line_is_still_found():
    out, _ = scrub.scrub_text("price-key: 12 Authorization: Bearer abc123def456", {})
    assert out == "price-key: 12 Authorization: " + scrub.PARAM_MARK
    out, _ = scrub.scrub_text("dealer-auth: dead; Authorization: Bearer abc123def456", {})
    assert "abc123def456" not in out and out.startswith("dealer-auth: dead; ")


def test_scanner08_a_line_of_many_names_is_scrubbed_in_linear_time():
    start = time.perf_counter()
    scrub.scrub_text("price-key: " * 54_000, {})
    scrub.scrub_text("dealer-auth: aaaaaaaaaaaa " * 22_000, {})
    assert time.perf_counter() - start < 1.0


# --- SCANNER-02: a published run keeps its own kind -----------------------------------------------------------------


@pytest.fixture()
def store():
    return loop_store.MemStore()


@pytest.fixture()
def env(tmp_path):
    return {"LOOP_STORE": "db", "LOOP_TARGET": "prod", "DEALER_LOGS_ROOT": str(tmp_path / "logs"), "PATH": "/usr/bin"}


def _run_dir(tmp_path: Path, stamp: str, shards=("s0", "s1", "s2")) -> Path:
    run = tmp_path / "pipeline" / f"fleet_{stamp}"
    run.mkdir(parents=True)
    for tag in shards:
        shutil.copytree(FIXTURES / SHARDS[tag], run / tag)
    return run


def _kinds(store) -> dict:
    out = {}
    for name in sorted({e.path.split("/")[1] for e in store.list("runs/fleet_")}):
        out[name] = json.loads(store.get(f"runs/{name}/MANIFEST.json"))["kind"]
    return out


def test_scanner02_catch_up_republishes_siblings_with_their_own_kinds(tmp_path, store, env):
    adhoc_env = dict(env, LOOP_RUN_KIND="requested", LOOP_REQUEST_IDS="rq-20261103T100000Z-01")
    nightly1 = _run_dir(tmp_path, "20261103T090000Z")
    ops_publisher.write_run_kind(nightly1, env)
    ops_publisher.publish(nightly1, env, STAMP, catch_up=True, store=store)

    # the supervised run publishes with LOOP_RUN_KIND=requested and catches the nightly sibling up as well
    adhoc = _run_dir(tmp_path, "20261103T100000Z", shards=("s0",))
    ops_publisher.write_run_kind(adhoc, adhoc_env)
    ops_publisher.publish(adhoc, adhoc_env, STAMP, catch_up=True, store=store)
    assert _kinds(store) == {"fleet_20261103T090000Z": "fleet", "fleet_20261103T100000Z": "requested"}
    assert json.loads(store.get("runs/fleet_20261103T100000Z/MANIFEST.json"))["request_ids"] == ["rq-20261103T100000Z-01"]

    # the next nightly (fleet environment) catches the ad-hoc directory up too: it stays requested
    nightly2 = _run_dir(tmp_path, "20261104T090000Z")
    ops_publisher.write_run_kind(nightly2, env)
    ops_publisher.publish(nightly2, env, STAMP, catch_up=True, store=store)
    assert _kinds(store) == {"fleet_20261103T090000Z": "fleet", "fleet_20261103T100000Z": "requested",
                             "fleet_20261104T090000Z": "fleet"}
    tonight = json.loads(store.get("runs/fleet_20261104T090000Z/MANIFEST.json"))
    assert tonight["prev_run_id"] == "fleet_20261103T090000Z"
    latest = json.loads(store.get("runs/LATEST.json"))
    assert latest["run_id"] == "fleet_20261104T090000Z" and latest["last_fleet_run_id"] == "fleet_20261104T090000Z"


def test_scanner02_directories_without_a_marker_keep_the_kind_already_stored(tmp_path, store, env):
    adhoc_env = dict(env, LOOP_RUN_KIND="requested")
    ops_publisher.publish(_run_dir(tmp_path, "20261103T090000Z"), env, STAMP, catch_up=False, store=store)
    # the run being published takes the environment; the directories carry no marker (written before the marker existed)
    ops_publisher.publish(_run_dir(tmp_path, "20261103T100000Z", shards=("s0",)), adhoc_env, STAMP, catch_up=True, store=store)
    assert _kinds(store) == {"fleet_20261103T090000Z": "fleet", "fleet_20261103T100000Z": "requested"}
    ops_publisher.publish(_run_dir(tmp_path, "20261104T090000Z"), env, STAMP, catch_up=True, store=store)
    assert _kinds(store) == {"fleet_20261103T090000Z": "fleet", "fleet_20261103T100000Z": "requested",
                             "fleet_20261104T090000Z": "fleet"}
    assert json.loads(store.get("runs/fleet_20261104T090000Z/MANIFEST.json"))["prev_run_id"] == "fleet_20261103T090000Z"


def test_scanner02_the_environment_names_the_kind_of_the_published_run_only(tmp_path, store, env):
    adhoc_env = dict(env, LOOP_RUN_KIND="requested")
    marked_fleet = _run_dir(tmp_path, "20261103T090000Z")
    other = _run_dir(tmp_path, "20261103T100000Z", shards=("s0",))
    ops_publisher.write_run_kind(marked_fleet, env)
    assert ops_publisher.resolve_run_kind(marked_fleet, store, adhoc_env, own=True)[0] == "requested"  # explicit override
    assert ops_publisher.resolve_run_kind(marked_fleet, store, adhoc_env, own=False)[0] == "fleet"  # a sibling: marker
    assert ops_publisher.resolve_run_kind(marked_fleet, store, env, own=True)[0] == "fleet"
    assert ops_publisher.resolve_run_kind(other, store, adhoc_env, own=False) == ("fleet", [])  # no marker, nothing stored
    ops_publisher.write_run_kind(other, adhoc_env)
    assert ops_publisher.resolve_run_kind(other, store, env, own=True)[0] == "requested"  # marker beats the default
    (other / ops_publisher.RUN_KIND_FILE).write_text("{not json", encoding="utf-8")
    assert ops_publisher.resolve_run_kind(other, store, env, own=False) == ("fleet", [])


def test_scanner02_fleet_scan_records_the_kind_when_the_run_starts(tmp_path, monkeypatch):
    monkeypatch.delenv("LOOP_RUN_KIND", raising=False)
    monkeypatch.delenv("SCAN_DEALERS", raising=False)
    nightly = tmp_path / "fleet_20261103T090000Z"
    adhoc = tmp_path / "fleet_20261103T100000Z"
    nightly.mkdir()
    adhoc.mkdir()
    fleet_scan.record_run_kind(nightly)
    monkeypatch.setenv("SCAN_DEALERS", "abc-com,def-com")
    fleet_scan.record_run_kind(adhoc)
    assert json.loads((nightly / "run_kind.json").read_text())["kind"] == "fleet"
    assert json.loads((adhoc / "run_kind.json").read_text())["kind"] == "requested"
    fleet_scan.record_run_kind(tmp_path / "missing")  # never raises


# --- SCANNER-03 / SCANNER-04: the cloud client pulls _learning and the fleet bundle ----------------------------------------


def _loop_client():
    spec = importlib.util.spec_from_file_location("loop_client_under_test", ROOT / "scripts" / "cloud" / "loop_client.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _tar(files: dict) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def test_scanner03_the_learning_folder_of_the_dealer_logs_is_extracted(tmp_path):
    client = _loop_client()
    blob = _tar({
        "workspace/dealer_logs/_learning/errors_index.md": b"lessons\n",
        "workspace/dealer_logs/abc-com/summary.md": b"summary\n",
        "workspace/dealer_logs/_other/x.md": b"no\n",                   # only the one learning folder may start with _
        "workspace/dealer_logs/_learning/deeper/x.md": b"no\n",
        "workspace/_learning/x.md": b"no\n",
        "runs/_learning/x.md": b"no\n",
        "workspace/dealer_logs/_learning/_hidden.md": b"no\n",
    })
    assert client._extract(blob, tmp_path) == 2
    assert (tmp_path / "workspace/dealer_logs/_learning/errors_index.md").read_text() == "lessons\n"
    assert (tmp_path / "workspace/dealer_logs/abc-com/summary.md").exists()
    assert not (tmp_path / "workspace/dealer_logs/_other").exists() and not (tmp_path / "runs").exists()


def test_scanner03_the_client_path_filter_agrees_with_the_store_on_the_learning_folder():
    client = _loop_client()
    for path in ("workspace/dealer_logs/_learning/errors_index.md", "workspace/dealer_logs/abc-com/summary.md",
                 "mirror/recipes/abc-com.json", "workspace/dealer_logs/_learning/a/b.md", "workspace/dealer_logs/_x/y.md"):
        assert bool(client._PATH_RE.fullmatch(path)) == loop_store.path_ok(path), path


def _pull(monkeypatch, tmp_path, latest: dict) -> list:
    client = _loop_client()
    exported = []

    def fake_export(prefix):
        exported.append(prefix)
        if prefix.startswith("runs/"):
            return 200, _tar({prefix + "digest.md": prefix.encode()})
        return 200, _tar({})

    def fake_call(method, route, token_env, body=None, timeout=60):
        assert route == "/api/loop/file?path=runs/LATEST.json"
        return 200, json.dumps(latest).encode()

    monkeypatch.setattr(client, "_export", fake_export)
    monkeypatch.setattr(client, "_call", fake_call)
    assert client.pull(tmp_path) == 0
    return [p for p in exported if p.startswith("runs/")]


def test_scanner04_pull_also_exports_the_newest_fleet_run_when_latest_is_an_ad_hoc_run(monkeypatch, tmp_path):
    runs = _pull(monkeypatch, tmp_path, {"run_id": "fleet_20261104T100000Z", "last_fleet_run_id": "fleet_20261104T090000Z"})
    assert runs == ["runs/fleet_20261104T100000Z/", "runs/fleet_20261104T090000Z/"]
    assert (tmp_path / "runs/fleet_20261104T090000Z/digest.md").exists() and (tmp_path / "runs/fleet_20261104T100000Z/digest.md").exists()


def test_scanner04_pull_exports_one_run_when_latest_is_the_fleet_run_or_the_other_id_is_invalid(monkeypatch, tmp_path):
    same = {"run_id": "fleet_20261104T090000Z", "last_fleet_run_id": "fleet_20261104T090000Z"}
    assert _pull(monkeypatch, tmp_path / "a", same) == ["runs/fleet_20261104T090000Z/"]
    bad = {"run_id": "fleet_20261104T090000Z", "last_fleet_run_id": "../../etc"}
    assert _pull(monkeypatch, tmp_path / "b", bad) == ["runs/fleet_20261104T090000Z/"]
    assert _pull(monkeypatch, tmp_path / "c", {"run_id": None, "last_fleet_run_id": 5}) == []


# --- SCANNER-05 / SCANNER-09: replay retries and incomplete walks ------------------------------------------------------

_D = "walk-dealer-com"
_URL = "https://websites-search.api.carscommerce.inc/api/v1/listings/{}/search"


@pytest.fixture()
def walk_env(tmp_path, monkeypatch):
    """A tmp recipe dir, dict-backed scan hints and no retry sleeps."""
    from backend.scanner import recipe_store

    monkeypatch.setattr(rec, "RECIPES_DIR", tmp_path / "recipes")
    monkeypatch.setattr(rec, "_REPLAY_RETRY_BACKOFF_S", 0.0)
    hints: dict = {}
    monkeypatch.setattr(recipe_store, "get_scan_hints", lambda d: dict(hints.get(d) or {}))
    monkeypatch.setattr(recipe_store, "set_scan_hints", lambda d, h, *, merge=True: hints.setdefault(d, {}).update(h) or True)
    monkeypatch.setattr(recipe_store, "db_load_recipes", lambda *a, **k: [])
    monkeypatch.setattr(recipe_store, "db_save_recipes", lambda *a, **k: None)
    return rec


def _promote(*sections: str, total: int = 200) -> dict:
    """One recipe per section (``new``, ``used``...), each its own listing path; returns ``{section: url}``."""
    from backend.scanner.network_observer import CapturedEndpoint

    urls = {name: _URL.format(i + 1) for i, name in enumerate(sections)}
    endpoints = [CapturedEndpoint(url=url, method="POST", content_type="application/json", post_data_sample='{"page":1,"perPage":20}',
                                  reason="legacy", sniffed=False, vehicle_rows=20, total_count=total,
                                  auth_headers={"authorization": "Bearer k"}) for url in urls.values()]
    rec.promote_from_ledger(_D, "dealer_dot_com", endpoints)
    return urls


def _vehicle(i):
    return {"vin": f"1HGBH41JXMN1{i:05d}", "year": 2024, "make": "Honda", "model": "Civic", "price": 30000 + i}


def _page(p, base=0, per_page=20, last_page=10):
    if p > last_page:
        return 200, {"inventory": []}
    return 200, {"inventory": [_vehicle(base + (p - 1) * per_page + i) for i in range(per_page)],
                 "pageInfo": {"totalCount": per_page * last_page}}


def _walk(cov=None):
    return asyncio.run(rec.try_fetch_via_recipes(_D, "dealer_dot_com", "https://dealer.example", "Dealer", union=True, coverage_out=cov))


def test_scanner05_a_section_whose_first_page_keeps_failing_flags_the_replay_incomplete(walk_env, monkeypatch):
    urls = _promote("new", "used")
    calls: dict = {}

    def fake(recipe, body, base_url, url=None):
        calls.setdefault(recipe.url, []).append(body["page"])
        return (503, None) if recipe.url == urls["used"] else _page(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(cov)
    assert hit is not None and hit[1] == 200  # the new feed alone clears the guard ...
    assert cov["incomplete"] == 1.0  # ... but the replay says the used section was not seen
    assert calls[urls["used"]] == [1] * (1 + rec._REPLAY_PAGE_RETRIES)  # page one is retried like the rest


def test_scanner05_a_first_page_that_recovers_on_retry_is_a_complete_walk(walk_env, monkeypatch):
    urls = _promote("new", "used")
    attempts = {"used": 0}

    def fake(recipe, body, base_url, url=None):
        if recipe.url == urls["used"]:
            if body["page"] == 1 and attempts["used"] == 0:
                attempts["used"] += 1
                return 504, None
            return _page(body["page"], base=1000)
        return _page(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(cov)
    assert hit is not None and hit[1] == 400 and "incomplete" not in cov


def test_scanner05_a_recipe_that_ends_under_the_minimum_still_flags_the_replay(walk_env, monkeypatch):
    urls = _promote("new", "used")

    def fake(recipe, body, base_url, url=None):
        if recipe.url == urls["used"]:  # five cars on page one, then the feed fails
            return (200, {"inventory": [_vehicle(1000 + i) for i in range(5)]}) if body["page"] == 1 else (503, None)
        return _page(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(cov)
    assert hit is not None and hit[1] == 200 and cov["incomplete"] == 1.0


def test_scanner05_a_first_page_that_ends_the_feed_with_a_4xx_is_not_retried_or_flagged(walk_env, monkeypatch):
    urls = _promote("new", "used")
    calls: dict = {}

    def fake(recipe, body, base_url, url=None):
        calls.setdefault(recipe.url, []).append(body["page"])
        return (404, None) if recipe.url == urls["used"] else _page(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(cov)
    assert hit is not None and "incomplete" not in cov and calls[urls["used"]] == [1]


def test_scanner05_a_first_page_that_is_not_json_is_requested_once(walk_env, monkeypatch):
    urls = _promote("new", "used", total=0)  # no saved total for the used feed: nothing says cars are missing
    calls: list = []

    def fake(recipe, body, base_url, url=None):
        if recipe.url == urls["used"]:
            calls.append(body["page"])
            return 200, None
        return _page(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(cov)
    assert hit is not None and "incomplete" not in cov and calls == [1]


def test_scanner05_a_stale_recipe_that_fails_does_not_flag_the_live_walk(walk_env, monkeypatch):
    urls = _promote("new", "used")
    stale = next(r for r in rec.load_recipes(_D) if r.url == urls["used"])
    rec.mark_stale(_D, stale, "http_403")
    monkeypatch.setattr(rec, "_replay_request",
                        lambda recipe, body, base_url, url=None: (503, None) if recipe.url == urls["used"] else _page(body["page"]))
    cov: dict = {}
    hit = _walk(cov)
    assert hit is not None and hit[1] == 200 and "incomplete" not in cov


def test_scanner09_a_refused_or_over_limit_request_has_its_own_status_and_is_not_retried(walk_env, monkeypatch):
    from backend.utils.guarded_fetch import FetchBlocked

    def blocked(*a, **k):
        raise FetchBlocked("refused")

    monkeypatch.setattr(rec.net_client, "send", blocked)
    recipe = SimpleNamespace(url="https://feed.example/api", method="GET", auth_headers={}, pagination="page_query")
    assert rec._replay_request(recipe, None, "https://abc.example") == (rec._REPLAY_BLOCKED_STATUS, None)
    assert rec._REPLAY_BLOCKED_STATUS not in rec._REPLAY_TRANSIENT_STATUSES and rec._REPLAY_BLOCKED_STATUS != 0
    assert not rec._replay_page_retryable(rec._REPLAY_BLOCKED_STATUS, None)
    assert rec._replay_page_failure_is_incomplete(rec._REPLAY_BLOCKED_STATUS, 0, 0)


def test_scanner09_a_blocked_page_is_requested_once_and_still_ends_an_incomplete_walk(walk_env, monkeypatch):
    _promote("new")
    calls: list = []

    def fake(recipe, body, base_url, url=None):
        calls.append(body["page"])
        return (rec._REPLAY_BLOCKED_STATUS, None) if body["page"] == 4 else _page(body["page"])

    monkeypatch.setattr(rec, "_replay_request", fake)
    cov: dict = {}
    hit = _walk(cov)
    assert hit is not None and hit[1] == 60 and cov["incomplete"] == 1.0
    assert calls.count(4) == 1


# --- SCANNER-06: an apply whose canary ratio cannot be read is rolled back ------------------------------------------------


def _apply(tmp_path, canary):
    io_ = FakeIO(OLD, canary=canary)
    result = tick.apply_proposal(io_, NAME, "abc-com", {"base_canonical_sha256": bundle.canonical_sha256(OLD), "recipes": [NEW],
                                                        "scan_hints": {}}, tmp_path / "rb")
    return io_, result


@pytest.mark.parametrize("verdict", ["ok", "uncertain"])
def test_scanner06_an_unreadable_stamped_ratio_rolls_the_apply_back(tmp_path, verdict):
    io_, (state, code, detail) = _apply(tmp_path, (verdict, None))
    assert (state, code) == ("rolled_back", "canary_fail") and "n/a" in detail and "could not be read" in detail
    assert io_.rows["abc-com"] == tick.rollback_rows(OLD)  # the old set is back


def test_scanner06_a_readable_ratio_is_still_kept(tmp_path):
    assert _apply(tmp_path, ("ok", 1.0))[1][:2] == ("done", "")
    assert _apply(tmp_path / "x", ("uncertain", 0.95))[1][:2] == ("done", "")


def test_scanner06_the_real_canary_reports_uncertain_and_logs_which_count_is_missing(monkeypatch, tmp_path, caplog):
    from backend.scanner import recipe_validation as rv

    io_ = wiring.RealIO({}, {"abc-com": {"url": "https://abc.example/", "name": "ABC"}})
    report = SimpleNamespace(verdict="ok", vins_total=100, coverage=1.0, site_total=300)
    monkeypatch.setattr(wiring, "scan", lambda env, kind, dealers, out_root=None: (True, "rescan exit 0"))
    monkeypatch.setattr(wiring, "_place", lambda *a: {})
    monkeypatch.setattr(rv, "gate_recipes", lambda *a, **k: ([], report))
    monkeypatch.setattr(io_, "active_rows", lambda d: 300, raising=False)
    monkeypatch.setattr(io_, "current_rows", lambda d: [])
    with caplog.at_level("WARNING", logger=wiring.logger.name):
        verdict, ratio = io_.canary("abc-com")  # the rescan wrote no triage row
    assert (verdict, ratio) == ("uncertain", None)
    assert "rows stamped: missing" in caplog.text and "active rows before: 300" in caplog.text


# --- SCANNER-07: the data-vin card regex ----------------------------------------------------------------------------------

_VIN = "1HGCM82633A004352"


def _vins(markup: str) -> list:
    return [m.group(3) for m in html_cards._VIN_ATTR_RE.finditer(markup)]


@pytest.mark.parametrize("markup", [
    pytest.param(f'<div class="card" data-vin="{_VIN}" data-price="100">', id="plain card"),
    pytest.param(f"<div data-analytics='{{\"k\": \"{'x' * 20_000}\"}}' data-vin=\"{_VIN}\">", id="large attribute before the vin"),
    pytest.param(f"<div data-vin=\"{_VIN}\" data-analytics='{{\"k\": \"{'x' * 20_000}\"}}'>", id="large attribute after the vin"),
    pytest.param(f"<div data-note='price < 20000' data-vin=\"{_VIN}\">", id="less-than inside a quoted value"),
    pytest.param(f'<div title="a > b" data-vin="{_VIN}">', id="greater-than inside a quoted value"),
    pytest.param(f'<div class=\\"a b\\" data-note=\\"x < y\\" data-vin=\\"{_VIN}\\">', id="the same inside an RSC string"),
])
def test_scanner07_cards_with_large_or_markup_bearing_attributes_are_found(markup):
    assert _vins(markup) == [_VIN]


def test_scanner07_a_card_with_a_large_attribute_is_parsed_into_a_row():
    cards = "".join(f"<div data-note='price < 20000' data-analytics='{{\"k\": \"{'x' * 6000}\"}}' data-vin=\"19UUB6F49MA0{i:05d}\" "
                    f"data-make=\"Acura\" data-model=\"TLX\" data-year=\"2021\">" for i in range(12))
    page = "<html><body>" + cards + "</body></html>" + "x" * 2000
    assert html_cards.detect(page)
    rows = html_cards.parse(page, base_url="https://www.q.com", dealer_id="q-com", dealer_name="Q", dealer_url="https://www.q.com")
    assert len(rows) == 12 and {r["make"] for r in rows} == {"Acura"}


def test_scanner07_an_unquoted_less_than_still_ends_the_tag():
    match = html_cards._VIN_ATTR_RE.search(f'<div class="a" <b data-vin="{_VIN}">')
    assert match.group(1) == "b" and 'class="a"' not in match.group(2)  # the card is the inner tag, not the unclosed one
    assert _vins(f'<p>text</p> <div data-vin="{_VIN}">') == [_VIN]


@pytest.mark.parametrize("name, page", [
    pytest.param("openers", "<a " * 200_000, id="openers"),
    pytest.param("quoted openers", '<a "' * 150_000, id="quoted openers"),
    pytest.param("alternating quotes", "<a \"<a '" * 75_000, id="alternating quotes"),
    pytest.param("a quote spanning openers", '<a "' + "<b x" * 140_000 + '"', id="a quote spanning openers"),
    pytest.param("one huge gap", "<div " + "a" * 600_000, id="one huge gap"),
    pytest.param("vin attributes in one tag that never closes", "<a " + f'data-vin="{_VIN}" ' * 20_000, id="one tag, many vins, never closed"),
    pytest.param("many long tags that never close", ("<a " + f'data-vin="{_VIN}" ' * 1000) * 20, id="many long tags never closed"),
    pytest.param("a long closed tag of short vins", "<a " + f'data-vin="{_VIN[:16]}" ' * 1500 + ">", id="a long closed tag of short vins"),
    pytest.param("quotes inside unclosed tags", ('<a t=" ' + f'<b data-vin="{_VIN}" ') * 12_000, id="quotes inside unclosed tags"),
])
def test_scanner07_hostile_pages_are_scanned_in_linear_time(name, page):
    start = time.perf_counter()
    assert list(html_cards._VIN_ATTR_RE.finditer(page)) == []
    assert time.perf_counter() - start < 0.5, name
