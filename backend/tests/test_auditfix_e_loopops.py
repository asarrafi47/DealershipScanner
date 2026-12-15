"""Audit fixes, bundle E_loopops: the scan loop's publisher, tick, store and API, and a few ops scripts.

One test (or a few) per audited finding, named for its id in the comment above it. All offline: fakes for the store,
the recipe effects, the scan child process and the Places API; no network and no database.
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests
from flask import Flask

from backend.routes import loop_api
from backend.scanner.loop import bundle
from backend.scanner.loop import requests as rq
from backend.scanner.loop import store as loop_store
from backend.scanner.loop.config import DEFAULTS, load_loop_config
from backend.scripts import fleet_scan, ops_publisher, ops_requests, ops_tick as tick, ops_tick_wiring as wiring

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "ops_publish"
SHARDS = {"s0": "scan_2026_11_03_s0", "s1": "scan_2026_11_03_s3", "s2": "scan_2026_11_03_s6"}
NOW = datetime(2026, 11, 21, 12, 0, 0, tzinfo=timezone.utc)
STAMP = "2026-11-03T12:00:00Z"
NAME = "rq-20261121T110000Z-01"
PROPOSAL = "proposals/abc-com/pr-20261121T105900Z.json"
CTX = {"manifest_ids": {"abc-com", "def-com"}, "do_not_scan": set(), "recipe_only_not_revived": set(), "blocked": set()}
OLD = [{"dealer_id": "abc-com", "url": "https://feed.abc.example/old", "method": "GET", "content_type": "application/json",
        "post_template": None, "auth_headers": {}, "pagination": "page_query", "vehicle_rows": 3, "total_count": 3,
        "provider_hint": "x", "stale": False, "stale_reason": "", "saved_at": 1.0, "last_ok_at": 1760000000.0,
        "field_coverage": {"price": 0.99, "trim": 0.9, "exterior_color": 0.8}}]
NEW = {"dealer_id": "abc-com", "url": "https://feed.abc.example/api/inventory?page=1", "method": "GET",
       "content_type": "application/json", "post_template": None, "auth_headers": {}, "pagination": "page_query",
       "vehicle_rows": 10, "total_count": 10, "provider_hint": "x", "stale": False, "stale_reason": ""}


# --- shared helpers -----------------------------------------------------------------------------------------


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


def _request(kind="rescan", dealers=("abc-com",), proposal=None):
    return {"schema": 1, "kind": kind, "dealers": list(dealers), "proposal": proposal, "fix_cycle": 1,
            "executor": "railway", "note": ""}


def _put_request(clone, name=NAME, **kw):
    folder = clone / "requests"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / (name + ".json")).write_text(json.dumps(_request(**kw)))


def _put_proposal(clone, base_sha, scan_hints=None):
    path = clone / PROPOSAL
    path.parent.mkdir(parents=True, exist_ok=True)
    body = {"schema": 1, "dealer_id": "abc-com", "base_canonical_sha256": base_sha, "recipes": [NEW],
            "scan_hints": scan_hints or {}, "evidence_refs": [], "rationale": "workspace/dealer_logs/abc-com/summary.md"}
    path.write_text(json.dumps(body))


class FakeIO:
    def __init__(self, rows=(), gate="ok", canary=("ok", 1.0)):
        self.rows = {"abc-com": [dict(r) for r in rows]}
        self.saves = []
        self._gate, self._canary = gate, canary

    def current_rows(self, dealer_id):
        return [dict(r) for r in self.rows[dealer_id]]

    def gate(self, dealer_id, rows):
        return self._gate

    def save(self, dealer_id, rows):
        self.saves.append(rows)
        self.rows[dealer_id] = [dict(r) for r in rows]

    def canary(self, dealer_id):
        return self._canary


def _status(clone, name=NAME):
    return json.loads((clone / "requests" / (name + ".status.json")).read_text())


def _run(tmp_path, io, config=DEFAULTS, ctx=CTX, scan=None):
    clone = tmp_path / "clone"
    executors = tick.build_executors(config, io, scan or (lambda kind, dealers: (True, kind + " ok")), tmp_path / "rb")
    counts = tick.process(clone, tmp_path / "ledger.jsonl", config, ctx, executors, NOW, tmp_path / "rb")
    return counts, clone


# --- LOOP-01: the publisher hands the previous run's gate report to the gates ---------------------------------------


def test_loop01_a_second_publish_carries_the_gate_history_of_the_run_before(tmp_path, store, env):
    ops_publisher.publish(_run_dir(tmp_path, "20261102T090000Z"), env, STAMP, catch_up=False, store=store)
    ops_publisher.publish(_run_dir(tmp_path, "20261103T090000Z"), env, STAMP, catch_up=False, store=store)
    first = json.loads(store.get("runs/fleet_20261102T090000Z/gate_report.json"))
    second = json.loads(store.get("runs/fleet_20261103T090000Z/gate_report.json"))
    assert {d["history"]["streak"] for d in first["dealers"].values()} == {1}
    assert {d["history"]["streak"] for d in second["dealers"].values()} == {2}
    # the relative fleet gates have a baseline now
    assert second["fleet"]["gates"]["FG3"]["result"] != "cannot_assess"
    assert second["fleet"]["gates"]["FG4"]["result"] != "cannot_assess"


# --- LOOP-02: the canary ratio is stamped rows over active rows before, not a two-page replay coverage ---------------


def _canary_io(monkeypatch, tmp_path, *, stamped, before, coverage, site_total=300, verdict="ok"):
    from backend.scanner import recipe_validation as rv

    io = wiring.RealIO({}, {"abc-com": {"url": "https://abc.example/", "name": "ABC"}})

    def fake_scan(env, kind, dealers, out_root=None):
        if stamped is not None:
            shard = Path(out_root) / "fleet_20261121T120000Z" / "s0"
            shard.mkdir(parents=True)
            (shard / "triage.json").write_text(json.dumps({"dealers": [{"dealer_id": "abc-com", "rows_stamped": stamped}]}))
        return True, "rescan exit 0"

    report = SimpleNamespace(verdict=verdict, vins_total=100, coverage=coverage, site_total=site_total)
    monkeypatch.setattr(wiring, "scan", fake_scan)
    monkeypatch.setattr(wiring, "_place", lambda *a: {})
    monkeypatch.setattr(rv, "gate_recipes", lambda *a, **k: ([], report))
    monkeypatch.setattr(io, "active_rows", lambda d: before, raising=False)
    monkeypatch.setattr(io, "current_rows", lambda d: [])
    return io


def test_loop02_a_correct_recipe_on_a_large_lot_is_not_judged_by_the_two_page_replay(monkeypatch, tmp_path):
    # 300 cars, 50 per page: the replay reads 100 of them (coverage 0.333) but the rescan stamped the whole lot
    io = _canary_io(monkeypatch, tmp_path, stamped=300, before=300, coverage=0.333)
    verdict, ratio = io.canary("abc-com")
    assert verdict == "ok" and ratio >= tick.CANARY_MIN_STAMPED
    state, code, _detail = tick.apply_proposal(FakeIO(OLD, canary=(verdict, ratio)), NAME, "abc-com",
                                               {"base_canonical_sha256": bundle.canonical_sha256(OLD), "recipes": [NEW],
                                                "scan_hints": {}}, tmp_path / "rb")
    assert (state, code) == ("done", "")


def test_loop02_a_rescan_that_stamps_far_fewer_rows_than_before_is_still_rolled_back(monkeypatch, tmp_path):
    io = _canary_io(monkeypatch, tmp_path, stamped=60, before=300, coverage=1.0)
    verdict, ratio = io.canary("abc-com")
    assert verdict == "ok" and ratio == pytest.approx(0.2)
    state, code, _ = tick.apply_proposal(FakeIO(OLD, canary=(verdict, ratio)), NAME, "abc-com",
                                         {"base_canonical_sha256": bundle.canonical_sha256(OLD), "recipes": [NEW],
                                          "scan_hints": {}}, tmp_path / "rb")
    assert (state, code) == ("rolled_back", "canary_fail")


def test_loop02_an_unknown_site_total_does_not_make_up_a_perfect_ratio(monkeypatch, tmp_path):
    # no triage row and no site total: the ratio cannot be judged, and it is not reported as 1.0
    io = _canary_io(monkeypatch, tmp_path, stamped=None, before=300, coverage=None, site_total=None, verdict="uncertain")
    verdict, ratio = io.canary("abc-com")
    assert verdict == "uncertain" and ratio is None
    state, code, detail = tick.apply_proposal(FakeIO(OLD, canary=(verdict, ratio)), NAME, "abc-com",
                                              {"base_canonical_sha256": bundle.canonical_sha256(OLD), "recipes": [NEW],
                                               "scan_hints": {}}, tmp_path / "rb")
    # a ratio that cannot be read is not a pass either (R_A_scanner SCANNER-06): the apply is rolled back, still without a made-up 1.00
    assert (state, code) == ("rolled_back", "canary_fail") and "n/a" in detail and "1.00" not in detail


def test_loop02_stamped_ratio_cases():
    assert wiring.stamped_ratio(150, 300) == 0.5
    assert wiring.stamped_ratio(None, 300) is None and wiring.stamped_ratio(10, None) is None
    assert wiring.stamped_ratio(5, 0) == 1.0 and wiring.stamped_ratio(0, 0) == 0.0


# --- LOOP-03: base_canonical_sha256 "none" names a dealer without recipes -------------------------------------------


def test_loop03_none_base_applies_to_a_dealer_with_no_recipe_rows(tmp_path):
    io = FakeIO([])
    state, code, _ = tick.apply_proposal(io, NAME, "abc-com", {"base_canonical_sha256": "none", "recipes": [NEW],
                                                              "scan_hints": {}}, tmp_path / "rb")
    assert (state, code) == ("done", "") and io.saves == [[NEW]]


def test_loop03_the_hash_of_the_empty_set_still_works_and_none_never_matches_a_live_set(tmp_path):
    io = FakeIO([])
    state, _, _ = tick.apply_proposal(io, NAME, "abc-com", {"base_canonical_sha256": bundle.canonical_sha256([]),
                                                           "recipes": [NEW], "scan_hints": {}}, tmp_path / "rb")
    assert state == "done"
    live = FakeIO(OLD)
    state, code, _ = tick.apply_proposal(live, NAME, "abc-com", {"base_canonical_sha256": "none", "recipes": [NEW],
                                                                "scan_hints": {}}, tmp_path / "rb2")
    assert (state, code) == ("rejected", "base_changed") and live.saves == []


# --- LOOP-04: the egress block is read from the scan hints ----------------------------------------------------------


def test_loop04_build_puts_blocked_dealers_in_the_context(monkeypatch, tmp_path):
    from backend.scanner import manifest

    monkeypatch.setenv("SCANNER_EGRESS_TAG", "railway")
    monkeypatch.setattr(manifest, "load_manifest", lambda explicit_dealer_ids=False: [
        {"dealer_id": "abc-com", "name": "ABC", "url": "https://abc.example"},
        {"dealer_id": "def-com", "name": "DEF", "url": "https://def.example"}])
    monkeypatch.setattr(manifest, "load_do_not_scan_ids", set)
    monkeypatch.setattr(wiring, "read_hints", lambda: {"abc-com": {"recipe_status": "blocked:railway:403:2026-11-20T00:00:00+00:00"},
                                                       "def-com": {"recipe_status": "blocked:home:403:2026-11-20T00:00:00+00:00"},
                                                       "gone-com": {"recipe_status": "blocked:railway:403:x"}})
    io, _probe, ctx = wiring.build({}, DEFAULTS, tmp_path)
    assert ctx["blocked"] == {"abc-com"}  # only this host's tag, and only a rostered dealer
    verdict = rq.check_request(_request(), ctx, DEFAULTS, [], NOW)
    assert isinstance(verdict, rq.Reject) and verdict.code == "blocked_egress"
    assert isinstance(rq.check_request(_request(dealers=("def-com",)), ctx, DEFAULTS, [], NOW), rq.Accept)
    assert set(io.roster) == {"abc-com", "def-com"}


# --- LOOP-05: a status that did not reach the store is uploaded by the next tick ------------------------------------


class _FlakyStore(loop_store.MemStore):
    fail_status = True

    def put(self, path, data, writer="railway"):
        if self.fail_status and path.endswith(".status.json"):
            raise loop_store.StoreError("store is full")
        return super().put(path, data, writer)


def test_loop05_a_failed_status_upload_is_retried_on_the_next_tick(tmp_path):
    mem = _FlakyStore()
    mem.put(f"requests/{NAME}.json", json.dumps(_request()).encode(), "cloud")
    tick.seed_config(mem)
    clone = tmp_path / "tree"

    def one_tick():
        tick.sync_down(mem, clone)
        config = load_loop_config((clone / "config" / "loop.json").read_bytes())
        executors = tick.build_executors(config, FakeIO(OLD), lambda kind, dealers: (True, kind + " ok"), tmp_path / "rb")
        counts = tick.process(clone, tmp_path / "ledger.jsonl", config, CTX, executors, NOW, tmp_path / "rb")
        return counts, tick.sync_up(mem, clone)

    with pytest.raises(loop_store.StoreError):
        one_tick()  # the request ran and was logged as finished, but its status never reached the store
    assert mem.get(f"requests/{NAME}.status.json") is None
    mem.fail_status = False
    counts, _stored = one_tick()
    assert counts["ran"] == 0  # a finished request never runs again
    assert json.loads(mem.get(f"requests/{NAME}.status.json"))["state"] == "done"


def test_loop05_a_status_the_store_already_has_is_not_overwritten_by_a_stale_local_copy(tmp_path):
    mem = loop_store.MemStore()
    mem.put(f"requests/{NAME}.json", json.dumps(_request()).encode(), "cloud")
    mem.put(f"requests/{NAME}.status.json", b'{"state":"done","from":"store"}', "railway")
    clone = tmp_path / "tree"
    (clone / "requests").mkdir(parents=True)
    (clone / "requests" / f"{NAME}.status.json").write_text('{"state":"failed","from":"local"}')
    tick.sync_down(mem, clone)
    assert json.loads((clone / "requests" / f"{NAME}.status.json").read_text())["from"] == "store"


# --- LOOP-06: a rollback gives back the stamps the canonical hash leaves out ------------------------------------------


def test_loop06_rollback_restores_last_ok_at_field_coverage_and_saved_at(tmp_path):
    clone = tmp_path / "clone"
    _put_request(clone, kind="apply", proposal=PROPOSAL)
    _put_proposal(clone, bundle.canonical_sha256(OLD))
    io = FakeIO(OLD, canary=("reject", 0.0))
    _run(tmp_path, io)
    assert _status(clone)["state"] == "rolled_back"
    assert io.rows["abc-com"] == [{**json.loads(bundle.canonical_recipe_bytes(OLD))[0], "saved_at": 1.0,
                                   "last_ok_at": 1760000000.0, "field_coverage": OLD[0]["field_coverage"]}]
    on_disk = json.loads((tmp_path / "rb" / f"{NAME}.abc-com.json").read_text())
    assert on_disk[0]["last_ok_at"] == 1760000000.0 and on_disk[0]["field_coverage"]["price"] == 0.99
    assert bundle.canonical_sha256(io.rows["abc-com"]) == bundle.canonical_sha256(OLD)  # the base hash is unchanged


# --- LOOP-07: the mirror hash is the hash apply computes over the live rows ------------------------------------------


def test_loop07_a_legacy_row_has_one_hash_in_the_mirror_and_in_the_live_set(tmp_path, monkeypatch):
    from backend.scanner import recipes

    legacy = {"dealer_id": "abc-com", "url": "https://dealer.example/api/widget/ws-inv-data/getInventory?x=1",
              "method": "POST", "content_type": "application/json", "post_template": '{"inventoryParameters": {}}',
              "auth_headers": {}, "pagination": "none", "vehicle_rows": 3, "total_count": 3, "provider_hint": "unknown",
              "saved_at": 1.0}  # no stale / stale_reason: written before those fields existed
    out = tmp_path / "m"
    ops_publisher.write_mirror(out, {"abc-com": [legacy]}, {})
    index = (out / "mirror" / "index.tsv").read_text(encoding="utf-8").splitlines()[1].split("\t")
    monkeypatch.setattr(recipes, "load_recipes", lambda dealer_id: recipes._rows_to_recipes([legacy]))
    live = bundle.canonical_sha256(wiring.RealIO({}).current_rows("abc-com"))
    assert index[1] == live
    assert json.loads((out / "mirror" / "recipes" / "abc-com.json").read_text())[0]["provider_hint"] == "dealer_dot_com"
    # the full backup stays exactly as stored
    ops_publisher.write_mirror(out, {"abc-com": [legacy]}, {}, full=True)
    import gzip
    assert json.loads(gzip.decompress((out / "recipes_full.json.gz").read_bytes()))["abc-com"][0]["pagination"] == "none"


# --- LOOP-08: a recipe filtered to a list of conditions is not read as pinned to one --------------------------------------


@pytest.mark.parametrize("filter_by, expected", [
    ("condition:=[New,Used]", {"new", "used"}),
    ("condition:=[Used,New]", {"new", "used"}),
    ("condition:=[New, Used]", {"new", "used"}),
    ("condition:=[New|Used]", {"new", "used"}),
    ("condition:=[`New`,`Used`]", {"new", "used"}),
    ("condition:=[New,Certified Pre-Owned]", {"new", "certified"}),
    ("condition:=New && make:=Ford", {"new"}),
    ("condition:Used", {"used"}),
    ("condition:New&&condition:Used", {"new", "used"}),
])
def test_loop08_typesense_condition_filter_lists(filter_by, expected):
    from backend.scanner.recipe_validation import recipe_condition_filter
    from backend.scanner.recipes import EndpointRecipe

    recipe = EndpointRecipe(dealer_id="abc-com", url="https://ts.example/multi_search", method="POST",
                            content_type="application/json", post_template=json.dumps({"searches": [{"filter_by": filter_by}]}))
    assert recipe_condition_filter(recipe) == expected


# --- LOOP-09: the _learning folder is a storable path ---------------------------------------------------------------------


def test_loop09_learning_files_are_storable_but_other_underscore_folders_are_not():
    assert loop_store.path_ok("workspace/dealer_logs/_learning/errors_index.md")
    assert loop_store.path_ok("workspace/dealer_logs/_learning/platform_candidates.md")
    assert loop_store.path_ok("workspace/dealer_logs/abc-com/summary.md")
    assert not loop_store.path_ok("workspace/dealer_logs/_x/summary.md")
    assert not loop_store.path_ok("workspace/dealer_logs/_learning/sub/x.md")
    assert not loop_store.path_ok("runs/_learning/x.md") and not loop_store.path_ok("workspace/dealer_logs/.hidden/x.md")


def test_loop09_publish_logs_stores_the_learning_files_and_sessions_cannot_write_them(tmp_path, store, env):
    logs = tmp_path / "logs"
    (logs / "_learning").mkdir(parents=True)
    (logs / "_learning" / "errors_index.md").write_text("- recipe_rejected\n", encoding="utf-8")
    (logs / "abc-com").mkdir()
    (logs / "abc-com" / "scan_runs.md").write_text("## run\n", encoding="utf-8")
    assert ops_publisher.publish_logs(logs, store, env) == 2
    assert store.get("workspace/dealer_logs/_learning/errors_index.md") == b"- recipe_rejected\n"
    with pytest.raises(loop_store.StoreError):
        loop_store.submit_check("workspace/dealer_logs/_learning/summary.md", b"x", False)


def test_loop09_a_skipped_log_path_is_reported(tmp_path, store, env, capsys):
    logs = tmp_path / "logs"
    (logs / "_odd").mkdir(parents=True)
    (logs / "_odd" / "scan_runs.md").write_text("x\n", encoding="utf-8")
    assert ops_publisher.publish_logs(logs, store, env) == 0
    assert "skipped" in capsys.readouterr().out


# --- LOOP-10: the gate gets the dealer's site, name and place -------------------------------------------------------------


def test_loop10_real_io_gate_and_canary_pass_the_site_name_and_place(monkeypatch, tmp_path):
    from backend.scanner import recipe_validation as rv

    seen = []
    report = SimpleNamespace(verdict="ok", vins_total=80, coverage=1.0, site_total=80)
    monkeypatch.setattr(rv, "gate_recipes", lambda dealer_id, recipes, **kw: (seen.append(kw), ([], report))[1])
    monkeypatch.setattr(wiring, "_place", lambda dealer_id, url: {"dealer_city": "Austin", "dealer_state": "TX"})
    monkeypatch.setattr(wiring, "scan", lambda env, kind, dealers, out_root=None: (True, "ok"))
    io = wiring.RealIO({}, {"abc-com": {"url": "https://www.abc.example/", "name": "ABC Toyota"}})
    monkeypatch.setattr(io, "current_rows", lambda d: [NEW])
    assert io.gate("abc-com", [NEW]) == "ok"
    io.canary("abc-com")
    assert len(seen) == 2
    for kw in seen:
        assert kw == {"record": False, "base_url": "https://www.abc.example", "dealer_name": "ABC Toyota",
                      "place": {"dealer_city": "Austin", "dealer_state": "TX"}}


def test_loop10_a_dealer_missing_from_the_roster_keeps_the_old_defaults(monkeypatch):
    from backend.scanner import recipe_validation as rv

    seen = []
    report = SimpleNamespace(verdict="ok", vins_total=1, coverage=None, site_total=None)
    monkeypatch.setattr(rv, "gate_recipes", lambda dealer_id, recipes, **kw: (seen.append(kw), ([], report))[1])
    wiring.RealIO({}).gate("abc-com", [NEW])
    assert seen == [{"record": False, "dealer_name": "abc-com"}]


# --- LOOP-11: the owner can reset an escalated dealer -------------------------------------------------------------------


def test_loop11_ledger_reset_clears_the_attempts_of_an_escalated_dealer(tmp_path, capsys):
    ledger = tmp_path / "ledger.jsonl"
    for n in range(DEFAULTS.attempts_per_dealer):
        tick.append_ledger(ledger, tick._event(NOW, "finish", f"rq-20261120T1000{n:02d}Z-01", "a" * 64, "rescan",
                                               ["abc-com"], "done", "", "t"))
    before = rq.ledger_view(tick.read_ledger(ledger), DEFAULTS, NOW)
    assert "abc-com" in before["escalated"]
    assert rq.check_request(rq.parse_request(json.dumps(_request()).encode()), CTX, DEFAULTS, tick.read_ledger(ledger), NOW).code == "rate_limited"
    assert ops_requests.main(["ledger-reset", "abc-com", "--ledger", str(ledger)]) == 0
    after = rq.ledger_view(tick.read_ledger(ledger), DEFAULTS, NOW)
    assert after["attempts"]["abc-com"] == 0 and "abc-com" not in after["escalated"]
    assert isinstance(rq.check_request(_request(), CTX, DEFAULTS, tick.read_ledger(ledger), NOW), rq.Accept)


def test_loop11_ledger_reset_refuses_something_that_is_not_a_dealer_id(tmp_path):
    ledger = tmp_path / "ledger.jsonl"
    assert ops_requests.main(["ledger-reset", "Not A Dealer", "--ledger", str(ledger)]) == 2
    assert not ledger.exists()


# --- LOOP-12: scan_hints are not silently dropped from an "applied" proposal -----------------------------------------------


def test_loop12_a_proposal_with_scan_hints_is_rejected_not_reported_applied(tmp_path):
    clone = tmp_path / "clone"
    _put_request(clone, kind="apply", proposal=PROPOSAL)
    _put_proposal(clone, bundle.canonical_sha256(OLD), {"needs_http_proxy": True, "notes": "proxy"})
    io = FakeIO(OLD)
    _run(tmp_path, io)
    status = _status(clone)
    assert status["state"] == "rejected" and status["reason_code"] == "schema" and "scan_hints" in status["detail"]
    assert io.saves == []


# --- LOOP-13: submit and the store -------------------------------------------------------------------------------------


@pytest.fixture()
def api(monkeypatch):
    mem = loop_store.MemStore()
    monkeypatch.setattr(loop_api, "_store_override", mem)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", "s" * 32)
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    return app.test_client(), mem


def _raw_submit(client, path, text_escaped):
    body = '{"path": "%s", "text": "%s"}' % (path, text_escaped)
    return client.post("/api/loop/submit", data=body, content_type="application/json",
                       headers={"Authorization": "Bearer " + "s" * 32})


def test_loop13_a_lone_surrogate_in_a_request_or_proposal_is_a_400_not_a_500(api):
    client, mem = api
    for path in (f"requests/{NAME}.json", PROPOSAL):
        resp = _raw_submit(client, path, "x\\ud800")
        assert resp.status_code == 400, path
    assert mem.files == {}


class _RacyStore(loop_store.MemStore):
    """The request appears between the API's ``exists`` check and its write."""

    def exists(self, path):
        return False


def test_loop13_two_submits_of_one_request_id_never_overwrite_each_other(monkeypatch):
    racy = _RacyStore()
    monkeypatch.setattr(loop_api, "_store_override", racy)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", "s" * 32)
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    client = app.test_client()
    first = json.dumps(_request()) + "\n"
    second = json.dumps({**_request(), "note": "second"}) + "\n"
    headers = {"Authorization": "Bearer " + "s" * 32}
    path = f"requests/{NAME}.json"
    assert client.post("/api/loop/submit", json={"path": path, "text": first}, headers=headers).status_code == 200
    resp = client.post("/api/loop/submit", json={"path": path, "text": second}, headers=headers)
    assert resp.status_code == 409
    assert racy.get(path) == first.encode()


class _Cursor:
    def __init__(self, conn):
        self.conn, self.rowcount = conn, 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, args=()):
        self.sql = sql
        self.rowcount = 0 if "DO NOTHING" in sql and self.conn.taken else 1

    def fetchone(self):
        return (0,)

    def fetchall(self):
        return []


class _Conn:
    def __init__(self, taken):
        self.taken = taken

    def cursor(self):
        return _Cursor(self)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


def test_loop13_pg_store_put_new_lets_the_database_decide_a_race():
    free = loop_store.PgStore(connect=lambda: _Conn(taken=False))
    assert free.put_new(f"requests/{NAME}.json", b"{}", "cloud") is True
    lost = loop_store.PgStore(connect=lambda: _Conn(taken=True))
    with pytest.raises(loop_store.StoreError, match="exists"):
        lost.put_new(f"requests/{NAME}.json", b"{}", "cloud")


def test_loop13_one_odd_dealer_id_does_not_stop_the_rest_of_the_mirror(store, env):
    def row(dealer):
        return {**OLD[0], "dealer_id": dealer}

    store.put("mirror/recipes/gone-com.json", b"[]\n", "railway")
    sets = {"aaa-com": [row("aaa-com")], "_odd-com": [row("_odd-com")], "zzz-com": [row("zzz-com")]}
    state = ops_publisher.publish_mirror(store, "x", env, source=lambda: (sets, {}))
    assert state.startswith("published") and "skipped 1" in state
    paths = [e.path for e in store.list("mirror/")]
    assert "mirror/recipes/aaa-com.json" in paths and "mirror/recipes/zzz-com.json" in paths
    assert "mirror/index.tsv" in paths and "mirror/recipes/gone-com.json" not in paths  # the delete pass ran
    assert "mirror/recipes/_odd-com.json" not in paths


# --- OPS-01: a Places API failure does not stamp a dealer as looked up -----------------------------------------------------


def _backfill(monkeypatch, rows, sess):
    from backend.cron import sync_dealer_google_ratings as cron

    saved = []
    monkeypatch.setattr(cron, "list_dealers_needing_google_rating", lambda limit=25: rows)
    monkeypatch.setattr(cron, "save_dealer_google_rating", lambda dealer_id, **kw: saved.append((dealer_id, kw)))
    monkeypatch.setattr(cron, "google_maps_api_key", lambda: "key")
    monkeypatch.setattr(cron.time, "sleep", lambda _s: None)
    monkeypatch.setattr(cron.requests, "Session", lambda: sess)
    return cron.backfill_dealer_google_ratings(max_dealers=10), saved


def _dealer(n):
    return {"id": n, "name": f"Dealer {n}", "city": "Raleigh", "state": "NC", "latitude": None, "longitude": None,
            "google_place_id": None}


def _http_response(status):
    resp = MagicMock()
    resp.status_code = status
    resp.raise_for_status.side_effect = requests.HTTPError(f"{status} error", response=resp)
    return resp


def test_ops01_a_quota_error_leaves_the_dealers_unstamped(monkeypatch):
    sess = MagicMock()
    sess.post.return_value = _http_response(429)
    stats, saved = _backfill(monkeypatch, [_dealer(1), _dealer(2)], sess)
    assert saved == [] and stats["errors"] == 2 and stats["missed"] == 0 and stats["resolved"] == 0 and not stats["aborted"]


def test_ops01_a_transport_error_is_not_a_miss_and_the_run_stops_after_three_in_a_row(monkeypatch):
    sess = MagicMock()
    sess.post.side_effect = requests.ConnectionError("down")
    stats, saved = _backfill(monkeypatch, [_dealer(n) for n in range(1, 6)], sess)
    assert saved == [] and stats["examined"] == 3 and stats["errors"] == 3 and stats["aborted"] is True


def test_ops01_a_confirmed_empty_answer_still_stamps_the_dealer(monkeypatch):
    sess = MagicMock()
    ok = MagicMock()
    ok.raise_for_status.return_value = None
    ok.json.return_value = {}
    sess.post.return_value = ok
    stats, saved = _backfill(monkeypatch, [_dealer(1)], sess)
    assert saved == [(1, {"place_id": None, "rating": None, "review_count": None})]
    assert stats["missed"] == 1 and stats["errors"] == 0


def test_ops01_a_bad_request_is_a_miss_so_one_bad_dealer_cannot_block_the_queue(monkeypatch):
    sess = MagicMock()
    sess.post.return_value = _http_response(400)
    stats, saved = _backfill(monkeypatch, [_dealer(1)], sess)
    assert len(saved) == 1 and stats["missed"] == 1 and stats["errors"] == 0


# --- OPS-03: an ad-hoc run is not the fleet --------------------------------------------------------------------------------


def test_ops03_a_requested_run_is_labelled_and_never_becomes_the_fleet_pointer_or_baseline(tmp_path, store, env):
    ops_publisher.publish(_run_dir(tmp_path, "20261103T090000Z"), env, STAMP, catch_up=False, store=store)
    adhoc_env = dict(env, LOOP_RUN_KIND="requested", LOOP_REQUEST_IDS="rq-20261103T100000Z-01, not a request id")
    ops_publisher.publish(_run_dir(tmp_path, "20261103T100000Z", shards=("s0",)), adhoc_env, STAMP, catch_up=False, store=store)
    manifest = json.loads(store.get("runs/fleet_20261103T100000Z/MANIFEST.json"))
    assert manifest["kind"] == "requested" and manifest["request_ids"] == ["rq-20261103T100000Z-01"]
    latest = json.loads(store.get("runs/LATEST.json"))
    assert latest["run_id"] == "fleet_20261103T100000Z" and latest["last_fleet_run_id"] == "fleet_20261103T090000Z"
    ops_publisher.publish(_run_dir(tmp_path, "20261104T090000Z"), env, STAMP, catch_up=False, store=store)
    tonight = json.loads(store.get("runs/fleet_20261104T090000Z/MANIFEST.json"))
    assert tonight["kind"] == "fleet" and tonight["prev_run_id"] == "fleet_20261103T090000Z"
    assert json.loads(store.get("runs/LATEST.json"))["last_fleet_run_id"] == "fleet_20261104T090000Z"


def test_ops03_requested_runs_do_not_push_fleet_runs_out_of_the_retention_window(tmp_path, store, env, monkeypatch):
    monkeypatch.setattr(ops_publisher, "RETAIN_FLEET_RUNS", 2)
    for stamp in ("20261101T090000Z", "20261102T090000Z"):
        ops_publisher.publish(_run_dir(tmp_path, stamp), env, STAMP, catch_up=False, store=store)
    adhoc_env = dict(env, LOOP_RUN_KIND="requested")
    for hour in ("10", "11", "12", "13"):
        ops_publisher.publish(_run_dir(tmp_path, f"20261103T{hour}0000Z", shards=("s0",)), adhoc_env, STAMP, catch_up=False, store=store)
    folders = {p.split("/")[1] for p in (e.path for e in store.list("runs/fleet_"))}
    assert {"fleet_20261101T090000Z", "fleet_20261102T090000Z"} <= folders and len(folders) == 6


def test_ops03_retention_counts_each_kind_apart(store):
    def put(run_id, kind):
        store.put(f"runs/{run_id}/MANIFEST.json", json.dumps({"kind": kind}).encode())

    for day in range(1, 6):
        put(f"fleet_2026110{day}T090000Z", "fleet")
    for hour in range(10, 15):
        put(f"fleet_20261106T{hour}0000Z", "requested")
    assert loop_store.prune_runs(store, keep=2, keep_requested=3) == 5
    kept = sorted({e.path.split("/")[1] for e in store.list("runs/")})
    assert kept == ["fleet_20261104T090000Z", "fleet_20261105T090000Z", "fleet_20261106T120000Z",
                    "fleet_20261106T130000Z", "fleet_20261106T140000Z"]


def test_ops03_the_fleet_hook_publishes_a_run_over_named_dealers_as_requested(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setenv("LOOP_STORE", "db")
    monkeypatch.delenv("LOOP_RUN_KIND", raising=False)
    monkeypatch.setattr(fleet_scan.subprocess, "run", lambda *a, **k: (seen.append(k.get("env")), SimpleNamespace(stdout="ok", stderr="", returncode=0))[1])
    monkeypatch.delenv("SCAN_DEALERS", raising=False)
    fleet_scan.publish_run(tmp_path)
    monkeypatch.setenv("SCAN_DEALERS", "abc-com,def-com")
    fleet_scan.publish_run(tmp_path)
    assert not (seen[0] or {}).get("LOOP_RUN_KIND")
    assert seen[1]["LOOP_RUN_KIND"] == "requested"


def test_ops03_the_tick_scan_is_an_ad_hoc_run_that_keeps_its_output_apart(monkeypatch, tmp_path):
    captured = {}

    def fake_run(cmd, env=None, **kw):
        captured.update(env=env)
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(wiring.subprocess, "run", fake_run)
    assert wiring.scan({"LOOP_STORE": "db"}, "rescan", ["abc-com"], out_root=tmp_path)[0] is True
    assert captured["env"]["LOOP_RUN_KIND"] == "requested" and captured["env"]["SCAN_OUT_ROOT"] == str(tmp_path)
    assert captured["env"]["SCAN_DEALERS"] == "abc-com"


# --- OPS-04: probe never runs the scan pipeline -------------------------------------------------------------------------------


def test_ops04_a_probe_request_never_reaches_the_scan_wiring(tmp_path):
    clone = tmp_path / "clone"
    _put_request(clone, kind="probe")
    calls = []
    counts, _ = _run(tmp_path, FakeIO(OLD), scan=lambda kind, dealers: (calls.append((kind, dealers)), (True, "ok"))[1])
    assert calls == [] and counts["ran"] == 0 and counts["rejected"] == 1
    status = _status(clone)
    assert status["state"] == "rejected" and status["reason_code"] == "rate_limited" and "no probe executor" in status["detail"]


def test_ops04_a_probe_does_not_run_while_the_hold_latch_is_set_either(tmp_path):
    executors = tick.build_executors(DEFAULTS, FakeIO(OLD), lambda kind, dealers: (True, "ok"), tmp_path / "rb")
    assert set(executors) == {"rescan", "validate", "apply"}


# --- OPS-06: heal and harvest enumerate the directory load_recipes reads --------------------------------------------------------


def _probe(code: str, cache: Path, tmp_path: Path) -> str:
    import os

    env = dict(os.environ)
    env.update({"PYTHONPATH": str(ROOT), "PROJECT_DOTENV_DISABLE": "1", "RECIPES_DB_DISABLED": "1",
                "RECIPES_CACHE_DIR": str(cache), "INVENTORY_DATABASE_URL": "", "DATABASE_URL": ""})
    proc = subprocess.run([sys.executable, "-c", code], cwd=str(tmp_path), env=env, capture_output=True, text=True, timeout=90, check=False)
    assert proc.returncode == 0, proc.stderr[-2000:]
    return proc.stdout.strip().splitlines()[-1]


def _cache(tmp_path: Path) -> Path:
    cache = tmp_path / "elsewhere" / "recipes"
    cache.mkdir(parents=True)
    rows = [{"dealer_id": "a", "url": "https://websites-search.api.carscommerce.inc/x", "method": "GET",
             "content_type": "application/json", "post_template": None, "saved_at": 1.0}]
    for slug in ("alpha", "beta"):
        (cache / f"{slug}.json").write_text(json.dumps(rows), encoding="utf-8")
    (cache / "_aliases.json").write_text("{}", encoding="utf-8")
    return cache


def test_ops06_heal_from_recipes_enumerates_recipes_cache_dir_not_the_repo_workspace(tmp_path):
    cache = _cache(tmp_path)
    empty_repo = tmp_path / "empty_repo"
    empty_repo.mkdir()
    out = _probe(
        "import json, sys\n"
        "from pathlib import Path\n"
        "import backend.scripts.heal_from_recipes as m\n"
        f"m._REPO_ROOT = Path({str(empty_repo)!r})\n"
        "seen = []\n"
        "m.patch_dealer = lambda did, dry_run: (seen.append(did), {'vins_from_recipes': 0, 'rows_patched': 0, 'fields': {}})[1]\n"
        "sys.argv = ['heal_from_recipes', '--dry-run']\n"
        "m.main()\n"
        "print(json.dumps(seen))\n", cache, tmp_path)
    assert json.loads(out) == ["alpha", "beta"]


def test_ops06_harvest_carscommerce_enumerates_the_same_directory_and_skips_metadata_files(tmp_path):
    cache = _cache(tmp_path)
    out = _probe(
        "import json\n"
        "import backend.scripts.harvest_carscommerce as m\n"
        "print(json.dumps(m._carscommerce_dealer_ids()))\n", cache, tmp_path)
    assert json.loads(out) == ["alpha", "beta"]


def test_ops06_a_missing_recipe_directory_is_an_error_not_a_silent_no_op(tmp_path):
    import os

    env = dict(os.environ)
    env.update({"PYTHONPATH": str(ROOT), "PROJECT_DOTENV_DISABLE": "1", "RECIPES_DB_DISABLED": "1",
                "RECIPES_CACHE_DIR": str(tmp_path / "nope"), "INVENTORY_DATABASE_URL": "", "DATABASE_URL": ""})
    proc = subprocess.run([sys.executable, "-c", "import backend.scripts.heal_from_recipes as m; m.recipe_dealer_ids()"],
                          cwd=str(tmp_path), env=env, capture_output=True, text=True, timeout=90, check=False)
    assert proc.returncode == 1 and "does not exist" in proc.stderr


# --- OPS-09: a scanner that refused to start (lock held) is not a finished scan -------------------------------------------------


def _worker():
    spec = importlib.util.spec_from_file_location("scanner_worker_loop_under_test", ROOT / "scripts" / "scanner_worker_loop.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_ops09_exit_zero_after_refusing_to_start_is_a_failed_job(monkeypatch):
    w = _worker()
    refused = SimpleNamespace(returncode=0, stdout="",
                              stderr="ERROR Scanner already running (lock held by pid 123; lock file x) - refusing to start a second concurrent run.")
    monkeypatch.setattr(w.subprocess, "run", lambda *a, **k: refused)
    ok, err, _result = w._run_dealer_scan("abc-com", "refresh", {})
    assert (ok, err) == (False, "lock_held")


def test_ops09_a_normal_exit_zero_is_unchanged_and_the_db_calls_are_retried(monkeypatch):
    w = _worker()
    monkeypatch.setattr(w.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=0, stdout="", stderr=""))
    assert w._run_dealer_scan("abc-com", "refresh", {})[:2] == (True, "")
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("db blip")
        return "claimed"

    monkeypatch.setattr(w.time, "sleep", lambda s: None)
    assert w._retry(flaky) == "claimed" and len(calls) == 3
    with pytest.raises(RuntimeError):
        w._retry(lambda: (_ for _ in ()).throw(RuntimeError("down")), attempts=2)


# --- OPS-11: a mistyped or empty --years / --dealers is a usage error, not a wider run ------------------------------------------


def _link_main(monkeypatch, argv):
    from backend.scripts import link_cars_to_catalog as m

    calls = []
    monkeypatch.setattr(m, "link_fleet", lambda **kw: (calls.append(kw), {"stats": {}, "confidence_hist": {}})[1])
    monkeypatch.setattr(sys, "argv", ["link_cars_to_catalog", *argv])
    return m, calls


@pytest.mark.parametrize("argv", [["--dry-run", "--years", "20x4"], ["--dry-run", "--years", ""], ["--dry-run", "--years", "2024,20x5"],
                                  ["--dry-run", "--dealers", ""], ["--dry-run", "--dealers", " , "]])
def test_ops11_link_cars_rejects_a_bad_or_empty_filter(monkeypatch, argv):
    m, calls = _link_main(monkeypatch, argv)
    with pytest.raises(SystemExit) as exc:
        m.main()
    assert exc.value.code == 2 and calls == []


def test_ops11_link_cars_still_means_the_whole_fleet_when_the_options_are_left_out(monkeypatch):
    m, calls = _link_main(monkeypatch, ["--dry-run"])
    m.main()
    assert calls[0]["dealers"] == () and calls[0]["years"] == ()
    m, calls = _link_main(monkeypatch, ["--dry-run", "--years", "2024, 2025", "--dealers", "a-com,b-com"])
    m.main()
    assert calls[0]["years"] == (2024, 2025) and calls[0]["dealers"] == ("a-com", "b-com")


def test_ops11_heal_from_vpic_rejects_an_empty_dealer_list(monkeypatch):
    from backend.scripts import heal_from_vpic as m

    healed = []
    monkeypatch.setattr(m, "heal_rows", lambda conn, **kw: healed.append(kw) or {})
    monkeypatch.setattr(m, "get_conn", MagicMock)
    monkeypatch.setattr(sys, "argv", ["heal_from_vpic", "--dealers", "", "--dry-run"])
    with pytest.raises(SystemExit) as exc:
        m.main()
    assert exc.value.code == 2 and healed == []


# --- OPS-12 and OPS-02: shell scripts --------------------------------------------------------------------------------------------


def test_ops12_the_nightly_summary_counts_the_steps_it_runs():
    text = (ROOT / "deploy" / "nightly_http_refresh.sh").read_text(encoding="utf-8")
    steps = text.count("|| FAILS=$((FAILS+1))")
    assert steps == 7
    assert f"TOTAL_STEPS={steps}" in text and 'steps failed: ${FAILS}/${TOTAL_STEPS}"' in text and "/5" not in text


def test_ops02_no_tracked_shell_script_has_carriage_returns():
    try:
        listed = subprocess.run(["git", "ls-files", "*.sh"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    except (OSError, subprocess.CalledProcessError):
        listed = [str(p.relative_to(ROOT)) for p in ROOT.glob("**/*.sh") if "node_modules" not in p.parts and ".venv" not in p.parts]
    assert listed
    crlf = [name for name in listed if (ROOT / name).is_file() and b"\r" in (ROOT / name).read_bytes()]
    assert crlf == []
    assert "*.sh text eol=lf" in (ROOT / ".gitattributes").read_text(encoding="utf-8")


# --- pg tier: the insert-only put and the per-kind retention on a real database -----------------------------------------------


@pytest.mark.pg
def test_loop13_pg_store_put_new_and_per_kind_pruning_on_a_real_database(pg_db):
    s = loop_store.PgStore(connect=pg_db.connect)
    path = f"requests/{NAME}.json"
    assert s.put_new(path, b'{"first": 1}', "cloud") is True
    with pytest.raises(loop_store.StoreError, match="exists"):
        s.put_new(path, b'{"second": 2}', "cloud")
    assert s.get(path) == b'{"first": 1}'
    for day in range(1, 5):
        s.put(f"runs/fleet_2026110{day}T090000Z/MANIFEST.json", json.dumps({"kind": "fleet"}).encode())
    for hour in (10, 11, 12):
        s.put(f"runs/fleet_20261106T{hour}0000Z/MANIFEST.json", json.dumps({"kind": "requested"}).encode())
    assert loop_store.prune_runs(s, keep=2, keep_requested=1) == 4
    kept = sorted({e.path.split("/")[1] for e in s.list("runs/")})
    assert kept == ["fleet_20261103T090000Z", "fleet_20261104T090000Z", "fleet_20261106T120000Z"]
