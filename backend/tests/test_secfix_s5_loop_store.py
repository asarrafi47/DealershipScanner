"""Fixes for the scan loop store, its API, the scrubber, the tick budgets and the job retry environment (bundle S5).

Offline: ``MemStore``, a recording fake for the database connection, local Flask test clients and fakes for the
scan effects. The ``pg`` tests at the end run the new SQL on a real Postgres.
"""

from __future__ import annotations

import importlib.util
import io
import json
import tarfile
import threading
from datetime import datetime, timezone
from pathlib import Path

import pytest
from flask import Flask

from backend.routes import loop_api
from backend.scanner import job_diagnosis
from backend.scanner.loop import requests as rq
from backend.scanner.loop import scrub
from backend.scanner.loop import store as ls
from backend.scanner.loop.config import DEFAULTS
from backend.scripts import ops_publish, ops_publisher, ops_tick as tick

ROOT = Path(__file__).resolve().parents[2]
READ = "r" * 32
SUBMIT = "s" * 32
NOW = datetime(2026, 11, 21, 12, 0, 0, tzinfo=timezone.utc)
REQ = "rq-20261121T110000Z-01"
GOOD_REQUEST = {"schema": 1, "kind": "rescan", "dealers": ["abc-com"], "proposal": None, "fix_cycle": 1,
                "executor": "railway", "note": ""}
RECIPE = {"dealer_id": "abc-com", "url": "https://feed.abc.example/api/inventory?page=1", "method": "GET",
          "content_type": "application/json", "post_template": None, "auth_headers": {}, "pagination": "page_query",
          "vehicle_rows": 10, "total_count": 10, "provider_hint": "x", "stale": False, "stale_reason": ""}


def _h(token):
    return {"Authorization": "Bearer " + token}


def _proposal(dealer="abc-com") -> str:
    return json.dumps({"schema": 1, "dealer_id": dealer, "base_canonical_sha256": "none",
                       "recipes": [{**RECIPE, "dealer_id": dealer}], "scan_hints": {}, "evidence_refs": [],
                       "rationale": "workspace/dealer_logs/" + dealer + "/summary.md"})


@pytest.fixture()
def mem(monkeypatch):
    store = ls.MemStore()
    monkeypatch.setattr(loop_api, "_store_override", store)
    monkeypatch.setenv("LOOP_READ_TOKEN", READ)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", SUBMIT)
    return store


@pytest.fixture()
def client(mem):
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    return app.test_client()


def _submit(client, path, text, token=SUBMIT):
    return client.post("/api/loop/submit", json={"path": path, "text": text}, headers=_h(token))


# --- LOOP-04: session files have a quota of their own ---------------------------------------------------------------


def test_the_cloud_quota_refuses_the_next_file_while_railway_still_writes():
    s = ls.MemStore(cloud_max_files=3)
    for n in range(3):
        assert s.put(f"findings/f{n}.md", b"x", "cloud") is True
    with pytest.raises(ls.QuotaError, match="quota"):
        s.put("findings/f3.md", b"x", "cloud")
    assert s.put("findings/f0.md", b"changed", "cloud") is True  # a file a session rewrites is not a new file
    assert s.put("findings/from-railway.md", b"x", "railway") is True  # Railway's own writes are not counted
    assert s.put("workspace/dealer_logs/abc-com/summary.md", b"x", "cloud") is True  # the count is per root


def test_the_cloud_quota_counts_bytes_across_roots_and_a_session_rewrite_of_a_railway_file():
    s = ls.MemStore(cloud_max_total=100)
    s.put("workspace/dealer_logs/abc-com/summary.md", b"r" * 80, "railway")
    assert s.put("findings/a.md", b"c" * 60, "cloud") is True
    with pytest.raises(ls.QuotaError):
        s.put("findings/b.md", b"c" * 50, "cloud")
    assert s.put("mirror/big.tsv", b"r" * 500, "railway") is True
    with pytest.raises(ls.QuotaError):  # the session takes over Railway's note: it counts from then on
        s.put("workspace/dealer_logs/abc-com/summary.md", b"c" * 80, "cloud")
    assert s.put("findings/a.md", b"c" * 90, "cloud") is True  # growing its own file within the quota


def test_put_new_is_under_the_quota_too():
    s = ls.MemStore(cloud_max_files=1)
    s.put_new(f"requests/{REQ}.json", b"{}", "cloud")
    with pytest.raises(ls.QuotaError):
        s.put_new("requests/rq-20261121T110000Z-02.json", b"{}", "cloud")
    s.put_new("proposals/abc-com/pr-20261121T105900Z.json", b"{}", "cloud")  # another root


def test_the_cloud_quota_always_leaves_room_below_the_export_cap():
    assert ls.CLOUD_MAX_TOTAL_BYTES < ls.MAX_EXPORT_BYTES < ls.MAX_TOTAL_BYTES


def test_the_api_answers_507_when_the_session_quota_is_used_up(monkeypatch):
    small = ls.MemStore(cloud_max_files=2)
    monkeypatch.setattr(loop_api, "_store_override", small)
    monkeypatch.setenv("LOOP_READ_TOKEN", READ)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", SUBMIT)
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    c = app.test_client()
    assert _submit(c, "findings/a.md", "a").status_code == 200
    assert _submit(c, "findings/b.md", "b").status_code == 200
    third = _submit(c, "findings/c.md", "c")
    assert third.status_code == 507 and small.get("findings/c.md") is None
    assert _submit(c, "findings/a.md", "rewritten").status_code == 200
    small.put("findings/from-railway.md", b"x", "railway")  # Railway keeps writing


def test_a_full_store_answers_507_not_400(monkeypatch):
    full = ls.MemStore(max_total=10)
    monkeypatch.setattr(loop_api, "_store_override", full)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", SUBMIT)
    monkeypatch.setenv("LOOP_READ_TOKEN", READ)
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    assert _submit(app.test_client(), "findings/a.md", "x" * 50).status_code == 507


def test_a_proposal_or_dealer_note_for_an_id_outside_the_published_roster_is_refused(client, mem):
    note = "workspace/dealer_logs/zzz-com/summary.md"
    assert _submit(client, note, "no roster yet\n").status_code == 200  # no roster, no restriction
    mem.put(ls.ROSTER_PATH, ls.roster_bytes(["abc-com", "def-com"]), "railway")
    assert _submit(client, note, "again\n").status_code == 400
    assert mem.get(note) == b"no roster yet\n"
    assert _submit(client, "workspace/dealer_logs/abc-com/summary.md", "ok\n").status_code == 200
    ghost = _submit(client, "proposals/zzz-com/pr-20261121T105900Z.json", _proposal("zzz-com"))
    assert ghost.status_code == 400 and "unknown dealer" in ghost.get_json()["error"]
    assert _submit(client, "proposals/abc-com/pr-20261121T105900Z.json", _proposal("abc-com")).status_code == 200


def test_an_unreadable_roster_does_not_block_sessions(client, mem):
    for body in (b"not json", b'{"dealers": "abc-com"}', b'{"dealers": [1, 2]}', b"[]"):
        mem.put(ls.ROSTER_PATH, body, "railway")
        assert ls.load_roster(mem) is None
        assert _submit(client, "workspace/dealer_logs/zzz-com/summary.md", "x\n").status_code == 200


def test_a_session_cannot_write_the_roster_or_any_config(client):
    assert _submit(client, ls.ROSTER_PATH, '{"schema":1,"dealers":["x-com"]}').status_code == 400


def test_the_tick_publishes_the_roster_it_knows():
    s = ls.MemStore()
    assert tick.publish_roster(s, {"def-com", "abc-com", "Not A Dealer", 5}) is True
    assert ls.load_roster(s) == frozenset({"abc-com", "def-com"})
    assert [e.path for e in s.list("config/")] == ["config/roster.json"]
    assert tick.publish_roster(s, {"abc-com", "def-com"}) is False  # unchanged
    assert tick.publish_roster(s, set()) is False and ls.load_roster(s) == frozenset({"abc-com", "def-com"})


def test_a_roster_too_large_for_the_store_is_dropped_not_fatal(capsys):
    s = ls.MemStore()
    ids = {"dealer-" + str(n) + "-" + "x" * 60 for n in range(5000)}
    assert tick.publish_roster(s, ids) is False
    assert "not published" in capsys.readouterr().err and s.get(ls.ROSTER_PATH) is None


def test_the_owner_can_list_and_delete_what_sessions_wrote_and_nothing_else(monkeypatch, capsys):
    clock = [1_000_000.0]
    s = ls.MemStore(clock=lambda: clock[0])
    s.put("findings/old.md", b"old", "cloud")
    s.put("findings/rail.md", b"railway", "railway")
    clock[0] += 40 * 86400
    s.put("findings/new.md", b"new", "cloud")
    monkeypatch.setattr(ops_publisher, "open_store", lambda env: s)
    env = {"LOOP_STORE": "db"}
    assert ops_publish.main(["prune-cloud", "--prefix", "findings/", "--older-than-days", "30"], env) == 0
    assert "1 cloud-written file(s)" in capsys.readouterr().out and s.get("findings/old.md") == b"old"
    assert ops_publish.main(["prune-cloud", "--prefix", "findings/", "--older-than-days", "30", "--yes"], env) == 0
    assert s.get("findings/old.md") is None and s.get("findings/new.md") and s.get("findings/rail.md")
    assert ops_publish.main(["prune-cloud", "--prefix", "findings/", "--yes"], env) == 0
    assert s.get("findings/new.md") is None and s.get("findings/rail.md") == b"railway"


@pytest.mark.parametrize("args", [["--prefix", "../x"], ["--prefix", "nowhere/"], ["--prefix", "findings/", "--older-than-days", "0"],
                                  ["--prefix", "findings/", "--older-than-days", "-3"]])
def test_prune_cloud_refuses_bad_arguments(monkeypatch, args):
    s = ls.MemStore()
    s.put("findings/a.md", b"x", "cloud")
    monkeypatch.setattr(ops_publisher, "open_store", lambda env: s)
    assert ops_publish.main(["prune-cloud", *args, "--yes"], {"LOOP_STORE": "db"}) == 2
    assert s.get("findings/a.md") == b"x"
    assert ops_publish.main(["prune-cloud", "--prefix", "findings/"], {}) == 2  # LOOP_STORE is not db


def _client_module():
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


def test_pull_asks_for_one_prefix_at_a_time_and_skips_one_that_is_too_large(monkeypatch, tmp_path, capsys):
    lc = _client_module()
    asked = []

    def fake_call(method, route, token_env, body=None, timeout=60):
        asked.append(route)
        if route.startswith("/api/loop/export?prefix=workspace%2Fdealer_logs%2F"):
            return 413, b'{"error": "export too large"}'
        if route.startswith("/api/loop/export?prefix="):
            name = route.split("=", 1)[1].replace("%2F", "/")
            return 200, _tar({name + "a.md": b"x"})
        return 404, b""

    monkeypatch.setattr(lc, "_call", fake_call)
    assert lc.pull(tmp_path) == 0
    exports = [r for r in asked if r.startswith("/api/loop/export")]
    assert len(exports) == len(lc.PULL_PREFIXES) and all(r.count("prefix=") == 1 for r in exports)
    assert (tmp_path / "mirror" / "a.md").is_file() and (tmp_path / "findings" / "a.md").is_file()
    assert not (tmp_path / "workspace").exists()
    assert "skipped workspace/dealer_logs/" in capsys.readouterr().err


def test_pull_fails_when_every_prefix_is_too_large_or_the_server_refuses(monkeypatch, tmp_path):
    lc = _client_module()
    monkeypatch.setattr(lc, "_call", lambda *a, **k: (413, b""))
    with pytest.raises(lc.ClientError):
        lc.pull(tmp_path)
    monkeypatch.setattr(lc, "_call", lambda *a, **k: (401, b""))
    with pytest.raises(lc.ClientError, match="HTTP 401"):
        lc.pull(tmp_path)


def test_pull_waits_and_asks_again_when_the_server_is_busy(monkeypatch, tmp_path):
    lc = _client_module()
    waits, answers = [], iter([(429, b""), (429, b""), (200, _tar({"findings/a.md": b"x"}))])
    monkeypatch.setattr(lc.time, "sleep", waits.append)

    def fake_call(method, route, token_env, body=None, timeout=60):
        if route.startswith("/api/loop/export?prefix=workspace"):
            return next(answers)
        if route.startswith("/api/loop/export"):
            return 200, _tar({})
        return 404, b""

    monkeypatch.setattr(lc, "_call", fake_call)
    assert lc.pull(tmp_path) == 0
    assert waits == list(lc.RETRY_DELAYS[:2])
    monkeypatch.setattr(lc, "_call", lambda *a, **k: (429, b""))
    waits.clear()
    with pytest.raises(lc.ClientError, match="HTTP 429"):
        lc.pull(tmp_path)
    assert waits == list(lc.RETRY_DELAYS)


# --- LOOP-06: the unprocessed-request count is one query -------------------------------------------------------------


class _Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.rowcount = 1

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, args=()):
        self.conn.log.append((" ".join(sql.split()), args))

    def fetchone(self):
        return self.conn.one

    def fetchall(self):
        return self.conn.all


class _Conn:
    """Records every statement; ``connections`` counts how many connections were opened."""

    def __init__(self, shared):
        self.log = shared["log"]
        self.one, self.all = shared["one"], shared["all"]
        shared["connections"] += 1

    def cursor(self):
        return _Cursor(self)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


def _fake_pg(one=(0,), rows=()):
    shared = {"log": [], "one": one, "all": list(rows), "connections": 0}
    return ls.PgStore(connect=lambda: _Conn(shared)), shared


def test_the_pending_request_count_takes_one_query_however_many_requests_exist():
    store, shared = _fake_pg(one=(7,))
    assert store.pending_request_count() == 7
    assert shared["connections"] == 1 and len(shared["log"]) == 1
    assert "requests/" in shared["log"][0][0] and "NOT EXISTS" in shared["log"][0][0]


def test_the_submit_route_counts_pending_requests_without_a_query_per_file(client, mem):
    for n in range(60):
        mem.put(f"requests/rq-20261120T1100{n // 10}{n % 10}Z-01.json", b"{}")
        if n % 2:
            mem.put(f"requests/rq-20261120T1100{n // 10}{n % 10}Z-01.status.json", b"{}")
    assert mem.pending_request_count() == 30
    calls = []
    original = mem.exists
    mem.exists = lambda path: calls.append(path) or original(path)
    assert _submit(client, f"requests/{REQ}.json", json.dumps(GOOD_REQUEST)).status_code == 200
    assert calls == [f"requests/{REQ}.json"]  # only the file being written was looked up


# --- LOOP-09: an export is two store calls per prefix, and exports are limited ---------------------------------------


class _CountingStore(ls.MemStore):
    def __init__(self):
        super().__init__()
        self.calls = []

    def list(self, prefix=""):
        self.calls.append("list")
        return super().list(prefix)

    def get(self, path):
        self.calls.append("get")
        return super().get(path)

    def read_prefix(self, prefix):
        self.calls.append("read_prefix")
        return super().read_prefix(prefix)


def test_export_tar_makes_a_constant_number_of_store_calls_per_prefix():
    s = _CountingStore()
    for n in range(200):
        s.put(f"findings/f{n}.md", b"x")
        s.put(f"mirror/m{n}.tsv", b"y")
    data = ls.export_tar(s, ["findings/", "mirror/", "findings/"])
    assert s.calls == ["list", "read_prefix", "list", "read_prefix"]  # the repeated prefix is read once
    assert len(tarfile.open(fileobj=io.BytesIO(data), mode="r:gz").getnames()) == 400


def test_export_tar_adds_a_file_found_under_two_prefixes_once_and_refuses_before_reading_bodies(monkeypatch):
    s = _CountingStore()
    s.put("runs/fleet_20261103T090000Z/a.md", b"aaaa")
    names = tarfile.open(fileobj=io.BytesIO(ls.export_tar(s, ["runs/", "runs/fleet_"])), mode="r:gz").getnames()
    assert names == ["runs/fleet_20261103T090000Z/a.md"]
    s.calls.clear()
    monkeypatch.setattr(ls, "MAX_EXPORT_BYTES", 3)
    with pytest.raises(ls.StoreError):
        ls.export_tar(s, ["runs/"])
    assert s.calls == ["list"]


def test_the_pg_store_reads_a_prefix_with_one_query():
    store, shared = _fake_pg(rows=[("findings/a.md", b"a"), ("findings/b.md", memoryview(b"bb"))])
    assert store.read_prefix("findings/") == [("findings/a.md", b"a"), ("findings/b.md", b"bb")]
    assert shared["connections"] == 1 and "body" in shared["log"][0][0]


def test_a_second_export_gets_429_while_the_slots_are_taken(client, mem, monkeypatch):
    mem.put("findings/a.md", b"a")
    slots = threading.BoundedSemaphore(1)
    monkeypatch.setattr(loop_api, "_export_slots", slots)
    assert slots.acquire(blocking=False)
    busy = client.get("/api/loop/export?prefix=findings/", headers=_h(READ))
    assert busy.status_code == 429 and busy.headers["Retry-After"]
    slots.release()
    assert client.get("/api/loop/export?prefix=findings/", headers=_h(READ)).status_code == 200
    assert slots.acquire(blocking=False)  # the finished export gave its slot back
    slots.release()


def test_a_refused_export_gives_its_slot_back(client, mem, monkeypatch):
    slots = threading.BoundedSemaphore(1)
    monkeypatch.setattr(loop_api, "_export_slots", slots)
    monkeypatch.setattr(ls, "MAX_EXPORT_BYTES", 1)
    mem.put("findings/a.md", b"aa")
    assert client.get("/api/loop/export?prefix=findings/", headers=_h(READ)).status_code == 413
    assert client.get("/api/loop/export?prefix=findings/", headers=_h(READ)).status_code == 413  # not 429


def test_repeated_prefixes_in_one_request_are_read_once(client, mem):
    counting = _CountingStore()
    counting.put("findings/a.md", b"a")
    loop_api._store_override = counting
    r = client.get("/api/loop/export?" + "&".join(["prefix=findings/"] * 12), headers=_h(READ))
    assert r.status_code == 200 and counting.calls == ["list", "read_prefix"]


# --- LOOP-05: the budgets hold inside one tick -------------------------------------------------------------------------


def _request(kind="rescan", dealers=("abc-com",), proposal=None):
    return {"schema": 1, "kind": kind, "dealers": list(dealers), "proposal": proposal, "fix_cycle": 1,
            "executor": "railway", "note": ""}


CTX = {"manifest_ids": {"abc-com", "def-com"}, "do_not_scan": set(), "recipe_only_not_revived": set(), "blocked": set()}


def _write_requests(clone, n, **kw):
    folder = clone / "requests"
    folder.mkdir(parents=True, exist_ok=True)
    names = [f"rq-20261121T1100{i:02d}Z-01" for i in range(n)]
    for name in names:
        (folder / (name + ".json")).write_text(json.dumps(_request(**kw)))
    return names


def test_ten_rescans_of_one_dealer_run_no_more_than_its_attempt_budget(tmp_path):
    clone = tmp_path / "clone"
    _write_requests(clone, 10)
    ran = []
    executors = {"rescan": lambda name, request, proposal: (ran.append(name) or ("done", "", "ok"))}
    counts = tick.process(clone, tmp_path / "ledger.jsonl", DEFAULTS, CTX, executors, NOW, tmp_path / "rb")
    assert len(ran) == DEFAULTS.attempts_per_dealer == counts["ran"]
    assert counts["deferred"] == 7 and counts["rejected"] == 0
    # the deferred ones have no status yet; the next tick answers them from the ledger
    later = tick.process(clone, tmp_path / "ledger.jsonl", DEFAULTS, CTX, executors, NOW, tmp_path / "rb")
    assert later == {"rejected": 7, "ran": 0, "deferred": 0} and len(ran) == 3


def test_the_budget_counts_down_from_what_the_dealer_already_used(tmp_path):
    clone = tmp_path / "clone"
    events = [{"t": "2026-11-21T08:00:00Z", "ev": "finish", "rq": f"rq-20261121T08000{n}Z-01", "kind": "rescan",
               "dealers": ["abc-com"], "tick": "t" + str(n)} for n in range(2)]
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_text("".join(json.dumps(e) + "\n" for e in events))
    _write_requests(clone, 5)
    ran = []
    executors = {"rescan": lambda name, request, proposal: (ran.append(name) or ("done", "", "ok"))}
    counts = tick.process(clone, ledger, DEFAULTS, CTX, executors, NOW, tmp_path / "rb")
    assert len(ran) == 1 and counts["deferred"] == 4  # 2 of 3 attempts were used before this tick


def test_plan_tick_gives_each_dealer_its_own_budget():
    accepted = [(f"rq-20261121T1100{i:02d}Z-01", _request(dealers=("abc-com" if i % 2 else "def-com",))) for i in range(10)]
    run, deferred = rq.plan_tick(accepted, DEFAULTS, [], NOW)
    assert len(run) == 6 and len(deferred) == 4
    assert [r["dealers"] for _n, r in run].count(["abc-com"]) == 3


def test_two_applies_for_one_dealer_in_one_tick_run_once():
    accepted = [("rq-20261121T110000Z-01", _request("apply", proposal="proposals/abc-com/pr-20261121T105900Z.json")),
                ("rq-20261121T110001Z-01", _request("apply", proposal="proposals/abc-com/pr-20261121T105901Z.json"))]
    run, deferred = rq.plan_tick(accepted, DEFAULTS, [], NOW)
    assert [n for n, _r in run] == ["rq-20261121T110000Z-01"] and len(deferred) == 1
    other_day = [{"t": "2026-11-20T08:00:00Z", "ev": "finish", "rq": "rq-x", "kind": "apply", "dealers": ["abc-com"]}]
    run, _deferred = rq.plan_tick(accepted, DEFAULTS, other_day, NOW)
    assert len(run) == 1  # yesterday's apply does not count against today's one


def test_a_dealer_is_probed_once_per_tick():
    accepted = [(f"rq-20261121T1100{i:02d}Z-01", _request("probe", dealers=("abc-com", "def-com") if i == 0 else ("abc-com",)))
                for i in range(4)]
    run, deferred = rq.plan_tick(accepted, DEFAULTS, [], NOW)
    assert len(run) == 1 and len(deferred) == 3
    other = [("rq-20261121T110005Z-01", _request("probe", dealers=("ghi-com",)))]
    run, _ = rq.plan_tick(accepted + other, DEFAULTS, [], NOW)
    assert len(run) == 2  # a different dealer is not held back


def test_validate_requests_are_not_limited_by_the_scan_budgets():
    accepted = [(f"rq-20261121T1100{i:02d}Z-01", _request("validate", proposal="proposals/abc-com/pr-20261121T105900Z.json"))
                for i in range(5)]
    run, deferred = rq.plan_tick(accepted, DEFAULTS, [], NOW)
    assert len(run) == 5 and not deferred


# --- LOOP-07: the scrubber knows more spellings --------------------------------------------------------------------------

SECRET = "SECRETVALUE12345"


@pytest.mark.parametrize("text", [
    f"https://d.example/api/inv?accessToken={SECRET}&page=2",
    f"https://d.example/api/inv?authToken={SECRET}",
    f"https://d.example/api/inv?jsessionid={SECRET}",
    f"https://d.example/api/inv?PHPSESSID={SECRET}",
    f"https://d.example/api/inv?clientSecret={SECRET}",
    f"https://d.example/api/inv?csrftoken={SECRET}",
    f"https://d.example/api/inv?sid={SECRET}",
    f"https://d.example/api/inv?Ocp-Apim-Subscription-Key={SECRET}",
])
def test_query_parameters_written_in_other_styles_are_blanked_and_flagged(text):
    out, counts = scrub.scrub_text(text, {})
    assert SECRET not in out and counts["url_param"] == 1
    with pytest.raises(ValueError):
        scrub.assert_clean({"a.md": text}, {})
    scrub.assert_clean({"a.md": out}, {})


@pytest.mark.parametrize("text", [
    f"Ocp-Apim-Subscription-Key: {SECRET}",
    f"apikey: {SECRET}",
    f"api-key: {SECRET}",
    f"X-Auth-Token: {SECRET}",
    f"X-Api-Token: {SECRET}",
    f"Proxy-Authorization: Basic {SECRET}",
    f'{{"accessToken": "{SECRET}"}}',
    f'{{"api_key": "{SECRET}", "n": 1}}',
    f"clientSecret={SECRET}",
    f"retry after Bearer {SECRET}{SECRET}",
    f"error body eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.{SECRET}",
])
def test_header_and_json_names_bearer_values_and_jwts_are_blanked(text):
    out, counts = scrub.scrub_text(text, {})
    assert SECRET not in out and counts["header_value"] >= 1
    again, more = scrub.scrub_text(out, {})
    assert again == out and sum(more.values()) == 0  # idempotent


def test_a_mark_in_front_of_more_text_does_not_hide_the_rest_of_the_value():
    out, _ = scrub.scrub_text(f"Cookie: [redacted:param]{SECRET}", {})
    assert SECRET not in out


@pytest.mark.parametrize("text", [
    "monkey-key lookup; cookies: 3; keyword=suv; primary key id; the author: Bob; token count: 4",
    "https://h.example/p?pageSize=20&keyword=x&make=Ford&sortKey=price&authority=a",
    "Bearer instruments are listed above",
    "x-ray: fine, key: none, auth: none",
])
def test_ordinary_text_is_left_alone(text):
    out, counts = scrub.scrub_text(text, {})
    assert out == text and sum(counts.values()) == 0


def test_environment_values_named_pepper_salt_or_sid_are_secrets():
    env = {"EMAIL_VERIFY_PEPPER": "p" * 20, "PHONE_HASH_PEPPER": "q" * 20, "REVIEWS_IP_HASH_SALT": "s" * 20,
           "TWILIO_ACCOUNT_SID": "AC" + "0123456789abcdef" * 2, "OUTSIDE": "o" * 20, "PLAIN": "ordinary-value-here"}
    found = scrub.secret_values(env)
    for name in ("EMAIL_VERIFY_PEPPER", "PHONE_HASH_PEPPER", "REVIEWS_IP_HASH_SALT", "TWILIO_ACCOUNT_SID"):
        assert env[name] in found
    assert env["OUTSIDE"] not in found and env["PLAIN"] not in found
    out, counts = scrub.scrub_text("pepper " + env["PHONE_HASH_PEPPER"], env)
    assert env["PHONE_HASH_PEPPER"] not in out and counts["env_value"] == 1


def test_every_vault_role_secret_name_is_picked_up():
    from backend.utils.vault_role import VAULT_ROLE_SECRET_NAMES

    env = {name: "value-of-" + name.lower() for name in VAULT_ROLE_SECRET_NAMES}
    assert set(scrub.secret_values(env)) == set(env.values())


# --- LOOP-08: the documentation says what the mirror holds ------------------------------------------------------------


def test_bundle_doc_says_the_mirror_is_published_verbatim():
    text = (ROOT / "docs" / "scan_loop" / "BUNDLE.md").read_text(encoding="utf-8")
    assert "Recipe mirror, `recipes_full` and proposals pass only the exact-value check" not in text
    assert "published verbatim" in text and "auth_headers" in text


# --- LOOP-11: the two tokens must differ ------------------------------------------------------------------------------


def test_one_value_in_both_token_variables_does_not_let_the_read_token_write(client, mem, monkeypatch):
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", READ)
    mem.put("findings/a.md", b"hi")
    assert _submit(client, "findings/b.md", "x", READ).status_code == 503
    assert mem.get("findings/b.md") is None
    assert client.get("/api/loop/list", headers=_h(READ)).status_code == 503
    assert client.get("/api/loop/list", headers=_h("x" * 32)).status_code == 401  # a stranger learns nothing
    assert client.get("/api/loop/list").status_code == 401


def test_distinct_tokens_keep_working(client, mem):
    assert _submit(client, "findings/b.md", "x", SUBMIT).status_code == 200
    assert client.get("/api/loop/list?prefix=findings/", headers=_h(READ)).status_code == 200
    assert _submit(client, "findings/c.md", "x", READ).status_code == 401


# --- LOOP-12: bad input is a 400, not a 500 ---------------------------------------------------------------------------


def test_a_deeply_nested_body_is_a_400(client):
    deep = "[" * 100_000
    r = client.post("/api/loop/submit", data=deep, content_type="application/json", headers=_h(SUBMIT))
    assert r.status_code == 400
    r = client.post("/api/loop/submit", data='{"path": ' + deep + "}", content_type="application/json", headers=_h(SUBMIT))
    assert r.status_code == 400


@pytest.mark.parametrize("prefix", ["runs/%00", "runs/a\x00b", "runs/a b", "runs/a%b", "runs/a;b", "runs/../x", "runs//x",
                                    "runs/ab\\cd", "findings/\n", "runs/x/" + "a" * 120, "runs/é"])
def test_prefixes_with_odd_characters_are_refused(client, prefix):
    assert not ls.prefix_ok(prefix)
    assert client.get("/api/loop/list", query_string={"prefix": prefix}, headers=_h(READ)).status_code == 400
    assert client.get("/api/loop/export", query_string={"prefix": prefix}, headers=_h(READ)).status_code == 400
    assert client.get("/api/loop/list?prefix=runs/%00", headers=_h(READ)).status_code == 400


@pytest.mark.parametrize("prefix", ["runs/", "runs/fleet_", "runs/fleet_20261103T090000Z/", "workspace/dealer_logs/",
                                    "workspace/dealer_logs/abc-com/", "workspace/dealer_logs/abc-com/sum",
                                    "workspace/dealer_logs/_learning/", "workspace/dealer_logs/_lea", "mirror/recipes/",
                                    "proposals/abc-com/pr-2026", "requests/rq-", "findings/a.md", "config/"])
def test_the_prefixes_the_loop_uses_still_pass(prefix):
    assert ls.prefix_ok(prefix)


def test_every_stored_path_is_also_a_valid_prefix():
    for path in ("runs/fleet_20261103T090000Z/MANIFEST.json", "workspace/dealer_logs/_learning/lessons.md",
                 "mirror/recipes/abc-com.json", "requests/rq-20261121T110000Z-01.status.json", "config/loop.json"):
        assert ls.path_ok(path) and ls.prefix_ok(path)


# --- PROC-01, MOB-08: a retry may only change the browser path ---------------------------------------------------------


@pytest.mark.parametrize("key", ["ANTHROPIC_BASE_URL", "PYTHONPATH", "PYTHONSTARTUP", "LD_PRELOAD", "HTTPS_PROXY",
                                 "REQUESTS_CA_BUNDLE", "INVENTORY_DATABASE_URL", "DATABASE_URL", "SCANNER_ALLOW_BROWSER", "PATH",
                                 "NODE_OPTIONS", ""])
def test_a_diagnosis_cannot_name_other_environment_variables(key):
    got = job_diagnosis._normalize_diagnosis({"retry_actions": [{"type": "set_env", "key": key, "value": "/x"},
                                                                {"type": "set_profile", "value": "resilient"}]})
    assert got["retry_actions"] == [{"type": "set_profile", "value": "resilient"}]
    out = job_diagnosis.apply_diagnosis_to_payload({"url": "https://x.example"}, {"retry_actions": [
        {"type": "set_env", "key": key, "value": "/x"}]})
    assert "retry_env" not in out


@pytest.mark.parametrize("value", ["chrome", "/tmp/evil.sh", "/usr/bin/../bin/sh", "/opt/chrome\n/bin/sh", "", "/a/chrome/../sh",
                                   "/usr/bin/python3"])
def test_the_browser_path_must_be_an_absolute_path_to_a_browser(value):
    assert not job_diagnosis.retry_env_ok("PUPPETEER_EXECUTABLE_PATH", value)


def test_the_documented_retry_variable_still_works():
    path = "/root/.cache/ms-playwright/chromium-1234/chrome-linux/chrome"
    assert job_diagnosis.retry_env_ok("PUPPETEER_EXECUTABLE_PATH", path)
    got = job_diagnosis._normalize_diagnosis({"retry_actions": [{"type": "set_env", "key": "PUPPETEER_EXECUTABLE_PATH", "value": path}]})
    assert got["retry_actions"] == [{"type": "set_env", "key": "PUPPETEER_EXECUTABLE_PATH", "value": path}]
    out = job_diagnosis.apply_diagnosis_to_payload({"retry_env": {"LD_PRELOAD": "/x"}}, got)
    assert out["retry_env"] == {"PUPPETEER_EXECUTABLE_PATH": path}  # what an old payload held outside the list is dropped


def test_the_worker_ignores_retry_env_outside_the_list(monkeypatch):
    spec = importlib.util.spec_from_file_location("scanner_worker_loop_s5", ROOT / "scripts" / "scanner_worker_loop.py")
    worker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker)
    monkeypatch.delenv("LD_PRELOAD", raising=False)
    monkeypatch.delenv("PYTHONPATH", raising=False)
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:3128")
    payload = {"retry_env": {"LD_PRELOAD": "/x.so", "PYTHONPATH": "/x", "HTTPS_PROXY": "http://evil.example",
                             "PUPPETEER_EXECUTABLE_PATH": "/opt/chromium/chrome", "": "x"}}
    env = worker._subprocess_env(payload)
    assert "LD_PRELOAD" not in env and "PYTHONPATH" not in env
    assert env["HTTPS_PROXY"] == "http://proxy.example:3128"  # the worker's own value stays
    assert env["PUPPETEER_EXECUTABLE_PATH"] == "/opt/chromium/chrome"
    assert "SCANNER_ALLOW_BROWSER" not in env
    assert worker._subprocess_env({"retry_env": ["LD_PRELOAD"]}).get("LD_PRELOAD") is None
    assert worker._subprocess_env({}) is not None


# --- pg tier: the new SQL on a real Postgres -------------------------------------------------------------------------


@pytest.mark.pg
def test_pg_cloud_quota_pending_count_prefix_read_and_cloud_prune(pg_db):
    s = ls.PgStore(connect=pg_db.connect, cloud_max_total=100, cloud_max_files=3)
    s.put("findings/a.md", b"a" * 40, "cloud")
    s.put("findings/b.md", b"b" * 40, "cloud")
    with pytest.raises(ls.QuotaError):
        s.put("findings/c.md", b"c" * 40, "cloud")  # 120 bytes would pass the 100 byte quota
    assert s.put("findings/c.md", b"c" * 10, "cloud") is True
    with pytest.raises(ls.QuotaError):
        s.put("findings/d.md", b"d", "cloud")  # the fourth file under findings/
    assert s.put("findings/b.md", b"b" * 45, "cloud") is True  # a rewrite is not counted twice
    assert s.put("findings/rail.md", b"r" * 500, "railway") is True
    assert s.put("workspace/dealer_logs/abc-com/summary.md", b"x", "cloud") is True  # another root: count only
    with pytest.raises(ls.QuotaError):
        s.put_new(f"requests/{REQ}.json", b"z" * 50, "cloud")
    small = ls.PgStore(connect=pg_db.connect, max_total=s.total_bytes())
    with pytest.raises(ls.QuotaError, match="full"):
        small.put("findings/e.md", b"e", "railway")

    for n in range(5):
        s.put(f"requests/rq-20261121T11000{n}Z-01.json", b"{}", "railway")
    s.put("requests/rq-20261121T110000Z-01.status.json", b"{}", "railway")
    s.put("requests/rq-20261121T110001Z-01.status.json", b"{}", "railway")
    assert s.pending_request_count() == 3

    assert s.read_prefix("findings/") == [(e.path, s.get(e.path)) for e in s.list("findings/")]
    assert s.list("findings/_x") == [] and [e.path for e in s.list("findings/a")] == ["findings/a.md"]

    assert [e.path for e in s.cloud_entries("findings/")] == ["findings/a.md", "findings/b.md", "findings/c.md"]
    assert s.cloud_entries("findings/", older_than_days=1) == []
    assert s.delete_cloud("findings/", older_than_days=1) == 0
    assert s.delete_cloud("findings/") == 3
    assert s.get("findings/rail.md") and s.get("findings/a.md") is None
    assert s.get("workspace/dealer_logs/abc-com/summary.md") == b"x"


@pytest.mark.pg
def test_pg_roster_binding_and_one_busy_export(pg_db, monkeypatch):
    s = ls.PgStore(connect=pg_db.connect)
    monkeypatch.setattr(loop_api, "_store_override", s)
    monkeypatch.setenv("LOOP_READ_TOKEN", READ)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", SUBMIT)
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    c = app.test_client()
    assert tick.publish_roster(s, ["abc-com"]) is True
    assert _submit(c, "workspace/dealer_logs/abc-com/summary.md", "ok\n").status_code == 200
    assert _submit(c, "workspace/dealer_logs/zzz-com/summary.md", "no\n").status_code == 400
    assert _submit(c, f"requests/{REQ}.json", json.dumps(GOOD_REQUEST)).status_code == 200
    names = tarfile.open(fileobj=io.BytesIO(c.get("/api/loop/export?prefix=workspace/dealer_logs/&prefix=config/",
                                                  headers=_h(READ)).data), mode="r:gz").getnames()
    assert names == ["workspace/dealer_logs/abc-com/summary.md", "config/roster.json"]
