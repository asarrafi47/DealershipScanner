"""Shared cases for the loop store's cloud-write rules; run on MemStore (offline) and PgStore (pg tier)."""
from __future__ import annotations

import json
import threading

from flask import Flask

from backend.routes import loop_api
from backend.scanner.loop import requests as loop_requests
from backend.scanner.loop import store as ls

READ = "r" * 32
SUBMIT = "s" * 32


def request_body(dealer: str) -> str:
    return json.dumps({"schema": 1, "kind": "rescan", "dealers": [dealer], "proposal": None, "fix_cycle": 1,
                       "executor": "railway", "note": ""})


def make_client(monkeypatch, store):
    monkeypatch.setattr(loop_api, "_store_override", store)
    monkeypatch.setenv("LOOP_READ_TOKEN", READ)
    monkeypatch.setenv("LOOP_SUBMIT_TOKEN", SUBMIT)
    app = Flask(__name__)
    app.register_blueprint(loop_api.bp)
    return app


def submit(app, path, text):
    with app.test_client() as c:
        return c.post("/api/loop/submit", json={"path": path, "text": text},
                      headers={"Authorization": "Bearer " + SUBMIT})


def race(monkeypatch, app, posts):
    """Run the posts at once; every thread passes the content check before any of them writes."""
    barrier = threading.Barrier(len(posts), timeout=10)
    real = ls.submit_check

    def gated(path, data, exists):
        real(path, data, exists)
        barrier.wait()

    monkeypatch.setattr(ls, "submit_check", gated)
    out = [None] * len(posts)

    def run(i, path, text):
        out[i] = submit(app, path, text)

    threads = [threading.Thread(target=run, args=(i, p, t)) for i, (p, t) in enumerate(posts)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    monkeypatch.setattr(ls, "submit_check", real)
    return [r.status_code for r in out]


def case_concurrent_new_request_is_written_once(monkeypatch, store):
    app = make_client(monkeypatch, store)
    path = "requests/rq-20261121T110000Z-01.json"
    codes = race(monkeypatch, app, [(path, request_body("abc-com")), (path, request_body("xyz-com"))])
    assert sorted(codes) == [200, 409], codes
    assert json.loads(store.get(path))["dealers"] in (["abc-com"], ["xyz-com"])
    assert submit(app, path, request_body("abc-com")).status_code == 409


def case_unprocessed_limit_holds_under_concurrency(monkeypatch, store):
    app = make_client(monkeypatch, store)
    for i in range(loop_requests.MAX_UNPROCESSED - 1):
        store.put(f"requests/rq-20261120T1{i // 60:01d}{i % 60:02d}00Z-01.json", request_body("a-com").encode(), "cloud")
    codes = race(monkeypatch, app, [("requests/rq-20261121T110000Z-01.json", request_body("abc-com")),
                                    ("requests/rq-20261121T110000Z-02.json", request_body("abc-com"))])
    assert sorted(codes) == [200, 429], codes


def case_cloud_quota_leaves_railway_headroom(monkeypatch, store):
    app = make_client(monkeypatch, store)
    store.cloud_max_total = 3 * 1000
    note = "x" * 1000
    for i in range(3):
        rv = submit(app, f"findings/note-{i}.md", note)
        assert rv.status_code == 200, rv.get_json()
    rv = submit(app, "findings/note-3.md", note)
    assert rv.status_code == 507 and rv.get_json()["error"] == ls.ERR_CLOUD_FULL
    # rewriting an existing cloud file with the same size still fits
    assert submit(app, "findings/note-0.md", "y" * 1000).status_code == 200
    # Railway's own writes are not counted against the session quota
    assert store.put("workspace/dealer_logs/d1/scan_runs.md", b"z" * 50_000, "railway") is True


def case_cloud_file_count_cap(monkeypatch, store):
    app = make_client(monkeypatch, store)
    store.cloud_max_files = 2
    assert submit(app, "findings/a.md", "a").status_code == 200
    assert submit(app, "findings/b.md", "b").status_code == 200
    assert submit(app, "findings/c.md", "c").status_code == 507
    # the cap is per root, and an update of an existing file is not a new file
    assert submit(app, "findings/a.md", "a2").status_code == 200
    assert submit(app, "workspace/dealer_logs/abc-com/summary.md", "s").status_code == 200


def case_processed_requests_leave_the_cloud_quota(monkeypatch, store):
    app = make_client(monkeypatch, store)
    store.cloud_max_files = 2
    for i in (1, 2):
        assert submit(app, f"requests/rq-20261121T11000{i}Z-01.json", request_body("abc-com")).status_code == 200
    assert submit(app, "requests/rq-20261121T110003Z-01.json", request_body("abc-com")).status_code == 507
    # Railway answers the first request: it no longer counts
    store.put("requests/rq-20261121T110001Z-01.status.json", b'{"state":"done"}', "railway")
    assert submit(app, "requests/rq-20261121T110003Z-01.json", request_body("abc-com")).status_code == 200
    # never-overwrite still holds for the processed one
    assert submit(app, "requests/rq-20261121T110001Z-01.json", request_body("xyz-com")).status_code == 409


def case_cloud_files_past_the_window_leave_the_quota(monkeypatch, store, age):
    app = make_client(monkeypatch, store)
    store.cloud_max_total = 2000
    assert submit(app, "findings/a.md", "a" * 1500).status_code == 200
    assert submit(app, "findings/b.md", "b" * 1000).status_code == 507
    age("findings/a.md", 31)
    assert submit(app, "findings/b.md", "b" * 1000).status_code == 200


def case_cloud_edit_of_a_railway_note_counts_only_inside_the_window(monkeypatch, store, age):
    app = make_client(monkeypatch, store)
    store.cloud_max_total = 2000
    path = "workspace/dealer_logs/abc-com/summary.md"
    store.put(path, b"r" * 100, "railway")
    assert submit(app, path, "c" * 1500).status_code == 200  # now a cloud file
    assert submit(app, "findings/b.md", "b" * 1000).status_code == 507
    age(path, 31)
    assert submit(app, "findings/b.md", "b" * 1000).status_code == 200
