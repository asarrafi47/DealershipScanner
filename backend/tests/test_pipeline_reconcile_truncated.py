"""The pipeline's reconcile retires nothing after a truncated recipe replay.

A replay that stopped paginating on a transient failure (rate limit, server error)
sets ``feed_truncated`` on the scan result (test_recipe_partial_replay.py). The
scanner persists it in ``scan_runs.summary_json``; ``assess`` reads it back and
``reconcile_dealer`` (run.py after every shard batch, lifecycle.py after the retry)
then retires nothing, even when the partial run reached RECONCILE_MIN_SHARE of the
baseline. A run without the flag retires its stale rows as before.

The database cases run on the pg tier's migration-built clone (``pg_db``).
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone

import pytest

from backend.scanner.pipeline import run as run_mod
from backend.scanner.pipeline.reconcile import reconcile_dealer

DEALER = "trunc-d"
OLD = "2026-10-13T23:59:59Z"
FRESH = "2026-10-14T06:00:00Z"
SINCE = "2026-10-14T00:00:00+00:00"
WHY = "http_429 after 3 page(s)"


class _NoDb:
    """A connection that fails the test on any use: a truncated run reads nothing."""

    def __getattr__(self, name):
        raise AssertionError(f"reconcile used the database ({name}) on a truncated feed")


def _vin(tag: str, i: int) -> str:
    return f"1TR{tag}{i:013d}"  # 17 characters


def _seed(env, n: int, *, tag: str, scraped_at: str, condition: str = "Used") -> None:
    env.add_cars([
        {"vin": _vin(tag, i), "dealer_id": DEALER, "dealer_url": "https://trunc.example", "condition": condition,
         "scraped_at": scraped_at, "title": "2024 Test Car"}
        for i in range(n)
    ])


def _active(env) -> int:
    with env.connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM cars WHERE dealer_id = %s AND listing_active = 1",
                            (DEALER,)).fetchone()[0]


@pytest.mark.parametrize("buckets", [False, True])
def test_truncated_run_retires_nothing_and_reads_nothing(buckets):
    kw = ({"baseline_buckets": {"new": 0, "used": 100, "unknown": 0},
           "rows_buckets": {"new": 0, "used": 80, "unknown": 0}} if buckets else {})
    out = reconcile_dealer(_NoDb(), DEALER, SINCE, 100, 80, "ok", feed_truncated=WHY, **kw)
    assert out["retired"] == 0 and out["eligible"] is False
    assert out["reason"] == f"truncated_feed({WHY})"
    assert out["feed_truncated"] == WHY


def test_a_refused_verdict_still_reports_the_verdict():
    out = reconcile_dealer(_NoDb(), DEALER, SINCE, 100, 80, "no_rows", feed_truncated=WHY)
    assert out["reason"] == "verdict no_rows" and out["retired"] == 0


@pytest.fixture()
def lot(pg_db, monkeypatch):
    """20 stale and 80 fresh active used cars: 80 rows is 80% of the 100-row baseline."""
    from backend.scanner import database as sdb

    monkeypatch.setattr(sdb, "_vin_owner_table_ready", False)
    _seed(pg_db, 20, tag="S", scraped_at=OLD)
    _seed(pg_db, 80, tag="F", scraped_at=FRESH)
    return pg_db


@pytest.mark.pg
@pytest.mark.parametrize("buckets", [False, True])
@pytest.mark.parametrize("truncated,expect_active", [(WHY, 100), (None, 80)])
def test_reconcile_dealer_on_postgres(lot, buckets, truncated, expect_active):
    from backend.db.inventory_db import get_conn

    kw = ({"baseline_buckets": {"new": 0, "used": 100, "unknown": 0},
           "rows_buckets": {"new": 0, "used": 80, "unknown": 0}} if buckets else {})
    conn = get_conn()
    try:
        out = reconcile_dealer(conn, DEALER, SINCE, 100, 80, "ok", feed_truncated=truncated, **kw)
    finally:
        conn.close()
    assert out["retired"] == 100 - expect_active
    assert _active(lot) == expect_active
    if truncated:
        assert out["reason"].startswith("truncated_feed")


@pytest.mark.pg
def test_scan_runs_row_carries_the_flag_to_assess(lot):
    from backend.db.inventory_db import record_scan_outcomes
    from backend.scanner.pipeline.assess import assess
    from backend.scanner.pipeline.db import _assess_conn

    record_scan_outcomes([{"dealer_id": DEALER, "dealer_name": "T", "upserted": 80, "inventory_rows": 80,
                           "feed_truncated": WHY}], finished_at="2026-10-14T06:30:00+00:00")
    conn = _assess_conn()
    try:
        r = assess(conn, DEALER, SINCE, 100, {"had_recipes": 1, "synth": "saved"})
        assert r["feed_truncated"] == WHY
        assert r["verdict"] in ("ok", "thin", "inaccurate"), r.get("reason")
        raw = conn.execute("SELECT summary_json FROM scan_runs WHERE dealer_id = %s", (DEALER,)).fetchone()[0]
    finally:
        conn.close()
    assert json.loads(raw)["feed_truncated"] == WHY


def _pipeline_args(tmp_path, since: str) -> argparse.Namespace:
    return argparse.Namespace(
        manifest=str(tmp_path / "none.json"), dealers=DEALER, shard_count=1, shard_index=0, limit=0,
        out=str(tmp_path / "out"), since=since, force_synth=False, no_discover=True, skip_scan=True,
        no_vpic=True, no_reconcile=False, no_lifecycle=True, batch=1, scan_timeout=60, lock_wait=0,
    )


@pytest.mark.pg
@pytest.mark.parametrize("truncated,expect_retired", [(WHY, 0), (None, 20)])
def test_pipeline_run_step_honours_the_flag(pg_db, tmp_path, monkeypatch, truncated, expect_retired):
    """run.py's assess + reconcile step, the one the fleet runs after every shard batch."""
    from backend.db.inventory_db import record_scan_outcomes
    from backend.scanner import database as sdb

    monkeypatch.setattr(sdb, "_vin_owner_table_ready", False)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    since = (now - timedelta(hours=1)).isoformat()
    _seed(pg_db, 20, tag="S", scraped_at=(now - timedelta(days=2)).isoformat())
    _seed(pg_db, 80, tag="F", scraped_at=(now - timedelta(minutes=10)).isoformat())
    outcome = {"dealer_id": DEALER, "dealer_name": "T", "upserted": 80, "inventory_rows": 80}
    if truncated:
        outcome["feed_truncated"] = truncated
    record_scan_outcomes([outcome], finished_at=(now - timedelta(minutes=5)).isoformat())

    monkeypatch.setattr(run_mod, "load_manifest_dealers", lambda path: [])
    monkeypatch.setattr(run_mod, "dealers_from_db", lambda ids: {DEALER: {"dealer_id": DEALER, "url": "https://trunc.example"}})
    monkeypatch.setattr(run_mod, "ensure_recipe", lambda d, force=False: {"had_recipes": 1, "synth": "saved"})
    monkeypatch.setattr(run_mod, "log_discovery", lambda *a, **k: None)
    monkeypatch.setattr(run_mod, "log_scan_run", lambda *a, **k: None)
    monkeypatch.setattr(run_mod, "write_instructions_if_first_success", lambda *a, **k: None)
    monkeypatch.setattr(run_mod, "platform_cluster_lines", lambda ids: [])
    monkeypatch.setattr(run_mod, "write_slow_dealers", lambda *a, **k: [])

    assert run_mod.run(_pipeline_args(tmp_path, since)) == 0
    triage = json.loads((tmp_path / "out" / "triage.json").read_text(encoding="utf-8"))
    rec = triage["dealers"][0]["reconcile"]
    assert rec["retired"] == expect_retired, rec
    assert _active(pg_db) == 100 - expect_retired
    if truncated:
        assert rec["reason"] == f"truncated_feed({truncated})"
