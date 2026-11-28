"""Packages ensure: a process-wide cap on background workers, a launch rate per account
and per IP, and oldest-first eviction of the per-car bookkeeping."""
from __future__ import annotations

import secrets
import threading

import pytest

from backend.routes import cars_pages
from backend.routes.car_detail import packages_ensure as pe

_RELEASE = threading.Event()


def _blocking_fetch(car_id, **kw):
    _RELEASE.wait(30.0)
    return {"ok": True, "car_id": car_id}


def _reset_tracking():
    for d in (pe._packages_ensure_inflight, pe._packages_ensure_snapshot,
              pe._packages_ensure_attempted_at, pe._packages_ensure_panel_cache):
        d.clear()


@pytest.fixture
def workers(monkeypatch):
    import backend.enrichment.listing_packages_service as lps

    _RELEASE.clear()
    _reset_tracking()
    monkeypatch.setattr(lps, "ensure_listing_packages_for_car", _blocking_fetch)
    yield
    _RELEASE.set()
    for t in list(pe._packages_ensure_inflight.values()):
        t.join(10.0)
    _reset_tracking()
    _RELEASE.clear()


def test_worker_pool_is_capped(monkeypatch, workers):
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_MAX_WORKERS", "3")
    outcomes = [pe._run_packages_ensure_with_budget(-9000 - i, allow_vision=False, budget=0.01)[1]
                for i in range(6)]
    assert outcomes[:3] == [pe.ENSURE_TIMEOUT] * 3
    assert outcomes[3:] == [pe.ENSURE_BUSY] * 3
    alive = [t for t in pe._packages_ensure_inflight.values() if t.is_alive()]
    assert len(alive) == 3
    # a car refused for a full pool is not put into cooldown
    assert -9005 not in pe._packages_ensure_attempted_at
    # once workers finish, new ones may start
    _RELEASE.set()
    for t in alive:
        t.join(10.0)
    _RELEASE.clear()
    assert pe._run_packages_ensure_with_budget(-9005, allow_vision=False, budget=0.01)[1] == pe.ENSURE_TIMEOUT


def test_max_workers_env(monkeypatch):
    monkeypatch.delenv("CAR_PACKAGES_ENSURE_MAX_WORKERS", raising=False)
    assert pe._packages_ensure_max_workers() == 8
    for bad in ("0", "-2", "x"):
        monkeypatch.setenv("CAR_PACKAGES_ENSURE_MAX_WORKERS", bad)
        assert pe._packages_ensure_max_workers() == 8
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_MAX_WORKERS", "20")
    assert pe._packages_ensure_max_workers() == 20


def test_tracking_evicts_oldest_instead_of_clearing(monkeypatch):
    _reset_tracking()
    monkeypatch.setattr(pe, "_PACKAGES_ENSURE_TRACK_MAX", 5)
    with pe._packages_ensure_lock:
        for cid in range(8):
            pe._touch_attempted_at(cid)
        pe._touch_attempted_at(0)  # refreshed: now the newest
        pe._prune_packages_ensure_tracking()
        keys = list(pe._packages_ensure_attempted_at)
    _reset_tracking()
    assert len(keys) == 5
    assert keys[-1] == 0
    assert 7 in keys and 1 not in keys


@pytest.fixture
def ensure_post(monkeypatch, workers):
    from backend import main as main_mod
    from backend.utils.ip_rate_limit import clear_rate_limit_state

    clear_rate_limit_state()
    row = {"id": 1, "vin": "1N4BL4DV1RN359022", "year": 2024, "make": "Nissan", "model": "Altima",
           "gallery": [], "packages": None, "source_url": "https://dealer.example.com/x"}
    monkeypatch.setenv("BILLING_STRIPE_ENABLED", "0")
    # The session policy is covered elsewhere; this stub signed-in user has no stored account.
    monkeypatch.setattr("backend.auth.session._check_app_session", lambda now: None)
    monkeypatch.setattr(cars_pages, "get_car_by_id", lambda car_id, **kw: dict(row, id=car_id))
    monkeypatch.setattr(cars_pages, "_packages_ensure_panel_snapshot", lambda car_id, car=None: {})
    token = secrets.token_urlsafe(32)
    with main_mod.app.test_client() as c:
        with c.session_transaction() as sess:
            sess["user_id"] = 1
            sess["user_is_premium"] = True
            sess["_csrf_token"] = token

        def post(car_id):
            return c.post(f"/api/cars/{car_id}/packages/ensure", headers={"X-CSRF-Token": token})

        yield post
    clear_rate_limit_state()


def test_launch_rate_per_account(monkeypatch, ensure_post):
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_LAUNCHES_PER_MIN_USER", "3")
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_MAX_WORKERS", "50")
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_BUDGET_SECONDS", "0.01")
    outcomes = []
    for cid in range(500, 506):
        rv = ensure_post(cid)
        assert rv.status_code == 200
        outcomes.append(rv.get_json()["window_sticker_ensure_outcome"])
    assert outcomes[:3] == ["timeout"] * 3
    assert outcomes[3:] == ["busy"] * 3
    assert sum(1 for t in pe._packages_ensure_inflight.values() if t.is_alive()) == 3


def test_polling_a_running_fetch_does_not_spend_the_launch_rate(monkeypatch, ensure_post):
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_LAUNCHES_PER_MIN_USER", "2")
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_BUDGET_SECONDS", "0.01")
    assert ensure_post(600).get_json()["window_sticker_ensure_outcome"] == "timeout"
    for _ in range(10):
        body = ensure_post(600).get_json()
        assert body["window_sticker_fetch_in_flight"] is True
    assert ensure_post(601).get_json()["window_sticker_ensure_outcome"] == "timeout"


def test_default_launch_rates_are_generous(monkeypatch):
    monkeypatch.delenv("CAR_PACKAGES_ENSURE_LAUNCHES_PER_MIN_USER", raising=False)
    monkeypatch.delenv("CAR_PACKAGES_ENSURE_LAUNCHES_PER_MIN_IP", raising=False)
    assert pe._PACKAGES_ENSURE_DEFAULT_LAUNCHES_PER_MIN_USER == 30
    assert pe._PACKAGES_ENSURE_DEFAULT_LAUNCHES_PER_MIN_IP == 60


def test_a_busy_answer_asks_the_client_to_retry_later(monkeypatch, ensure_post):
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_LAUNCHES_PER_MIN_USER", "1")
    monkeypatch.setenv("CAR_PACKAGES_ENSURE_BUDGET_SECONDS", "0.01")
    monkeypatch.setattr(cars_pages, "_packages_ensure_panel_snapshot",
                        lambda car_id, car=None: {"show_window_sticker_ui": True, "window_sticker_source_known": True})
    assert ensure_post(700).get_json()["window_sticker_ensure_outcome"] == "timeout"
    body = ensure_post(701).get_json()
    assert body["window_sticker_ensure_outcome"] == "busy"
    assert body["window_sticker_should_retry"] is True
    assert body["window_sticker_retry_after_seconds"] >= 10


def test_the_page_script_retries_a_busy_answer_a_few_times():
    from pathlib import Path

    src = (Path(__file__).resolve().parents[2] / "frontend" / "static" / "car_packages.js").read_text(encoding="utf-8")
    assert "STICKER_BUSY_MAX_RETRIES = 3" in src
    assert 'data.window_sticker_ensure_outcome === "busy"' in src
    assert "busyTries < STICKER_BUSY_MAX_RETRIES" in src
    assert "trying again shortly" in src
    assert "Math.min(30000" in src  # the wait is capped
