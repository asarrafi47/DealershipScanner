"""Review fixes for phone sign-in limits (bundle R_B_phone).

- The refused-lookup budget (lookups that ended in a VoIP or landline refusal) closes only the new-number
  pool. The reserved seller pool is never held by it, and its default is 100 cents a day (a setting).
- A number that already has an account keeps its old path: it is served from the known pool when the
  new-number pool (the day's share, an address group's share, or the refused-lookup budget) is used up,
  whether or not the browser is recognised. The recognised-device tag still lifts only the
  all-sources daily ceiling and the number-wide wrong-code lock.

Offline tier: ``limits.decide`` over a list of rows. Postgres tier (``pg``): the same through the service.
Hashes are made-up hex; test numbers are the fictional +1 202 555 01xx range.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from backend import settings_store as ss
from backend.auth.phone import limits as lim
from backend.auth.phone import service as ps
from backend.tests.test_auth_phone_limits import NOW, PFX, FakeWindow, ask, decide, seller

L = lim.Limits()


def _voip_rows(w: FakeWindow, n: int, *, cents: int = 1) -> None:
    for k in range(n):
        w.add(1, outcome="blocked_voip", pool="new", cost=Decimal(cents), phone_hash="%064x" % (k + 1),
              ip_hash="%064x" % (k + 500), ip_prefix_hash="%064x" % (k + 900), device_hash="%064x" % (k + 700),
              at=NOW - timedelta(hours=1))


# ---------------------------------------------------------------- WEBAUTH-02: the refused-lookup budget


def test_the_refused_lookup_budget_defaults_to_one_hundred_cents():
    assert L.refused_lookup_cents_per_day == 100
    assert ss.SPECS["sms.refused_lookup_cents"].default == 100


@pytest.fixture
def clean_budget_setting(monkeypatch):
    monkeypatch.delenv("SMS_REFUSED_LOOKUP_CENTS", raising=False)
    ss.set_loader(lambda: {})
    yield
    ss.set_loader(None)
    ss.set_clock(None)


def test_the_budget_is_still_a_setting_row_then_environment_then_default(clean_budget_setting, monkeypatch):
    assert lim.load_limits().refused_lookup_cents_per_day == 100
    monkeypatch.setenv("SMS_REFUSED_LOOKUP_CENTS", "250")
    ss.reset_cache()
    assert lim.load_limits().refused_lookup_cents_per_day == 250
    ss.set_loader(lambda: {"sms.refused_lookup_cents": "40"})
    assert lim.load_limits().refused_lookup_cents_per_day == 40


def test_new_numbers_are_held_at_the_new_default_and_not_before():
    w = FakeWindow()
    _voip_rows(w, 99)
    assert decide(w, ask(pool="new")) is None
    _voip_rows(w, 1)
    assert decide(w, ask(pool="new")) == lim.POOL_BUSY


def test_thirty_refused_lookups_no_longer_close_new_number_sign_in_or_the_seller_pool():
    w = FakeWindow()
    _voip_rows(w, 30)
    assert decide(w, ask(pool="new")) is None
    assert decide(w, seller()) is None


def test_the_reserved_seller_pool_ignores_the_refused_lookup_budget_however_far_it_is_passed():
    w = FakeWindow()
    _voip_rows(w, L.refused_lookup_cents_per_day * 5)
    assert decide(w, ask(pool="new")) == lim.POOL_BUSY
    assert decide(w, seller()) is None


def test_the_seller_pool_keeps_its_own_limits_when_the_budget_is_spent():
    w = FakeWindow()
    _voip_rows(w, L.refused_lookup_cents_per_day)
    w.add(L.reserved_sends, pool="seller")
    assert decide(w, seller()) == lim.BLOCKED_CAP  # the reserved pool's own three sends
    w2 = FakeWindow()
    _voip_rows(w2, L.refused_lookup_cents_per_day)
    w2.seller_codes[1] = 1
    assert decide(w2, seller()) == lim.BLOCKED_CAP  # one per account


def test_refused_lookups_stay_out_of_the_text_spend_cap_and_in_the_prepaid_guard():
    w = FakeWindow()
    _voip_rows(w, 250)
    assert decide(w, seller()) is None  # 250 cents of refused lookups leave the 300-cent text cap alone
    limits = replace(L, prepaid_cents=100, prepaid_stop_pct=90, daily_spend_cap_cents=100000)
    assert decide(w, seller(), limits=limits) == lim.BLOCKED_CAP


# ---------------------------------------------------------------- WEBAUTH-03 / TESTS-05: known numbers keep their path


@pytest.mark.parametrize("which", ["day_pool", "group_pool", "lookup_budget", "all_three"])
@pytest.mark.parametrize("recognized", [False, True])
def test_a_known_number_is_never_held_by_the_new_number_limits(which, recognized):
    w = FakeWindow()
    if which in ("day_pool", "all_three"):
        w.add(L.new_pool_sends, pool="new")
    if which in ("group_pool", "all_three"):
        w.add(L.new_pool_prefix_per_day, pool="new", ip_prefix_hash=PFX, ip_hash="99" * 32, device_hash="98" * 32)
    if which in ("lookup_budget", "all_three"):
        _voip_rows(w, L.refused_lookup_cents_per_day)
    assert decide(w, ask(pool="new")) == lim.POOL_BUSY
    assert decide(w, ask(pool="known", recognized=recognized)) is None
    assert decide(w, ask(pool="resend", recognized=recognized)) is None


def test_a_known_number_is_still_bound_by_the_shopper_share_and_the_site_caps():
    w = FakeWindow()
    w.add(L.shopper_sends, pool="known")
    assert decide(w, ask(pool="known")) == lim.BLOCKED_CAP
    assert decide(w, ask(pool="new")) == lim.BLOCKED_CAP


def test_the_recognised_device_tag_only_lifts_the_all_sources_ceiling():
    w = FakeWindow()
    for k in range(L.phone_all_sources_per_day):
        w.add(1, phone_hash=ask().phone_hash, device_hash=f"{k + 10:02d}" * 32, ip_prefix_hash=f"{k + 50:02d}" * 32,
              ip_hash=f"{k + 80:02d}" * 32, at=NOW - timedelta(hours=k + 1))
    assert decide(w, ask(pool="known", recognized=False)) == lim.BLOCKED_LIMIT
    assert decide(w, ask(pool="known", recognized=True)) is None


# ---------------------------------------------------------------- the same through the service (Postgres tier)


@pytest.fixture
def pg_env(pg_db, monkeypatch):
    monkeypatch.setenv("PHONE_HASH_PEPPER", "t" * 40)
    monkeypatch.delenv("FLASK_ENV", raising=False)
    monkeypatch.delenv("SMS_ALERT_SEND_THRESHOLD", raising=False)
    return pg_db


_WIDE = dict(ip_per_hour=1000, ip_per_day=1000, prefix_per_day=1000, no_cookie_prefix_per_day=1000,
             device_per_day=1000, new_pool_prefix_per_day=1000, phone_all_sources_per_day=1000)


@pytest.mark.pg
def test_a_seller_code_still_goes_out_after_the_refused_lookup_budget_is_spent(pg_env):
    from backend.tests import test_auth_phone_service as t

    budget = 2
    s, prov, clock = t.make(limits=replace(lim.Limits(), refused_lookup_cents_per_day=budget, **_WIDE))
    for k in range(budget):
        prov.mark_voip(t.num(20 + k))
        assert t.start(s, 20 + k).reason == ps.R_LINE
    busy = t.start(s, 30)  # a new number is turned away ...
    assert (busy.reason, busy.sentence) == (ps.R_BUSY, ps.BUSY)
    seller_out = t.start(s, 31, purpose="seller_verify", user_id=31)  # ... the reserved seller pool is not
    assert seller_out.ok and [p.to for p in prov.outbox] == [t.num(31)]


@pytest.mark.pg
def test_a_known_number_in_an_unrecognised_browser_gets_a_code_at_every_new_number_limit(pg_env):
    from backend.tests import test_auth_phone_service as t

    budget = 2
    s, prov, clock = t.make(limits=replace(lim.Limits(), refused_lookup_cents_per_day=budget, **_WIDE))
    for k in range(budget):
        prov.mark_voip(t.num(40 + k))
        assert t.start(s, 40 + k).reason == ps.R_LINE
    t.fill(15, pool="new")  # the day's new-number pool is used up as well
    t.known(60, 60)
    assert t.start(s, 61, nonce="b").reason == ps.R_BUSY  # a new number is turned away
    out = t.start(s, 60, nonce="c", ip="10.9.60.1", device="unseen-browser")  # no recognised-device tag
    assert out.ok and [p.to for p in prov.outbox] == [t.num(60)]
