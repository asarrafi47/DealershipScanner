"""Phone sign-in hardening (audit bundle S7_phone).

Offline tier (no database): the answer floor of the start and resend routes (a refusal decided before the
account lookup answers at once, and only a few padded answers may wait at once), the limit decisions
(``limits.decide`` over a list of rows), the retention step that clears the numbers of expired challenges,
and the Turnstile test-secret check.

Postgres tier (``pg``): the same rules through the real service and repository.

Test numbers are the fictional +1 202 555 01xx range; hashes are made-up hex. Nothing here sends anything.
"""

from __future__ import annotations

import threading
import time
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from backend.auth.phone import config, registry, routes
from backend.auth.phone import limits as lim
from backend.auth.phone import retention
from backend.auth.phone import service as ps
from backend.tests.test_auth_phone_limits import DEV, IP, NOW, PFX, FakeWindow, ask, decide
from backend.tests.test_auth_phone_routes import START_JSON, StubService, open_challenge, post_form, post_json

L = lim.Limits()

# ---------------------------------------------------------------- the answer floor (limits one request thread)


@pytest.fixture
def stub():
    registry.reset()
    routes.reset_service()
    s = StubService()
    routes.set_service(s)
    yield s
    routes.reset_service()
    registry.reset()


@pytest.fixture
def on(app_factory, stub):
    return app_factory(AUTH_PHONE_LOGIN_ENABLED="1", TURNSTILE_SITE_KEY="site-key-1", SUPPORT_CONTACT="help@example.com").app


@pytest.fixture
def fresh_slots(monkeypatch):
    """Own slot state for the test, so a slot another test leaked cannot change the count."""
    monkeypatch.setitem(routes._pad_state, "size", 0)
    monkeypatch.setitem(routes._pad_state, "sem", None)


def _elapsed(call) -> float:
    started = time.monotonic()
    call()
    return time.monotonic() - started


@pytest.mark.parametrize(
    "outcome",
    [
        ps.StartOutcome(False, ps.R_TURNSTILE, ps.NOT_A_PERSON),
        ps.StartOutcome(False, ps.R_INVALID, ps.COULD_NOT_SEND),
        ps.StartOutcome(False, ps.R_COUNTRY, ps.COULD_NOT_SEND),
        ps.StartOutcome(False, ps.R_NOT_ALLOWED, ps.COULD_NOT_SEND),
    ],
)
def test_a_refusal_decided_before_the_account_lookup_answers_at_once_with_the_real_sleep(
    on, stub, monkeypatch, fresh_slots, outcome
):
    monkeypatch.setattr(routes, "START_MIN_SECONDS", 2.0)
    stub.start_outcome = outcome
    with on.test_client() as c:
        assert _elapsed(lambda: post_json(c, "/api/auth/phone/start", START_JSON)) < 1.5
        assert _elapsed(lambda: post_form(c, "/login/phone", {"phone": "(202) 555-0123", "consent": "1",
                                                              "cf-turnstile-response": "junk"})) < 1.5


def test_an_address_throttled_request_answers_at_once_with_the_real_sleep(on, stub, monkeypatch, fresh_slots):
    monkeypatch.setattr(routes, "START_MIN_SECONDS", 2.0)
    monkeypatch.setattr(routes, "_ip_throttled", lambda: True)
    with on.test_client() as c:
        assert _elapsed(lambda: post_json(c, "/api/auth/phone/start", START_JSON)) < 1.5
        open_challenge(c)
        assert _elapsed(lambda: post_json(c, "/api/auth/phone/resend", {"turnstile_token": "pass"})) < 1.5
    assert "start" not in stub.names() and "resend" not in stub.names()


def test_an_answer_that_reached_the_account_lookup_still_waits_for_the_floor(on, stub, monkeypatch, fresh_slots):
    monkeypatch.setattr(routes, "START_MIN_SECONDS", 1.0)
    stub.start_outcome = ps.StartOutcome(False, ps.R_LIMIT, ps.COULD_NOT_SEND)
    with on.test_client() as c:
        assert _elapsed(lambda: post_json(c, "/api/auth/phone/start", START_JSON)) >= 0.95


def test_only_the_configured_number_of_padded_answers_wait_at_once(monkeypatch, fresh_slots):
    monkeypatch.setenv("AUTH_PHONE_PAD_MAX_CONCURRENT", "2")
    monkeypatch.setattr(routes, "START_MIN_SECONDS", 0.3)
    live = {"now": 0, "max": 0}
    lock = threading.Lock()

    def counting_sleep(seconds):
        with lock:
            live["now"] += 1
            live["max"] = max(live["max"], live["now"])
        time.sleep(seconds)
        with lock:
            live["now"] -= 1

    monkeypatch.setattr(routes, "_pad_sleep", counting_sleep)
    barrier = threading.Barrier(5)
    admitted: list[bool] = []

    def worker():
        floor = routes._Floor()
        ok = floor.admit()
        barrier.wait(timeout=10)  # every thread has asked for its slot before any answer is finished
        floor.finish()
        admitted.append(ok)

    threads = [threading.Thread(target=worker) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    assert sorted(admitted) == [False, False, False, True, True]
    assert live["max"] <= 2
    # the slots are given back
    again = routes._Floor()
    assert again.admit()
    again.skip()
    again.finish()
    assert routes._pad_semaphore().acquire(blocking=False) and routes._pad_semaphore().acquire(blocking=False)
    routes._pad_semaphore().release()
    routes._pad_semaphore().release()


def test_a_skipped_answer_gives_its_slot_back_without_waiting(monkeypatch, fresh_slots):
    waits: list[float] = []
    monkeypatch.setattr(routes, "_pad_sleep", waits.append)
    floor = routes._Floor()
    assert floor.admit()
    floor.skip()
    floor.finish()
    assert waits == []
    floor.finish()  # a second finish gives nothing back twice
    sem = routes._pad_semaphore()
    for _ in range(routes._pad_max_concurrent()):
        assert sem.acquire(blocking=False)
    assert not sem.acquire(blocking=False)
    for _ in range(routes._pad_max_concurrent()):
        sem.release()


# ---------------------------------------------------------------- limit decisions


def _voip_rows(w: FakeWindow, n: int, *, cents: int = 1, at=NOW - timedelta(hours=1)) -> None:
    for k in range(n):
        w.add(1, outcome="blocked_voip", pool="new", cost=Decimal(cents), phone_hash="%064x" % (k + 1),
              ip_hash="%064x" % (k + 500), ip_prefix_hash="%064x" % (k + 900), device_hash="%064x" % (k + 700), at=at)


def test_refused_lookups_cannot_use_up_the_spend_cap_for_a_registered_number():
    w = FakeWindow()
    _voip_rows(w, 300)  # a day of refused lookups at 1 cent each: 300 cents
    assert decide(w, ask(pool="known", recognized=True)) is None
    assert decide(w, ask(pool="resend")) is None
    # the budget for refused lookups is spent: new numbers are turned away with the busy answer
    assert decide(w, ask(pool="new")) == lim.POOL_BUSY


def test_the_refused_lookup_budget_is_its_own_small_daily_amount():
    w = FakeWindow()
    _voip_rows(w, L.refused_lookup_cents_per_day - 1)
    assert decide(w, ask(pool="new")) is None
    _voip_rows(w, 1)
    assert decide(w, ask(pool="new")) == lim.POOL_BUSY
    # it is a calendar-day budget (the day starts at midnight in the reset zone)
    old = FakeWindow()
    _voip_rows(old, 100, at=NOW - timedelta(days=2))
    assert decide(old, ask(pool="new")) is None
    # a refused lookup that cost nothing (answered from the cache) uses none of it
    free = FakeWindow()
    _voip_rows(free, 100, cents=0)
    assert decide(free, ask(pool="new")) is None


def test_the_reserved_seller_pool_is_not_held_by_the_refused_lookup_budget():
    # Changed from the first S7 revision, which closed the reserved pool at 30 cents of refused lookups.
    w = FakeWindow()
    _voip_rows(w, L.refused_lookup_cents_per_day * 3)
    assert decide(w, ask(pool="new")) == lim.POOL_BUSY  # the budget is spent for new numbers ...
    assert decide(w, ask(pool="seller", user_id=1)) is None  # ... but the reserved pool is still open


def test_refused_lookup_cost_stays_in_the_prepaid_guard():
    topup = NOW - timedelta(days=3)
    limits = replace(L, topup_at=topup, prepaid_cents=100, prepaid_stop_pct=90, daily_spend_cap_cents=100000)
    w = FakeWindow()
    _voip_rows(w, 90, at=NOW - timedelta(days=1))  # 90 cents spent on refused lookups since the top-up
    assert decide(w, ask(pool="known", recognized=True), limits=limits) == lim.BLOCKED_CAP


def test_a_refused_lookup_costs_the_text_spend_cap_nothing():
    w = FakeWindow()
    w.add(1, pool="known", cost=Decimal(294))
    assert decide(w, ask(pool="known", recognized=True)) is None  # 294 + 6 = 300
    _voip_rows(w, 1)
    assert decide(w, ask(pool="known", recognized=True)) is None


@pytest.mark.parametrize("which", ["day_pool", "group_pool", "lookup_budget"])
def test_a_number_with_an_account_is_served_from_the_known_pool_in_any_browser(which):
    # Changed from the first S7 revision: a registered number from a browser that is not recognised
    # no longer meets the new-number limits.
    w = FakeWindow()
    if which == "day_pool":
        w.add(L.new_pool_sends, pool="new")
    elif which == "group_pool":
        w.add(L.new_pool_prefix_per_day, pool="new", ip_prefix_hash=PFX, ip_hash="99" * 32, device_hash="98" * 32)
    else:
        _voip_rows(w, L.refused_lookup_cents_per_day)
    assert decide(w, ask(pool="new")) == lim.POOL_BUSY
    assert decide(w, ask(pool="known")) is None
    assert decide(w, ask(pool="known", recognized=True)) is None


def test_a_registered_numbers_text_takes_no_new_number_slot():
    w = FakeWindow()
    w.add(L.new_pool_sends - 1, pool="new")
    assert decide(w, ask(pool="known")) is None
    w.add(1, pool="known", device_hash="77" * 32, ip_hash="76" * 32, ip_prefix_hash="75" * 32)  # a registered number's text
    assert decide(w, ask(pool="new")) is None  # still room: the registered text took no new-number slot


def test_junk_tokens_do_not_count_against_the_address_group():
    w = FakeWindow()
    for k in range(L.prefix_per_day):  # six junk requests from six addresses inside one /24
        w.add(1, outcome="blocked_turnstile", ip_prefix_hash=PFX, ip_hash="%064x" % (k + 40),
              device_hash="%064x" % (k + 60), has_device_cookie=False, phone_hash="%064x" % (k + 20), cost=Decimal(0))
    honest = ask(pool="known")
    assert decide(w, honest) is None
    assert decide(w, ask(pool="known", device_hash=None)) is None  # no-cookie group limit, too


def test_junk_tokens_still_count_against_their_own_address_and_device():
    w = FakeWindow()
    for k in range(L.ip_per_day):
        w.add(1, outcome="blocked_turnstile", ip_hash=IP, ip_prefix_hash="%064x" % (k + 90),
              device_hash="%064x" % (k + 60), phone_hash="%064x" % (k + 20), cost=Decimal(0),
              at=NOW - timedelta(hours=2 + k))
    assert decide(w) == lim.BLOCKED_LIMIT  # the same address, however many addresses its group has
    w2 = FakeWindow()
    for k in range(L.device_per_day):
        w2.add(1, outcome="blocked_turnstile", device_hash=DEV, ip_hash="%064x" % (k + 40),
               ip_prefix_hash="%064x" % (k + 90), phone_hash="%064x" % (k + 20), cost=Decimal(0))
    assert decide(w2) == lim.BLOCKED_LIMIT


def test_other_refusals_still_count_against_the_address_group():
    w = FakeWindow()
    for k in range(L.prefix_per_day):
        w.add(1, outcome="blocked_limit", ip_prefix_hash=PFX, ip_hash="%064x" % (k + 40),
              device_hash="%064x" % (k + 60), phone_hash="%064x" % (k + 20), cost=Decimal(0))
    assert decide(w) == lim.BLOCKED_LIMIT


# ---------------------------------------------------------------- expired challenges lose their number first


class _Recorder:
    """A connection that records the statements it is given and answers like an empty table."""

    def __init__(self, counts=None):
        self.statements: list[str] = []
        self.commits = 0
        self.rollbacks = 0
        self._counts = list(counts or [])

    def execute(self, sql, params=None):
        self.statements.append(sql)
        outer = self

        class _Result:
            rowcount = outer._counts.pop(0) if outer._counts and sql.lstrip().upper().startswith(("UPDATE", "DELETE")) else 0

            def fetchone(self):
                return (0,)

        return _Result()

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_the_purge_ends_expired_open_challenges_before_it_deletes_anything():
    c = _Recorder()
    retention.purge(now=NOW, conn=c)
    first = c.statements[0]
    assert first.startswith("UPDATE public.auth_phone_challenges")
    assert "status = 'expired'" in first and "finished_at = expires_at" in first and "phone_e164 = NULL" in first
    assert "status = 'open' AND expires_at <= %(now)s" in first
    assert all(not s.startswith("UPDATE") for s in c.statements[1:])


def test_a_dry_run_counts_the_expired_challenges_and_changes_nothing():
    c = _Recorder()
    retention.purge(now=NOW, dry_run=True, conn=c)
    assert c.statements and all(s.startswith("SELECT count(*)") for s in c.statements)
    assert c.commits == 0


def test_expired_challenges_are_ended_in_batches():
    c = _Recorder(counts=[2, 2, 1])
    retention.purge(now=NOW, batch=2, conn=c)
    updates = [s for s in c.statements if s.startswith("UPDATE")]
    assert len(updates) == 3 and all("LIMIT %(batch)s FOR UPDATE SKIP LOCKED" in s for s in updates)


# ---------------------------------------------------------------- Cloudflare's published test secrets


def _published(kind: str) -> str:
    return f"{kind}x" + "0" * 31 + "AA"


@pytest.mark.parametrize("kind", ["1", "2", "3"])
def test_cloudflares_test_secrets_are_recognised(monkeypatch, kind):
    monkeypatch.setenv("TURNSTILE_SECRET_KEY", _published(kind))
    assert config.turnstile_secret_is_test_value()


@pytest.mark.parametrize("value", ["", "0x4AAAAAAAexample-real-looking-secret", "1x" + "0" * 31 + "AAB", "secret"])
def test_other_secrets_are_not_test_secrets(monkeypatch, value):
    monkeypatch.setenv("TURNSTILE_SECRET_KEY", value)
    assert not config.turnstile_secret_is_test_value()


def test_a_production_start_with_a_test_secret_turns_phone_sign_in_off(monkeypatch):
    monkeypatch.setenv("AUTH_PHONE_LOGIN_ENABLED", "1")
    monkeypatch.setenv("TURNSTILE_SITE_KEY", "site-key-1")
    monkeypatch.setenv("TURNSTILE_SECRET_KEY", _published("1"))
    named = [p for p in config.soft_problems_for_production() if p.startswith("TURNSTILE_SECRET_KEY")]
    assert named and "test secret" in named[0] and _published("1") not in named[0]
    monkeypatch.setenv("TURNSTILE_SECRET_KEY", "a-real-looking-secret")
    assert not [p for p in config.soft_problems_for_production() if p.startswith("TURNSTILE_SECRET_KEY")]


def test_dealer_sign_up_does_not_count_a_test_secret_as_keys(monkeypatch):
    from backend.dealer import routes as dealer_routes

    monkeypatch.setenv("TURNSTILE_SITE_KEY", "site-key-1")
    monkeypatch.setenv("TURNSTILE_SECRET_KEY", "a-real-looking-secret")
    assert dealer_routes._turnstile_keys_set()
    monkeypatch.setenv("TURNSTILE_SECRET_KEY", _published("1"))
    assert not dealer_routes._turnstile_keys_set()


# ---------------------------------------------------------------- the same rules through the real service


@pytest.fixture
def pg_env(pg_db, monkeypatch):
    monkeypatch.setenv("PHONE_HASH_PEPPER", "t" * 40)
    monkeypatch.delenv("FLASK_ENV", raising=False)
    monkeypatch.delenv("SMS_ALERT_SEND_THRESHOLD", raising=False)
    return pg_db


_WIDE = dict(ip_per_hour=1000, ip_per_day=1000, prefix_per_day=1000, no_cookie_prefix_per_day=1000,
             device_per_day=1000, new_pool_prefix_per_day=1000, phone_all_sources_per_day=1000)


def _svc():
    from backend.tests import test_auth_phone_service as t

    return t


@pytest.mark.pg
def test_without_a_free_slot_every_number_gets_the_same_answer_and_nothing_is_sent(pg_env):
    t = _svc()
    s, prov, clock = t.make()
    t.known(5, 5)
    known = t.start(s, 5, nonce="a", admit=lambda: False)
    unknown = t.start(s, 6, nonce="a", admit=lambda: False)
    assert (known.ok, known.reason, known.sentence) == (unknown.ok, unknown.reason, unknown.sentence)
    assert known.reason == ps.R_SERVER_BUSY and known.sentence == ps.TRY_AGAIN
    assert prov.outbox == [] and prov.lookup_calls == []
    assert t.rows() == []


@pytest.mark.pg
def test_a_refused_token_leaves_no_trace_on_the_address_group_of_an_honest_neighbour(pg_env):
    t = _svc()
    s, prov, clock = t.make()
    for k in range(7):  # seven junk tokens from seven addresses of 192.0.2.0/24
        out = t.start(s, 10 + k, ip="192.0.2.%d" % (10 + k), turnstile_token="garbage", device=None)
        assert out.reason == ps.R_TURNSTILE
    assert [r[0] for r in t.rows()] == ["blocked_turnstile"] * 7
    honest = t.start(s, 30, ip="192.0.2.99", device="honest")
    assert honest.ok
    # the junk still counts against its own address
    for k in range(5):
        t.start(s, 40 + k, ip="198.51.100.7", turnstile_token="garbage", device=None)
    assert t.start(s, 50, ip="198.51.100.7", device="x").reason == ps.R_LIMIT


@pytest.mark.pg
def test_refused_lookups_stop_at_their_budget_and_registered_numbers_still_sign_in(pg_env):
    t = _svc()
    budget = 3
    s, prov, clock = t.make(limits=replace(lim.Limits(), refused_lookup_cents_per_day=budget, **_WIDE))
    t.known(70, 70)
    for k in range(budget):
        prov.mark_voip(t.num(20 + k))
        out = t.start(s, 20 + k)
        assert out.reason == ps.R_LINE
    lookups = list(prov.lookup_calls)
    assert len(lookups) == budget
    # the budget is spent: a new mobile number is turned away without a lookup or a text
    busy = t.start(s, 30)
    assert (busy.reason, busy.sentence) == (ps.R_BUSY, ps.BUSY)
    assert prov.lookup_calls == lookups and prov.outbox == []
    # a registered number still gets a code, from a browser that is not recognised and from one that is
    assert t.start(s, 70, nonce="n70", ip="10.9.70.1", device="other").ok
    clock.tick(minutes=1)
    assert t.start(s, 70, nonce="n71", ip="10.9.71.1", device="dev", device_tags=t._tags(70, "dev")).ok
    assert [p.to for p in prov.outbox] == [t.num(70), t.num(70)]


@pytest.mark.pg
def test_refused_lookups_leave_the_spend_cap_to_texts_and_stay_in_the_ledger(pg_env):
    from backend.db.repositories import auth_phone_repo as repo

    t = _svc()
    s, prov, clock = t.make(limits=replace(lim.Limits(), refused_lookup_cents_per_day=1000, **_WIDE))
    t.known(71, 71)
    for k in range(40):
        row = repo.SendRow(
            phone_hash="%064x" % (k + 1), ip_hash="%064x" % (k + 5000), ip_prefix_hash="%064x" % (k + 9000),
            country="US", purpose="login", pool="new", has_device_cookie=True, device_hash="%064x" % (k + 7000),
            est_cost_cents=0, lookup_cost_cents=Decimal(10), outcome="blocked_voip",
        )
        repo.record_send(row, now=t.T0 - timedelta(minutes=30))
    # 400 cents of refused lookups are on the day's ledger, past the 300-cent text cap
    assert repo.sum_cost_cents(since=t.T0 - timedelta(hours=1)) == Decimal(400)
    out = t.start(s, 71, device_tags=t._tags(71, "dev"))
    assert out.ok


@pytest.mark.pg
def test_with_the_new_number_pool_used_up_a_registered_number_still_gets_a_code_in_any_browser(pg_env):
    t = _svc()
    s, prov, clock = t.make(limits=replace(lim.Limits(), **_WIDE))
    t.fill(15, pool="new")
    t.known(72, 72)
    registered = t.start(s, 72, nonce="r", ip="10.9.72.1", device="a")
    unregistered = t.start(s, 73, nonce="r", ip="10.9.73.1", device="a")
    assert registered.ok and [p.to for p in prov.outbox] == [t.num(72)]
    assert (unregistered.reason, unregistered.sentence) == (ps.R_BUSY, ps.BUSY)


@pytest.mark.pg
def test_a_challenge_the_nightly_purge_ended_answers_start_again_like_an_expired_one(pg_env):
    from backend.auth.phone.fake_provider import FAKE_CODE

    t = _svc()
    s, prov, clock = t.make()
    out = t.start(s, 8, nonce="n8")
    assert out.ok
    clock.tick(minutes=6)
    retention.purge(now=clock())
    checked = s.check(out.public_id, "n8", FAKE_CODE, device_hash=None)
    assert not checked.approved and checked.sentence == ps.START_AGAIN
    again = s.resend(out.public_id, "n8", turnstile_token="pass", ip="10.0.8.1", device_hash=None)
    assert not again.ok and again.sentence == ps.START_AGAIN
