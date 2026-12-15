"""The go or no-go script for opening phone sign-up to everyone (``backend/scripts/phone_signup_preflight.py``).

Offline tier: it reads the environment and the shipped templates, changes nothing and never prints a value.
"""

from __future__ import annotations

import json

import pytest

from backend import settings_store
from backend.auth.phone import config as phone_config
from backend.auth.phone.config import CONSENT_TEXT_VERSION
from backend.scripts import phone_signup_preflight as pf

SECRETS = {
    "PHONE_HASH_PEPPER": "pepper-" + "p" * 40,
    "TURNSTILE_SECRET_KEY": "secret-key-for-the-test-" + "s" * 12,
    "TWILIO_API_KEY_SECRET": "twilio-secret-" + "q" * 20,
}

GOOD_ENV = {
    **SECRETS,
    "TURNSTILE_SITE_KEY": "site-key-for-tests",
    "SUPPORT_CONTACT": "help@example.com",
    "LEGAL_PAGES_APPROVED_VERSION": CONSENT_TEXT_VERSION,
    "TWILIO_ACCOUNT_SID": "ACtestaccount",
    "TWILIO_API_KEY_SID": "SKtestkey",
    "TWILIO_VERIFY_SERVICE_SID": "VA51a0testservice",
    "TRUST_PROXY_HEADERS": "1",
    "TRUSTED_PROXY_HOPS": "2",
    "TRUSTED_PROXY_CIDRS": "cloudflare",
    "FLASK_ENV": "production",
}

CLEAN_NAMES = (
    "AUTH_PHONE_LOGIN_ENABLED", "AUTH_PHONE_ALLOWED_NUMBERS", "AUTH_PHONE_PROVIDER", "SMS_ALLOWED_COUNTRIES",
    "SMS_DAILY_SEND_CAP", "SMS_DAILY_SPEND_CAP_CENTS", "SMS_NEW_NUMBER_SHARE_PCT", "SMS_NEW_POOL_PREFIX_PER_DAY",
    "SMS_PREPAID_CENTS", "SMS_TOPUP_AT", "SMS_DAILY_SEND_HARD_MAX", "SMS_DAILY_SPEND_HARD_MAX_CENTS",
    "TRUST_PROXY_HEADERS", "TRUSTED_PROXY_HOPS", "TRUSTED_PROXY_CIDRS", "TWILIO_AUTH_TOKEN", "SMS_EST_COST_CENTS",
    "SMS_EST_LOOKUP_CENTS", "CF_ORIGIN_SECRET", "SMS_DEALER_SIGNUP_SHARE_PCT", "SMS_PREPAID_STOP_PCT", "INVENTORY_DATABASE_URL", "DATABASE_URL",
    "TWILIO_ACCOUNT_SID", "TWILIO_API_KEY_SID", "TWILIO_API_KEY_SECRET", "TWILIO_VERIFY_SERVICE_SID", "SUPPORT_CONTACT",
    "LEGAL_PAGES_APPROVED_VERSION", "TURNSTILE_SITE_KEY", "TURNSTILE_SECRET_KEY", "PHONE_HASH_PEPPER", "FLASK_ENV",
)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in CLEAN_NAMES:
        monkeypatch.delenv(name, raising=False)
    settings_store.set_loader(lambda: {})  # no database: environment and defaults only
    phone_config.reset_boot_state()
    yield
    settings_store.set_loader(None)
    phone_config.reset_boot_state()


def _set(monkeypatch, env):
    for k, v in env.items():
        monkeypatch.setenv(k, v)


def _by_name(rows):
    out = {}
    for r in rows:
        out.setdefault(r.name, []).append(r)
    return out


def test_an_empty_environment_is_no_go_and_names_what_is_missing():
    rows = pf.collect()
    names = {r.name for r in rows}
    assert {"PHONE_HASH_PEPPER", "TURNSTILE_SECRET_KEY", "SUPPORT_CONTACT", "LEGAL_PAGES_APPROVED_VERSION"} <= names
    assert pf.exit_code(rows) == pf.EXIT_BLOCKED  # the proxy rule and the site key are engineer blockers


def test_secrets_and_decisions_are_owner_items_and_the_rest_are_blockers():
    rows = _by_name(pf.collect())
    for name in ("PHONE_HASH_PEPPER", "TURNSTILE_SECRET_KEY", "LEGAL_PAGES_APPROVED_VERSION", "SUPPORT_CONTACT"):
        assert all(r.status == "owner" for r in rows[name]), name
    assert all(r.status == "blocker" for r in rows["TURNSTILE_SITE_KEY"])


def test_the_judgement_does_not_depend_on_the_flag_and_leaves_it_alone(monkeypatch):
    monkeypatch.delenv("AUTH_PHONE_LOGIN_ENABLED", raising=False)
    first = [(r.status, r.name) for r in pf.collect()]
    import os

    assert "AUTH_PHONE_LOGIN_ENABLED" not in os.environ  # put back as it was
    monkeypatch.setenv("AUTH_PHONE_LOGIN_ENABLED", "1")
    second = [(r.status, r.name) for r in pf.collect()]
    assert first == second
    assert os.environ["AUTH_PHONE_LOGIN_ENABLED"] == "1"


def test_a_fully_set_environment_with_the_shipped_pages_is_a_go(monkeypatch):
    _set(monkeypatch, {**GOOD_ENV, "SMS_DAILY_SEND_CAP": "100", "SMS_DAILY_SPEND_CAP_CENTS": "600", "SMS_NEW_NUMBER_SHARE_PCT": "80",
                       "SMS_NEW_POOL_PREFIX_PER_DAY": "10", "SMS_PREPAID_CENTS": "10000"})
    rows = pf.collect(target=50)
    problems = [(r.name, r.status, r.note) for r in rows if r.status in ("blocker", "owner")]
    assert not problems, problems
    assert any(r.name == "legal pages" and r.status == "ok" for r in rows)
    assert pf.exit_code(rows) == pf.EXIT_OK


def test_owner_text_left_in_a_legal_page_is_an_owner_item_with_file_and_line(monkeypatch, tmp_path):
    for name in pf.LEGAL_TEMPLATES:
        (tmp_path / name).write_text((pf._TEMPLATES / name).read_text(encoding="utf-8"), encoding="utf-8")
    privacy = tmp_path / "privacy.html"
    text = privacy.read_text(encoding="utf-8").replace("<h2>Children</h2>", "<h2>Children</h2>\n<p>[The owner states the rule.]</p>", 1)
    privacy.write_text(text, encoding="utf-8")
    monkeypatch.setattr(pf, "_TEMPLATES", tmp_path)
    _set(monkeypatch, GOOD_ENV)
    rows = [r for r in pf.collect(target=10) if r.name.startswith("privacy.html:")]
    assert len(rows) == 1 and rows[0].status == "owner"
    assert "owner" in rows[0].note.lower()
    assert pf.exit_code(pf.collect(target=10)) in (pf.EXIT_OWNER, pf.EXIT_BLOCKED)


def test_no_secret_value_is_ever_printed(monkeypatch, capsys):
    _set(monkeypatch, GOOD_ENV)
    code = pf.main(["--target-signups", "10"])
    out = capsys.readouterr().out
    for value in SECRETS.values():
        assert value not in out
    for value in ("ACtestaccount", "SKtestkey", "site-key-for-tests", "help@example.com"):
        assert value not in out
    assert "VA51a0" in out  # the first six characters of the Verify service id, so the owner can see which service
    assert "VA51a0testservice" not in out
    assert code in (pf.EXIT_OWNER, pf.EXIT_BLOCKED, pf.EXIT_OK)


def test_an_allow_list_is_a_blocker_for_opening_to_everyone(monkeypatch):
    _set(monkeypatch, {**GOOD_ENV, "AUTH_PHONE_ALLOWED_NUMBERS": "+12025550142"})
    row = _by_name(pf.collect())["AUTH_PHONE_ALLOWED_NUMBERS"][0]
    assert row.status == "blocker" and "Unset" in row.note


def test_proxy_trust_is_checked_for_the_per_address_limits(monkeypatch):
    _set(monkeypatch, {k: v for k, v in GOOD_ENV.items() if not k.startswith("TRUST")})
    row = _by_name(pf.collect())["TRUST_PROXY_HEADERS"][0]
    assert row.status == "blocker"
    _set(monkeypatch, {"TRUST_PROXY_HEADERS": "1", "TRUSTED_PROXY_HOPS": "1", "TRUSTED_PROXY_CIDRS": "cloudflare"})
    row = _by_name(pf.collect())["TRUSTED_PROXY_HOPS"][0]
    assert row.status == "blocker" and "Set it to 2" in row.note
    monkeypatch.delenv("TRUSTED_PROXY_CIDRS")
    _set(monkeypatch, {"TRUSTED_PROXY_HOPS": "2"})
    row = _by_name(pf.collect())["TRUSTED_PROXY_CIDRS"][0]
    assert row.status == "blocker" and "cloudflare" in row.note
    _set(monkeypatch, {"TRUSTED_PROXY_CIDRS": "cloudflare"})
    assert _by_name(pf.collect())["proxy trust"][0].status == "ok"


def test_the_origin_secret_is_reported_but_never_blocks_and_never_printed(monkeypatch):
    _set(monkeypatch, GOOD_ENV)
    row = _by_name(pf.collect())["CF_ORIGIN_SECRET"][0]
    assert row.status == "info" and "up.railway.app" in row.note
    assert pf.exit_code([r for r in pf.collect() if r.name == "CF_ORIGIN_SECRET"]) == pf.EXIT_OK
    monkeypatch.setenv("CF_ORIGIN_SECRET", "origin-secret-value-" + "z" * 10)
    rows = pf.collect()
    assert _by_name(rows)["CF_ORIGIN_SECRET"][0].status == "ok"
    assert "origin-secret-value" not in pf.render(rows)


def test_launch_defaults_admit_fifteen_new_numbers_a_day():
    cap = pf.capacity()
    assert cap["new_signups_per_day"] == 15
    assert cap["daily_send_cap"] == 30 and cap["daily_spend_cap_cents"] == 300 and cap["new_pool_prefix_per_day"] == 2
    row = _by_name(pf.collect(target=300))["daily capacity"][0]
    assert row.status == "owner" and "15" in row.note and "SMS_DAILY_SEND_CAP" in row.note


def test_raised_limits_meet_the_target(monkeypatch):
    _set(monkeypatch, {"SMS_DAILY_SEND_HARD_MAX": "1000", "SMS_DAILY_SPEND_HARD_MAX_CENTS": "10000", "SMS_DAILY_SEND_CAP": "600",
                       "SMS_DAILY_SPEND_CAP_CENTS": "5000", "SMS_NEW_NUMBER_SHARE_PCT": "70", "SMS_PREPAID_CENTS": "100000"})
    cap = pf.capacity()
    assert cap["daily_send_cap"] == 600 and cap["new_pool_sends"] == 420
    assert cap["new_signups_per_day"] == 420 and cap["new_signups_per_day"] <= cap["shopper_sends"]
    assert _by_name(pf.collect(target=300))["daily capacity"][0].status == "ok"


def test_the_hard_ceilings_clamp_a_raised_cap(monkeypatch):
    _set(monkeypatch, {"SMS_DAILY_SEND_CAP": "5000", "SMS_DAILY_SPEND_CAP_CENTS": "90000"})
    cap = pf.capacity()
    assert cap["daily_send_cap"] == 100 and cap["daily_spend_cap_cents"] == 600  # SMS_DAILY_*_HARD_MAX defaults
    assert cap["new_signups_per_day"] <= 600 // cap["cents_per_new_number"]


def test_the_prepaid_guard_is_called_out_when_it_cannot_serve_the_target(monkeypatch):
    _set(monkeypatch, {"SMS_DAILY_SEND_HARD_MAX": "1000", "SMS_DAILY_SPEND_HARD_MAX_CENTS": "10000", "SMS_DAILY_SEND_CAP": "600",
                       "SMS_DAILY_SPEND_CAP_CENTS": "5000"})
    row = _by_name(pf.collect(target=300))["prepaid guard"][0]  # 2000 cents prepaid, 90 percent stop: about 257 numbers
    assert row.status == "owner" and "SMS_TOPUP_AT" in row.note and "SMS_PREPAID_CENTS" in row.note


def test_json_output_and_exit_code(monkeypatch, capsys):
    code = pf.main(["--json", "--target-signups", "10"])
    data = json.loads(capsys.readouterr().out)
    assert isinstance(data, list) and all({"status", "name", "note"} <= set(row) for row in data)
    assert code == pf.EXIT_BLOCKED


def test_the_documented_open_profile_meets_three_hundred_sign_ups_a_day(monkeypatch, capsys):
    for name, value in pf.OPEN_PROFILE:
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("SMS_PREPAID_CENTS", "30000")
    cap = pf.capacity()
    assert cap["daily_send_cap"] == 600 and cap["daily_spend_cap_cents"] == 4000  # not clamped by the ceilings
    assert cap["new_pool_sends"] == 390 and cap["shopper_sends"] == 570
    assert cap["new_signups_per_day"] >= 300
    by_name = _by_name(pf.collect(target=300))
    assert by_name["daily capacity"][0].status == "ok"
    assert "prepaid guard" not in by_name
    assert "per-network limit" not in by_name
    # worst day by the code's own estimate: the spend cap plus the refused-lookup budget (kept outside it)
    from backend.auth.phone import limits as lim

    assert lim.load_limits().daily_spend_cap_cents + lim.load_limits().refused_lookup_cents_per_day == 4300


def test_the_profile_lists_the_ceilings_first_and_every_name_is_a_real_setting(capsys):
    names = [n for n, _ in pf.OPEN_PROFILE]
    assert names[:2] == ["SMS_DAILY_SEND_HARD_MAX", "SMS_DAILY_SPEND_HARD_MAX_CENTS"]
    known = {spec.env for spec in settings_store.SPECS.values()} | {spec.ceiling_env for spec in settings_store.SPECS.values()}
    assert set(names) <= known
    assert pf.main(["--print-profile"]) == pf.EXIT_OK
    assert capsys.readouterr().out.splitlines() == ["%s=%s" % pair for pair in pf.OPEN_PROFILE]
