"""Auth throttling, input handling and admin guards (security audit bundle S1).

* Per-address limiters count an IPv6 client by its /64 (``backend.utils.client_ip.rate_limit_ip``).
* The current-password forms share one per-account attempt budget.
* A password change or an admin email change voids an outstanding reset link; a failed
  sign-out-everywhere after a password change or reset is said, not hidden.
* One plain address per account email; JSON bodies and callback parameters of the wrong type
  answer 400 or a redirect, never 500.
* A suspended dealer account costs the same hash time as any other.
* The review flag is for site admins; the inventory CSV export neutralises formula cells.
* Env-configured owner admins can only be changed by themselves; an admin cannot demote themselves.
"""

from __future__ import annotations

import csv
import io
import time
from decimal import Decimal

import pytest

from backend.auth import session as auth_session

CSRF = "c" * 32
PASSWORD = "long-enough-password-1"
OWNER = "owner@example.com"


def _v6(n: int, net: str = "2001:db8:aaaa:bbbb") -> str:
    """The n-th address of one IPv6 /64."""
    return f"{net}::{n:x}"


# ---------------------------------------------------------------- fixtures


@pytest.fixture
def mails(monkeypatch):
    """Every transactional mail, whichever module sends it."""
    sent: list[dict] = []

    def fake(*, to_email, subject, text, log_surface="app"):
        sent.append({"to": to_email, "subject": subject, "text": text})

    monkeypatch.setattr("backend.utils.mfa_delivery.send_transactional_email", fake)
    monkeypatch.setattr("backend.auth.password_reset.send_transactional_email", fake)
    monkeypatch.setattr("backend.auth.email_verification.send_transactional_email", fake)
    return sent


@pytest.fixture
def main(app_factory):
    return app_factory(
        PASSWORD_RESET_ENABLED="1",
        PASSWORD_RESET_PEPPER="test-reset-pepper",
        EMAIL_VERIFICATION_ENABLED="1",
        EMAIL_VERIFY_PEPPER="test-pepper",
        BILLING_STRIPE_ENABLED="0",
    )


@pytest.fixture
def reset_env(monkeypatch, tmp_path):
    """A users store of its own (no Flask app): every user database under tmp_path."""
    from backend.db.users_db import init_users_db
    from backend.tests.conftest import app_env_defaults

    for name, value in app_env_defaults(tmp_path).items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("PASSWORD_RESET_ENABLED", "1")
    monkeypatch.setenv("PASSWORD_RESET_PEPPER", "test-reset-pepper")
    monkeypatch.setenv("MFA_DELIVERY_MODE", "log")
    init_users_db()


def _user(name="mover", email="old@example.com", role="general_user") -> int:
    from backend.db.users_db import save_user

    return int(save_user(name, email, PASSWORD, role=role))


def _sign_in(client, uid, role="general_user"):
    with client.session_transaction() as s:
        s.permanent = True
        s["user_id"] = uid
        s["user_role"] = role
        s["_csrf_token"] = CSRF
        s[auth_session.AUTH_AT] = time.time() - 60
        s[auth_session.AUTH_SEEN_AT] = s[auth_session.AUTH_AT]
        s[auth_session.AUTH_METHOD] = "password"


def _api_csrf(client) -> str:
    return client.get("/api/auth/csrf").get_json()["csrf_token"]


def _api_register(client, tok, ip, body):
    return client.post(
        "/api/auth/register", json=body, headers={"X-CSRF-Token": tok}, environ_overrides={"REMOTE_ADDR": ip}
    )


def _at(app, ip, fn):
    """``fn()`` inside a request context whose client address is ``ip``."""
    with app.test_request_context("/", environ_overrides={"REMOTE_ADDR": ip}):
        return fn()


# ---------------------------------------------------------------- AUTH-01 / DOS-04: IPv6 /64 keys


def test_rate_limit_ip_counts_an_ipv6_client_by_its_slash64(main, monkeypatch):
    from flask import request

    from backend.utils.client_ip import rate_limit_ip

    def key(ip):
        return _at(main.app, ip, lambda: rate_limit_ip(request))

    assert key(_v6(1)) == key(_v6(0xBEEF)) == "2001:db8:aaaa:bbbb::"
    assert key(_v6(1, "2001:db8:aaaa:cccc")) != key(_v6(1))
    assert key("203.0.113.7") == "203.0.113.7"
    assert key("::ffff:203.0.113.7") == "203.0.113.7"
    # behind the trusted proxy the client address comes from X-Forwarded-For, then collapses
    monkeypatch.setenv("TRUST_PROXY_HEADERS", "1")
    monkeypatch.setenv("TRUSTED_PROXY_HOPS", "1")
    monkeypatch.delenv("TRUSTED_PROXY_CIDRS", raising=False)
    with main.app.test_request_context("/", headers={"X-Forwarded-For": "2001:db8:1:2::5"}):
        assert rate_limit_ip(request) == "2001:db8:1:2::"


def test_wrappers_that_key_a_limiter_collapse_the_slash64(main):
    from backend.auth import apple_oauth, google_oauth
    from backend.routes import ai_chat_bp, ai_narrate_bp, community_api, dealer_reviews
    from backend.routes._shared import _client_ip

    for fn in (_client_ip, google_oauth._client_ip, apple_oauth._client_ip, ai_chat_bp._client_ip, ai_narrate_bp._client_ip):
        assert _at(main.app, _v6(1), fn) == _at(main.app, _v6(2), fn) == "2001:db8:aaaa:bbbb::", fn
        assert _at(main.app, "198.51.100.4", fn) == "198.51.100.4"
    # the hash that counts a reporter once (comment flags, review reports) is one per /64 too
    for fn in (community_api._ip_hash, dealer_reviews._client_ip_hash):
        first, second = _at(main.app, _v6(1), fn), _at(main.app, _v6(2), fn)
        assert first and first == second
        assert _at(main.app, _v6(1, "2001:db8:aaaa:cccc"), fn) != first


def test_register_limit_is_shared_by_one_ipv6_slash64(main):
    from backend.config import Config

    limit = Config.RATE_LIMIT_REGISTER_PER_MIN
    c = main.app.test_client()
    tok = _api_csrf(c)
    # an empty body is a validation error (400): the limiter counts the request before it
    codes = [_api_register(c, tok, _v6(n), {}).status_code for n in range(1, limit + 4)]
    assert codes[:limit] == [400] * limit
    assert codes[limit:] == [429] * 3
    # another /64 and an IPv4 client have budgets of their own
    assert _api_register(c, tok, _v6(1, "2001:db8:aaaa:cccc"), {}).status_code == 400
    assert _api_register(c, tok, "203.0.113.9", {}).status_code == 400


def test_forgot_password_and_resend_limits_are_shared_by_one_slash64(main, mails):
    c = main.app.test_client()
    tok = _api_csrf(c)
    codes = [
        c.post(
            "/forgot-password",
            data={"csrf_token": tok, "login": "nobody"},
            environ_overrides={"REMOTE_ADDR": _v6(n)},
        ).status_code
        for n in range(1, 13)
    ]
    assert codes == [200] * 10 + [429] * 2
    other = c.post(
        "/forgot-password",
        data={"csrf_token": tok, "login": "nobody"},
        environ_overrides={"REMOTE_ADDR": _v6(1, "2001:db8:aaaa:cccc")},
    )
    assert other.status_code == 200

    uid = _user()
    r = main.app.test_client()
    _sign_in(r, uid)
    codes = [
        r.post("/resend-verification", data={"csrf_token": CSRF}, environ_overrides={"REMOTE_ADDR": _v6(n)}).status_code
        for n in range(1, 8)
    ]
    assert codes == [200] * 5 + [429] * 2


def test_search_and_dealer_register_limits_are_shared_by_one_slash64(main):
    from backend.config import Config
    from backend.dealer import routes as dealer_routes

    c = main.app.test_client()
    limit = Config.RATE_LIMIT_SMART_SEARCH_PER_MIN
    codes = [
        c.get("/api/search/smart/parse?q=civic", environ_overrides={"REMOTE_ADDR": _v6(n)}).status_code
        for n in range(1, limit + 6)
    ]
    assert codes.count(429) == 5 and codes[limit:] == [429] * 5
    assert c.get("/api/search/smart/parse?q=civic", environ_overrides={"REMOTE_ADDR": "203.0.113.9"}).status_code == 200

    tok = _api_csrf(c)
    cap = dealer_routes._DEALER_AUTH_RPM
    codes = [
        c.post("/dealer/register", data={"csrf_token": tok}, environ_overrides={"REMOTE_ADDR": _v6(n)}).status_code
        for n in range(1, cap + 4)
    ]
    assert 429 not in codes[:cap] and codes[cap:] == [429] * 3


def test_dev_login_register_and_console_limits_are_shared_by_one_slash64(app_factory):
    from backend.dev import console as dev_console
    from backend.dev import routes as dev_routes

    main = app_factory(
        DEV_CONSOLE="1", DEV_CONSOLE_SECRET="s" * 24, ALLOW_DEV_PUBLIC_REGISTER="1", BILLING_STRIPE_ENABLED="0"
    )
    c = main.app.test_client()
    tok = _api_csrf(c)

    def post(path, n, **form):
        return c.post(path, data={"csrf_token": tok, **form}, environ_overrides={"REMOTE_ADDR": _v6(n)}).status_code

    cap = dev_routes._DEV_LOGIN_RPM
    codes = [post("/dev/login", n) for n in range(1, cap + 4)]
    assert 429 not in codes[:cap] and codes[cap:] == [429] * 3
    cap = dev_routes._DEV_REGISTER_RPM
    codes = [post("/dev/register", n) for n in range(1, cap + 4)]
    assert 429 not in codes[:cap] and codes[cap:] == [429] * 3
    cap = dev_console._CONSOLE_LOGIN_PER_MIN
    codes = [post("/dev/manifest/login", n, secret="wrong") for n in range(1, cap + 4)]
    assert 429 not in codes[:cap] and codes[cap:] == [429] * 3


# ---------------------------------------------------------------- AUTH-04: current-password budget


def _password_form(c, current, new="another-long-password-2"):
    return c.post(
        "/account/profile",
        data={
            "csrf_token": CSRF,
            "form_action": "password",
            "current_password": current,
            "new_password": new,
            "confirm_password": new,
        },
    )


def test_password_change_form_has_a_per_account_attempt_budget(main, mails):
    uid = _user()
    c = main.app.test_client()
    _sign_in(c, uid)
    for _ in range(10):
        assert b"Current password is incorrect" in _password_form(c, "wrong-password").data
    refused = _password_form(c, "wrong-password")
    assert b"Too many attempts" in refused.data and b"Current password is incorrect" not in refused.data
    # the budget is spent: even the right password is not checked now, and the password is unchanged
    assert b"Too many attempts" in _password_form(c, PASSWORD).data
    from backend.db.users_db import authenticate_app_user

    assert authenticate_app_user("old@example.com", PASSWORD)


def test_email_change_and_password_change_draw_from_one_budget(main, mails):
    uid = _user()
    c = main.app.test_client()
    _sign_in(c, uid)
    for _ in range(5):
        assert b"Current password is incorrect" in _password_form(c, "wrong-password").data
    for _ in range(5):
        r = c.post(
            "/account/profile",
            data={"csrf_token": CSRF, "form_action": "profile", "username": "mover",
                  "email": "new@example.com", "current_password": "wrong-password"},
        )
        assert b"Current password is incorrect" in r.data
    assert b"Too many attempts" in _password_form(c, "wrong-password").data
    r = c.post(
        "/account/profile",
        data={"csrf_token": CSRF, "form_action": "profile", "username": "mover",
              "email": "new@example.com", "current_password": PASSWORD},
    )
    assert b"Too many attempts" in r.data


def test_a_correct_password_change_inside_the_budget_still_works(main, mails):
    from backend.db.users_db import authenticate_app_user

    uid = _user()
    c = main.app.test_client()
    _sign_in(c, uid)
    assert b"Current password is incorrect" in _password_form(c, "wrong-password").data
    assert b"Password updated" in _password_form(c, PASSWORD).data
    assert authenticate_app_user("old@example.com", "another-long-password-2")


# ---------------------------------------------------------------- AUTH-05: reset link after a change


def test_password_change_voids_an_outstanding_reset_link(reset_env):
    from backend.auth.password_reset import complete_password_reset, hash_reset_token
    from backend.db.users_db import (
        change_user_password,
        get_user_id_by_password_reset_token_hash,
        set_user_password_reset_token,
    )

    uid = _user("resetter", "resetter@example.com")
    set_user_password_reset_token(uid, hash_reset_token("pending-token"), int(time.time()) + 3600)
    assert get_user_id_by_password_reset_token_hash(hash_reset_token("pending-token")) == uid
    assert change_user_password(uid, PASSWORD, "another-long-password-2") is None
    assert get_user_id_by_password_reset_token_hash(hash_reset_token("pending-token")) is None
    ok, _msg = complete_password_reset(token="pending-token", new_password="third-long-password-3")
    assert ok is False


def test_a_failed_current_password_keeps_the_reset_link(reset_env):
    from backend.auth.password_reset import hash_reset_token
    from backend.db.users_db import (
        change_user_password,
        get_user_id_by_password_reset_token_hash,
        set_user_password_reset_token,
    )

    uid = _user("keeper", "keeper@example.com")
    set_user_password_reset_token(uid, hash_reset_token("pending-token"), int(time.time()) + 3600)
    assert change_user_password(uid, "wrong-password", "another-long-password-2")
    assert get_user_id_by_password_reset_token_hash(hash_reset_token("pending-token")) == uid


def test_admin_email_change_voids_an_outstanding_reset_link(reset_env):
    from backend.auth.password_reset import hash_reset_token
    from backend.db.users_db import (
        admin_update_user,
        get_user_id_by_password_reset_token_hash,
        set_user_password_reset_token,
    )

    admin = _user("siteadmin", "siteadmin@example.com", role="admin")
    uid = _user("moved", "moved@example.com")
    set_user_password_reset_token(uid, hash_reset_token("pending-token"), int(time.time()) + 3600)
    err = admin_update_user(uid, username="moved", email="elsewhere@example.com", role="general_user", actor_user_id=admin)
    assert err is None
    assert get_user_id_by_password_reset_token_hash(hash_reset_token("pending-token")) is None


def test_admin_edit_without_an_email_change_keeps_the_reset_link(reset_env):
    from backend.auth.password_reset import hash_reset_token
    from backend.db.users_db import (
        admin_update_user,
        get_user_id_by_password_reset_token_hash,
        set_user_password_reset_token,
    )

    admin = _user("siteadmin", "siteadmin@example.com", role="admin")
    uid = _user("renamed", "renamed@example.com")
    set_user_password_reset_token(uid, hash_reset_token("pending-token"), int(time.time()) + 3600)
    err = admin_update_user(uid, username="renamed2", email="renamed@example.com", role="general_user", actor_user_id=admin)
    assert err is None
    assert get_user_id_by_password_reset_token_hash(hash_reset_token("pending-token")) == uid


# ---------------------------------------------------------------- AUTH-06: a failed sign-out is said


def test_password_change_says_when_other_browsers_could_not_be_signed_out(main, mails, monkeypatch):
    monkeypatch.setattr("backend.auth.session.sign_out_everywhere", lambda *_a, **_k: False)
    uid = _user()
    c = main.app.test_client()
    _sign_in(c, uid)
    r = _password_form(c, PASSWORD)
    assert b"Password updated" in r.data
    assert b"could not sign out your other browsers" in r.data


def test_password_change_with_a_stored_mark_has_no_warning(main, mails, monkeypatch):
    monkeypatch.setattr("backend.auth.session.sign_out_everywhere", lambda *_a, **_k: True)
    uid = _user()
    c = main.app.test_client()
    _sign_in(c, uid)
    r = _password_form(c, PASSWORD)
    assert b"Password updated" in r.data
    assert b"could not sign out your other browsers" not in r.data


def _pending_reset(name="resetsign"):
    from backend.auth.password_reset import hash_reset_token
    from backend.db.users_db import set_user_password_reset_token

    uid = _user(name, f"{name}@example.com")
    set_user_password_reset_token(uid, hash_reset_token("pending-token"), int(time.time()) + 3600)
    return uid


def test_password_reset_says_when_the_revoke_mark_was_not_stored(reset_env, monkeypatch, caplog):
    from backend.auth.password_reset import complete_password_reset
    from backend.db.users_db import authenticate_app_user

    monkeypatch.setattr("backend.auth.phone.session_epoch.revoke_user_sessions", lambda *_a, **_k: None)
    _pending_reset()
    with caplog.at_level("ERROR"):
        ok, msg = complete_password_reset(token="pending-token", new_password="another-long-password-2")
    assert ok is True and "Sign out everywhere" in msg
    assert authenticate_app_user("resetsign@example.com", "another-long-password-2")
    assert "event=reset_revoke_failed" in caplog.text


def test_password_reset_with_a_stored_mark_keeps_the_plain_message(reset_env, monkeypatch):
    from backend.auth.password_reset import complete_password_reset

    monkeypatch.setattr("backend.auth.phone.session_epoch.revoke_user_sessions", lambda *_a, **_k: 1234.5)
    _pending_reset()
    ok, msg = complete_password_reset(token="pending-token", new_password="another-long-password-2")
    assert ok is True and msg == "Your password has been updated. You can log in now."


# ---------------------------------------------------------------- AUTH-07: one plain address


@pytest.mark.parametrize(
    "value",
    [
        "a@b.co,c@d.co",
        "a@b.co, c@d.co",
        "a@b.co c@d.co",
        "a@b.co;c@d.co",
        "Name <a@b.co>",
        "<a@b.co>",
        '"a"@b.co',
        "a@b.co\r\nc@d.co",
        "a@@b.co",
        "a@b@c.co",
        "@b.co",
        "a@b",
        "a@.co",
        "a@b..co",
        "a@b.co.",
    ],
)
def test_email_format_error_rejects_lists_and_display_names(value):
    from backend.utils.registration_validation import email_format_error

    assert email_format_error(value) == "Enter a valid email address."


@pytest.mark.parametrize(
    "value", ["a@b.co", "first.last+tag@sub.example.com", "A@B.CO", " a@b.co ", "o'neil@example.org", "x_y@ex-ample.io"]
)
def test_email_format_error_accepts_plain_addresses(value):
    from backend.utils.registration_validation import email_format_error

    assert email_format_error(value) is None


def test_registration_form_error_checks_a_new_address_but_not_a_stored_one():
    from backend.utils.registration_validation import registration_form_error

    args = ("someone", "a@b.co,c@d.co", "long-enough-password")
    assert registration_form_error(*args, min_password_len=8) == "Enter a valid email address."
    assert registration_form_error(*args, min_password_len=8, strict_email=False) is None
    assert registration_form_error("someone", "a@b.co", "long-enough-password", min_password_len=8) is None


def test_register_api_refuses_an_address_list(main, mails):
    c = main.app.test_client()
    tok = _api_csrf(c)
    for bad in ("first@x.example,second@y.example", "first@x.example second@y.example"):
        r = _api_register(c, tok, "198.51.100.1", {"username": "listuser", "email": bad, "password": PASSWORD})
        assert r.status_code == 400 and r.get_json()["error"] == "validation_error"
    assert mails == []
    ok = _api_register(c, tok, "198.51.100.1", {"username": "honest", "email": "honest@example.com", "password": PASSWORD})
    assert ok.status_code == 200


def test_profile_and_admin_edits_refuse_a_list_but_leave_a_stored_one(reset_env):
    from backend.db.users_db import admin_update_user, get_user_profile, update_user_profile

    admin = _user("siteadmin", "siteadmin@example.com", role="admin")
    uid = _user("edited", "edited@example.com")
    assert update_user_profile(uid, "edited", "a@b.co,c@d.co") == "Enter a valid email address."
    err = admin_update_user(uid, username="edited", email="a@b.co c@d.co", role="general_user", actor_user_id=admin)
    assert err == "Enter a valid email address."
    assert get_user_profile(uid)["email"] == "edited@example.com"
    # a legacy account that already holds such an address can still change something else
    from backend.db.users_db import save_user

    legacy = int(save_user("legacy", "l1@x.example,l2@y.example", PASSWORD, role="general_user"))
    assert update_user_profile(legacy, "legacy-renamed", "l1@x.example,l2@y.example") is None


def test_mail_is_not_sent_to_a_stored_address_list(reset_env, mails, monkeypatch):
    from backend.auth.email_verification import issue_and_send_verification_email
    from backend.auth.password_reset import request_password_reset
    from backend.db.users_db import save_user

    monkeypatch.setenv("EMAIL_VERIFICATION_ENABLED", "1")
    monkeypatch.setenv("EMAIL_VERIFY_PEPPER", "test-pepper")
    legacy = int(save_user("legacy", "l1@x.example,l2@y.example", PASSWORD, role="general_user"))
    assert request_password_reset(login_input="legacy") is True
    assert issue_and_send_verification_email(user_id=legacy, to_email="l1@x.example,l2@y.example") is False
    assert mails == []
    # a plain address still gets its mail
    plain = int(save_user("plain", "plain@example.com", PASSWORD, role="general_user"))
    assert issue_and_send_verification_email(user_id=plain, to_email="plain@example.com") is True
    assert [m["to"] for m in mails] == ["plain@example.com"]


def test_reset_and_password_change_still_work_for_a_stored_address_list(reset_env):
    from backend.auth.password_reset import complete_password_reset, hash_reset_token
    from backend.db.users_db import authenticate_app_user, save_user, set_user_password_reset_token

    uid = int(save_user("legacy", "l1@x.example,l2@y.example", PASSWORD, role="general_user"))
    set_user_password_reset_token(uid, hash_reset_token("legacy-token"), int(time.time()) + 3600)
    ok, _msg = complete_password_reset(token="legacy-token", new_password="another-long-password-2")
    assert ok is True
    assert authenticate_app_user("legacy", "another-long-password-2")


# ---------------------------------------------------------------- AUTH-09: dealer login timing


def test_check_user_hashes_before_it_looks_at_the_active_flag(reset_env, monkeypatch):
    from backend.db.users_db import auth as users_auth
    from backend.db.users_db import set_user_is_active

    suspended = _user("suspendedd", "suspendedd@example.com")
    _user("activee", "activee@example.com")
    assert set_user_is_active(suspended, active=False)
    calls: list[int] = []
    real = users_auth.verify_or_legacy

    def counting(password, stored):
        calls.append(1)
        return real(password, stored)

    monkeypatch.setattr(users_auth, "verify_or_legacy", counting)
    # the answer for a suspended account is unchanged (False, whatever the password), but it paid the hash
    assert users_auth.check_user("suspendedd", PASSWORD) is False
    assert users_auth.check_user("suspendedd", "wrong-password") is False
    assert len(calls) == 2
    assert users_auth.check_user("activee", PASSWORD) is True
    assert users_auth.check_user("activee", "wrong-password") is False
    assert users_auth.check_user("nobody-here", PASSWORD) is False  # an unknown login pays a dummy hash
    assert len(calls) == 5


# ---------------------------------------------------------------- AUTH-13 / MOB-06: wrong-typed input


def test_register_with_wrong_typed_json_fields_is_a_400_not_a_500(main):
    main.app.config["PROPAGATE_EXCEPTIONS"] = False  # a handler bug is a 500 response, as in production
    c = main.app.test_client()
    tok = _api_csrf(c)
    bodies = [
        [1],
        "x",
        {"username": 5, "email": "a@b.co", "password": PASSWORD},
        {"username": "someone", "email": ["a@b.co"], "password": PASSWORD},
        {"username": "someone", "email": "a@b.co", "password": {"a": 1}},
        {"username": "someone", "email": "a@b.co", "password": PASSWORD, "plan": 7},
    ]
    for ip, body in enumerate(bodies, start=1):
        r = _api_register(c, tok, f"198.51.100.{ip}", body)
        assert r.status_code == 400, (body, r.status_code, r.get_data(as_text=True)[:200])
        assert r.get_json()["ok"] is False
    # falsy placeholders read as an empty field, as before
    r = _api_register(c, tok, "198.51.100.30", {"username": None, "email": 0, "password": ""})
    assert r.status_code == 400 and r.get_json()["error"] == "validation_error"


def test_login_with_wrong_typed_json_fields_is_a_400_not_a_500(main):
    main.app.config["PROPAGATE_EXCEPTIONS"] = False
    c = main.app.test_client()
    tok = _api_csrf(c)
    for body in ([1], "x", {"login": 5, "password": "x"}, {"login": "u1", "password": {"a": 1}}, {"login": "u1", "password": 5}):
        r = c.post("/api/auth/login", json=body, headers={"X-CSRF-Token": tok})
        assert r.status_code == 400, (body, r.status_code)


def test_submitted_password_attempts_ignores_a_non_string():
    from backend.db.users_db import submitted_password_attempts

    for raw in (None, 5, ["x"], {"a": 1}, b"x", True):
        assert submitted_password_attempts(raw) == []
    assert submitted_password_attempts("pw") == ["pw"]
    assert submitted_password_attempts(" pw ") == ["pw", " pw "]


def test_oauth_callbacks_answer_a_non_ascii_state_with_a_redirect(app_factory):
    main = app_factory(
        BILLING_STRIPE_ENABLED="0",
        GOOGLE_OAUTH_CLIENT_ID="test-client-id",
        GOOGLE_OAUTH_CLIENT_SECRET="test-client-secret",
        GOOGLE_OAUTH_REDIRECT_URI="http://localhost/auth/google/callback",
        APPLE_OAUTH_CLIENT_ID="test.apple.client",
        APPLE_OAUTH_TEAM_ID="TEAMID1234",
        APPLE_OAUTH_KEY_ID="KEYID12345",
        APPLE_OAUTH_PRIVATE_KEY="test-key-material",
    )
    main.app.config["PROPAGATE_EXCEPTIONS"] = False
    c = main.app.test_client()
    for provider in ("google", "apple"):
        with c.session_transaction() as s:
            s[f"{provider}_oauth_state"] = "expected-state"
        r = c.get(f"/auth/{provider}/callback?state=%C3%A9&code=x")
        assert r.status_code in (302, 303), (provider, r.status_code)
        assert "/login" in r.headers["Location"]
        with c.session_transaction() as s:
            assert "expired" in s.get("oauth_error", ""), provider
        # an expected state with non-ASCII text (never issued by this app) is refused the same way
        with c.session_transaction() as s:
            s[f"{provider}_oauth_state"] = "é"
        assert c.get(f"/auth/{provider}/callback?state=expected&code=x").status_code in (302, 303)


def test_dev_console_secret_with_non_ascii_text_is_refused_not_a_500(app_factory):
    main = app_factory(DEV_CONSOLE="1", DEV_CONSOLE_SECRET="s" * 24, BILLING_STRIPE_ENABLED="0")
    main.app.config["PROPAGATE_EXCEPTIONS"] = False
    c = main.app.test_client()
    tok = _api_csrf(c)
    r = c.post("/dev/manifest/login", data={"csrf_token": tok, "secret": "café-secret"})
    assert r.status_code == 200 and b"Invalid secret" in r.data
    ok = c.post("/dev/manifest/login", data={"csrf_token": tok, "secret": "s" * 24})
    assert ok.status_code in (302, 303)


# ---------------------------------------------------------------- AUTHZ-01 / AUTHZ-08: store admin


@pytest.fixture
def inv(sqlite_inventory):
    return sqlite_inventory


def _add_car(inv, **cols) -> int:
    data = {"vin": "1HGCM82633A004352", "year": 2020, "make": "Honda", "model": "Civic", "price": 18000,
            "dealer_id": "d1", "dealer_name": "Store", "listing_active": 1, "marked_for_review": 0}
    data.update(cols)
    inv.add_cars([data])
    conn = inv.get_conn()
    try:
        row = conn.execute(f"SELECT id FROM cars WHERE vin = '{data['vin']}'").fetchone()
    finally:
        conn.close()
    return int(row[0])


def _flag(car_id) -> int:
    from backend.db.repositories.cars_repo import get_car_by_id

    return int((get_car_by_id(car_id, include_inactive=True) or {}).get("marked_for_review") or 0)


def _admin_login(client, login, password=PASSWORD):
    from flask import session

    client.get("/login")
    client.post("/login", data={"csrf_token": session.get("_csrf_token"), "login": login, "password": password})
    client.get("/admin/inventory")  # sign-in starts a fresh session; a rendered page mints its form token
    return session.get("_csrf_token")


def test_dealer_scoped_user_cannot_change_the_review_flag(inv, main):
    from backend.db.users_db import admin_create_user

    car = _add_car(inv, marked_for_review=1)
    _uid, err = admin_create_user(username="storeuser", email="storeuser@example.com", password=PASSWORD,
                                  role="dealership_member", dealer_id="d1")
    assert err is None
    client = main.app.test_client()
    with client:
        csrf = _admin_login(client, "storeuser@example.com")
        page = client.get(f"/admin/inventory/{car}")
        assert page.status_code == 200
        assert b'name="marked_for_review"' not in page.data  # no form for a non-admin
        assert b"Marked for review by a site administrator" in page.data
        r = client.post(f"/admin/inventory/{car}/review", data={"csrf_token": csrf})  # clear attempt
        assert r.status_code in (302, 303)
        assert _flag(car) == 1
    clean = _add_car(inv, vin="2HGCM82633A004353")
    with client:
        csrf = _admin_login(client, "storeuser@example.com")
        client.post(f"/admin/inventory/{clean}/review", data={"csrf_token": csrf, "marked_for_review": "1"})
        assert _flag(clean) == 0


def test_site_admin_can_set_and_clear_the_review_flag(inv, main):
    car = _add_car(inv, marked_for_review=1)
    _user("boss", "boss@example.com", role="admin")
    client = main.app.test_client()
    with client:
        csrf = _admin_login(client, "boss@example.com")
        page = client.get(f"/admin/inventory/{car}")
        assert b'name="marked_for_review"' in page.data
        client.post(f"/admin/inventory/{car}/review", data={"csrf_token": csrf})
        assert _flag(car) == 0
        client.post(f"/admin/inventory/{car}/review", data={"csrf_token": csrf, "marked_for_review": "1"})
        assert _flag(car) == 1


@pytest.mark.parametrize("value", ["=1+2", "+1", "-1", "@A1", "\t=1", "\r=1", "\n=1", "＝1"])
def test_formula_leading_text_gets_a_quote(value):
    from backend.utils.csv_cells import spreadsheet_safe_cell

    assert spreadsheet_safe_cell(value) == "'" + value


@pytest.mark.parametrize("value", ["Civic", "1HGCM82633A004352", "", "a=1", "Sport+", None, 5, -5, 2.5, -2.5, Decimal("-1.5"), True])
def test_other_csv_values_pass_unchanged(value):
    from backend.utils.csv_cells import spreadsheet_safe_cell

    assert spreadsheet_safe_cell(value) == value


def test_inventory_export_neutralises_formula_cells(inv, main):
    from backend.utils.csv_cells import spreadsheet_safe_row

    assert spreadsheet_safe_row(["=1+2", -3, None, "ok"]) == ["'=1+2", -3, None, "ok"]
    _add_car(inv, vin="3HGCM82633A004354", stock_number="=HYPERLINK(\"http://x.example\",\"y\")", trim="@SUM(1+1)",
             model="+1", dealer_name="-2+3", price=18500)
    _user("boss", "boss@example.com", role="admin")
    client = main.app.test_client()
    with client:
        _admin_login(client, "boss@example.com")
        r = client.get("/admin/inventory/export.csv")
        assert r.status_code == 200
        rows = list(csv.reader(io.StringIO(r.get_data(as_text=True))))
    got = dict(zip(rows[0], rows[1]))
    assert got["stock"].startswith("'=HYPERLINK(") and got["trim"] == "'@SUM(1+1)"
    assert got["model"] == "'+1" and got["dealer_name"] == "'-2+3"
    assert got["make"] == "Honda" and got["vin"] == "3HGCM82633A004354"
    assert float(got["price"]) == 18500.0 and not got["price"].startswith("'")  # a number stays a number


# ---------------------------------------------------------------- AUTHZ-02: owner admin and self-demotion


@pytest.fixture
def admins(app_factory):
    from backend.db.users_db import init_users_db, save_user, sync_env_admin_user_row
    from backend.utils.roles import ROLE_ADMIN, ROLE_GENERAL

    app_factory(APP_ADMIN_EMAILS=OWNER, BILLING_STRIPE_ENABLED="0")
    init_users_db()
    owner = save_user("owner", OWNER, PASSWORD, role=ROLE_ADMIN)
    sync_env_admin_user_row(owner)
    second = save_user("second", "second@example.com", PASSWORD, role=ROLE_ADMIN)
    member = save_user("member", "member@example.com", PASSWORD, role=ROLE_GENERAL)
    return {"owner": owner, "second": second, "member": member}


def test_second_admin_cannot_reset_the_owner_password(admins):
    from backend.db.users_db import admin_reset_user_password, authenticate_app_user

    err = admin_reset_user_password(admins["owner"], "another-long-password", actor_user_id=admins["second"])
    assert err and "owner admin" in err
    assert authenticate_app_user(OWNER, PASSWORD)
    assert authenticate_app_user(OWNER, "another-long-password") is None
    # a reset with no acting user is no better than someone else's
    assert admin_reset_user_password(admins["owner"], "another-long-password")
    assert authenticate_app_user(OWNER, PASSWORD)


def test_owner_can_reset_own_password(admins):
    from backend.db.users_db import admin_reset_user_password, authenticate_app_user

    assert admin_reset_user_password(admins["owner"], "another-long-password", actor_user_id=admins["owner"]) is None
    assert authenticate_app_user(OWNER, "another-long-password")


def test_second_admin_cannot_suspend_the_owner(admins):
    from backend.db.users_db import authenticate_app_user, get_user_admin_record, set_user_is_active

    assert set_user_is_active(admins["owner"], active=False, actor_user_id=admins["second"]) is False
    assert get_user_admin_record(admins["owner"])["is_active"]
    assert authenticate_app_user(OWNER, PASSWORD)


def test_second_admin_cannot_rename_or_re_point_the_owner(admins):
    from backend.db.users_db import admin_update_user, get_user_admin_record
    from backend.utils.roles import ROLE_ADMIN

    for username, email in (("renamed", OWNER), ("owner", "other@example.com")):
        err = admin_update_user(admins["owner"], username=username, email=email, role=ROLE_ADMIN,
                                actor_user_id=admins["second"])
        assert err and "owner admin" in err
    rec = get_user_admin_record(admins["owner"])
    assert rec["username"] == "owner" and rec["email"] == OWNER
    # an edit that leaves the identity alone is not an identity change
    assert admin_update_user(admins["owner"], username="owner", email=OWNER, role=ROLE_ADMIN,
                             actor_user_id=admins["second"]) is None


def test_ordinary_users_can_still_be_reset_suspended_and_edited(admins):
    from backend.db.users_db import (
        admin_reset_user_password,
        admin_update_user,
        authenticate_app_user,
        owner_admin_protection_error,
        set_user_is_active,
    )
    from backend.utils.roles import ROLE_GENERAL

    m, actor = admins["member"], admins["second"]
    assert owner_admin_protection_error(m, actor) is None
    assert admin_reset_user_password(m, "another-long-password", actor_user_id=actor) is None
    assert authenticate_app_user("member@example.com", "another-long-password")
    assert set_user_is_active(m, active=False, actor_user_id=actor) is True
    assert set_user_is_active(m, active=True, actor_user_id=actor) is True
    assert admin_update_user(m, username="member2", email="member2@example.com", role=ROLE_GENERAL,
                             actor_user_id=actor) is None


def test_an_admin_cannot_remove_their_own_admin_role(admins):
    from backend.db.users_db import admin_update_user, get_user_admin_record
    from backend.utils.roles import ROLE_ADMIN, ROLE_GENERAL

    err = admin_update_user(admins["second"], username="second", email="second@example.com", role=ROLE_GENERAL,
                            actor_user_id=admins["second"])
    assert err == "You cannot remove your own admin role."
    assert get_user_admin_record(admins["second"])["role"] == ROLE_ADMIN


def test_one_admin_can_demote_another_while_an_admin_remains(admins):
    from backend.db.users_db import admin_update_user, get_user_admin_record
    from backend.utils.roles import ROLE_ADMIN, ROLE_GENERAL

    err = admin_update_user(admins["second"], username="second", email="second@example.com", role=ROLE_GENERAL,
                            actor_user_id=admins["owner"])
    assert err is None
    assert get_user_admin_record(admins["second"])["role"] == ROLE_GENERAL
    assert get_user_admin_record(admins["owner"])["role"] == ROLE_ADMIN


def test_users_hub_refuses_owner_reset_and_suspend(admins, main):
    from backend.db.users_db import authenticate_app_user, get_user_admin_record

    owner = admins["owner"]
    client = main.app.test_client()
    with client:
        csrf = _admin_login(client, "second@example.com")
        r = client.post(f"/admin/users/{owner}/edit", data={
            "csrf_token": csrf, "action": "reset_password",
            "new_password": "another-long-password", "new_password_confirm": "another-long-password"})
        assert r.status_code in (302, 303)
        r = client.post("/admin/users", data={"csrf_token": csrf, "action": "suspend", "user_id": str(owner)})
        assert r.status_code in (302, 303)
    assert authenticate_app_user(OWNER, PASSWORD)
    assert get_user_admin_record(owner)["is_active"]
