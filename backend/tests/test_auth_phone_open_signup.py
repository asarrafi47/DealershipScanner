"""Phone sign-up open to everyone: what ``/register`` and the pages say once the flag is on (owner, 2026-12-15).

Offline tier. With ``AUTH_PHONE_LOGIN_ENABLED`` on and no ``AUTH_PHONE_ALLOWED_NUMBERS`` any number may sign up,
and ``/register`` ("Get started" in every menu) leads with "Sign up with your phone number" and keeps the
email form under "or use email". Everywhere else the page is what it always was: flag off, an allow-list limiting
the first test days, or the production boot check having switched phone sign-in off for the process.

The sign-up itself (a new number gets an account, the second visit signs in as the same account) is proven on a real
Postgres by ``test_auth_phone_login_e2e.py``.
"""

from __future__ import annotations

import re

import pytest

from backend.auth.phone import config as phone_config
from backend.auth.phone import registry, routes

PHONE_LINK = 'href="/login/phone"'
PHONE_LABEL = "Sign up with your phone number"
EMAIL_FORM = 'action="/register"'
TOKEN = "t" * 40


@pytest.fixture(autouse=True)
def _clean_phone_state():
    routes.reset_service()
    registry.reset()
    phone_config.reset_boot_state()
    yield
    phone_config.reset_boot_state()
    routes.reset_service()
    registry.reset()


def _app(app_factory, **env):
    base = {"TURNSTILE_SITE_KEY": "site-key-1", "SUPPORT_CONTACT": "help@example.com"}
    base.update(env)
    return app_factory(**base).app


def _post_register(client, data):
    from backend.utils.csrf import _SESSION_KEY

    with client.session_transaction() as sess:
        sess[_SESSION_KEY] = TOKEN
    return client.post("/register", data={"csrf_token": TOKEN, **data})


# ---------------------------------------------------------------- the switch itself


def test_open_to_everyone_needs_the_flag_and_no_allow_list(monkeypatch):
    monkeypatch.delenv("AUTH_PHONE_ALLOWED_NUMBERS", raising=False)
    monkeypatch.delenv("AUTH_PHONE_LOGIN_ENABLED", raising=False)
    assert phone_config.open_to_everyone() is False  # flag off

    monkeypatch.setenv("AUTH_PHONE_LOGIN_ENABLED", "1")
    assert phone_config.open_to_everyone() is True

    monkeypatch.setenv("AUTH_PHONE_ALLOWED_NUMBERS", "+12025550142")
    assert phone_config.open_to_everyone() is False  # an allow-list is a restriction

    monkeypatch.setenv("AUTH_PHONE_ALLOWED_NUMBERS", "not-a-number")
    assert phone_config.open_to_everyone() is False  # a typo in the list closes sign-in, it never opens it

    monkeypatch.delenv("AUTH_PHONE_ALLOWED_NUMBERS", raising=False)
    phone_config.disable_for_boot("TURNSTILE_SECRET_KEY")
    assert phone_config.open_to_everyone() is False  # the boot check turned phone sign-in off for this process


# ---------------------------------------------------------------- /register


def test_register_leads_with_phone_sign_up_when_it_is_open_to_everyone(app_factory):
    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED="1")
    with app.test_client() as c:
        rv = c.get("/register")
        assert rv.status_code == 200
        html = rv.get_data(as_text=True)
        assert PHONE_LINK in html and PHONE_LABEL in html
        assert "or use email" in html
        assert EMAIL_FORM in html  # the email form is still there for anyone who wants it
        assert html.index(PHONE_LABEL) < html.index(EMAIL_FORM)  # phone first
        # The link goes to a page that exists and takes a number.
        page = c.get("/login/phone")
        assert page.status_code == 200 and 'name="phone"' in page.get_data(as_text=True)


def test_register_is_unchanged_with_the_flag_off(app_factory):
    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED=None)
    with app.test_client() as c:
        html = c.get("/register").get_data(as_text=True)
        assert PHONE_LINK not in html and PHONE_LABEL not in html and "or use email" not in html
        assert "login/phone" not in html and EMAIL_FORM in html
        assert c.get("/login/phone").status_code == 404


def test_register_does_not_advertise_phone_while_an_allow_list_limits_it(app_factory):
    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED="1", AUTH_PHONE_ALLOWED_NUMBERS="+12025550142")
    with app.test_client() as c:
        html = c.get("/register").get_data(as_text=True)
        assert PHONE_LABEL not in html and "login/phone" not in html and EMAIL_FORM in html


def test_register_does_not_advertise_phone_after_the_boot_check_switched_it_off(app_factory):
    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED="1")
    phone_config.disable_for_boot("SUPPORT_CONTACT")
    with app.test_client() as c:
        html = c.get("/register").get_data(as_text=True)
        assert PHONE_LABEL not in html and "login/phone" not in html and EMAIL_FORM in html
        assert c.get("/login/phone").status_code == 404  # the link would have led nowhere


def test_a_failed_email_sign_up_still_shows_the_phone_option(app_factory):
    """A re-rendered form (here: a password that is too short) keeps the phone link, like the first view."""
    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED="1")
    with app.test_client() as c:
        rv = _post_register(c, {"username": "shortpw", "email": "shortpw@example.com", "password": "x", "plan": "free"})
        html = rv.get_data(as_text=True)
        assert rv.status_code == 200
        assert re.search(r"error-box", html), "the failed sign-up should show its error"
        assert PHONE_LINK in html and PHONE_LABEL in html


def test_email_sign_up_still_works_beside_the_phone_option(app_factory):
    """Email and password stays a working way in (the owner kept it on purpose for the first release)."""
    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED="1")
    with app.test_client() as c:
        rv = _post_register(
            c, {"username": "emailperson", "email": "emailperson@example.com", "password": "long-enough-password-1", "plan": "free"}
        )
        assert rv.status_code == 302, rv.get_data(as_text=True)[:400]


def test_the_register_link_is_plain_text_link_markup_with_no_box_classes():
    """UI rule (TASKS.md rule 6): a flat link and a sentence, no cards, boxes or pill badges."""
    from pathlib import Path

    html = (Path(__file__).resolve().parents[2] / "frontend" / "templates" / "register.html").read_text(encoding="utf-8")
    block = html[html.index("{% if phone_signup_url %}") : html.index("{% endif %}", html.index("{% if phone_signup_url %}"))]
    classes = " ".join(re.findall(r'class="([^"]+)"', block)).split()
    assert classes, "the phone block should carry classes"
    for word in classes:
        assert not any(b in word for b in ("card", "box", "pill", "badge", "chip", "panel", "banner", "callout", "alert")), word


# ---------------------------------------------------------------- the pages around sign-up


def test_a_google_link_waiting_for_a_password_is_sent_to_the_password_page(app_factory):
    """With phone sign-in open, /login is the phone page, which has no password field. A Google or Apple sign-in whose
    account needs its password first would land there with nothing to do, so it goes to the form that shows the notice."""
    import time

    from backend.auth import oauth_link

    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED="1")
    with app.test_client() as c:
        plain = c.get("/login")
        assert plain.status_code == 200 and 'name="phone"' in plain.get_data(as_text=True)
        with c.session_transaction() as sess:
            sess[oauth_link.PENDING_OAUTH_LINK_KEY] = {
                "provider": "google", "sub": "g-sub-1", "email": "someone@example.com", "user_id": 7,
                "exp": int(time.time()) + 300,
            }
        rv = c.get("/login")
        assert rv.status_code == 303 and rv.headers["Location"].endswith("/staff/login")
        page = c.get("/staff/login").get_data(as_text=True)
        assert "already exists" in page and 'name="password"' in page


def test_a_generated_username_is_a_handle_not_a_name():
    from backend.utils.phone_placeholder import is_generated_username

    for name in ("user-12-a1b2", "user-1-0000", " user-345-ffff "):
        assert is_generated_username(name), name
    for name in ("", None, "Arman", "user-12", "user-12-A1B2", "user-12-a1b2c", "my-user-12-a1b2", 12):
        assert not is_generated_username(name), name


def test_the_phone_page_says_who_it_is_for(app_factory):
    app = _app(app_factory, AUTH_PHONE_LOGIN_ENABLED="1")
    with app.test_client() as c:
        html = c.get("/login/phone").get_data(as_text=True)
        assert "US mobile number" in html and "VoIP" in html
        assert "email and password" in html and 'href="/staff/login"' in html  # existing accounts have a way in
