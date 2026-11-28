"""Redirect target validation for post-login ``next=`` values (/dev/login, /dev/manifest/login).

The checked string must be the returned string: control characters, whitespace and
backslashes are refused outright, and the value must parse with an empty scheme and netloc.
"""

from __future__ import annotations

import pytest

from backend.utils.redirect_target import safe_local_redirect_path

CSRF = "c" * 32
OP_PASSWORD = "operator-long-password-1"

# A control character or whitespace between the slashes: urlparse drops it, a browser drops it.
_ODD_PREFIXES = ["\t", "\n", "\r", "\x00", "\x1f", "\x7f", " ", "\x0b", "\x0c"]


@pytest.mark.parametrize("ch", _ODD_PREFIXES)
def test_control_or_space_between_slashes_is_refused(ch):
    assert safe_local_redirect_path("/" + ch + "/other.example.org/dev/x", prefix="/dev") is None
    assert safe_local_redirect_path("/dev/" + ch + "x", prefix="/dev") is None


@pytest.mark.parametrize(
    "value",
    [
        "//other.example.org/dev",
        "/\\other.example.org/dev",
        "/dev\\..\\x",
        "https://other.example.org/dev",
        "dev/x",
        "",
        None,
        "/devx",
        "/dev/../account",
    ],
)
def test_non_local_or_outside_prefix_is_refused(value):
    assert safe_local_redirect_path(value, prefix="/dev") is None


@pytest.mark.parametrize("value", ["/dev", "/dev/", "/dev/x?a=1", "/dev/dealers#top", "/dev/a/b?q=1&r=2"])
def test_local_dev_paths_pass_unchanged(value):
    assert safe_local_redirect_path(value, prefix="/dev") == value


def test_root_prefix_allows_any_local_path():
    assert safe_local_redirect_path("/account/profile", prefix="/") == "/account/profile"
    assert safe_local_redirect_path("/\t/other.example.org/x", prefix="/") is None


@pytest.fixture
def main(app_factory):
    from backend.auth import session as auth_session

    auth_session.clear_dev_operator_cache()
    m = app_factory()
    yield m
    auth_session.clear_dev_operator_cache()


def _post(client, url, data, *, ip="10.1.1.1"):
    with client.session_transaction() as s:
        s["_csrf_token"] = CSRF
    return client.post(url, data={"csrf_token": CSRF, **data}, environ_overrides={"REMOTE_ADDR": ip})


def test_dev_helper_falls_back_on_control_character(main):
    from backend.dev.routes import _safe_dev_next_url

    with main.app.test_request_context("/dev/login"):
        assert _safe_dev_next_url("/\t/other.example.org/dev/x") == "/dev/"
        assert _safe_dev_next_url("/dev/x?a=1") == "/dev/x?a=1"


def test_manifest_helper_falls_back_on_control_character(main):
    from backend.dev.console import _safe_manifest_next_url

    assert _safe_manifest_next_url("/\t/other.example.org/dev/manifest", default="/d") == "/d"
    assert _safe_manifest_next_url("/dev/manifest/x", default="/d") == "/dev/manifest/x"


@pytest.mark.parametrize("ch", ["%09", "%0a", "%0d"])
def test_dev_login_redirect_stays_on_site(main, ch):
    from backend.db.admin_users_db import save_dev_admin_user

    save_dev_admin_user("op1", "op1@example.com", OP_PASSWORD)
    c = main.app.test_client()
    r = _post(c, f"/dev/login?next=/{ch}/other.example.org/dev/x", {"login": "op1", "password": OP_PASSWORD})
    assert r.status_code in (302, 303)
    loc = r.headers["Location"]
    assert "other.example.org" not in loc
    assert not loc.startswith("//")


def test_dev_login_keeps_a_local_next(main):
    from backend.db.admin_users_db import save_dev_admin_user

    save_dev_admin_user("op1", "op1@example.com", OP_PASSWORD)
    c = main.app.test_client()
    r = _post(c, "/dev/login?next=/dev/dealers", {"login": "op1", "password": OP_PASSWORD})
    assert r.status_code in (302, 303)
    assert r.headers["Location"].endswith("/dev/dealers")


@pytest.fixture
def console(app_factory, monkeypatch):
    monkeypatch.setenv("DEV_CONSOLE", "1")
    monkeypatch.setenv("DEV_CONSOLE_SECRET", "console-secret-xyz")
    return app_factory()


def test_manifest_login_redirect_stays_on_site(console):
    c = console.app.test_client()
    r = _post(c, "/dev/manifest/login?next=/%09/other.example.org/dev/manifest", {"secret": "console-secret-xyz"})
    assert r.status_code in (302, 303)
    loc = r.headers["Location"]
    assert "other.example.org" not in loc
    assert not loc.startswith("//")


def test_request_next_path_keeps_paths_with_spaces_usable():
    from backend.utils.redirect_target import request_next_path, safe_local_redirect_path

    built = request_next_path("/dev/a b", b"x=1%202")
    assert built == "/dev/a%20b?x=1%202"
    assert safe_local_redirect_path(built, prefix="/dev") == built
    assert request_next_path("/dev/plain") == "/dev/plain"
