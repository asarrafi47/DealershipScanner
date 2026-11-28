"""Production boot refuses a weak Flask session secret (backend/utils/session_secret.py).

An empty key was already refused (SEC-001). A short key, the .env.example placeholder or a
local-dev placeholder prefix would sign production sessions with something guessable, so boot
refuses those too. Development keeps working with any key (or none).
"""

from __future__ import annotations

import re
import secrets
from pathlib import Path

import pytest

from backend.utils import session_secret
from backend.utils.session_secret import (
    ENV_EXAMPLE_SECRET_KEY,
    MIN_SECRET_KEY_LEN,
    assert_production_secret_key,
    secret_key_problem,
)

ROOT = Path(__file__).resolve().parents[2]


def _env_example_values() -> dict[str, str]:
    out = {}
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        m = re.fullmatch(r"(SECRET_KEY|FLASK_SECRET_KEY)=(.*)", line.strip())
        if m:
            out[m.group(1)] = m.group(2).strip()
    return out


def test_env_example_value_is_the_one_the_policy_knows():
    values = _env_example_values()
    assert values, ".env.example lost its SECRET_KEY line"
    assert set(values.values()) == {ENV_EXAMPLE_SECRET_KEY}, values


@pytest.mark.parametrize(
    "key",
    [
        "",
        "   ",
        ENV_EXAMPLE_SECRET_KEY,
        "local-dev-" + "x" * 40,
        "change-me-" + "y" * 40,
        "x" * (MIN_SECRET_KEY_LEN - 1),
        "test-secret",
    ],
)
def test_weak_keys_are_refused(key):
    assert secret_key_problem(key)
    with pytest.raises(RuntimeError) as exc:
        assert_production_secret_key(key)
    if key.strip():
        assert key.strip() not in str(exc.value), "the error must not echo the key"


@pytest.mark.parametrize("key", [secrets.token_hex(32), secrets.token_urlsafe(48), "k" * MIN_SECRET_KEY_LEN])
def test_strong_keys_pass(key):
    assert secret_key_problem(key) is None
    assert_production_secret_key(key)


def test_floor_matches_the_sqlcipher_key_floor():
    from backend.utils import credential_db_encryption

    assert session_secret.MIN_SECRET_KEY_LEN == credential_db_encryption._MIN_KEY_LEN == 32


@pytest.mark.parametrize("key", [ENV_EXAMPLE_SECRET_KEY, "short-key"])
def test_production_boot_refuses_a_weak_key(app_factory, key):
    with pytest.raises(RuntimeError, match="SECRET_KEY"):
        app_factory(production=True, SECRET_KEY=key, FLASK_SECRET_KEY=None)


def test_production_boot_refuses_a_weak_legacy_flask_secret_key(app_factory):
    with pytest.raises(RuntimeError, match="SECRET_KEY"):
        app_factory(production=True, SECRET_KEY=None, FLASK_SECRET_KEY=ENV_EXAMPLE_SECRET_KEY)


def test_production_boot_accepts_a_random_64_char_key(app_factory):
    key = secrets.token_hex(32)
    main = app_factory(production=True, SECRET_KEY=key, FLASK_SECRET_KEY=None)
    assert main.app.secret_key == key


@pytest.mark.parametrize("key", [ENV_EXAMPLE_SECRET_KEY, "short", None])
def test_development_is_unaffected(app_factory, key):
    main = app_factory(SECRET_KEY=key, FLASK_SECRET_KEY=None)
    assert main.app.secret_key
    if key:
        assert main.app.secret_key == key
