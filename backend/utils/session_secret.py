"""Production policy for the Flask session secret (``SECRET_KEY`` / ``FLASK_SECRET_KEY``).

The session cookie is signed with it, so a guessable key lets anyone mint a session. Production
boot (``backend.main``) refuses only what is certainly wrong:

- an empty key (SEC-001);
- a key shorter than 16 characters;
- the value shipped in ``.env.example`` (or that value with a suffix), and a key that is nothing
  but a placeholder word (``changeme``, ``secret-key``, ...).

It does not refuse a longer key just because it starts like a placeholder, or because it is shorter
than the 32 characters the SQLCipher keys use: a refused boot is a failed deploy, and those keys
are weak rather than known. They boot with a logged warning instead (``secret_key_advice``).

Development and tests keep their behaviour: an empty key there gets a random per-process key.
The error never echoes the key.
"""

from __future__ import annotations

MIN_SECRET_KEY_LEN = 16
RECOMMENDED_SECRET_KEY_LEN = 32

# The SECRET_KEY / FLASK_SECRET_KEY value in .env.example (backend/tests/test_session_secret.py
# keeps the two in step).
ENV_EXAMPLE_SECRET_KEY = "local-dev-secret-change-me-not-for-production"

# Prefixes of local-development placeholders: the .env.example family and the usual stand-ins.
# A key that IS one of these words is refused; a longer key that merely starts with one is warned about.
PLACEHOLDER_PREFIXES = (
    "local-dev",
    "dev-secret",
    "change-me",
    "changeme",
    "replace-me",
    "your-secret",
    "secret-key",
    "insecure",
)

GENERATE_HINT = "Use a long random secret, e.g. python -c 'import secrets; print(secrets.token_hex(32))'."


def secret_key_problem(key: str) -> str | None:
    """Why ``key`` must not sign production sessions, or ``None`` when it is acceptable."""
    key = (key or "").strip()
    if not key:
        return "SECRET_KEY or FLASK_SECRET_KEY must be set when FLASK_ENV=production (SEC-001)."
    if key == ENV_EXAMPLE_SECRET_KEY:
        return "SECRET_KEY is the placeholder value from .env.example; production needs its own secret."
    lowered = key.lower()
    if lowered.startswith(ENV_EXAMPLE_SECRET_KEY.lower()):
        return "SECRET_KEY is the placeholder value from .env.example; production needs its own secret."
    if lowered in PLACEHOLDER_PREFIXES:
        return "SECRET_KEY is a local-development placeholder; production needs a random secret."
    if len(key) < MIN_SECRET_KEY_LEN:
        return f"SECRET_KEY must be at least {MIN_SECRET_KEY_LEN} characters in production (it has {len(key)})."
    return None


def secret_key_advice(key: str) -> str | None:
    """A warning for a key that is allowed but weak (placeholder-like or shorter than recommended), else ``None``."""
    key = (key or "").strip()
    if key.lower().startswith(PLACEHOLDER_PREFIXES):
        return f"SECRET_KEY starts like a local-development placeholder; replace it with a random secret. {GENERATE_HINT}"
    if MIN_SECRET_KEY_LEN <= len(key) < RECOMMENDED_SECRET_KEY_LEN:
        return f"SECRET_KEY has {len(key)} characters; {RECOMMENDED_SECRET_KEY_LEN} or more is recommended. {GENERATE_HINT}"
    return None


def assert_production_secret_key(key: str) -> None:
    """Raise ``RuntimeError`` when ``key`` is not fit to sign production sessions."""
    problem = secret_key_problem(key)
    if problem:
        raise RuntimeError(f"{problem} {GENERATE_HINT}")
    advice = secret_key_advice(key)
    if advice:
        import logging

        logging.getLogger(__name__).warning(advice)
