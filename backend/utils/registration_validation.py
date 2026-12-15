"""Shared username/email/password checks for app and dev registration forms."""

from __future__ import annotations

from backend.utils.phone_placeholder import is_placeholder_email

MAX_USERNAME_LEN = 128
MAX_EMAIL_LEN = 254
MAX_PASSWORD_LEN = 128


def normalize_registration_email(email: str) -> str:
    return (email or "").strip().lower()


def normalize_registration_username(username: str) -> str:
    return (username or "").strip()


def username_format_error(username: str) -> str | None:
    """Reject a new username that contains '@' (P3.1).

    Login and password reset match username OR email, so an email-shaped username
    can collide with another account's email. Kept out of
    ``registration_form_error`` because the password-change and password-reset
    paths call that with the account's existing username, and legacy usernames
    that contain '@' must still be able to change their password.
    """
    if "@" in normalize_registration_username(username):
        return "Username cannot contain @. Use the email field for your email address."
    return None


# Characters that make an address a recipient list or a display-name form ("a@b.co, c@d.co",
# "Name <a@b.co>"). None of them belongs in the one plain address an account stores.
_EMAIL_LIST_CHARS = frozenset(',;<>()[]"\\')


def email_format_error(email: str) -> str | None:
    """Reject text that is not exactly one plain address (a list, a display-name form, spaces).

    One '@', a non-empty local part, a dotted domain, no whitespace or control characters and none
    of ``, ; < > ( ) [ ] " \\``. Run on an address that is being newly set; an address an account
    already holds is not re-checked (``registration_form_error(..., strict_email=False)``).
    """
    e = normalize_registration_email(email)
    local, at, domain = e.partition("@")
    if (
        not at
        or not local
        or "@" in domain
        or "." not in domain
        or domain.startswith(".")
        or domain.endswith(".")
        or ".." in domain
        or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 or ch in _EMAIL_LIST_CHARS for ch in e)
    ):
        return "Enter a valid email address."
    return None


def registration_form_error(
    username: str,
    email: str,
    password: str,
    *,
    min_password_len: int,
    strict_email: bool = True,
) -> str | None:
    """First problem with a username, email and password, or None.

    ``strict_email=False`` is for the password-change and password-reset paths, which pass the
    account's STORED address only to reach the password checks: a legacy address is not refused
    there.
    """
    u = normalize_registration_username(username)
    e = normalize_registration_email(email)
    p = password or ""
    if len(u) < 2:
        return "Username must be at least 2 characters."
    if len(u) > MAX_USERNAME_LEN:
        return f"Username must be at most {MAX_USERNAME_LEN} characters."
    if len(e) < 3 or "@" not in e or is_placeholder_email(e):
        return "Enter a valid email address."  # the .invalid domain is reserved for phone accounts
    if len(e) > MAX_EMAIL_LEN:
        return f"Email must be at most {MAX_EMAIL_LEN} characters."
    if strict_email and (fmt_err := email_format_error(e)):
        return fmt_err
    if len(p) < min_password_len:
        return f"Password must be at least {min_password_len} characters."
    if len(p) > MAX_PASSWORD_LEN:
        return f"Password must be at most {MAX_PASSWORD_LEN} characters."
    return None
