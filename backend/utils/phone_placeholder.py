"""The reserved address a phone account is stored under (it has no email of its own).

A leaf module with no imports, so the users database layer, the registration check and
``backend/auth/phone/accounts.py`` can all use it without a cycle. ``.invalid`` is reserved by
RFC 2606 and can never receive mail, so no real person owns an address on it.
"""

from __future__ import annotations

import re
from typing import Any

PLACEHOLDER_DOMAIN = "phone.invalid"
_PLACEHOLDER_SUFFIX = "@" + PLACEHOLDER_DOMAIN


def is_placeholder_email(email: Any) -> bool:
    """True for the address ``AuthPhoneService`` stores for an account that has no email.

    A suffix test, so the shape the service builds today and any later shape on the same reserved
    domain are both covered.
    """
    return isinstance(email, str) and email.strip().lower().endswith(_PLACEHOLDER_SUFFIX)


# ``user-<identity id>-<4 hex>``: the username ``AuthPhoneService`` gives a phone account (``placeholder_for``).
_GENERATED_USERNAME = re.compile(r"^user-\d+-[0-9a-f]{4}$")


def is_generated_username(name: Any) -> bool:
    """True for the username made for a phone account. It is a handle, not a name: pages must not
    greet a person with it ("Welcome back, user-12-a1b2")."""
    return isinstance(name, str) and bool(_GENERATED_USERNAME.match(name.strip()))
