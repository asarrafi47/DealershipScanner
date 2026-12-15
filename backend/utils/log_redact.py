"""Mask credentials that ride in a URL query string before text is logged.

``requests`` puts the full request URL, query string included, into the text of connection and
HTTP errors. A third-party API key sent as ``?api_key=...`` or ``?key=...`` therefore ends up in
any log line that prints the exception. Run such text through :func:`redact_url_secrets` first.
"""

from __future__ import annotations

import re

# A parameter whose name ENDS in a secret word is masked, with any prefix ("client_secret",
# "api_token", "private_key", "x-api-key"); "monkey=" and "token_type=" are not.
_SECRET_QUERY_PARAM = re.compile(
    r"(?i)(?<![A-Za-z0-9_-])((?:[A-Za-z0-9]+[_-])*"
    r"(?:api[_-]?key|key|token|secret|password|passwd|signature|sig)=)[^&\s)'\"]+"
)


def redact_url_secrets(text: object) -> str:
    """``str(text)`` with the value of any key/token query parameter replaced by ``REDACTED``."""
    return _SECRET_QUERY_PARAM.sub(r"\1REDACTED", str(text))
