"""Mask credentials that ride in a URL query string before text is logged.

``requests`` puts the full request URL, query string included, into the text of connection and
HTTP errors. A third-party API key sent as ``?api_key=...`` or ``?key=...`` therefore ends up in
any log line that prints the exception. Run such text through :func:`redact_url_secrets` first.
"""

from __future__ import annotations

import re

_SECRET_QUERY_PARAM = re.compile(
    r"(?i)(?<![A-Za-z0-9_])((?:api[_-]?key|key|token|access[_-]?token|secret)=)[^&\s)'\"]+"
)


def redact_url_secrets(text: object) -> str:
    """``str(text)`` with the value of any key/token query parameter replaced by ``REDACTED``."""
    return _SECRET_QUERY_PARAM.sub(r"\1REDACTED", str(text))
