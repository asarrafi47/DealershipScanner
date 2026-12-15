#!/usr/bin/env python3
"""Make a token for one AI app and the ``CONNECTOR_TOKENS`` entry that lets it in.

    python3 scripts/connector_token.py muse

Prints the token ONCE (give it to the app: Muse's credential prompt, Claude's "Request headers" as
``Authorization: Bearer <token>``) and the ``label:sha256hex`` entry. Set the variable on the web service
(several apps: join the entries with commas). Only the hash is kept server side; nothing is written to disk.
See docs/connector/DESIGN.md section 6.
"""

from __future__ import annotations

import re
import secrets
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend.connector.auth import hash_token  # noqa: E402

LABEL = re.compile(r"^[a-z0-9_-]{1,32}$")


def main(argv: list[str]) -> int:
    if len(argv) != 2 or not LABEL.match(argv[1]):
        print("usage: connector_token.py LABEL   (LABEL: 1 to 32 characters of a-z, 0-9, _ or -)", file=sys.stderr)
        return 2
    token = secrets.token_urlsafe(32)
    print(f"Token (shown once, give it to the app): {token}")
    print(f"CONNECTOR_TOKENS entry (set on the web service): {argv[1]}:{hash_token(token)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
