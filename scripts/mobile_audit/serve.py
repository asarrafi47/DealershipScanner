#!/usr/bin/env python3
"""Run the site against the scratch database (docs/MOBILE_BROWSER.md).

Flask's own server with ``debug=True`` and no reloader: ``debug`` makes every render re-check the CSS
bundle against its partials, so an edited stylesheet shows on the next request without a restart.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

# AUDIT_APP_ROOT serves another checkout of the repo (prove_desktop.sh serves a pristine copy of the base branch).
ROOT = Path(os.environ.get("AUDIT_APP_ROOT") or Path(__file__).resolve().parents[2]).resolve()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
os.chdir(ROOT)


def main() -> int:
    port = int(os.environ.get("AUDIT_PORT", "8765"))
    os.environ.setdefault("FLASK_ENV", "development")
    os.environ.setdefault("ALLOW_UNENCRYPTED_USER_DB", "1")
    from backend.main import app

    app.run(host="127.0.0.1", port=port, debug=True, use_reloader=False, threaded=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
