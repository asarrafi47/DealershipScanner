"""Templates and the routes they point at stay wired together (deep bug audit, 2026-12-14).

A Jinja syntax error, an unknown filter or a ``url_for`` to an endpoint that no longer exists is
invisible until the page is rendered, and most pages render only for a signed-in role or one rare
state. This module catches those at test time, without rendering anything:

- every template under ``frontend/templates`` compiles in the app's own Jinja environment (so a
  filter or test the app does not register fails here, not in production);
- every literal ``url_for("endpoint")`` in a template or in ``backend/`` names an endpoint that is
  registered on the app (blueprint-relative ``.name`` references are resolved by suffix);
- every literal ``url_for("static", filename="...")`` in a template points at a file that exists in
  ``frontend/static`` (a missing asset is a silent 404 the page survives, so nothing else notices).

Only string literals are checked; computed endpoints and filenames are out of reach of a static
check and are skipped on purpose.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATES = REPO_ROOT / "frontend" / "templates"
STATIC = REPO_ROOT / "frontend" / "static"
BACKEND = REPO_ROOT / "backend"

_URL_FOR = re.compile(r"""url_for\(\s*(?P<q>['"])(?P<endpoint>[^'"{}]+)(?P=q)(?P<rest>[^)]*)\)""")
_STATIC_FILENAME = re.compile(r"""filename\s*=\s*(?P<q>['"])(?P<name>[^'"{}]+)(?P=q)""")


def _template_files() -> list[Path]:
    return sorted(p for p in TEMPLATES.rglob("*") if p.is_file() and not p.name.startswith("."))


def _python_files() -> list[Path]:
    return sorted(p for p in BACKEND.rglob("*.py") if "tests" not in p.relative_to(BACKEND).parts)


def _resolves(endpoint: str, registered: set[str]) -> bool:
    if endpoint in registered:
        return True
    # Blueprint-relative reference (``.name``) resolves inside the requesting blueprint.
    return endpoint.startswith(".") and any(e.endswith(endpoint) for e in registered)


def test_templates_directory_is_not_empty():
    assert _template_files(), "no templates found: the path in this test is stale"


def test_every_template_compiles(app_factory):
    flask_app = app_factory().app
    failures = []
    for path in _template_files():
        name = path.relative_to(TEMPLATES).as_posix()
        try:
            flask_app.jinja_env.get_template(name)
        except Exception as exc:  # noqa: BLE001 - any compile error is the finding
            failures.append(f"{name}: {type(exc).__name__}: {exc}")
    assert not failures, "templates that do not compile:\n" + "\n".join(failures)


def test_literal_url_for_endpoints_exist(app_factory):
    flask_app = app_factory().app
    registered = {rule.endpoint for rule in flask_app.url_map.iter_rules()}
    missing = []
    for path in [*_template_files(), *_python_files()]:
        text = path.read_text(encoding="utf-8", errors="replace")
        for m in _URL_FOR.finditer(text):
            endpoint = m.group("endpoint")
            if not _resolves(endpoint, registered):
                line = text.count("\n", 0, m.start()) + 1
                missing.append(f"{path.relative_to(REPO_ROOT).as_posix()}:{line}: url_for({endpoint!r})")
    assert not missing, "url_for to an endpoint no route registers:\n" + "\n".join(missing)


def test_literal_static_files_exist():
    missing = []
    for path in _template_files():
        text = path.read_text(encoding="utf-8", errors="replace")
        for m in _URL_FOR.finditer(text):
            if m.group("endpoint") != "static":
                continue
            fm = _STATIC_FILENAME.search(m.group("rest"))
            if not fm:
                continue
            name = fm.group("name").split("?", 1)[0]
            # a trailing slash names a directory the page builds file names under (leaflet's images/)
            target = STATIC / name
            if not (target.is_dir() if name.endswith("/") else target.is_file()):
                line = text.count("\n", 0, m.start()) + 1
                missing.append(f"{path.relative_to(REPO_ROOT).as_posix()}:{line}: static file {name!r}")
    assert not missing, "templates reference static files that do not exist:\n" + "\n".join(missing)
