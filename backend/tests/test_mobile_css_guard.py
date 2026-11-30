"""The mobile-browser stylesheets must never reach a desktop screen (docs/MOBILE_BROWSER.md).

Owner rule, 2026-11-30: the phone-browser layout was reworked and the macOS / PC look must not change.
The rule is enforced structurally: every ``frontend/static/css/*mobile*.css`` holds only ``@media`` blocks
capped at ``max-width: 1023px``, so a browser 1024px or wider applies none of it. The pixel comparison of
desktop screenshots (scripts/mobile_audit/audit.py compare) is the other half of the proof.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest

from backend.web.css_bundle import CSS_BUNDLE_PARTS

ROOT = Path(__file__).resolve().parents[2]
CSS = ROOT / "frontend" / "static" / "css"
TEMPLATES = ROOT / "frontend" / "templates"


def _guard():
    spec = importlib.util.spec_from_file_location("desktop_guard", ROOT / "scripts" / "mobile_audit" / "desktop_guard.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


G = _guard()


@pytest.mark.parametrize(
    "prelude, ok",
    [
        ("@media (max-width: 767px)", True),
        ("@media screen and (max-width: 480px)", True),
        ("@media (min-width: 768px) and (max-width: 1023px)", True),
        ("@media (max-width: 1023.98px)", True),
        ("@media (max-width: 1024px)", False),
        ("@media (max-width: 1200px)", False),
        ("@media (min-width: 768px)", False),
        ("@media print", False),
        ("@media (max-width: 700px), (min-width: 900px)", False),
        ("@media not (max-width: 700px)", False),
        ("@media (hover: none)", False),
        (".app-nav", False),
        ("@supports (display: grid)", False),
    ],
)
def test_media_query_truth_table(prelude, ok):
    assert G.media_is_mobile_only(prelude) is ok


def test_parser_ignores_braces_in_strings_and_comments():
    blocks = G.top_level_blocks('/* } */ @media (max-width:700px){ .a::after{content:"}"} .b{x:y} } .x{y:z}')
    assert [b[0] for b in blocks] == ["@media (max-width:700px)", ".x"]
    assert "content" in blocks[0][1]


def test_lint_flags_a_bare_rule_and_a_wide_query(tmp_path):
    bad = tmp_path / "x-mobile.css"
    bad.write_text("@media (max-width: 700px){.a{color:red}}\n.b{color:blue}\n@media (max-width: 1200px){.c{color:red}}\n")
    problems = G.lint(bad)
    assert len(problems) == 2
    assert any("`.b`" in p for p in problems) and any("1200px" in p for p in problems)


@pytest.mark.parametrize("path", G.mobile_partials(), ids=lambda p: p.name)
def test_every_mobile_partial_is_phone_and_tablet_only(path):
    assert G.lint(path) == []


def test_mobile_partials_are_loaded_by_something():
    """A mobile partial that nothing links is dead weight; one that is linked from a page template must
    carry a media attribute, so a desktop browser does not even block on it."""
    linked_in_templates = {}
    for tpl in TEMPLATES.rglob("*.html"):
        text = tpl.read_text(encoding="utf-8")
        for m in re.finditer(r"<link\b[^>]*>", text):
            tag = m.group(0)
            for part in G.mobile_partials():
                if part.name in tag:
                    linked_in_templates.setdefault(part.name, []).append((tpl.name, tag))
    for part in G.mobile_partials():
        rel = f"css/{part.name}"
        in_bundle = rel in CSS_BUNDLE_PARTS
        links = linked_in_templates.get(part.name, [])
        assert in_bundle or links, f"{part.name} is neither in CSS_BUNDLE_PARTS nor linked by a template"
        for tpl, tag in links:
            assert re.search(r'media="\(max-width:\s*\d+px\)"', tag), f"{tpl}: link to {part.name} needs a max-width media attribute"


def test_mobile_partials_in_the_bundle_come_after_the_historical_order():
    last_historical = CSS_BUNDLE_PARTS.index("css/17-instant-nav.css")
    for part in G.mobile_partials():
        rel = f"css/{part.name}"
        if rel in CSS_BUNDLE_PARTS:
            assert CSS_BUNDLE_PARTS.index(rel) > last_historical, f"{rel} must be appended after 17-instant-nav.css"


def test_audit_manifest_has_unique_ids():
    spec = importlib.util.spec_from_file_location("pages", ROOT / "scripts" / "mobile_audit" / "pages.py")
    pages = importlib.util.module_from_spec(spec)
    import sys

    sys.modules.setdefault("pages", pages)  # dataclasses resolve their module by name
    spec.loader.exec_module(pages)
    fx = {"car_id": 1, "car_id_long_title": 2, "car_id_no_photo": 3, "car_id_no_price": 4, "car_id_ev": 5,
          "compare_ids": [1, 2, 3], "dealer_key": "1", "dealer_key_long": "2", "zip": "92618"}
    ids = [p.id for p in pages.build(fx)]
    assert len(ids) == len(set(ids)) and len(ids) > 40
