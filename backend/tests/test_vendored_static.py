"""Vendored front-end libraries match their manifest (frontend/static/vendor/VENDORED.json).

Every file under frontend/static/vendor/ is a third-party copy: it must be listed in the manifest
with the sha256 of the copy, and a library whose files carry a version header must carry the
manifest's version, so an update that swaps the files but not the record (or the reverse) fails
here. Static checks only; nothing is fetched.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
VENDOR = ROOT / "frontend" / "static" / "vendor"
MANIFEST = VENDOR / "VENDORED.json"
COMPRESSED = (".gz", ".br")

# Header line each library writes at the top of its built js/css, with the version captured.
HEADER = {
    "pannellum": re.compile(r"Pannellum (\d+\.\d+\.\d+), https://github\.com/mpetroff/pannellum"),
    "leaflet": re.compile(r"Leaflet (\d+\.\d+\.\d+), a JS library"),
}

# Lowest version allowed per library: pannellum below 2.5.7 has the hot-spot attribute XSS
# (GHSA-8423-w5wx-h2r6).
MINIMUM = {"pannellum": (2, 5, 7)}


def _manifest() -> dict:
    return json.loads(MANIFEST.read_text(encoding="utf-8"))["libraries"]


def _version(v: str) -> tuple[int, ...]:
    return tuple(int(x) for x in v.split("."))


def test_every_vendored_file_is_in_the_manifest():
    listed = {rel for lib in _manifest().values() for rel in lib["files"]}
    on_disk = {
        p.relative_to(VENDOR).as_posix()
        for p in VENDOR.rglob("*")
        if p.is_file() and p != MANIFEST and not p.name.endswith(COMPRESSED)
    }
    assert on_disk == listed, {"unlisted": sorted(on_disk - listed), "missing": sorted(listed - on_disk)}


@pytest.mark.parametrize("name", sorted(_manifest()))
def test_file_hashes_match_the_manifest(name):
    for rel, meta in _manifest()[name]["files"].items():
        digest = hashlib.sha256((VENDOR / rel).read_bytes()).hexdigest()
        assert digest == meta["sha256"], f"{rel}: sha256 {digest} is not the manifest's {meta['sha256']}"


@pytest.mark.parametrize("name", sorted(_manifest()))
def test_header_version_matches_the_manifest(name):
    lib = _manifest()[name]
    pattern = HEADER[name]
    seen = []
    for rel in lib["files"]:
        if rel.endswith((".js", ".css")):
            m = pattern.search((VENDOR / rel).read_text(encoding="utf-8")[:400])
            if m:
                seen.append((rel, m.group(1)))
    assert seen, f"{name}: no file carries a version header"
    assert all(v == lib["version"] for _rel, v in seen), (lib["version"], seen)


@pytest.mark.parametrize("name", sorted(_manifest()))
def test_source_is_a_pinned_npm_tarball(name):
    lib = _manifest()[name]
    assert lib["tarball"] == f"https://registry.npmjs.org/{name}/-/{name}-{lib['version']}.tgz"
    assert re.fullmatch(r"sha512-[A-Za-z0-9+/]{86}==", lib["integrity"]), lib["integrity"]


@pytest.mark.parametrize("name,minimum", sorted(MINIMUM.items()))
def test_minimum_versions(name, minimum):
    assert _version(_manifest()[name]["version"]) >= minimum


def test_car_page_loads_the_vendored_pannellum_with_the_cache_buster():
    body = (ROOT / "frontend" / "templates" / "car.html").read_text(encoding="utf-8")
    for asset in ("vendor/pannellum/pannellum.css", "vendor/pannellum/pannellum.js"):
        assert f"filename='{asset}') }}}}?v={{{{ static_cache_ver }}}}" in body, asset
