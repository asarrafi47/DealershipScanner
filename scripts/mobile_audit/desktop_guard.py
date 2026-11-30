#!/usr/bin/env python3
"""Prove by construction that the mobile stylesheets cannot touch a desktop screen.

The mobile partials (frontend/static/css/*mobile*.css) may hold nothing but ``@media`` blocks whose every
query has ``max-width`` of at most 1023px. A browser 1024px or wider therefore never applies a single rule
from them. This is the cheap half of the proof; the other half is the pixel comparison of desktop
screenshots before and after (``audit.py compare``, docs/MOBILE_BROWSER.md).

    python scripts/mobile_audit/desktop_guard.py                 # lint every mobile partial
    python scripts/mobile_audit/desktop_guard.py --base origin/dev   # also list what else changed vs a base

Exit status 1 when a mobile partial would reach a desktop width, or (with --base) when an existing
stylesheet changed.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CSS_DIR = ROOT / "frontend" / "static" / "css"
DESKTOP_FROM_PX = 1024  # widths at or above this are "desktop": nothing mobile may apply there
MAX_WIDTH_RE = re.compile(r"max-width\s*:\s*(\d+(?:\.\d+)?)\s*px", re.I)


def mobile_partials() -> list[Path]:
    return sorted(p for p in CSS_DIR.glob("*mobile*.css"))


def _strip_comments(css: str) -> str:
    return re.sub(r"/\*.*?\*/", "", css, flags=re.S)


def top_level_blocks(css: str) -> list[tuple[str, str]]:
    """(prelude, body) for every top-level construct; a statement without a body (``@import x;``) has body ''."""
    css = _strip_comments(css)
    out: list[tuple[str, str]] = []
    i, n = 0, len(css)
    prelude_start = 0
    depth = 0
    body_start = 0
    prelude = ""
    quote = ""
    while i < n:
        ch = css[i]
        if quote:
            if ch == "\\":
                i += 1
            elif ch == quote:
                quote = ""
        elif ch in "\"'":
            quote = ch
        elif ch == "{":
            if depth == 0:
                prelude = css[prelude_start:i].strip()
                body_start = i + 1
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                out.append((prelude, css[body_start:i]))
                prelude_start = i + 1
            elif depth < 0:
                raise ValueError("unbalanced }")
        elif ch == ";" and depth == 0:
            stmt = css[prelude_start:i].strip()
            if stmt:
                out.append((stmt, ""))
            prelude_start = i + 1
        i += 1
    if depth != 0:
        raise ValueError("unbalanced {")
    tail = css[prelude_start:].strip()
    if tail:
        out.append((tail, ""))
    return out


def media_is_mobile_only(prelude: str) -> bool:
    """True when every comma-separated query of an @media prelude is capped by max-width < DESKTOP_FROM_PX."""
    if not re.match(r"@media\b", prelude, re.I):
        return False
    queries = [q for q in prelude[len("@media"):].split(",") if q.strip()]
    if not queries:
        return False
    for q in queries:
        caps = [float(m) for m in MAX_WIDTH_RE.findall(q)]
        if not caps or min(caps) >= DESKTOP_FROM_PX:
            return False
        if re.search(r"\bnot\b", q, re.I):  # "not (max-width: 700px)" reaches everything else
            return False
    return True


def lint(path: Path) -> list[str]:
    problems = []
    try:
        blocks = top_level_blocks(path.read_text(encoding="utf-8"))
    except ValueError as exc:
        return [f"{path.name}: {exc}"]
    for prelude, body in blocks:
        if not media_is_mobile_only(prelude):
            problems.append(f"{path.name}: top-level `{prelude[:80]}` is not an @media block capped at max-width <= {DESKTOP_FROM_PX - 1}px")
        elif not body.strip():
            problems.append(f"{path.name}: empty `{prelude[:80]}`")
    return problems


def changed_files(base: str) -> list[str]:
    out = subprocess.run(["git", "diff", "--name-status", f"{base}...HEAD"], cwd=ROOT, capture_output=True, text=True, check=True).stdout
    return [ln for ln in out.splitlines() if ln.strip()]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", help="git ref to compare against (lists changed stylesheets, scripts and templates)")
    args = ap.parse_args(argv)
    bad: list[str] = []
    parts = mobile_partials()
    for p in parts:
        bad += lint(p)
    print(f"mobile partials checked: {', '.join(p.name for p in parts) or 'none'}")
    if args.base:
        names = changed_files(args.base)
        existing_css = [ln for ln in names if "frontend/static/css/" in ln and ln[0] != "A" and "mobile" not in ln]
        other = [ln for ln in names if ("frontend/templates/" in ln or ln.split("\t")[-1].startswith("frontend/static/") and ln.endswith(".js")) ]
        print("changed templates / scripts (each needs a reason in the PR):")
        for ln in other:
            print("  ", ln)
        for ln in existing_css:
            bad.append(f"existing stylesheet changed: {ln}")
    for b in bad:
        print("FAIL", b)
    print("desktop guard:", "FAIL" if bad else "ok")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
