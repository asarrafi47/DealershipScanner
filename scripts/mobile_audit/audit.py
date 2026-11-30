#!/usr/bin/env python3
"""Screenshot every page at phone and desktop widths and flag what is wrong on a phone.

    python scripts/mobile_audit/audit.py run   --fixture FIXTURE.json --out OUT [--widths phone|desktop|all|375,390]
    python scripts/mobile_audit/audit.py compare OUT_BEFORE OUT_AFTER        # desktop must be pixel-identical
    python scripts/mobile_audit/audit.py list  --fixture FIXTURE.json
    python scripts/mobile_audit/audit.py check-routes --fixture FIXTURE.json  # routes missing from the manifest

Per page and width it writes a PNG (full page) and records, from the live DOM:
  overflow     the page scrolls sideways (scrollWidth > viewport), and the elements that cause it
  tap          interactive elements smaller than 44x44 CSS px (Apple HIG); under 24 is a failure
  text         visible text under 12px, and form controls under 16px (iOS Safari zooms in on focus)
  covered      text at the top of the page that a fixed/sticky element sits on top of
  clipped      text cut off by overflow:hidden without an ellipsis
  viewport     missing <meta name=viewport>, console errors, failed requests
Run the stack first (scripts/mobile_audit/stack.sh up). See docs/MOBILE_BROWSER.md.

Needs the venv's Playwright and a Chromium: it uses /opt/pw-browsers/chromium when that exists, else
Playwright's own download. It never fetches a dealer site: every non-local request is answered here.
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import io
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import pages as pagesmod  # noqa: E402

CHROMIUM = "/opt/pw-browsers/chromium"

# label -> (css width, css height, is_mobile). Heights are the iPhone and iPad portrait viewports.
WIDTHS: dict[str, tuple[int, int, bool]] = {
    "m320": (320, 568, True),   # smallest phones, and a zoomed-in layout; not in the default sets
    "m375": (375, 667, True),   # iPhone SE / mini class
    "m390": (390, 844, True),   # iPhone 12-15
    "m430": (430, 932, True),   # iPhone Pro Max
    "t768": (768, 1024, True),  # small tablet, portrait
    "d1280": (1280, 800, False),
    "d1440": (1440, 900, False),
    "d1920": (1920, 1080, False),
}
GROUPS = {
    "phone": ["m375", "m390", "m430"],
    "tablet": ["t768"],
    "mobile": ["m375", "m390", "m430", "t768"],
    "desktop": ["d1280", "d1440", "d1920"],
    "all": list(WIDTHS),
}
IOS_UA = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 "
          "(KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1")
DESKTOP_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36")

# Injected after load so a screenshot does not depend on when it was taken.
FREEZE_CSS = (
    "*,*::before,*::after{animation-duration:0s!important;animation-delay:0s!important;"
    "transition-duration:0s!important;transition-delay:0s!important;caret-color:transparent!important;"
    "scroll-behavior:auto!important}"
)

METRICS_JS = r"""
() => {
  const vw = document.documentElement.clientWidth;
  const vh = window.innerHeight;
  const de = document.documentElement;
  const cssPath = (el) => {
    const parts = [];
    let n = el;
    for (let i = 0; n && n.nodeType === 1 && i < 4; i++, n = n.parentElement) {
      let s = n.tagName.toLowerCase();
      if (n.id) { s += '#' + n.id; parts.unshift(s); break; }
      const c = (typeof n.className === 'string' ? n.className : '').trim().split(/\s+/).filter(Boolean).slice(0, 2);
      if (c.length) s += '.' + c.join('.');
      parts.unshift(s);
    }
    return parts.join(' > ');
  };
  const isVisible = (el) => {
    const r = el.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) return false;
    const cs = getComputedStyle(el);
    return cs.visibility !== 'hidden' && cs.display !== 'none' && parseFloat(cs.opacity) > 0.02;
  };
  const rectOf = (el) => { const r = el.getBoundingClientRect(); return {x: Math.round(r.left), y: Math.round(r.top + window.scrollY), w: Math.round(r.width), h: Math.round(r.height)}; };
  let uid = 0;
  const mark = (el, kind) => { el.setAttribute('data-audit-' + kind, '1'); };
  const out = {vw, vh, scrollW: de.scrollWidth, scrollH: de.scrollHeight, bodyScrollW: document.body ? document.body.scrollWidth : 0};
  const vp = document.querySelector('meta[name=viewport]');
  out.viewportMeta = vp ? vp.getAttribute('content') : null;

  // ---- horizontal overflow: elements whose box leaves the viewport while their parent does not
  const clippedByAncestor = (el) => {
    for (let a = el.parentElement; a && a !== document.body && a !== de; a = a.parentElement) {
      const cs = getComputedStyle(a);
      if (cs.overflowX !== 'visible') { const r = a.getBoundingClientRect(); if (r.right <= vw + 1 && r.left >= -1) return true; }
    }
    return false;
  };
  const underFixed = (el) => {
    for (let a = el; a && a !== document.body; a = a.parentElement) { if (getComputedStyle(a).position === 'fixed') return true; }
    return false;
  };
  // A very large page (the dev manifest lists every dealer) would take minutes in the loops below: look at the first 4000 elements.
  const everything = Array.from(document.body ? document.body.querySelectorAll('*') : []);
  out.elements = everything.length;
  out.truncated = everything.length > 4000;
  const all = everything.slice(0, 4000);
  const overflow = [];
  if (de.scrollWidth > vw + 1) {
    for (const el of all) {
      if (!isVisible(el) || underFixed(el)) continue;
      const r = el.getBoundingClientRect();
      if (r.right <= vw + 1 && r.left >= -1) continue;
      const p = el.parentElement;
      const pr = p ? p.getBoundingClientRect() : null;
      if (pr && p !== document.body && (pr.right > vw + 1 || pr.left < -1)) continue;
      if (clippedByAncestor(el)) continue;
      overflow.push({sel: cssPath(el), over: Math.round(Math.max(r.right - vw, -r.left)), rect: rectOf(el)});
      mark(el, 'overflow');
    }
    overflow.sort((a, b) => b.over - a.over);
  }
  out.overflow = overflow.slice(0, 12);
  out.overflowCount = overflow.length;

  // ---- tap targets
  const taps = [];
  const q = 'a[href],button,input:not([type=hidden]),select,textarea,summary,[role=button],[role=tab],[role=link],[role=menuitem],[onclick]';
  const seen = new Set();
  for (const el of Array.from(document.querySelectorAll(q)).slice(0, 1500)) {
    if (!isVisible(el) || underFixed(el) && false) continue;
    let target = el;
    if (el.tagName === 'INPUT' && (el.type === 'checkbox' || el.type === 'radio')) {
      const lab = el.closest('label') || (el.id && document.querySelector('label[for="' + CSS.escape(el.id) + '"]'));
      if (lab && isVisible(lab)) target = lab;
    }
    const r = target.getBoundingClientRect();
    if (r.bottom < 0 || r.right < 0 || r.left > vw + 2) continue;
    // an inline text link inside a sentence is exempt (WCAG 2.5.8 inline exception)
    if (el.tagName === 'A') {
      const cs = getComputedStyle(el);
      const par = el.parentElement;
      const parTxt = par ? (par.textContent || '').trim().length : 0;
      if (cs.display === 'inline' && par && parTxt > (el.textContent || '').trim().length + 12) continue;
    }
    const w = Math.round(r.width), h = Math.round(r.height);
    if (w >= 44 && h >= 44) continue;
    const key = cssPath(target) + w + 'x' + h;
    if (seen.has(key)) continue;
    seen.add(key);
    taps.push({sel: cssPath(target), w, h, text: (target.getAttribute('aria-label') || target.textContent || target.value || '').trim().slice(0, 40), severity: Math.min(w, h) < 24 ? 'fail' : 'warn', rect: rectOf(target)});
    mark(target, 'tap');
  }
  out.tapSmall = taps.filter(t => t.severity === 'fail').length;
  out.tapWarn = taps.filter(t => t.severity === 'warn').length;
  out.tap = taps.sort((a, b) => Math.min(a.w, a.h) - Math.min(b.w, b.h)).slice(0, 25);

  // ---- text size
  const small = {};
  const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  let tn, nodes = 0;
  while ((tn = walker.nextNode()) && nodes < 4000) {
    nodes++;
    const t = tn.nodeValue.trim();
    if (t.length < 2) continue;
    const el = tn.parentElement;
    if (!el || ['SCRIPT', 'STYLE', 'NOSCRIPT'].includes(el.tagName) || !isVisible(el)) continue;
    const fs = parseFloat(getComputedStyle(el).fontSize);
    if (fs >= 12) continue;
    const k = cssPath(el) + '|' + fs;
    if (!small[k]) { small[k] = {sel: cssPath(el), px: fs, n: 0, sample: t.slice(0, 40), rect: rectOf(el)}; mark(el, 'text'); }
    small[k].n++;
  }
  const smallList = Object.values(small).sort((a, b) => a.px - b.px);
  out.smallTextCount = smallList.length;
  out.smallText = smallList.slice(0, 20);
  const zoom = [];
  for (const el of document.querySelectorAll('input:not([type=hidden]):not([type=checkbox]):not([type=radio]):not([type=range]):not([type=submit]):not([type=button]),select,textarea')) {
    if (!isVisible(el)) continue;
    const fs = parseFloat(getComputedStyle(el).fontSize);
    if (fs < 16) zoom.push({sel: cssPath(el), px: fs, rect: rectOf(el)});
  }
  out.iosZoomInputs = zoom.slice(0, 15);
  out.iosZoomCount = zoom.length;

  // ---- text covered by a fixed/sticky element in the first screen
  const covered = [];
  window.scrollTo(0, 0);
  const leaves = all.filter(el => {
    if (!isVisible(el)) return false;
    let own = '';
    for (const c of el.childNodes) if (c.nodeType === 3) own += c.nodeValue;
    return own.trim().length > 1;
  });
  for (const el of leaves) {
    const r = el.getBoundingClientRect();
    if (r.bottom < 0 || r.top > vh || r.right < 0 || r.left > vw) continue;
    const cy = Math.min(Math.max(r.top + r.height / 2, 1), vh - 1);
    let top = null, hit = false;
    for (const px of [r.left + 3, r.left + r.width / 2, r.right - 3]) {
      const cx = Math.min(Math.max(px, 1), vw - 1);
      top = document.elementFromPoint(cx, cy);
      if (top && top !== el && !el.contains(top) && !top.contains(el)) { hit = true; break; }
    }
    if (!hit) continue;
    let fixed = null;
    for (let a = top; a && a !== document.body; a = a.parentElement) {
      const pos = getComputedStyle(a).position;
      if (pos === 'fixed' || pos === 'sticky') { fixed = a; break; }
    }
    if (!fixed || fixed.contains(el)) continue;
    covered.push({sel: cssPath(el), by: cssPath(fixed), text: (el.textContent || '').trim().slice(0, 50), rect: rectOf(el)});
    mark(el, 'covered');
    if (covered.length >= 10) break;
  }
  out.covered = covered;

  // ---- clipped text
  const clipped = [];
  for (const el of leaves) {
    const cs = getComputedStyle(el);
    if ((cs.overflowX === 'hidden' || cs.overflow === 'hidden') && el.scrollWidth > el.clientWidth + 2 && cs.textOverflow !== 'ellipsis' && el.clientWidth > 0) {
      clipped.push({sel: cssPath(el), text: (el.textContent || '').trim().slice(0, 50), sw: el.scrollWidth, cw: el.clientWidth, rect: rectOf(el)});
      mark(el, 'clipped');
      if (clipped.length >= 10) break;
    }
  }
  out.clipped = clipped;
  return out;
}
"""

ANNOTATE_CSS = (
    "[data-audit-overflow]{outline:3px solid #e11d48!important;outline-offset:-3px}"
    "[data-audit-tap]{outline:2px solid #f59e0b!important;outline-offset:-2px}"
    "[data-audit-text]{outline:2px dotted #c026d3!important}"
    "[data-audit-covered]{outline:3px solid #2563eb!important}"
    "[data-audit-clipped]{outline:3px dashed #059669!important}"
)


def _img_bytes(seed: int, w: int = 960, h: int = 600) -> bytes:
    from PIL import Image, ImageDraw

    r, g, b = 50 + seed * 37 % 120, 90 + seed * 53 % 110, 120 + seed * 29 % 100
    im = Image.new("RGB", (w, h), (r, g, b))
    d = ImageDraw.Draw(im)
    d.rectangle([0, int(h * 0.72), w, h], fill=(r // 2, g // 2, b // 2))
    d.rounded_rectangle([int(w * .12), int(h * .42), int(w * .88), int(h * .76)], 40, fill=(232, 232, 238))
    d.polygon([(int(w * .28), int(h * .42)), (int(w * .38), int(h * .24)), (int(w * .62), int(h * .24)), (int(w * .74), int(h * .42))], fill=(210, 220, 235))
    for cx in (.27, .73):
        d.ellipse([int(w * (cx - .07)), int(h * .66), int(w * (cx + .07)), int(h * .88)], fill=(24, 24, 28))
    buf = io.BytesIO()
    im.save(buf, "JPEG", quality=70)
    return buf.getvalue()


def _tile_bytes() -> bytes:
    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGB", (256, 256), (226, 232, 226)).save(buf, "PNG")
    return buf.getvalue()


class Router:
    """Answers every non-local request, so a run never reaches the internet."""

    def __init__(self, base: str) -> None:
        self.base = base
        self.blocked: list[str] = []
        self._tile = _tile_bytes()

    def __call__(self, route) -> None:
        url = route.request.url
        if url.startswith(self.base) or url.startswith("data:") or url.startswith("blob:"):
            route.continue_()
            return
        if "fixtures.mobile-audit.test" in url:
            try:
                seed = int(url.split("/car/", 1)[1].split("/", 1)[0])
                k = int(url.rsplit("/", 1)[1].split(".")[0])
            except (IndexError, ValueError):
                seed, k = 1, 0
            route.fulfill(status=200, content_type="image/jpeg", body=_img_bytes(seed + k * 7))
            return
        if "tile.openstreetmap.org" in url:
            route.fulfill(status=200, content_type="image/png", body=self._tile)
            return
        self.blocked.append(url[:120])
        route.abort()


MAX_SHOT_HEIGHT = 16000  # Chromium cannot capture a taller texture; a longer page is cut here and noted


def _shot(page, path: Path, width: int, opts) -> None:
    if opts.viewport_only:
        page.screenshot(path=str(path), full_page=False)
        return
    height = page.evaluate("document.documentElement.scrollHeight")
    if height > MAX_SHOT_HEIGHT:
        page.screenshot(path=str(path), full_page=True, clip={"x": 0, "y": 0, "width": width, "height": MAX_SHOT_HEIGHT})
    else:
        page.screenshot(path=str(path), full_page=True)


def _slice(png: Path, out_dir: Path, name: str, height: int = 1300) -> int:
    """Cut a tall screenshot into pieces that stay legible when viewed (a 10,000 px page shrinks to nothing)."""
    from PIL import Image

    out_dir.mkdir(parents=True, exist_ok=True)
    im = Image.open(png)
    n = 0
    for top in range(0, im.height, height):
        n += 1
        im.crop((0, top, im.width, min(top + height, im.height))).save(out_dir / f"{name}.{n:02d}.png")
    return n


def _launch(p):
    kw = {"args": ["--no-sandbox", "--font-render-hinting=none", "--disable-lcd-text"]}
    if Path(CHROMIUM).exists():
        kw["executable_path"] = CHROMIUM
    return p.chromium.launch(**kw)


def _run_actions(page, actions) -> None:
    for act in actions:
        kind = act[0]
        try:
            if kind == "click":
                page.click(act[1], timeout=4000)
            elif kind == "click_if":  # tabs and buttons that only exist in some states
                if page.locator(act[1]).first.is_visible():
                    page.click(act[1], timeout=4000)
            elif kind == "fill_if":  # a form that is already filled in on a later visit
                if page.locator(act[1]).first.is_visible():
                    page.fill(act[1], act[2], timeout=4000)
            elif kind == "post_json":  # same-origin fetch, so the Origin check passes
                page.evaluate("([u, b]) => fetch(u, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(b)})",
                              [act[1], act[2]])
            elif kind == "fill":
                page.fill(act[1], act[2], timeout=4000)
            elif kind == "press":
                page.press(act[1], act[2], timeout=4000)
            elif kind == "wait_for":
                page.wait_for_selector(act[1], timeout=9000, state="attached")
            elif kind == "wait":
                page.wait_for_timeout(int(act[1]))
            elif kind == "scroll_to":
                page.locator(act[1]).first.scroll_into_view_if_needed(timeout=4000)
        except Exception as exc:  # an action that cannot run is a finding, not a crash
            raise RuntimeError(f"action {act!r} failed: {str(exc).splitlines()[0]}") from exc
        page.wait_for_timeout(250)


def _settle(page, wait_sel: str | None) -> list[str]:
    notes: list[str] = []
    try:
        page.wait_for_load_state("networkidle", timeout=8000)
    except Exception:
        notes.append("networkidle timeout")
    if wait_sel:
        try:
            page.wait_for_selector(wait_sel, timeout=8000, state="attached")
        except Exception:
            notes.append(f"wait selector not found: {wait_sel}")
    page.add_style_tag(content=FREEZE_CSS)
    # Scroll through so lazy images and scroll-reveal sections draw, then return to the top.
    h = page.evaluate("document.documentElement.scrollHeight")
    y = 0
    while y < min(h, 30000):
        page.evaluate(f"window.scrollTo(0,{y})")
        page.wait_for_timeout(40)
        y += 600
    page.evaluate("window.scrollTo(0,0)")
    try:
        page.wait_for_load_state("networkidle", timeout=4000)
    except Exception:
        pass
    page.wait_for_timeout(250)
    return notes


def capture(width_label: str, specs: list, base: str, fx: dict, out: Path, opts: argparse.Namespace) -> list[dict]:
    from playwright.sync_api import sync_playwright

    w, h, mobile = WIDTHS[width_label]
    results: list[dict] = []
    with sync_playwright() as p:
        browser = _launch(p)
        blocked: set[str] = set()
        try:
            for spec in specs:
                for variant in [None] + [v for v in spec.variants if mobile or not v.get("mobile_only")]:
                    vname = variant["name"] if variant else ""
                    pid = spec.id + (f"--{vname}" if vname else "")
                    role = spec.role
                    # A fresh context per state: no cookie, geo or storage left over from the page before,
                    # so a capture does not depend on which pages ran first.
                    ctx = browser.new_context(
                        viewport={"width": w, "height": h},
                        device_scale_factor=opts.dpr,
                        is_mobile=mobile,
                        has_touch=mobile,
                        user_agent=IOS_UA if mobile else DESKTOP_UA,
                        reduced_motion="reduce",
                        locale="en-US",
                        timezone_id="America/Los_Angeles",
                    )
                    router = Router(base)
                    ctx.route("**/*", router)
                    sess = fx.get("sessions", {}).get(role)
                    if sess:
                        ctx.add_cookies([{"name": sess["name"], "value": sess["value"], "url": base}])
                    page = ctx.new_page()
                    entry: dict = {"id": pid, "page": spec.id, "variant": vname, "role": role, "group": spec.group,
                                   "path": spec.path, "width": width_label, "css_w": w}
                    errors: list[str] = []
                    page.on("pageerror", lambda e, errors=errors: errors.append(f"pageerror: {str(e)[:160]}"))
                    page.on("console", lambda m, errors=errors: errors.append(f"console: {m.text[:160]}") if m.type == "error" else None)
                    t0 = time.time()
                    try:
                        if spec.setup:
                            page.goto(base + "/health", wait_until="load", timeout=30000)
                            _run_actions(page, spec.setup)
                        resp = page.goto(base + spec.path, wait_until="load", timeout=30000)
                        entry["status"] = resp.status if resp else None
                        entry["final_url"] = page.url.replace(base, "")
                        if spec.actions:
                            _run_actions(page, spec.actions)
                        entry["notes"] = _settle(page, spec.wait)
                        if variant:
                            _run_actions(page, variant["actions"])
                            page.wait_for_timeout(300)
                        m = page.evaluate(METRICS_JS)
                        entry["metrics"] = m
                        entry["title"] = page.title()
                        d = out / width_label / role
                        d.mkdir(parents=True, exist_ok=True)
                        if not opts.no_screenshots:
                            _shot(page, d / f"{pid}.png", w, opts)
                            entry["screenshot"] = f"{width_label}/{role}/{pid}.png"
                            if mobile and opts.slices:
                                _slice(d / f"{pid}.png", d / "slices", pid, int(1300 * opts.dpr))
                            if opts.annotate and mobile:
                                page.add_style_tag(content=ANNOTATE_CSS)
                                (d / "annot").mkdir(exist_ok=True)
                                _shot(page, d / "annot" / f"{pid}.png", w, opts)
                                if opts.slices:
                                    _slice(d / "annot" / f"{pid}.png", d / "annot" / "slices", pid, int(1300 * opts.dpr))
                    except Exception as exc:
                        entry["error"] = str(exc).splitlines()[0][:300]
                    entry["console_errors"] = errors[:6]
                    entry["seconds"] = round(time.time() - t0, 1)
                    results.append(entry)
                    blocked.update(router.blocked)
                    ctx.close()
            if blocked:
                results.append({"id": "_blocked_requests", "width": width_label, "blocked": sorted(blocked)[:20]})
        finally:
            browser.close()
    return results


def issue_counts(m: dict) -> dict:
    return {
        "overflow": 1 if m.get("scrollW", 0) > m.get("vw", 0) + 1 else 0,
        "tap_fail": m.get("tapSmall", 0),
        "tap_warn": m.get("tapWarn", 0),
        "small_text": m.get("smallTextCount", 0),
        "ios_zoom": m.get("iosZoomCount", 0),
        "covered": len(m.get("covered") or []),
        "clipped": len(m.get("clipped") or []),
        "no_viewport": 0 if (m.get("viewportMeta") or "").strip() else 1,
    }


def write_reports(results: list[dict], out: Path) -> None:
    rows = [r for r in results if "metrics" in r]
    (out / "report.json").write_text(json.dumps(results, indent=1))
    lines = ["# Mobile audit", "", f"{len(rows)} page states captured.", ""]
    lines += ["| page | width | status | overflow px | tap<24 | tap<44 | small text | iOS zoom | covered | clipped |",
              "|---|---|---|---|---|---|---|---|---|---|"]
    for r in sorted(rows, key=lambda r: (r["id"], r["css_w"])):
        m, c = r["metrics"], issue_counts(r["metrics"])
        over = max(0, m["scrollW"] - m["vw"])
        lines.append(f"| {r['id']} ({r['role']}) | {r['width']} | {r.get('status')} | {over or ''} | {c['tap_fail'] or ''} | "
                     f"{c['tap_warn'] or ''} | {c['small_text'] or ''} | {c['ios_zoom'] or ''} | {c['covered'] or ''} | {c['clipped'] or ''} |")
    errs = [r for r in results if r.get("error")]
    if errs:
        lines += ["", "## Pages that failed to capture", ""] + [f"- {r['id']} @ {r['width']}: {r['error']}" for r in errs]
    (out / "report.md").write_text("\n".join(lines) + "\n")


def cmd_run(args: argparse.Namespace) -> int:
    fx = json.loads(Path(args.fixture).read_text())
    specs = pagesmod.build(fx)
    if args.pages:
        want = set(args.pages.split(","))
        specs = [s for s in specs if s.id in want or s.group in want or s.id.split("-")[0] in want]
    if not args.include_heavy and not args.pages:
        specs = [s for s in specs if not s.heavy]
    if args.skip_internal:
        specs = [s for s in specs if s.group not in ("admin", "dev")]
    labels = GROUPS.get(args.widths) or args.widths.split(",")
    labels = [{"320": "m320", "375": "m375", "390": "m390", "430": "m430", "768": "t768", "1280": "d1280", "1440": "d1440", "1920": "d1920"}.get(x, x) for x in labels]
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    results: list[dict] = []
    t0 = time.time()
    with cf.ProcessPoolExecutor(max_workers=max(1, min(args.jobs, len(labels)))) as ex:
        futs = {ex.submit(capture, lb, specs, args.base_url, fx, out, args): lb for lb in labels}
        for f in cf.as_completed(futs):
            results += f.result()
            print(f"  done {futs[f]} ({time.time() - t0:.0f}s)", file=sys.stderr)
    write_reports(results, out)
    n_err = sum(1 for r in results if r.get("error"))
    print(f"captured {sum(1 for r in results if 'metrics' in r)} states, {n_err} errors -> {out}/report.md")
    return 0


def cmd_compare(args: argparse.Namespace) -> int:
    """Pixel-diff two runs. Zero tolerance: a single changed pixel fails."""
    from PIL import Image, ImageChops

    a, b = Path(args.before), Path(args.after)
    diffs, same, missing = [], 0, []
    for pa in sorted(a.rglob("*.png")):
        rel = pa.relative_to(a)
        if {"annot", "diff", "slices"} & set(rel.parts):
            continue
        if args.only and not any(rel.parts[0] == o for o in args.only.split(",")):
            continue
        pb = b / rel
        if not pb.exists():
            missing.append(str(rel))
            continue
        ia, ib = Image.open(pa).convert("RGB"), Image.open(pb).convert("RGB")
        if ia.size != ib.size:
            diffs.append((str(rel), f"size {ia.size} -> {ib.size}", None))
            continue
        bbox = ImageChops.difference(ia, ib).getbbox()
        if bbox is None:
            same += 1
        else:
            diffs.append((str(rel), f"changed pixels inside {bbox}", bbox))
            if args.write_diffs:
                dd = b / "diff" / rel.parent
                dd.mkdir(parents=True, exist_ok=True)
                ImageChops.difference(ia, ib).point(lambda v: 255 if v else 0).save(dd / rel.name)
    print(f"identical: {same}   different: {len(diffs)}   missing in after: {len(missing)}")
    for rel, why, _ in diffs:
        print(f"  DIFF  {rel}: {why}")
    for rel in missing:
        print(f"  MISSING  {rel}")
    return 1 if diffs or missing else 0


def cmd_list(args: argparse.Namespace) -> int:
    fx = json.loads(Path(args.fixture).read_text())
    for s in pagesmod.build(fx):
        print(f"{s.id:28} {s.role:10} {s.group:8} {s.path}  variants={[v['name'] for v in s.variants]}")
    return 0


def cmd_check_routes(args: argparse.Namespace) -> int:
    """GET routes of the Flask app that no manifest entry covers (run inside the stack's environment)."""
    root = HERE.parents[1]
    sys.path.insert(0, str(root))
    fx = json.loads(Path(args.fixture).read_text())
    covered = {s.path.split("?")[0] for s in pagesmod.build(fx)}
    from backend.main import app

    import re

    def norm(p: str) -> str:
        return re.sub(r"<[^>]+>", "*", p)

    cov_norm = {re.sub(r"\d+", "*", c) for c in covered} | covered
    missing = []
    for r in app.url_map.iter_rules():
        p = str(r)
        if "GET" not in r.methods or p.startswith(("/static", "/api", "/dev/api", "/dev/scan-lab/api")):
            continue
        if p in covered or norm(p) in cov_norm or re.sub(r"<[^>]+>", "*", p) in cov_norm:
            continue
        missing.append(p)
    print("\n".join(sorted(missing)))
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--fixture", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--base-url", default=os.environ.get("AUDIT_BASE_URL", "http://127.0.0.1:8765"))
    r.add_argument("--widths", default="mobile", help="phone | tablet | mobile | desktop | all | 375,390,1280 ...")
    r.add_argument("--pages", help="comma list of page ids, groups or id prefixes")
    r.add_argument("--jobs", type=int, default=3)
    r.add_argument("--dpr", type=float, default=1.0)
    r.add_argument("--annotate", action="store_true", help="also write annotated screenshots (problems outlined)")
    r.add_argument("--slices", action="store_true", help="also cut each tall phone screenshot into 1300 px pieces")
    r.add_argument("--no-screenshots", action="store_true")
    r.add_argument("--viewport-only", action="store_true", help="first screen only, not the full page")
    r.add_argument("--include-heavy", action="store_true", help="also draw the very large pages (dev manifest)")
    r.add_argument("--skip-internal", action="store_true", help="leave out the admin and dev consoles")
    r.set_defaults(fn=cmd_run)
    c = sub.add_parser("compare")
    c.add_argument("before")
    c.add_argument("after")
    c.add_argument("--only", help="comma list of width folders, e.g. d1280,d1440,d1920")
    c.add_argument("--write-diffs", action="store_true")
    c.set_defaults(fn=cmd_compare)
    l = sub.add_parser("list")
    l.add_argument("--fixture", required=True)
    l.set_defaults(fn=cmd_list)
    k = sub.add_parser("check-routes")
    k.add_argument("--fixture", required=True)
    k.set_defaults(fn=cmd_check_routes)
    args = ap.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    raise SystemExit(main())
