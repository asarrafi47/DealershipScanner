# Mobile browser layout

How the site looks and is kept right on a phone, and how to check a change before it ships.

**The rule (owner, 2026-11-30): the macOS / PC look does not change.** Only phone and small-tablet
browser presentation is reworked. Everything below exists to make that rule cheap to keep.

## What "the iOS app" is

`ios/` holds a native SwiftUI app (`ios/README.md`). Its Home, Saved, Dealers and Premium screens are native;
the **car detail, compare and premium/billing screens are the website in a `WKWebView`**, loaded with
`?embed=1` and the site chrome stripped (`ios/SarrafiCars/SarrafiCars/Web/`). So the car page, compare page
and `/premium?embed=1` that this work fixes are what the app shows too. The native screens cannot be built or
looked at from the Linux cloud VM; check them in Xcode (`ios/README.md`).

## How the mobile layout is built

Phone and small-tablet rules live in their own stylesheets, appended after every existing rule:

| File | Covers | Loaded by |
|---|---|---|
| `css/18-mobile-shell.css` | navigation drawer and menu button, banners, footer, base type, forms, buttons, tap targets | `site.bundle.css` |
| `css/19-mobile-listings.css` | search results, result cards, filter sheet, saved searches | `site.bundle.css` |
| `css/20-mobile-car.css` | car page (all tabs and the `?embed=1` view), compare page | `site.bundle.css` |
| `css/21-mobile-pages.css` | home, dashboard, account, premium and billing, find dealers, recalls, 404 | `site.bundle.css` |
| `css/24-mobile-auth.css` | sign in / up, password and verification pages, dealer and staff login, privacy, terms, SMS consent | `site.bundle.css` |
| `css/22-mobile-dealership.css` | dealership page | `dealership.html`, after `15-dealership.css` |
| `css/23-mobile-admin.css` | site admin, dealer inventory portal, developer consoles | their base templates, after `16-admin-pages.css` |

The two page-specific sheets are linked with `media="(max-width: 1023px)"`, so a desktop browser does not even
wait for them.

**Breakpoints.** Phones: `@media (max-width: 767px)`. Small tablets (portrait iPad):
`@media (min-width: 768px) and (max-width: 1023px)`. Nothing in a mobile partial may apply at 1024px or wider.
A browser window narrower than 1024px on a Mac or PC gets the tablet or phone layout, as it already did for the
older responsive rules.

**What not to do in a mobile partial**

- No bare rules and no other media queries at the top level (the test below fails them).
- Do not edit the older partials (`00`-`17`, `15-dealership`, `16-admin-pages`) or the JavaScript to fix a phone
  problem. If a rule there is the cause, override it from the mobile partial (it loads last). The one exception so far:
  `find_dealers.js` wraps the distance in `<span class="find-dealers-list-dist">` (no style on desktop, so no pixel
  changes) so the phone layout can turn the result row into a chip row without losing the distance.
- Template edits must be additive (a class hook, a `<link media>`, a `viewport` meta tag). Do not move or remove markup.
- Inputs, selects and textareas are 16px on a phone, or iOS Safari zooms the page when one is focused.
- Use `dvh`/`svh` (with a `vh` fallback) instead of a bare `100vh`; Safari's toolbar makes `100vh` taller than the screen.
- Keep tap targets at least 44 x 44 CSS px (Apple HIG); under 24 is always a bug.

## Checking a change

Needs the cloud VM setup (`bash scripts/cloud/setup.sh`) for Python 3.12, Postgres and Chromium.

```bash
scripts/mobile_audit/stack.sh up                       # ~10 s: throwaway Postgres + fictional data + the site on :8765
scripts/mobile_audit/stack.sh audit --widths mobile --annotate --slices --out /tmp/mobile-audit/run1
```

`audit.py run` draws every page (and its menu-open, filters-open and tab states) at 375, 390, 430 and 768 px
(`--widths desktop` adds 1280, 1440, 1920; `--pages listings,car-guest` narrows it; `--list` shows the manifest in
`scripts/mobile_audit/pages.py`). For each state it writes a full-page PNG, and with `--slices` also 1300 px pieces
that are legible when viewed, and with `--annotate` a copy with the problems outlined:

| colour | meaning |
|---|---|
| red | the element makes the page scroll sideways |
| orange | tap target under 44 x 44 px |
| magenta dotted | text under 12 px |
| blue | text covered by a fixed or sticky element at the top of the page |
| green dashed | text cut off by `overflow:hidden` with no ellipsis |

`report.md` / `report.json` count these per page and width, plus inputs under 16px (iOS zoom) and a missing
`<meta name="viewport">`. The harness answers every non-local request itself (car photos are generated, map tiles
are grey), so it never reaches a dealer site or the internet. The data is fictional and deterministic
(`scripts/mobile_audit/seed.py`), including a very long title and dealer name, a car with no photo and one with
no price.

Limits: the browser is Chromium emulating an iPhone (viewport, touch, user agent), not WebKit, so Safari-only
behaviour (`100vh`, the toolbar, input zoom, safe-area insets) is flagged by rules above, not observed. Look at a
real phone before a release.

## Proving the desktop look is unchanged

Two independent checks, both cheap:

1. **By construction.** `python scripts/mobile_audit/desktop_guard.py` (also
   `backend/tests/test_mobile_css_guard.py`, part of the offline test tier) fails unless every mobile partial
   holds only `@media` blocks capped at `max-width: 1023px`. `--base origin/dev` also lists any existing
   stylesheet, template or script a branch changed.
2. **By pixels.** `scripts/mobile_audit/prove_desktop.sh [BASE_REF]` serves a pristine copy of the base branch on
   a second port, draws every page at 1280, 1440 and 1920 px from it and from this checkout, and compares the
   screenshots with zero tolerance (`audit.py compare`). Two runs of the same code are identical (checked), so any
   difference is real.

Run both before every PR that touches the mobile partials, the templates or the shared CSS.

## Adding a page

Add it to `scripts/mobile_audit/pages.py` (id, path, the account it is drawn as, the states worth a look). The
test `backend/tests/test_mobile_css_guard.py` pins that ids are unique, and
`audit.py check-routes --fixture /tmp/mobile-audit/fixture.json` lists routes the manifest does not cover.

## Known limits and follow-ups

Things the mobile CSS cannot fix, or that need a real device, kept here so they are not forgotten:

- **Real iPhone / Safari.** The audit drives Chromium with an iPhone profile, not WebKit. `dvh`, the toolbar, input zoom
  and the notch are covered by rules, not observed. The shell, footer, drawer and tray already pad with
  `env(safe-area-inset-*)`, but no page sets `viewport-fit=cover`, so those insets are 0 today. Adding it is a
  template change on every page (and in the iOS web views); do it deliberately and look at a notched iPhone first.
- **Navigation drawer (`sidebar.js`).** After tapping a drawer link, Back on iOS (bfcache) can restore the page with the
  drawer open; the drawer has no Escape key, no focus move and does not make the page behind it inert. JavaScript, so
  out of scope here.
- **Landscape phones wider than 900 px** (for example 932 x 430) still get the pinned 260 px desktop sidebar, because
  the existing breakpoint is 900 px. 768-900 px gets the top bar.
- **Maps.** The dealership and car-page maps ignore one-finger touches on touch devices (a swipe scrolls the page; the
  zoom buttons and the OpenStreetMap credit still work), because Leaflet otherwise traps the swipe. The find-dealers map
  is the page's purpose, so it still pans with one finger; it is shorter on phones so a strip of page stays swipeable.
  Leaflet's attribution links (about 15 px tall) are required credit and are left small.
- **Drawn by scripts, not CSS.** The label text in the canvas charts (`cp_canvas.js`) and the "Photo Coming Soon" text
  inside `placeholder.svg` (about 9 px) cannot be restyled from a stylesheet.
- **Dealer portal.** Every vehicle card shows its full 15-field edit form, so a lot of five cars is about 8,000 px tall
  on a phone. Collapsing each form needs a `<details>` in the template.
- **Dealerships filter** for guests and free accounts opens an empty panel (the list is premium data; existing behaviour).
- **Dev consoles.** `/dev/*` (except the manifest login) keep their older text top bar instead of the hamburger bar.
  `/dev/manifest` lists every dealer (about 22,000 rows) and is left out of the audit unless `--include-heavy` is given;
  its `contain-intrinsic-size` is an estimate (290 px on phones, 230 px on tablets).
- **Compare tray.** On phones the per-car chips are hidden (they were white on cream with 13 px remove buttons); a car is
  removed with its Compare checkbox and the count is in the tray button.
- **Audit coverage.** The audit cannot see states that need real accounts or data it does not seed (a real Turnstile or
  Google widget, Stripe, a populated scan history). `scripts/mobile_audit/seed.py` seeds the cars, dealers, comments,
  dealer-portal vehicles and attribution rows; extend it when a page needs more.
