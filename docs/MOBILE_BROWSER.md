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
  problem. If a rule there is the cause, override it from the mobile partial (it loads last).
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

See the "Known gaps" list in the pull request that added this file; keep that list current here when it changes.
