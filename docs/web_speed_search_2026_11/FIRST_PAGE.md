# First cars without the whole area (2026-12-15)

Owner report: "It takes forever to load cars on the website. Please make it 10x faster."

## What was slow

`/listings` filters in the browser, so it downloads the whole area once
(`GET /api/listings/cars?zip=&radius=`: every car within the radius; Charlotte 28202 at 50 mi is
16,095 cars, 17.5 MB of JSON, 1.8 MB gzipped). A shopper's first cars waited for that body.
The server keeps the gzipped body per (ZIP, snapped radius, hidden dealers), but it is only good
while the data token has not moved (any scan write moves it) and, once it has, a stale body is
served for at most 120 s. So the first visitor of an area after a deploy, a restart or a
scan pays for the whole build (SQL over every car in the area, the content check of rows a
scan touched, concatenation, gzip, the facet index) on one shared worker, then a 1.8 to
3.5 MB download and a 17 MB `JSON.parse`.

Measured on the live site (read-only GETs, 2026-12-15, a probe about 0.5 s from the server):

| Request | Time to first byte |
|---|---|
| Warm `/api/listings/cars` 28202 / 50 mi | 0.4 to 0.5 s |
| Cold, 28202 / 50 mi | 6.1 s (13.6 s straight after a deploy) |
| Cold, 90210 / 50 mi (3.5 MB) | 12.2 s |
| Cold, 60601 / 50 mi | 3.6 s |
| Cold, 10001 / 50 mi | 2.1 s |
| Cold, 28202 / 250 mi | 11 s |

In a browser: a cold Seattle visit showed its first card after 6.3 s; a phone (4x CPU
throttle) straight after a deploy after 17.4 s, 13.6 s of it waiting on the area body.
A warm Charlotte visit was already fast (first card 1.2 s, the document carries the first
page when the body is cached), and client-side filtering after load is fast (20 to 200 ms),
so the cost is the cold first load, not the page.

## The fix: the first page does not need the area

The 24 cards the shopper sees first are the first 24 rows of the area in the store's sort
order. `grid_cards_repo.cards_page_near` reads exactly those:

1. one narrow query per dealer group (`id`, `sort_bucket`, `sort_price` plus a window `COUNT(*)`
   for the total) with the same bounding box, haversine, active, hidden-dealer and
   incomplete-index rules as the body, ordered by `(sort_bucket, sort_price, id)` and LIMITed
   to `offset + limit`;
2. one primary-key fetch of the page's wide card columns;
3. the same freshness rules as the body (`_resolve`: a stale card is rebuilt and rewritten).

So a page is the same cars, order, distances and total as the matching slice of the body, byte
for byte (pinned by `test_listings_first_page.py` on SQLite and `test_listings_first_page_pg.py`
on Postgres), and it never builds the area. About 60 ms for Charlotte locally, against
0.8 to 1.9 s for the body there (production runs 5 to 25 times slower than a laptop).
It declines (None, caller falls back to the body) when the card store is unusable, the
incomplete index is on its per-row fallback, or `offset + limit` is past 1,200.

Three places use it:

- **`GET /api/listings/page?zip=&radius=&page=&per_page=`** (new; `per_page` 12, 24 or 48).
  Same area resolution as the cars API: ZIP and radius, the session's remembered area, the
  radius snapped up to 10/25/50/100/250, hidden dealers left out. Answers
  `{ok, api_version, zip, radius, count, page, per_page, total_pages, missing_coords, partial,
  cars}`; 400 `zip_required` / `zip_not_found`; 503 `page_unavailable` when the store cannot
  answer exactly; 429 past `RATE_LIMIT_LISTINGS_PAGE_PER_MIN` (default 120) cache-miss queries
  per address. Answers are kept in memory per (area, page, size) and move with the data token.
  `Cache-Control: public, max-age=0, s-maxage=30, stale-while-revalidate=30` with an ETag
  (304 on a match); `private, no-cache` for a signed-in user with hidden dealerships or an
  area taken from the session cookie; `public, no-cache` and not kept when empty or partial.
- **The `/listings?zip_code=` document.** When no area body is cached (cold) and the view is
  unfiltered, the server renders the first page from the store instead of leaving the grid to
  the client. With a body cached it still uses the body (so filters keep working server-side).
  A filtered deep link on a cold area still renders on the client.
- **The client** (`main.js`, `loadProvisionalFirstPage`). When the shopper starts a search
  in the page (ZIP prompt, radius or ZIP change) and the plain, unfiltered, default-sorted
  view is wanted, the page request goes out beside the area request and its cards replace the
  skeletons. `renderCarGrid` redraws the same page when the area lands (the first page,
  its order and the count are identical, so nothing moves) and the pager appears with it.
  Errors, empty answers, a changed scope or a filter picked meanwhile leave the skeletons alone.
  Desktop markup and CSS are untouched; the cards use the same `renderCardHtml`.

Not changed: the area body and its contract (the iOS app and every filter still use it), the
card store, `CARD_REV` and the card serializer.

## Results

Local, 16,095 Charlotte cars on PostgreSQL 18, a throttled browser (80 ms round trip,
12 Mbit/s), cold server, three runs each:

| Flow | First cards before | First cards after | Area ready before | Area ready after |
|---|---|---|---|---|
| Start a search in the page, desktop | 2.4 s | 0.9 s | 2.4 s | 2.5 s (images off) / 3.5 s (images on) |
| Start a search in the page, phone (4x CPU) | 2.9 s | 1.0 s | 2.95 s | 3.3 s |
| Cold deep link `/listings?zip_code=`, desktop | 2.4 s | 1.25 s | | |
| Cold deep link, phone | 2.8 s | 1.7 s | | |

The area is ready 0 to 1 s later with the first cards on screen because their images share
the connection with the body; with images blocked the difference is 70 ms. Locally the area
builds in 1 to 2 s; on the live site it is 2 to 14 s, so there the first cards move from
2 to 17 s to roughly the document or page latency plus one query, well under a second on the
server, which is the 10x asked for. The warm paths (body cached) were already fast and are
unchanged.

## Owner steps (nothing here needs them to be correct)

- Release this version to production (`docs/RELEASING.md`). The endpoint and the document
  change are inert until then.
- Optional, larger win at the edge: a Cloudflare Cache Rule for
  `/api/listings/page` (and `/api/listings/cars`), "Eligible for cache", Edge TTL "Use
  cache-control header if present", Browser TTL "Respect origin". Both answers are identical for
  every visitor unless they are signed in with hidden dealerships or use a session-remembered
  area, which the origin marks `private, no-cache` so Cloudflare does not store them. Without a
  rule `cf-cache-status` stays `DYNAMIC` and nothing breaks. Rule expression:
  `(http.host eq "sarraficars.com" and http.request.method in {"GET" "HEAD"} and http.request.uri.path in {"/api/listings/page" "/api/listings/cars"})`.
  Same checks and rollback as `EDGE_CACHE.md`.

## Limits and follow-ups

- The area body itself is still built on the first visit after a deploy (2 to 14 s): filters,
  sort changes and the pager wait for it. Making it cheaper (brotli for the 1.8 MB, a cheaper
  facet index, a longer stale window) is separate work; a grid prewarm stays off by the
  2026-09-28 owner decision.
- A car with no stored card is missing from a page until the body (or the card builder) writes
  its card; the total can therefore be a few cars short until the body lands.
- A filtered or non-default sorted view still waits for the body, as before.
