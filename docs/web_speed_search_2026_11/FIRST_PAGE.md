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
   for the cars that have a stored card, and a plain count for the cars the body would hold)
   with the same bounding box, haversine, active, hidden-dealer and incomplete-index rules as
   the body, ordered by `(sort_bucket, sort_price, id)` and LIMITed to `offset + limit`;
2. one primary-key fetch of the page's wide card columns;
3. the same freshness rules as the body (`_resolve`: a stale card is rebuilt and rewritten;
   if a rebuilt card now sorts somewhere else the page is read once more from the rewritten
   store, and declined if it moves again).

When the store is current a page is the same cars, order, distances and total as the matching
slice of the body, and it never builds the area. The tests pin this for every page size, radius,
hidden dealers, the `dealer_url` fallback and the incomplete index
(`test_listings_first_page.py` on SQLite, `test_listings_first_page_pg.py` on Postgres). About
60 ms for Charlotte locally, against 0.8 to 1.9 s for the body there (production runs 5 to 25
times slower than a laptop).

It declines (None, the caller falls back to the body) when the card store is unusable, the
incomplete index is on its per-row fallback or is the SQLite sidecar (off Postgres), `offset +
limit` is past 1,200, more cars of the area than the larger of 20 and 2% of it (and never more
than half of it) have no stored card yet, or the page's cards keep moving or come back short.

Three places use it:

- **`GET /api/listings/page?zip=&radius=&page=&per_page=`** (new; `per_page` 12, 24 or 48,
  anything else becomes 24). Same area resolution as the cars API: ZIP and radius, the session's
  remembered area, the radius snapped up to 10/25/50/100/250, hidden dealers left out. Answers
  `{ok, api_version, zip, radius, count, page, per_page, total_pages, missing_coords, partial,
  cars}`; 400 `zip_required` / `zip_not_found`; 503 `page_unavailable` when the store cannot
  answer exactly; 429 past `RATE_LIMIT_LISTINGS_PAGE_PER_MIN` (default 120) cache-miss queries
  per address. Concurrent misses for one page run one query. Complete answers are kept in
  memory per (area, page, size) and move with the data
  token (`grid_scope_token`, re-sampled at most every 60 s). `Cache-Control: public, max-age=0,
  s-maxage=30, stale-while-revalidate=30` with an ETag (304 on a match); `private, no-cache`
  (`Vary: Accept-Encoding, Cookie`) for a signed-in user with hidden dealerships or an area
  taken from the session cookie; `public, no-cache` plus `X-Listings-Partial: 1`, and never kept
  in memory, when the answer is empty or some cars still wait for their card.
- **The `/listings?zip_code=` document.** When no area body is cached (cold) and the view is
  unfiltered, the server renders the first page from the store instead of leaving the grid to
  the client. It goes through the same function as the endpoint, so it shares the memory cache
  and the per-address miss budget (over budget, the document simply carries no server page and
  the client loads the area as before). With a body cached the document still uses the body (so
  filters keep working server-side). A filtered deep link on a cold area renders on the client.
- **The client** (`main.js`, `loadProvisionalFirstPage`). When the shopper starts a search in
  the page (ZIP prompt, radius or ZIP change) and the plain view is wanted (no filter, search
  text, dealer subset, hidden dealership or non-default sort), the page request goes out beside
  the area request and its cards replace the skeletons. `renderCarGrid` redraws the same page
  when the area lands and the pager appears with it. An error, an empty answer, a changed scope
  or a filter picked meanwhile leaves the skeletons alone, and a load error cancels a page
  answer still in flight. A server-rendered page is kept on screen only while the view still
  matches the one it was drawn for (`DSL.areaViewSignature`; the server draws the default sort
  and the URL's page size, so a saved sort or page size from an earlier visit counts as a
  change): changing the radius, ZIP, a filter, the search, the sort or the page size retires it
  at once. A dealer deep link (`dealer_registry_id`) never gets a provisional page. Desktop markup and CSS are
  untouched; the cards use the same `renderCardHtml`.

Not changed: the area body and its contract (the iOS app and every filter still use it), the
card store, `CARD_REV` and the card serializer. The endpoint is web-only and is not in the
mobile contract.

## Results

Local, 16,095 Charlotte cars on PostgreSQL 18, a throttled browser (80 ms round trip,
12 Mbit/s), cold server, three runs each:

| Flow | First cards before | First cards after | Area ready before | Area ready after |
|---|---|---|---|---|
| Start a search in the page, desktop | 2.4 s | 0.9 s | 2.4 s | 2.5 s (images off) / 3.5 s (images on) |
| Start a search in the page, phone (4x CPU) | 2.9 s | 1.0 s | 2.95 s | 3.3 s |
| Cold deep link `/listings?zip_code=`, desktop | 2.4 s | 1.25 s | | |
| Cold deep link, phone | 2.8 s | 1.7 s | | |

That is 1.7 to 2.9 times sooner locally, not 10x: a laptop builds this area in 1 to 2 s, so
there is little to save. The live site's cold build is 2 to 14 s (table above) while the page
query stays tens of milliseconds, so there the first cards should move from 2 to 17 s to
roughly the document or page latency plus one query. That has not been measured in production
yet; measure it after the release (a cold area: restart or deploy, then time the first card).

Cost: with the first cards on screen the area is ready about 1 s later (1.2 s on desktop locally), because
their images share the connection with the 1.8 MB body (70 ms with images blocked). The warm
paths (body cached) were already fast and are unchanged.

## Owner steps (nothing here needs them to be correct)

- Release this version to production (`docs/RELEASING.md`). The endpoint and the document
  change are inert until then.
- Optional, larger win at the edge: a Cloudflare Cache Rule for `/api/listings/page` only,
  "Eligible for cache", Edge TTL "Use cache-control header if present", Browser TTL "Respect
  origin". The origin marks answers for a signed-in user with hidden dealerships or a
  session-remembered area `private, no-cache`, but that only stops Cloudflare storing them: it
  does not stop Cloudflare serving a stored public answer to them. So, as in `EDGE_CACHE.md`,
  the rule must skip any request that carries the `session` or `sc_dev` cookie, which means only cookie-less
  visitors (a first visit) benefit from it. Expression:
  `(http.host eq "sarraficars.com" and http.request.method in {"GET" "HEAD"} and http.request.uri.path eq "/api/listings/page" and not http.cookie contains "session=" and not http.cookie contains "sc_dev=")`.
  Check: `curl -sI 'https://sarraficars.com/api/listings/page?zip=28202&radius=50'` twice (the
  second should say `cf-cache-status: HIT`) and
  `curl -sI -H 'Cookie: session=x' '.../api/listings/page?zip=28202&radius=50'` (`BYPASS` or
  `DYNAMIC`). Rollback as in `EDGE_CACHE.md`. `/api/listings/cars` is left out on purpose: caching
  the 1.8 MB area bodies at the edge is a separate decision. Without a rule `cf-cache-status` stays `DYNAMIC` and nothing breaks.

## Limits and follow-ups

- The area body itself is still built on the first visit after a deploy (2 to 14 s): filters,
  sort changes and the pager wait for it. Making it cheaper (brotli for the 1.8 MB, a cheaper
  facet index, a longer stale window) is separate work; a grid prewarm stays off by the
  2026-09-28 owner decision.
- A page is the store's view of the data. A card the page has to rebuild is refreshed and
  re-sorted, but a stale card OUTSIDE the page that would now rank into it (a price drop a scan
  wrote since the card was stored) is not seen until the next area build or the card builder
  rewrites it; the body replaces the page within seconds of a visit. A cached page can be up to
  the data token's resample time (60 s) behind, and the body's own stale window is 120 s (30 min
  across a UTC day roll). The incomplete-listings rule is read live by the page and from a
  snapshot up to a minute old by the body.
- A car with no stored card is missing from a page until the body (or the card builder) writes
  its card; the answer says `partial`, is not cached, and a store missing more than the larger
  of 20 cars and 2% of the area (never more than half of it) is declined altogether. The
  document also leaves a page to the client when it comes back with fewer cards than it should.
- Off Postgres (the offline SQLite setup) the page declines when incomplete cars must be
  hidden, because that index is a separate file there; production is Postgres.
- A filtered or non-default sorted view still waits for the body, as before.
