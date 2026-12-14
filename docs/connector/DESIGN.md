# Inventory connector for AI apps (Muse and others): design

Status: proposal, nothing built, nothing exposed. Written 2026-12-14 against `dev` 1.5.65 for the
owner's ask "make a connector for it for Muse, Duet, etc." Paths are relative to the repo root.
**Design review 2026-12-14:** two independent read-only reviews checked this against the code (repo facts and
data exposure; security and integration) and changed sections 3 to 11: seller-posted rows, what `get_vehicle` may
return, serving search from the grid-card store, the "404 until enabled" claim, the capacity controls, URL and
text hygiene, and the test and release traps.

In one paragraph: add one read-only, token-protected **remote MCP server** to the existing web
service (`/mcp`). It answers three questions an AI app can ask of our inventory (search cars near a ZIP, show
one car, list the makes and models we carry) and returns only a short allowlist of public listing
fields, taken from the same trusted card the website shows, never from raw database rows. It does not exist (it
answers like any unknown page) until the owner sets a token variable on Railway, a search never returns more than one
area, and it cannot write anything. Muse can use it through its "build a custom integration" flow with a bearer
token; other MCP-capable apps use the same URL.

## 1. What is known about the client apps

| App | What I found | Consequence |
|---|---|---|
| **Muse** | Meta's agent app (model: Muse Spark), launched 2026-09-08, US and adults only. Per a vendor guide (Parallel, not Meta documentation): there is no "add MCP server" setting; a user asks Muse to build a custom integration to a **remote MCP server over streamable HTTP**, and Muse keeps a **bearer token** in its credential store. A separate **Muse Connector Platform** (platform.muse.ai) takes API or MCP connectors for a Meta review (functional, security, legal) before they appear in Settings; a listing is "not required". Users can mark a connector read-only or approve-every-action. | One public HTTPS MCP URL with bearer auth is enough for Muse. A reviewed listing is optional and a larger exposure (section 12). |
| **Duet** | Nothing in this repo, project memory or my searches identifies it. "Duet AI" was Google's assistant before it became Gemini in 2024, which may not be what is meant. | **Open question for the owner** (section 12). The design does not depend on it unless the app can only sign in with OAuth. |
| Others (Claude, ChatGPT, Mistral Le Chat, Replit, Notion agents) | All take a remote MCP URL; several insist on OAuth sign-in rather than a pasted token. | v1 is bearer-only. OAuth 2.1 is a later item (section 11). |

None of this is verified against the vendors' own documentation (the Muse facts come from one third-party
article); recheck both before the owner relies on them.

## 2. Options considered

| Option | Verdict |
|---|---|
| **A. Read-only MCP endpoint inside the web service** (this document) | **Recommended.** Reuses the grid-card store, the rate limiter and the release process. No new service, no new database role, no migration. |
| B. Separate Railway service with a SELECT-only database role | Stronger isolation and load separation, but a new service, a new deploy script and owner secrets. The escalation path if connector traffic ever hurts shoppers (section 7). |
| C. Plain REST plus OpenAPI for HTTP-action clients | Same core functions, different wrapper. Cheap to add next to `/mcp` later. |
| D. Point the apps at today's public `GET /api/listings/cars?zip=&radius=` | **Works now with no build**, so the owner can try Muse today. But it returns site grid cards (no token, no per-app limit, no allowlist, no way to revoke one app). Fine for a trial, not for a standing connector. |

## 3. Shape

```
AI app --HTTPS--> Cloudflare --> web service (Flask, 1 worker x 4 threads in prod)
                                  /mcp   (new blueprint, modelled on backend/routes/loop_api.py)
                                    1. disabled (CONNECTOR_TOKENS unset)  -> abort(404): the app's own 404
                                    2. body size, Origin, per-IP charge, bearer check, per-token limits
                                    3. JSON-RPC dispatch: tools/list, tools/call (+ protocol handshake, section 8)
                                    4. backend/connector/tools.py -> grid-card store (cards_near) and search_cars
                                    5. backend/connector/public_fields.py -> the only code that shapes a response
```

New code: `backend/connector/` and one blueprint `backend/routes/mcp_api.py`, registered in `backend/main.py` beside
`loop_api_bp`. No change to existing routes, templates, migrations or the scanner. Differences from `loop_api.py`,
which is the model for the token handling only:

- **One view for every method.** `loop_api` is `@bp.post`, so a GET answers 405 and an OPTIONS answers 200 even while the
  API is off (Werkzeug raises routing errors before any view code; `backend/web/security.py` works around the same leak
  for the phone paths), and its disabled 404 body differs from the app's real one. `/mcp` is registered for GET,
  POST, DELETE and OPTIONS with `provide_automatic_options=False`; its first statement is "disabled: `abort(404)`", so the
  global handler answers exactly as for any unknown path. Only when enabled does GET or DELETE answer 405.
- **Cookie-free.** No CSRF token and no session: add the endpoint to `SESSION_FREE_ENDPOINTS`
  (`backend/web/edge_cache.py`) so a request that happens to carry a site cookie is not re-signed, and suppress
  `Server-Timing` as the auth routes do. Add each mutating method to `EXEMPT` and `EXEMPT_SIGNATURE_MARKERS` in
  `backend/tests/test_csrf_coverage.py` with markers that appear literally in the view's source, as for `loop_api.submit`.
- **Hand-rolled JSON-RPC** (about 250 lines, no new dependency) rather than the official SDK, so
  `requirements-web.txt` is unchanged and the stateless handler is easy to test. Revisit if the SDK mounts cleanly
  as a stateless synchronous WSGI app.

## 4. Tools (all read-only)

Every tool has `annotations: {readOnlyHint: true, destructiveHint: false, openWorldHint: true}` (`openWorldHint` is
true on purpose: the text comes from dealer websites, which is what a client should treat as untrusted) and a
description that says results are listing data from dealer websites and may be out of date. Results are
`structuredContent` plus the same JSON as a text block. Bad arguments are a tool result with `isError: true` and a short
message the model can act on; only malformed JSON-RPC is a protocol error.

| Tool | Inputs | Behaviour |
|---|---|---|
| `search_vehicles` | `zip` (required, string of 5 digits), `radius_miles` (5 to 50, default 25), optional `makes[]`, `models[]`, `trim_contains`, `min_year`, `max_year`, `max_price`, `max_mileage`, `fuel_types[]`, `body_styles[]`, `drivetrains[]`, `condition` (`new`, `used`, `cpo`), `limit` (1 to 25, default 10), `cursor` | Reads the area's cards with `cards_near(...)` in `backend/db/repositories/grid_cards_repo.py` (SQL bounding box, persisted cards, the site's price and photo-attribution policy already applied, incomplete and flagged rows already hidden), keyed by the ZIP's coordinates and the radius snapped up to the site's steps (`LISTINGS_RADIUS_OPTIONS_MI` in `backend/routes/listings_api.py`), then narrows to the exact radius and applies the filters in Python over a small cached projection. One fixed list per query, ordered nearest first, at most 100 rows; `cursor` is a signed offset into that list. Returns `has_more`, not a fleet total. A ZIP is always required, so one call is one area (owner decision 2026-09-28, `backend/mobile/README.md`). |
| `get_vehicle` | `id` (positive int) or `vin` (matches `^[A-HJ-NPR-Z0-9]{17}$`) | One active listing through `search_cars(candidate_ids=[id])` or `search_cars(vin=...)` with `include_flagged=False`, `include_incomplete=False`, `limit=1`, shaped by `serialize_cars_for_listings_grid([row])` and then the allowlist. The returned row's id or VIN must equal the request. Not the page context behind `GET /api/cars/<id>`: that path hides inactive rows only, and `get_car_by_vin` hides nothing, so a flagged or incomplete car would be served. A bad VIN is rejected before any call because `search_cars` silently ignores a VIN that is not 17 characters. |
| `list_makes_models` | optional `make` | From the cached `get_filter_options()` in `backend/db/repositories/listings_repo.py`: makes, models for a make, and the exact values accepted for `fuel_types`, `body_styles` and `drivetrains` (those filters match exact, case-sensitive strings), so an app asks for values we carry. |

Each vehicle in a result: `id`, `vin`, `year`, `make`, `model`, `trim`, `price`, `mileage`, `condition`, `certified`,
`body_style`, `fuel_type`, `drivetrain`, `transmission`, `engine`, `mpg_city`, `mpg_highway`, `exterior_color`,
`interior_color`, `stock_number`, `distance_miles`, `location_confirmed`, `location_note`, `days_since_first_seen`,
`price_changed_on`, `photo_url`, `dealer` (`name`, `website`), `page_url`, `dealer_listing_url`, `data_as_of`, `stale`.
Rules that come from how the site treats the same data:

- **Values come from the card, never from the raw row.** The site withholds a payment-shaped or implausible price
  and treats mileage 0 as "not listed", and NHTSA outranks the dealer feed for drivetrain and fuel (`CLAUDE.md`).
  A withheld price is `null` with `price_note`, mileage 0 is `null` with `mileage_not_listed: true`.
- **Location.** Some cars are filed under a dealership we hold photographic evidence against (`migrations/V011`).
  Every vehicle carries `location_confirmed` and `location_note` from `car_attribution_states`, and the tool
  descriptions say distance is the filed dealership's.
- **Dates.** `days_since_first_seen` is when our scanner first saw the car, not days on the lot (the site retired
  "Days on Market" for that reason); `price_changed_on` is null unless it is later than first seen; `data_as_of` is
  the last scan and `stale` is true past the site's 48 hours.
- **URLs.** `page_url` is built from `Config.public_base_url()` and the car id; `dealer_listing_url` from
  `resolve_vehicle_source_url`; `photo_url` is the first photo only, absolute `https`, no query or fragment, or omitted.
- Every result carries a one-line `notice`: confirm price and availability with the dealer.

## 5. What leaves the building, and what never does

One rule: **`backend/connector/public_fields.py` is the only place a card or row becomes a response**, and it builds
each object field by field from the list above. Nothing is passed through whole and no helper takes `**row`.

| Never in any connector response | Why |
|---|---|
| **Seller-posted cars** (`cars.dealer_id` like `dealer-portal-<uid>`, marker helper `is_dealer_portal_dealer_id` in `backend/utils/user_listings.py`) | They are written by portal users: the seller's login name can stand in as the dealer name, the title and stock number are user text, and the photo path carries a user id. Dropped in every tool, including `get_vehicle` by id and by VIN. |
| `cars.internal_notes`, `marked_for_review`, `recovery_*`, `spec_source_json`, `price_provenance_json`, `data_quality_score`, `missing_field_count`, `recoverability_score`, `epa_*`, `dealership_registry_id`, `rooftop_*` (V028), `model_full_raw`, `listing_removed_at`, `source_url` raw | Operator and scanner internals. |
| `cars.carfax_url`, `window_sticker_url`, full `gallery`, `spin_frames`, `interior_pano` | Third-party links, storage paths, heavy media. One photo URL only. |
| `cars.description`, `history_highlights`, `packages` | Free text written by the dealer. Off by default (section 7). |
| Anything from `users`, saved cars and searches, view and search history, hidden dealers, chat, reviews and comments, phone-login and admin tables | Personal data. The connector has no user and reads none of these tables. |
| Dealer phone numbers, street addresses, Google ratings and review counts, the dealer registry as a list | Not in v1 (section 11). |
| The scan loop store (`loop_files`, dealer logs, recipes, scan status, proposals) | Not product data; dealer logs and recipes must never leave the loop store. The connector has no import path to `backend/scanner/loop`. |

The connector learns nothing about the end shopper: the token names the app (a label such as `muse`), not a person.

## 6. Authentication, limits and logging

- **Tokens.** One per client app. A small script (`scripts/connector_token.py`, to be written) prints a token once and a
  `label:sha256hex` line. Web gets `CONNECTOR_TOKENS=muse:<hash>,duet:<hash>`; only hashes sit in the variable and
  tokens are 32 random bytes. Entries must match `^[a-z0-9_-]{1,32}:[0-9a-f]{64}$`; anything else is ignored, and zero
  valid entries means disabled. The variable is read on every request, not at import. The presented token is hashed
  and compared with `hmac.compare_digest` against every entry with no early exit. `Authorization: Bearer` only; a
  token in a query string is refused. A missing or bad token is 401 with `WWW-Authenticate: Bearer`.
- **Before the token is looked at.** Require `Content-Length` of 16 KiB or less (a missing one is refused), reject a
  JSON-RPC batch array with -32600, and charge a per-IP bucket for every request, 401s included, keyed by
  `canonical_ip(client_ip(request))` from `backend/utils/client_ip.py` (the /64 for IPv6; never the phone-login
  header path). Failed authentications also feed a stricter per-IP bucket. A valid token is not throttled by other
  callers on a shared vendor IP, which is why the per-token limits below are separate.
- **Per-token limits** through `backend/utils/ip_rate_limit.allow_request` (key `connector:<label>`), charged per
  call after parsing: `search_vehicles` 30 per minute (every cursor page counts), `get_vehicle` 10 per minute,
  `list_makes_models` 10 per minute, 60 per minute in all. New `Config.RATE_LIMIT_CONNECTOR_*` values in
  `backend/config.py`. The window is per gunicorn worker unless `REDIS_URL` is set, so the real ceiling is the limit
  times the worker count. A 429 carries `Retry-After`.
- **Argument caps.** Numbers must be finite and not booleans; list filters hold at most 10 items of 40 characters;
  `limit` is clamped before any call.
- **Daily cap.** Not in v1: a durable counter needs a table (like `chat_usage_buckets`, V030) and so a migration, which
  v1 avoids.
- **Revoking an app, or stopping everything.** Edit or unset the Railway variable, then follow the variable-change
  rules in `docs/RELEASING.md` (`web_source_check`, then a redeploy; a restart alone does not apply it). Emergency stop,
  without a deploy: a Cloudflare WAF rule that blocks `/mcp`.
- **Logs.** Token label, tool name, status, duration and result count. Never the token, the header, the ZIP or the
  arguments.

## 7. Abuse, capacity and prompt injection

**The data is already public.** Anyone can read every listing on the website, so the aim is not secrecy. It is (a) not
to be cheaper to scrape than the site, (b) to protect the web service's capacity, and (c) to keep dealer-written text
from steering the app that reads it.

- **What "no fleet" means.** `search_vehicles` is one ZIP and radius (50 miles at most), 25 rows a page and 100 rows a
  query. `get_vehicle` is one car by id or VIN and **can be enumerated** (ids are sequential, about 215,000 active
  rows), so it has its own low limit; at 10 a minute walking the fleet takes weeks and the label makes the caller
  identifiable and revocable. A leaked token can also walk ZIP after ZIP. These caps raise the cost; they are not a
  guarantee.
- **Capacity.** Production runs one gunicorn worker with four threads, and Python work holds the GIL, so a
  per-process semaphore does not isolate shoppers by itself. Controls: search reads the persisted card store with an
  SQL bounding box instead of scanning every active car (`search_cars` with a ZIP radius selects all matching cars
  and loops over them in Python, so it is **not** used for search); a small cache of the filtered projection keyed
  by (ZIP, snapped radius, store token) with a short TTL and one build at a time per key, like the site's scope
  cache; at most two connector requests in flight, running plus waiting, acquired without blocking (a third gets an
  immediate 503 with `Retry-After`); a wall-clock budget per call that turns into a tool error. There is no
  per-route database statement timeout: `WEB_PG_STATEMENT_TIMEOUT_MS` is off by default, global and cannot bound
  Python work, so it is not relied on. PR 2 measures p95 on a production-sized copy before the radius cap is raised
  above 50 miles. If shopper latency rises with real use, move to option B.
- **Prompt injection.** Dealer-supplied strings (title, trim, colour, engine text, dealer name) reach the model's
  context, and a hostile or compromised dealer page, or an editable OSM or Places name, could contain instructions.
  Controls: every string is length-clipped and stripped of control characters, markup and URLs; every URL passes a
  sanitizer (https only, 300 characters at most, no whitespace, control characters or `<>"'`, rebuilt from its parsed
  parts) on top of `backend/utils/safe_listing_url.py`, which only judges the scheme and literal host and returns
  the original string; free-text description, packages and history are off (a later opt-in `include_description`
  would be clipped to 500 characters and labelled untrusted); the server `instructions` and each tool description say
  results are untrusted data; the server has no write tool and no tool that fetches a URL or calls a billed
  service, so injected text cannot make our system do anything. What the client then does with the text is its own
  risk, which is why Muse's read-only and approval settings matter.
- **Cloudflare.** Traffic reaches the origin through Cloudflare, but the origin does not enforce that
  (`deploy/railway/README.md`), so a Cloudflare rule is a convenience, not a perimeter. Check that bot rules do not
  challenge an app's cloud VM on `/mcp`, and add a Cloudflare rate-limit rule as an outer layer at deploy time.

## 8. Protocol notes (recheck at build time)

Read from modelcontextprotocol.io on 2026-12-14 by a research step; the spec is moving, so the implementation is
checked against the live pages.

- The latest revision is `2026-07-28`, with `2025-11-25` listed as legacy. The newer revision has no `initialize`
  handshake and no sessions: a server implements `server/discover`, every POST carries an `MCP-Protocol-Version`
  header, and a GET gets 405. The older revision uses `initialize` plus `notifications/initialized`.
- A stateless server can serve both: answer `server/discover` and `initialize`, never mint an `Mcp-Session-Id`, answer
  notifications with `202` and no body, answer GET with 405 (when enabled), and return `application/json` (no SSE
  stream is needed for these tools).
- Servers must validate `Origin` (403 on a bad one). A request with no `Origin` (an app's server, curl) is allowed
  because the bearer token is the gate; a browser `Origin` not on a short allowlist is refused.
- Authorization is optional in the spec and written around OAuth 2.1. A plain bearer token is what Muse's custom
  integration flow uses but is outside what the spec describes, so some clients will not accept it.
- Muse Code (Meta's terminal agent) reads MCP servers from its settings file and supports streamable HTTP and OAuth;
  the Muse app builds its own client with the official SDK. Both should work against a stateless endpoint.

## 9. Rollout (nothing is exposed until the owner says)

1. **PR 1: this document.** Docs only.
2. **PR 2: code, flag off.** `backend/connector/`, `backend/routes/mcp_api.py`, `scripts/connector_token.py`, config
   defaults, tests (section 10), the `SESSION_FREE_ENDPOINTS` and CSRF-exemption entries, a regenerated
   `backend/tests/fixtures/app_surface.json` (the app-surface golden pins every URL rule and hook, so a new route fails
   it until regenerated), `VERSION` and `CHANGELOG`. With no `CONNECTOR_TOKENS` the route answers like any unknown
   page, so merging into `dev` and a normal release change nothing visible. It reaches production only through
   `docs/RELEASING.md` (tagged release, `deploy/railway/deploy_web.sh`).
3. **Owner step, one variable.** Generate a token with the script and set `CONNECTOR_TOKENS` on the web service in Railway
   (needs the owner's Railway account; the vault rework is paused, so a plain Railway variable). Follow the
   variable-change rules in `docs/RELEASING.md`. The post-deploy check that watches `/api/loop` also gets `/mcp`
   (404 while unset, 401 once set).
4. **Smoke test.** From any machine: `tools/list`, one `search_vehicles` for a ZIP, a call without the token is 401, and no
   response carries a cookie. Then the owner asks Muse to build the integration from the URL and token and tries a real
   question.
5. **Later, only if wanted:** submit to the Muse Connector Platform for a listing. That needs a privacy policy and terms
   the owner is happy to have Meta review, and turns a private connector into a public one.

## 10. Tests that will pin the guarantees (PR 2)

- **Allowlist by exhaustion.** A table maps every `cars` and `dealerships` column to an output field or to "excluded",
  and a test asserts the table covers exactly the real columns, so a new column fails until classified. Then every
  tool runs on a row whose every column holds a unique sentinel, and the whole JSON response is walked: no sentinel of
  a non-allowlisted column appears. Cross-check against `SENSITIVE_CAR_ROW_KEYS` in `backend/utils/car_serialize/_common.py`.
- **Row eligibility.** A `dealer-portal-7` row, a flagged row, an inactive row and an incomplete row are each
  not found by `get_vehicle` (by id and by VIN) and absent from search.
- **Trusted values.** A $122 price comes back `null` with a note, and a used car at mileage 0 comes back
  `mileage_not_listed`.
- **No fleet.** A search without `zip` fails; radius above 50 is clamped; `limit` above 25 is clamped; a cursor past 100
  rows is refused; NaN, Infinity, booleans and a non-string ZIP are refused; a bad VIN is refused before any query.
- **Auth and existence.** With the variable unset every method (GET, HEAD, POST, DELETE, OPTIONS) gets the app's own
  404; wrong, missing, malformed and query-string tokens get 401; a revoked label gets 401; a batch array and an
  oversized or length-less body are refused; no `Set-Cookie`, tested through the real app factory with and without a
  signed session cookie (a bare Flask app skips every hook and would make the test empty). The variable is read per
  request (tests set it with `monkeypatch`); `Config` rate-limit attributes are eager, so tests use `setattr`.
- **Limits and capacity.** The 31st search in a minute is 429 with `Retry-After`; a third in-flight request is 503; a call
  over its wall-clock budget is a tool error.
- **Hygiene.** A title with markup, a URL and 10,000 characters comes back clipped and stripped; a photo URL with a query
  or a space is dropped; a relative photo path is absolute or omitted. A test with sockets disabled proves no tool makes an
  outbound call.
- **Protocol.** `server/discover` and `initialize` shapes, notification gives 202, GET gives 405 when enabled, unknown
  tool gives a protocol error, bad arguments give `isError: true`, a bad `Origin` gives 403.
- **Wiring.** The `test_csrf_coverage.py` entries for every mutating method, and a test that the package imports nothing
  from `backend/scanner/loop`, `backend/auth` or `backend/db/users_db`.

## 11. Not in v1

- OAuth 2.1 sign-in (needed by clients that refuse pasted tokens).
- A durable per-token daily cap (needs a table and a migration).
- `find_dealers`: it would re-serve a feature that anonymous visitors do not get (nearby dealers is a gated feature,
  `FEATURE_NEARBY_DEALERS`) and Google Places data (rating, count) cached for our own pages, and the registry holds
  inactive, duplicate and silent rows. Search results already name each car's dealer and site.
- Dealer phone numbers, street addresses, free-text descriptions, packages.
- Any write tool: saving a car, contacting a dealer, booking a test drive.
- A REST or OpenAPI twin (option C) and a separate service (option B).

## 12. What the owner needs to answer

1. **What is Duet?** A name and link (and the others behind "etc."). If it can only sign in with OAuth, v1 will not
   connect to it and OAuth moves up the list.
2. **Private or public?** The recommendation is private first: your own token, tried in Muse's custom integration. A
   listing on the Muse Connector Platform means a Meta review and a public connector.
3. **Go ahead with PR 2** (code, flag off, nothing visible in production) on the defaults above? Nothing here needs a
   Railway or other account until step 3 of section 9.

Defaults you can change: 50 miles, 25 rows a page, 30 searches a minute per app, no dealer phone numbers.
