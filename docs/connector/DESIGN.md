# Inventory connector for AI apps (Muse and others): design

Status: **built, flag off** (2026-12-14). The code is in `backend/connector/` and `backend/routes/mcp_api.py`; with
`CONNECTOR_TOKENS` unset the route answers like any unknown page, so nothing is exposed until the owner sets a token.
Written 2026-12-14 against `dev` 1.5.65 for the owner's ask "make a connector for it for Muse, Duet, etc." Paths are
relative to the repo root.
**Design review 2026-12-14:** two independent read-only reviews checked this against the code (repo facts and
data exposure; security and integration) and changed sections 3 to 11: seller-posted rows, what `get_vehicle` may
return, serving search from the grid-card store, the "404 until enabled" claim, the capacity controls, URL and
text hygiene, and the test and release traps. The sections below describe what was built; where the build differs
from the first draft the text says so.

In one paragraph: add one read-only, token-protected **remote MCP server** to the existing web
service (`/mcp`). It answers three questions an AI app can ask of our inventory (search cars near a ZIP, show
one car, list the makes and models we carry) and returns only a short allowlist of public listing
fields, taken from the same trusted card the website shows, never from raw database rows. It does not exist (it
answers like any unknown page) until the owner sets a token variable on Railway, a search never returns more than one
area, and it has no write tool and issues no write of its own. Muse can use it through its "build a custom integration" flow with a bearer
token; Claude (the owner's "Duet": the Claude version of the same idea) takes the same URL as a custom connector with
the token in a request header; other MCP-capable apps use the same URL.

## 1. What is known about the client apps

| App | What I found | Consequence |
|---|---|---|
| **Muse** | Meta's agent app (model: Muse Spark), launched 2026-09-08, US and adults only. Per a vendor guide (Parallel, not Meta documentation): there is no "add MCP server" setting; a user asks Muse to build a custom integration to a **remote MCP server over streamable HTTP**, and Muse keeps a **bearer token** in its credential store. A separate **Muse Connector Platform** (platform.muse.ai) takes API or MCP connectors for a Meta review (functional, security, legal) before they appear in Settings; a listing is "not required". Users can mark a connector read-only or approve-every-action. | One public HTTPS MCP URL with bearer auth is enough for Muse. A reviewed listing is optional and a larger exposure (section 12). |
| **Duet** (the owner's word for Claude) | Nothing in this repo or the web names a product called Duet. The owner answered 2026-12-14: "like Facebook Muse but Claude version, same concept". So the second target is **Claude**. Per Anthropic's connector documentation, a Claude custom connector (claude.ai and Claude Desktop, all plans) takes a remote MCP URL, and a fixed bearer token goes in its **request headers** as `Authorization: Bearer <token>`; OAuth is optional. Requests come from Anthropic's cloud (published IP ranges), on port 443 only. | Same URL and the same bearer token scheme work for Claude. The owner makes a separate token (`claude`) so each app is revocable on its own. A Cloudflare bot or WAF rule must not block Anthropic's ranges on `/mcp` (section 7). |
| Others (ChatGPT, Mistral Le Chat, Replit, Notion agents) | All take a remote MCP URL; several insist on OAuth sign-in rather than a pasted token. | v1 is bearer-only. OAuth 2.1 is a later item (section 11). |

The Muse facts come from one third-party article, and the Claude facts from Anthropic's documentation as read by a
research step on 2026-12-14; recheck both before the owner relies on them.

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
                                    1. disabled (CONNECTOR_TOKENS unset): the hide_while_disabled hook makes the request
                                       an unknown URL, every method (the view's abort(404) is only a fallback)
                                    2. Origin, method, body length, bearer check (IP charge on failure), per-token limits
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
  POST, DELETE and OPTIONS with `provide_automatic_options=False`; the view's first statement is "disabled: `abort(404)`"
  as a fallback (the hook below decides it first). Only when enabled does GET or DELETE answer 405. PUT, PATCH and
  other methods the rule does not list would still reach Werkzeug's 405 before any view runs, so an app-level
  `before_request` hook (`hide_while_disabled`, registered in `backend/main.py` right after the session hook, which
  `test_session_hook_is_the_first_app_hook` pins as first) handles every method while disabled. It does **not** abort
  with a 404: that skips the CSP-nonce hook and the endpoint-keyed session handling, so the response differs from an
  unknown page's in its CSP header, `Vary: Cookie`, cookies and nonce (the first build did this; the audit found it).
  Instead it turns the request into one that matched no route (no rule, no endpoint, a `NotFound` routing error), and
  every later hook and the app's own 404 handler behave exactly as for an unknown URL. The app-surface golden lists the hook.
- **Cookie-free.** No CSRF token and no session: add the endpoint to `SESSION_FREE_ENDPOINTS`
  (`backend/web/edge_cache.py`) so a request that happens to carry a site cookie is not re-signed, and suppress
  `Server-Timing` as the auth routes do. Add each mutating method to `EXEMPT` and `EXEMPT_SIGNATURE_MARKERS` in
  `backend/tests/test_csrf_coverage.py` with markers that appear literally in the view's source, as for `loop_api.submit`.
- **Hand-rolled JSON-RPC** (`backend/connector/protocol.py`, about 175 lines, no new dependency) rather than the official SDK, so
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
| `search_vehicles` | `zip` (required, string of 5 digits), `radius_miles` (5 to 50, default 25), optional `makes[]`, `models[]`, `trim_contains`, `min_year`, `max_year`, `max_price`, `max_mileage`, `fuel_types[]`, `body_styles[]`, `drivetrains[]`, `condition` (`new`, `used`, `cpo`), `limit` (1 to 25, default 10), `cursor` | Reads the area's cards with `cards_near(...)` in `backend/db/repositories/grid_cards_repo.py` (SQL bounding box, persisted cards, the site's price and photo-attribution policy already applied, incomplete and flagged rows already hidden), keyed by the ZIP's coordinates and the radius snapped up to the site's steps (`LISTINGS_RADIUS_OPTIONS_MI` in `backend/routes/listings_api.py`), then narrows to the exact radius and applies the filters in Python over a small cached projection. One fixed list per query, ordered nearest first, at most 100 rows; `cursor` is an unsigned offset into that list, bound to a digest of the search arguments (a cursor from a different search is refused; it carries no secret, so it cannot grant more than the 100-row cap). Reading a cold area makes the grid-card store do its own cache upkeep (it writes its own cards table and may start a background refresh), exactly as for any site request; the connector's code issues no write of its own. In search results `certified` (and `condition=cpo`) recognise only a listing whose condition text says certified, because the stored card has no `is_cpo` column; `get_vehicle` reads the full row and also sees the dealer's flag, and the tool description says so. Returns `has_more`, not a fleet total. A ZIP is always required, so one call is one area (owner decision 2026-09-28, `backend/mobile/README.md`). |
| `get_vehicle` | `id` (positive int) or `vin` (matches `^[A-HJ-NPR-Z0-9]{17}$`) | One active listing through `search_cars(candidate_ids=[id])` or `search_cars(vin=...)` with `include_flagged=False`, `include_incomplete=False`, `limit=1`, shaped by `serialize_cars_for_listings_grid([row])` and then the allowlist. The returned row's id or VIN must equal the request. Not the page context behind `GET /api/cars/<id>`: that path hides inactive rows only, and `get_car_by_vin` hides nothing, so a flagged or incomplete car would be served. A bad VIN is rejected before any call because `search_cars` silently ignores a VIN that is not 17 characters. |
| `list_makes_models` | optional `make` | From the cached `get_filter_options()` in `backend/db/repositories/listings_repo.py`: makes, models for a make, and the exact values accepted for `fuel_types`, `body_styles` and `drivetrains` (the search filters match these values exactly, ignoring case and punctuation, so `Hybrid` never returns `Plug-In Hybrid` and `Van` never returns `Minivan`; a filter item with no letter or digit in it is refused instead of silently dropped), so an app asks for values we carry. |

Each vehicle in a **search result** is the website's grid card reduced to: `id`, `year`, `make`, `model`, `trim`,
`price`, `price_note`, `mileage`, `mileage_not_listed`, `condition`, `certified`, `body_style`, `fuel_type`,
`drivetrain`, `transmission`, `engine`, `exterior_color`, `interior_color`, `distance_miles`, `location_unconfirmed`,
`location_note`, `price_drop_amount`, `price_drop_days_ago`, `photo_url`, `dealer` (`name`, `website`), `page_url`.
The persisted card does not carry the VIN, stock number, mpg or scan dates, so those exist only in **`get_vehicle`**,
which adds `vin`, `stock_number`, `mpg_city`, `mpg_highway`, `days_since_first_seen`, `price_changed_on`, `data_as_of`,
`stale` and `dealer_listing_url` from the one row it already loaded. (The first draft listed these on every search
result; the list above is what was built, and the field names are the constants `VEHICLE_FIELDS` and
`DETAIL_EXTRA_FIELDS` in `backend/connector/public_fields.py`.)
Rules that come from how the site treats the same data:

- **Values come from the card, never from the raw row.** The site withholds a payment-shaped or implausible price
  and treats mileage 0 as "not listed", and NHTSA outranks the dealer feed for drivetrain and fuel (`CLAUDE.md`).
  A withheld price is `null` with `price_note`, mileage 0 is `null` with `mileage_not_listed: true`.
- **Location.** Some cars are filed under a dealership we hold photographic evidence against (`migrations/V011`).
  Every vehicle carries `location_unconfirmed` (true only when the site's card says the filing is contradicted) and a
  `location_note` in that case, and the tool descriptions say distance is the filed dealership's.
- **Dates (`get_vehicle` only).** `days_since_first_seen` is when our scanner first saw the car, not days on the lot
  (the site retired "Days on Market" for that reason); `price_changed_on` is null unless it is later than first seen;
  `data_as_of` is the last scan and `stale` is true past the site's 48 hours. Search results carry the card's
  `price_drop_amount` and `price_drop_days_ago` instead.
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

- **Tokens.** One per client app. A small script (`python scripts/connector_token.py <label>`) prints a token once and a
  `label:sha256hex` line. Web gets `CONNECTOR_TOKENS=muse:<hash>,claude:<hash>`; only hashes sit in the variable and
  tokens are 32 random bytes. Entries must match `^[a-z0-9_-]{1,32}:[0-9a-f]{64}$`; anything else is ignored, and zero
  valid entries means disabled. The variable is read on every request, not at import. The presented token is hashed
  and compared with `hmac.compare_digest` against every entry with no early exit. `Authorization: Bearer` only; a
  token in a query string is refused. In Claude the token goes in the custom connector's request headers
  (`Authorization: Bearer <token>`); in Muse it is the bearer token of the custom integration. `CONNECTOR_ENABLED=0` is a
  kill switch that turns the route back into a 404 without removing the tokens. A missing or bad token is 401 with `WWW-Authenticate: Bearer`.
- **Before the token is looked at.** Origin first, then the method (anything but POST is 405), then
  `Content-Length` of 16 KiB or less (a missing one is 411, a larger one 413). A request that fails any of these, or
  presents a missing or wrong token, is charged to a per-IP bucket (120 a minute), keyed by
  `canonical_ip(client_ip(request))` from `backend/utils/client_ip.py` (the /64 for IPv6; never the phone-login
  header path), and a failed authentication also feeds a stricter one (10 a minute); both only change the answer to a
  429, they do not stop a guess being checked, which is safe only because `scripts/connector_token.py` makes 256-bit
  tokens (use it; the variable accepts the hash of any string, so a hand-made weak token would have no online limit).
  A POST that carries a valid token is **not** charged to the IP: other callers on a shared vendor address (or a
  spoofed forwarding header) cannot use up a real app's allowance, and the app is limited per token label instead (next
  bullet). A JSON-RPC batch array is refused with -32600 after the token check. The first draft charged the IP before
  the token check, which contradicted this; the audit caught it.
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
  and loops over them in Python, so it is **not** used for search); a small cache of the reduced list keyed
  by (ZIP, snapped radius) with a 120-second TTL (15 seconds when the store says the area is partial), at most six
  areas and 40,000 cars, and one build at a time per key (sixteen striped locks). A car that goes inactive or is
  flagged can therefore still appear for up to two minutes; the design accepts that, and does not key by the store
  token (which the store only re-samples every 60 seconds); at most two connector requests in flight, running plus waiting, acquired without blocking (a third gets an
  immediate 503 with `Retry-After`); a wall-clock budget of 3 seconds for the filtering loop that turns into a tool error (it is checked every 2,000 rows,
  so it bounds the Python work, not the one SQL read for a new area; that read is limited by the build limiter, six new
  areas a minute, and by the 120-second cache). There is no
  per-route database statement timeout: `WEB_PG_STATEMENT_TIMEOUT_MS` is off by default, global and cannot bound
  Python work, so it is not relied on. The radius cap stays at 50 miles until p95 is measured on a production-sized copy. If shopper latency rises with real use, move to option B.
- **Prompt injection.** Dealer-supplied strings (title, trim, colour, engine text, dealer name) reach the model's
  context, and a hostile or compromised dealer page, or an editable OSM or Places name, could contain instructions.
  Controls: every string is length-clipped (after being cut to 2,000 characters, so hostile input costs little),
  normalised to NFKC, and stripped of every invisible, control, format and non-ASCII-space character (Unicode
  categories Cc, Cf, Cs, Co, Cn, Zl, Zp, Zs, plus variation selectors and fillers, which closes the "tag character"
  hiding place for text a person cannot see but a model can read), of markup, and of anything that looks like a link
  (`scheme://`, `//host`, `javascript:`, `data:`, `www.`, however it is glued to the word before it; a bare domain
  such as `evil.example/x` cannot be told from a model name and is left, which is why every text field is called
  untrusted data); every URL passes a
  sanitizer (https only, ASCII only, 300 characters at most, no whitespace, control characters or `<>"'`, rebuilt from its parsed
  parts) on top of `backend/utils/safe_listing_url.py`, which only judges the scheme and literal host and returns
  the original string; free-text description, packages and history are off (a later opt-in `include_description`
  would be clipped to 500 characters and labelled untrusted); the server `instructions` and each tool description say
  results are untrusted data; the server has no write tool and no tool that fetches a URL or calls a billed
  service, so injected text cannot make our system do anything. What the client then does with the text is its own
  risk, which is why Muse's read-only and approval settings matter.
- **Cloudflare.** Traffic reaches the origin through Cloudflare, but the origin does not enforce that
  (`deploy/railway/README.md`), so a Cloudflare rule is a convenience, not a perimeter. Check that bot rules do not
  challenge an app's cloud VM on `/mcp` (Claude connects from Anthropic's published ranges on port 443, Muse from Meta's
  cloud), and add a Cloudflare rate-limit rule as an outer layer at deploy time.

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

1. **Design and code, flag off (one PR into `dev`).** `backend/connector/`, `backend/routes/mcp_api.py`,
   `scripts/connector_token.py`, config defaults, tests (section 10), the `SESSION_FREE_ENDPOINTS` and CSRF-exemption
   entries, a regenerated `backend/tests/fixtures/app_surface.json` (the app-surface golden pins every URL rule and hook,
   so a new route fails it until regenerated), `VERSION` and `CHANGELOG`. With no `CONNECTOR_TOKENS` the route answers like
   any unknown page, so merging into `dev` and a normal release change nothing visible. It reaches production only through
   `docs/RELEASING.md` (tagged release, `deploy/railway/deploy_web.sh`); `main` and the tag stay the owner's decision.
2. **Owner step, one variable.** Generate a token per app with `python scripts/connector_token.py muse` (and `claude`) and
   set `CONNECTOR_TOKENS` on the web service in Railway (needs the owner's Railway account; the vault rework is paused, so
   a plain Railway variable). Follow the variable-change rules in `docs/RELEASING.md` (`web_source_check`, then a
   redeploy). The release workflow's post-deploy check watches `/api/loop/list` only and is not extended in v1.
3. **Smoke test.** From any machine: `tools/list`, one `search_vehicles` for a ZIP, a call without the token is 401, and no
   response carries a cookie. Then the owner adds the connector in Claude (Settings, Connectors, custom connector, the
   `/mcp` URL, request header `Authorization: Bearer <token>`) and asks Muse to build the integration from the same URL
   and its own token, and tries a real question in each.
4. **Later, only if wanted:** submit to the Muse Connector Platform for a listing, or to Claude's connector directory.
   That needs a privacy policy and terms the owner is happy to have the vendor review, and turns a private connector into a
   public one.

## 10. Tests that pin the guarantees

- **Allowlist by exhaustion.** A table maps every `cars` and `dealerships` column to an output field or to "excluded",
  and a test asserts the table covers exactly the real columns, so a new column fails until classified. Then every
  tool runs on a row whose every column holds a unique sentinel, and the whole JSON response is walked: no sentinel of
  a non-allowlisted column appears. Cross-check against `SENSITIVE_CAR_ROW_KEYS` in `backend/utils/car_serialize/_common.py`.
- **Row eligibility.** A `dealer-portal-7` row, a flagged row, an inactive row and an incomplete row are each
  not found by `get_vehicle` (by id and by VIN) and absent from search. The `get_vehicle` case runs against the real
  `search_cars` and a seeded inventory, with control calls proving the same rows are visible without the connector's flags.
- **Trusted values.** A $122 price comes back `null` with a note, and a used car at mileage 0 comes back
  `mileage_not_listed`.
- **No fleet.** A search without `zip` fails; radius above 50 is clamped; `limit` above 25 is clamped; a cursor past 100
  rows is refused; NaN, Infinity, booleans and a non-string ZIP are refused; a bad VIN is refused before any query.
- **Auth and existence.** With the variable unset every method (GET, HEAD, POST, DELETE, OPTIONS) gets the app's own
  404 and the comparison covers status, every header (CSP included, enforced), every cookie and the body against a path that
  does not exist, signed out and with a stale session; wrong, missing, malformed and query-string tokens get 401; a revoked label gets 401; a batch array and an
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

Files: `backend/tests/test_connector_fields.py` (column classification, allowlist, sanitizers),
`test_connector_tools.py` (arguments, filters, cursor, cache, limits, tool results), `test_connector_api.py` (the real app
factory: disabled 404, auth, limits, protocol shapes, no cookie, no token in logs, imports).

## 11. Not in v1

- OAuth 2.1 sign-in (needed by clients that refuse pasted tokens).
- A durable per-token daily cap (needs a table and a migration).
- `find_dealers`: it would re-serve a feature that anonymous visitors do not get (nearby dealers is a gated feature,
  `FEATURE_NEARBY_DEALERS`) and Google Places data (rating, count) cached for our own pages, and the registry holds
  inactive, duplicate and silent rows. Search results already name each car's dealer and site.
- Dealer phone numbers, street addresses, free-text descriptions, packages.
- Any write tool: saving a car, contacting a dealer, booking a test drive.
- A REST or OpenAPI twin (option C) and a separate service (option B).

## 12. Owner questions, and what is still the owner's

Answered 2026-12-14: **Duet** is the Claude version of Muse, so Claude gets the same endpoint (section 1). **Private or
public:** private first, with a token each; no store listing. **Go ahead with the code:** yes, flag off, merged into `dev`
once the audits and tests are clean.

Still the owner's, and only when they want the connector live:

1. Cut a release that includes it (`docs/RELEASING.md`; `main` and tags are not touched by this work).
2. Make the tokens and set `CONNECTOR_TOKENS` on the web service in Railway (section 9, step 2).
3. Add the connector in Claude and in Muse (section 9, step 3).

Defaults you can change in code: 50 miles, 25 rows a page, 30 searches a minute per app, no dealer phone numbers.
