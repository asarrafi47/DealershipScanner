"""The page manifest for the mobile-browser audit (docs/MOBILE_BROWSER.md).

One entry per page the site serves to a browser, with the account it is drawn as and the states
(menu open, filters open, tab selected) worth looking at on a phone. ``build(fx)`` takes the fixture
that ``seed.py`` writes (car ids, dealer keys, signed session cookies), so ids are never hard-coded.

Add a page here when a route is added; ``audit.py --list`` prints what is covered, and
``audit.py --check-routes`` lists GET routes that are not in the manifest.

A variant with "mobile_only": True is skipped at desktop widths (the menu button does not exist there).
An action is a tuple: ("click", selector) | ("click_if", selector) | ("fill_if", selector, text) | ("wait_for", selector) | ("post_json", url, body) | ("fill", selector, text) | ("wait", ms) |
("press", selector, key) | ("scroll_to", selector).
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Page:
    id: str  # file-name safe, unique
    path: str
    role: str = "guest"  # guest | free | premium | admin | dealer | devconsole
    group: str = "public"  # public | account | auth | legal | car | dealer | admin | dev
    wait: str | None = None  # a selector that proves the page has drawn its data
    variants: list[dict] = field(default_factory=list)  # [{"name": "nav", "actions": [...]}]
    actions: list = field(default_factory=list)  # run after load, before the state is captured (all variants)
    setup: list = field(default_factory=list)  # actions run on /health before the page loads
    expect_status: int = 200
    note: str = ""
    heavy: bool = False  # a page of thousands of rows: left out unless --pages names it or --include-heavy is given


NAV_OPEN = ("click", "#app-sidebar-toggle")


def build(fx: dict) -> list[Page]:
    car = fx["car_id"]
    z = fx.get("zip", "92618")
    cmp_ids = ",".join(str(i) for i in fx["compare_ids"])
    listings_q = "/listings"
    # The ZIP goes in through the page's own form (the geo POST is CSRF-protected).
    geo = [("fill_if", "#listings-start-prompt-zip-input", z), ("click_if", "#listings-start-prompt-zip-submit"),
           ("wait_for", ".result-card")]
    pages: list[Page] = [
        # ---- public ----
        Page("home-guest", "/", "guest", "public"),
        Page("home-free", "/home", "free", "account", variants=[{"name": "nav-open", "actions": [NAV_OPEN], "mobile_only": True}]),
        Page("home-premium", "/home", "premium", "account"),
        Page("listings-guest", listings_q, "guest", "public", wait=".result-card", actions=geo,
             variants=[{"name": "nav-open", "actions": [NAV_OPEN], "mobile_only": True},
                       {"name": "filters-open", "actions": [("click", "button:has-text('Filters')"), ("wait", 600)], "mobile_only": True}]),
        Page("listings-free", listings_q, "free", "account", wait=".result-card", actions=geo),
        Page("find-dealers", "/find-dealers", "guest", "dealer"),
        # After a ZIP search the page draws the map and one list row per dealer (markup built in find_dealers.js).
        Page("find-dealers-results", "/find-dealers", "guest", "dealer", wait=".find-dealers-list-item",
             actions=[("click", "label.find-dealers-mode-tab:has(input[value=zip])"),
                      ("fill", "#find-dealers-zip", z), ("click", "#find-dealers-submit"),
                      ("wait_for", ".find-dealers-list-item"), ("wait", 800)]),
        Page("nhtsa-recalls", "/nhtsa-recalls", "guest", "public"),
        Page("premium", "/premium", "guest", "public"),
        Page("premium-free", "/premium", "free", "account"),
        Page("billing-required", "/billing/required", "free", "account"),
        Page("billing-success", "/billing/success", "free", "account", expect_status=0),
        Page("not-found", "/this-page-does-not-exist", "guest", "public", expect_status=404),
        # ---- car ----
        Page("car-guest", f"/car/{car}", "guest", "car", variants=[
            {"name": "tab-specs", "actions": [("click_if", "#car-tab-specs")]},
            {"name": "tab-options", "actions": [("click_if", "#car-tab-options")]},
            {"name": "tab-history", "actions": [("click_if", "#car-tab-history")]},
            {"name": "tab-dealership", "actions": [("click_if", "#car-tab-dealership"), ("wait", 800)]},
            {"name": "tab-comments", "actions": [("click_if", "#car-tab-comments")]},
            {"name": "nav-open", "actions": [NAV_OPEN], "mobile_only": True},
        ]),
        Page("car-premium", f"/car/{car}", "premium", "car", variants=[
            {"name": "tab-specs", "actions": [("click_if", "#car-tab-specs")]},
            {"name": "tab-options", "actions": [("click_if", "#car-tab-options")]},
        ]),
        # The native iOS app (ios/) shows these two inside a WKWebView with ?embed=1 and no site chrome.
        Page("car-embed", f"/car/{car}?embed=1", "premium", "car"),
        Page("premium-embed", "/premium?embed=1", "free", "account"),
        Page("car-long-title", f"/car/{fx['car_id_long_title']}", "guest", "car"),
        Page("car-no-photo", f"/car/{fx['car_id_no_photo']}", "guest", "car"),
        Page("car-no-price", f"/car/{fx['car_id_no_price']}", "guest", "car"),
        Page("car-ev", f"/car/{fx['car_id_ev']}", "free", "car"),
        Page("compare", f"/compare?ids={cmp_ids}", "guest", "car"),
        Page("compare-empty", "/compare", "guest", "car"),
        # ---- dealership ----
        Page("dealership", f"/dealership/{fx['dealer_key']}", "guest", "dealer", variants=[
            {"name": "nav-open", "actions": [NAV_OPEN], "mobile_only": True}]),
        Page("dealership-long-name", f"/dealership/{fx['dealer_key_long']}", "guest", "dealer"),
        # ---- account ----
        Page("dashboard-free", "/dashboard", "free", "account"),
        Page("dashboard-premium", "/dashboard", "premium", "account"),
        Page("account-profile", "/account/profile", "free", "account"),
        Page("account-billing", "/account/billing", "free", "account"),
        Page("account-password", "/account/password", "free", "account"),
        # ---- sign in / up ----
        Page("login", "/login", "guest", "auth"),
        Page("login-phone", "/login/phone", "guest", "auth"),
        Page("login-phone-code", "/login/phone/code", "guest", "auth", expect_status=0),
        Page("register", "/register", "guest", "auth"),
        Page("forgot-password", "/forgot-password", "guest", "auth"),
        Page("reset-password", "/reset-password", "guest", "auth", expect_status=0),
        Page("verify-email", "/verify-email", "guest", "auth", expect_status=0),
        Page("staff-login", "/staff/login", "guest", "auth"),
        Page("dealer-login", "/dealer/login", "guest", "auth"),
        Page("dealer-register", "/dealer/register", "guest", "auth"),
        # ---- legal ----
        Page("privacy", "/privacy", "guest", "legal"),
        Page("terms", "/terms", "guest", "legal"),
        Page("sms-consent", "/sms-consent", "guest", "legal"),
        # ---- dealer portal ----
        Page("inventory-dashboard", "/inventory", "dealer", "dealer", expect_status=0),
        Page("inventory-listings", "/inventory/listings", "dealer", "dealer", expect_status=0),
        # ---- site admin ----
        Page("admin-home", "/admin/", "admin", "admin", expect_status=0, note="an admin is redirected to the site hub"),
        Page("admin-store", "/admin/?store=1", "admin", "admin", expect_status=0, note="the store dashboard (admin/dashboard.html)"),
        Page("admin-site", "/admin/site", "admin", "admin", expect_status=0),
        Page("admin-users", "/admin/users", "admin", "admin", expect_status=0),
        Page("admin-users-new", "/admin/users/new", "admin", "admin", expect_status=0),
        Page("admin-dealers", "/admin/dealers", "admin", "admin", expect_status=0),
        Page("admin-inventory", "/admin/inventory", "admin", "admin", expect_status=0),
        Page("admin-inventory-detail", f"/admin/inventory/{car}", "admin", "admin", expect_status=0),
        Page("admin-scans", "/admin/scans", "admin", "admin", expect_status=0),
        Page("admin-scanner-ops", "/admin/scanner-ops", "admin", "admin", expect_status=0),
        Page("admin-data-quality", "/admin/data-quality", "admin", "admin", expect_status=0),
        Page("admin-attribution", "/admin/attribution", "admin", "admin", expect_status=0),
        Page("admin-reviews", "/admin/reviews", "admin", "admin", expect_status=0),
        Page("admin-chat-usage", "/admin/chat-usage", "admin", "admin", expect_status=0),
        # ---- developer consoles ----
        Page("dev-manifest-login", "/dev/manifest/login", "guest", "dev", expect_status=0),
        Page("dev-manifest", "/dev/manifest", "devconsole", "dev", expect_status=0, heavy=True,
             note="lists every dealer in dealers.json: minutes to render on a phone"),
        Page("dev-login", "/dev/login", "guest", "dev", expect_status=0),
        Page("dev-register", "/dev/register", "guest", "dev", expect_status=0),
        Page("dev-dashboard", "/dev/", "admin", "dev", expect_status=0),
        Page("dev-scan-lab", "/dev/scan-lab", "admin", "dev", expect_status=0),
        Page("dev-scan-lab-db", "/dev/scan-lab/db", "admin", "dev", expect_status=0),
        Page("dev-scan-lab-listings", "/dev/scan-lab/listings", "admin", "dev", expect_status=0),
        Page("dev-scan-lab-car", f"/dev/scan-lab/car/{car}", "admin", "dev", expect_status=0),
    ]
    return pages
