/**
 * Listings ZIP / scope / URL-state parsing: the "zip|radius" scope key the
 * loaded inventory must match, the radius clamp, the cars API URL and error
 * shape, car-link ZIP rewriting, and page / per-page parsing.
 *
 * Pure helpers extracted from main.js (2026-10-01 monolith audit, F1). They
 * attach to window.DSL; main.js reads the inputs (ZIP box, radius select,
 * location.search, localStorage) and passes the values in. Uses
 * SC.isValidUsZip from sc-helpers.js (resolved at call time).
 * Unit tests: backend/tests/js/listings_*.test.js.
 */
(function (root) {
    const DSL = (root.DSL = root.DSL || {});

    function clampListingsRadius(raw) {
        const n = parseFloat(raw);
        if (!Number.isFinite(n)) return 50;
        return Math.max(5, Math.min(250, n));
    }

    /** "zip|radius" the loaded ALL_CARS must match ("" without a valid ZIP). */
    function listingsCarsScopeKey(zip, radiusRaw) {
        if (!SC.isValidUsZip(zip)) return "";
        return `${zip.trim()}|${clampListingsRadius(radiusRaw)}`;
    }

    /** Cache key for the radius-scoped row set ("" when ZIP or radius is missing). */
    function listingsRadiusFilterKey(zip, radiusRaw) {
        const radiusMi = parseFloat(radiusRaw) || null;
        if (!SC.isValidUsZip(zip) || !radiusMi) return "";
        return `${zip.trim()}|${radiusMi}`;
    }

    /** GET URL for a "zip|radius" scope (the dealer scope's URL comes from the page). */
    function listingsCarsUrl(scope) {
        const parts = String(scope || "").split("|");
        return `/api/listings/cars?zip=${encodeURIComponent(parts[0] || "")}`
            + `&radius=${encodeURIComponent(parts[1] || "")}`;
    }

    /**
     * GET URL for one page of a "zip|radius" scope: the area's first cards, in the whole-area
     * body's order, without waiting for that body (see main.js loadProvisionalFirstPage).
     */
    function listingsPageUrl(scope, page, perPage) {
        const parts = String(scope || "").split("|");
        return `/api/listings/page?zip=${encodeURIComponent(parts[0] || "")}`
            + `&radius=${encodeURIComponent(parts[1] || "")}`
            + `&page=${encodeURIComponent(page)}&per_page=${encodeURIComponent(perPage)}`;
    }

    const PLAIN_VIEW_LISTS = [
        "makesFilter", "models", "trims", "fuels", "cyls", "trans", "drives",
        "inductions", "bodies", "extColors", "intColors", "pkgs",
    ];

    /**
     * True when the grid the shopper is about to get is the plain area: a valid ZIP, no facet,
     * no search text, no dealer subset, the default sort, not a dealership page. Only then is
     * the first page of the area (in the server's order) exactly the first page the client draws
     * once the whole area has loaded, so it may stand in for it meanwhile.
     * `v`: { validZip, dealerScope, query, sortMode, dealerSubset, hiddenDealers, facets }
     * where `facets` is main.js collectFacetFilterState(). A shopper who has hidden dealerships
     * gets the full client path (the server answers that shopper privately, and the client
     * filters the area itself), so the stand-in page is for everyone else.
     */
    function plainAreaView(v) {
        if (!v || !v.validZip || v.dealerScope || v.dealerSubset || v.hiddenDealers) return false;
        if (String(v.query || "").trim()) return false;
        if (v.sortMode && v.sortMode !== "relevance") return false;
        const f = v.facets;
        if (!f) return false;
        for (const k of PLAIN_VIEW_LISTS) {
            if (!Array.isArray(f[k]) || f[k].length) return false;
        }
        // null = no limit chosen; anything else (a number, NaN, a stray string) is a filter.
        if (f.maxPrice != null || f.maxMileage != null) return false;
        if (f.inventoryCondition || f.cpoOnly) return false;
        return true;
    }

    /**
     * A string that is equal for two views exactly when they would draw the same page of cars:
     * the area ("zip|radius"), search text, sort, page size, dealer subset and every facet.
     * main.js compares it against the view the server page was drawn for, to tell whether a
     * server-rendered page still stands for what the shopper now asks. Pure; the order of the
     * dealer ids does not matter, a NaN limit is told apart from "no limit".
     */
    function areaViewSignature(v) {
        if (!v) return "";
        const ids = Array.isArray(v.dealerSubset) ? v.dealerSubset.map(String).sort() : [];
        return JSON.stringify(
            [
                String(v.scope || ""),
                String(v.query || "").trim(),
                v.sortMode || "relevance",
                Number(v.perPage) || 0,
                ids,
                v.facets || null,
            ],
            (k, val) => (typeof val === "number" && !Number.isFinite(val) ? "NaN" : val)
        );
    }

    function listingsCarsError(code) {
        const err = new Error(code || "cars fetch failed");
        err.code = code || "fetch_failed";
        return err;
    }

    /** What the search-form ZIP inputs hold: digits only, at most five. */
    function zipDigits(value) {
        return String(value || "").replace(/\D/g, "").slice(0, 5);
    }

    /** A result-card link carrying the shopper's ZIP; null when `href` is not a /car/<id> link. */
    function carHrefWithZip(href, zip) {
        const m = String(href || "").match(/^\/car\/(\d+)/);
        if (!m) return null;
        return `/car/${m[1]}?zip_code=${encodeURIComponent(zip)}`;
    }

    /** Backoff before refetching a `partial` scoped payload (try 0 -> 3 s, capped at 30 s). */
    function partialRefetchDelayMs(tries) {
        return Math.min(30000, 3000 * Math.pow(2, tries));
    }

    /** ?page= from a location.search string (1 when absent or invalid). */
    function pageFromSearch(search) {
        const p = parseInt(new URLSearchParams(search).get("page"), 10);
        return Number.isFinite(p) && p > 0 ? p : 1;
    }

    const PER_PAGE_CHOICES = [12, 24, 48];

    /** The per-page select's value as a number, or `fallback` if it is not a choice. */
    function normalizePerPage(raw, fallback) {
        return PER_PAGE_CHOICES.includes(raw) ? raw : fallback;
    }

    /** Initial per-page: the URL's ?per_page= wins, then this browser's saved choice. */
    function pickPerPage(urlPp, saved, fallback) {
        return PER_PAGE_CHOICES.includes(urlPp) ? urlPp : (PER_PAGE_CHOICES.includes(saved) ? saved : fallback);
    }

    DSL.clampListingsRadius = clampListingsRadius;
    DSL.listingsCarsScopeKey = listingsCarsScopeKey;
    DSL.listingsRadiusFilterKey = listingsRadiusFilterKey;
    DSL.listingsCarsUrl = listingsCarsUrl;
    DSL.listingsPageUrl = listingsPageUrl;
    DSL.plainAreaView = plainAreaView;
    DSL.areaViewSignature = areaViewSignature;
    DSL.listingsCarsError = listingsCarsError;
    DSL.zipDigits = zipDigits;
    DSL.carHrefWithZip = carHrefWithZip;
    DSL.partialRefetchDelayMs = partialRefetchDelayMs;
    DSL.pageFromSearch = pageFromSearch;
    DSL.normalizePerPage = normalizePerPage;
    DSL.pickPerPage = pickPerPage;
})(window);
