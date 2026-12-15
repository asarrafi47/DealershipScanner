"use strict";
/**
 * Regression tests for the frontend audit bundle G_frontend (FE-01 .. FE-12).
 *
 * Each test drives the real script from frontend/static (or the inline script of the
 * real template) inside a node:vm context with a small DOM stub, so it runs against the
 * code the browser gets. Only node is needed (no npm install, no network).
 */
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { loadStatic, STATIC_DIR } = require("./_load.js");
const { renderTrayHtml } = require("./_compare_tray_harness.js");

const TEMPLATES_DIR = path.resolve(STATIC_DIR, "..", "templates");

// ---------------------------------------------------------------------------
// shared stubs
// ---------------------------------------------------------------------------

/** One microtask-queue flush per await: enough for a fetch().then().then() chain. */
async function flush(times) {
    for (let i = 0; i < (times || 6); i++) await new Promise((r) => setImmediate(r));
}

/** A loose DOM element stand-in: records listeners, attributes and classes; never throws. */
function stubEl(id, extra) {
    const listeners = {};
    const classes = new Set();
    const el = {
        id: id || "",
        tagName: "DIV",
        hidden: false,
        disabled: false,
        value: "",
        textContent: "",
        innerHTML: "",
        style: {},
        dataset: {},
        attrs: {},
        children: [],
        classList: {
            add: (...c) => c.forEach((x) => classes.add(x)),
            remove: (...c) => c.forEach((x) => classes.delete(x)),
            contains: (c) => classes.has(c),
            toggle: (c, force) => {
                const on = force === undefined ? !classes.has(c) : !!force;
                if (on) classes.add(c);
                else classes.delete(c);
                return on;
            },
        },
        addEventListener(type, fn, capture) {
            (listeners[type] = listeners[type] || []).push({ fn, capture: !!capture });
        },
        removeEventListener() {},
        fire(type, ev) {
            const e = Object.assign({ target: el, preventDefault() {}, stopPropagation() {} }, ev || {});
            (listeners[type] || []).forEach((l) => l.fn(e));
        },
        listenersOf: (type) => listeners[type] || [],
        setAttribute(k, v) {
            el.attrs[k] = String(v);
        },
        getAttribute(k) {
            return Object.prototype.hasOwnProperty.call(el.attrs, k) ? el.attrs[k] : null;
        },
        removeAttribute(k) {
            delete el.attrs[k];
        },
        appendChild(c) {
            el.children.push(c);
            return c;
        },
        querySelector: () => null,
        querySelectorAll: () => [],
        closest: () => null,
        matches: () => false,
        focus() {},
        remove() {},
        scrollIntoView() {},
    };
    return Object.assign(el, extra || {});
}

/** A canvas 2d context that accepts every call and property write. */
function noopCtx() {
    return new Proxy(
        {},
        {
            get: (t, k) => (k in t ? t[k] : () => ({ addColorStop() {}, width: 10 })),
            set: (t, k, v) => {
                t[k] = v;
                return true;
            },
        }
    );
}

/** Run scripts from frontend/static into a fresh context built from `props`. */
function runStatic(files, props) {
    const sandbox = Object.assign(
        { URL, URLSearchParams, console, setTimeout, clearTimeout, Promise, JSON, Math, Number, String, Set, Map, Array, Object },
        props || {}
    );
    sandbox.window = sandbox;
    vm.createContext(sandbox);
    for (const f of files) {
        vm.runInContext(fs.readFileSync(path.join(STATIC_DIR, f), "utf8"), sandbox, { filename: f });
    }
    return sandbox;
}

/** The text of the first inline <script> after `marker` in a template, Jinja expressions replaced. */
function inlineScript(templateRel, marker, replacements) {
    const html = fs.readFileSync(path.join(TEMPLATES_DIR, templateRel), "utf8");
    const at = html.indexOf(marker);
    assert.ok(at >= 0, "inline script marker not found in " + templateRel);
    const open = html.lastIndexOf("<script", at);
    const start = html.indexOf(">", open) + 1;
    let code = html.slice(start, html.indexOf("</script>", start));
    for (const [from, to] of Object.entries(replacements || {})) {
        assert.ok(code.includes(from), "expression not found: " + from);
        code = code.split(from).join(to);
    }
    assert.ok(!code.includes("{{"), "unreplaced template expression: " + (code.match(/\{\{[^}]*\}\}/) || [""])[0]);
    return code;
}

// ---------------------------------------------------------------------------
// FE-01: compare tray thumbnail markup
// ---------------------------------------------------------------------------

test("FE-01: the tray thumbnail style attribute is closed before aria-hidden", () => {
    const html = renderTrayHtml([{ id: 7, title: "2020 Honda Civic", image: "https://cdn.example.com/x.jpg" }]);
    assert.ok(
        html.includes(
            '<span class="compare-tray__slot-thumb" style="background-image:url(\'https://cdn.example.com/x.jpg\')" aria-hidden="true"></span>'
        ),
        html
    );
    // Every attribute value is closed: the thumb tag holds an even number of double quotes.
    const thumb = /<span class="compare-tray__slot-thumb"[^>]*>/.exec(html)[0];
    assert.equal(thumb.split('"').length % 2, 1, thumb);
});

test("FE-01: a car without an image gets a bare thumbnail", () => {
    const html = renderTrayHtml([{ id: 8, title: "No photo", image: "" }]);
    assert.ok(html.includes('<span class="compare-tray__slot-thumb" aria-hidden="true"></span>'), html);
});

// ---------------------------------------------------------------------------
// FE-02: data-confirm replaces inline onsubmit confirm()
// ---------------------------------------------------------------------------

function loadConfirmForms(confirmAnswer) {
    const registered = [];
    const asked = [];
    runStatic(["confirm_forms.js"], {
        document: { addEventListener: (type, fn, capture) => registered.push({ type, fn, capture }) },
        confirm: (msg) => {
            asked.push(msg);
            return confirmAnswer;
        },
    });
    return { registered, asked };
}

function submitEvent(attr) {
    return {
        defaultPrevented: false,
        preventDefault() {
            this.defaultPrevented = true;
        },
        target: { getAttribute: (k) => (k === "data-confirm" && attr != null ? attr : null) },
    };
}

test("FE-02: a cancelled data-confirm form submit is prevented", () => {
    const { registered, asked } = loadConfirmForms(false);
    assert.equal(registered.length, 1);
    assert.equal(registered[0].type, "submit");
    assert.equal(registered[0].capture, true);
    const ev = submitEvent("Delete user #3 (bob)?");
    registered[0].fn(ev);
    assert.deepEqual(asked, ["Delete user #3 (bob)?"]);
    assert.equal(ev.defaultPrevented, true);
});

test("FE-02: a confirmed data-confirm form submit goes through", () => {
    const { registered, asked } = loadConfirmForms(true);
    const ev = submitEvent("Remove this photo?");
    registered[0].fn(ev);
    assert.deepEqual(asked, ["Remove this photo?"]);
    assert.equal(ev.defaultPrevented, false);
});

test("FE-02: forms without data-confirm are never prompted", () => {
    const { registered, asked } = loadConfirmForms(false);
    const ev = submitEvent(null);
    registered[0].fn(ev);
    assert.deepEqual(asked, []);
    assert.equal(ev.defaultPrevented, false);
});

// ---------------------------------------------------------------------------
// FE-12: listing card photo fallback without an inline handler
// ---------------------------------------------------------------------------

function cardDsl() {
    return loadStatic(["ds_core.js", "sc-helpers.js", "listings/card.js"]).DSL;
}

test("FE-12: the card <img> carries no inline onerror handler", () => {
    const D = cardDsl();
    const html = D.renderCardHtml(
        { id: 7, make: "Honda", model: "Accord", title: "2021 Honda Accord", gallery: ["https://cdn.example.com/a.jpg"] },
        new Set(),
        [],
        { loggedIn: false, zipForUrl: "", distanceMiles: null }
    );
    assert.ok(html.includes('class="result-image"'));
    assert.ok(!/\sonerror\s*=/i.test(html), "inline onerror would be blocked by the production CSP");
});

function imgEvent(img) {
    return { target: img };
}

function fakeImg(cls, src) {
    return { tagName: "IMG", classList: { contains: (c) => c === cls }, dataset: {}, src };
}

test("FE-12: a failed result image is swapped for the placeholder once", () => {
    const D = cardDsl();
    const grid = stubEl("results-grid");
    D.wireCardImageFallback(grid);
    const [listener] = grid.listenersOf("error");
    assert.ok(listener, "an error listener is registered on the grid");
    assert.equal(listener.capture, true, "image errors do not bubble: capture is required");

    const img = fakeImg("result-image", "https://cdn.example.com/dead.jpg");
    listener.fn(imgEvent(img));
    assert.equal(img.src, "/static/placeholder.svg");
    // The placeholder itself failing must not loop.
    img.src = "broken-placeholder";
    listener.fn(imgEvent(img));
    assert.equal(img.src, "broken-placeholder");
});

test("FE-12: only result images are touched by the fallback", () => {
    const D = cardDsl();
    const grid = stubEl("results-grid");
    D.wireCardImageFallback(grid);
    const [listener] = grid.listenersOf("error");
    const other = fakeImg("avatar", "https://cdn.example.com/a.jpg");
    listener.fn(imgEvent(other));
    assert.equal(other.src, "https://cdn.example.com/a.jpg");
    const notImg = { tagName: "SCRIPT", classList: { contains: () => true }, dataset: {}, src: "x" };
    listener.fn(imgEvent(notImg));
    assert.equal(notImg.src, "x");
});

// ---------------------------------------------------------------------------
// FE-05: comment Report must not claim success on a failed request
// ---------------------------------------------------------------------------

/** A tiny element tree: enough for ds_comments.js to build a widget and render a thread. */
function treeEl(tag) {
    const listeners = {};
    const classes = new Set();
    let text = "";
    const el = {
        tagName: String(tag).toUpperCase(),
        children: [],
        parentNode: null,
        attrs: {},
        hidden: false,
        style: {},
        innerHTML: "",
        offsetParent: null,
        classList: {
            toggle: (c, force) => {
                const on = force === undefined ? !classes.has(c) : !!force;
                if (on) classes.add(c);
                else classes.delete(c);
            },
            add: (c) => classes.add(c),
            remove: (c) => classes.delete(c),
            contains: (c) => classes.has(c),
        },
        set className(v) {
            classes.clear();
            String(v)
                .split(/\s+/)
                .filter(Boolean)
                .forEach((c) => classes.add(c));
        },
        get className() {
            return [...classes].join(" ");
        },
        get childNodes() {
            return el.children;
        },
        get firstChild() {
            return el.children[0] || null;
        },
        set textContent(v) {
            text = String(v);
            el.children = [];
        },
        get textContent() {
            return el.children.length ? el.children.map((c) => c.textContent).join("") : text;
        },
        appendChild(c) {
            c.parentNode = el;
            el.children.push(c);
            return c;
        },
        insertBefore(c, ref) {
            c.parentNode = el;
            const at = ref ? el.children.indexOf(ref) : -1;
            if (at < 0) el.children.push(c);
            else el.children.splice(at, 0, c);
            return c;
        },
        remove() {},
        setAttribute(k, v) {
            el.attrs[k] = String(v);
        },
        getAttribute(k) {
            return Object.prototype.hasOwnProperty.call(el.attrs, k) ? el.attrs[k] : null;
        },
        addEventListener(type, fn) {
            (listeners[type] = listeners[type] || []).push(fn);
        },
        click() {
            (listeners.click || []).forEach((fn) => fn({ preventDefault() {}, target: el }));
        },
    };
    return el;
}

function findAll(root, pred, out) {
    const found = out || [];
    if (pred(root)) found.push(root);
    root.children.forEach((c) => findAll(c, pred, found));
    return found;
}

async function commentWidget(flagResponse) {
    const mount = treeEl("div");
    mount.attrs["data-comments-scope"] = "car";
    mount.attrs["data-comments-target"] = "42";
    mount.attrs["data-comments-logged-in"] = "1";
    const flagCalls = [];
    const doc = {
        readyState: "complete",
        createElement: treeEl,
        createTextNode: (t) => Object.assign(treeEl("#text"), { textContent: t }),
        querySelectorAll: (sel) => (sel === ".ds-comments" ? [mount] : []),
        addEventListener() {},
        body: treeEl("body"),
    };
    const fetchStub = (url, opts) => {
        if (opts && opts.method === "POST" && /\/flag$/.test(url)) {
            flagCalls.push(url);
            return flagResponse();
        }
        return Promise.resolve({
            ok: true,
            status: 200,
            json: async () => ({
                ok: true,
                comments: [{ id: 5, body_html: "hi", created_at: "2026-01-01T00:00:00Z", is_mine: false, attachments: [] }],
            }),
        });
    };
    const win = runStatic(["ds_comments.js"], {
        document: doc,
        fetch: fetchStub,
        DS: { csrfToken: () => "tok" },
        Date,
    });
    win.__DS_loadCommentsIn(null);
    await flush();
    const tools = findAll(mount, (n) => n.className.includes("ds-comments__item-tools"))[0];
    assert.ok(tools, "the comment row has a tools block");
    const report = tools.children[0];
    assert.equal(report.textContent, "Report");
    const status = findAll(mount, (n) => n.className.includes("ds-comments__status"))[0];
    return { tools, report, status, flagCalls };
}

test("FE-05: a 429 on Report does not show 'Reported' and leaves the button for a retry", async () => {
    const w = await commentWidget(() => Promise.resolve({ ok: false, status: 429, json: async () => ({ ok: false }) }));
    w.report.click();
    await flush();
    assert.equal(w.flagCalls.length, 1);
    assert.ok(!/Reported/.test(w.tools.textContent), w.tools.textContent);
    assert.equal(w.tools.children[0], w.report, "the Report button is still there");
    assert.match(w.status.textContent, /Could not send/);
});

test("FE-05: a network failure on Report says so instead of failing silently", async () => {
    const w = await commentWidget(() => Promise.reject(new Error("offline")));
    w.report.click();
    await flush();
    assert.ok(!/Reported/.test(w.tools.textContent));
    assert.match(w.status.textContent, /Could not send/);
});

test("FE-05: a 200 on Report still confirms", async () => {
    const w = await commentWidget(() => Promise.resolve({ ok: true, status: 200, json: async () => ({ ok: true }) }));
    w.report.click();
    await flush();
    assert.equal(w.tools.textContent, "Reported — thanks.");
});

// ---------------------------------------------------------------------------
// FE-09: depreciation mileage uses the real calendar year
// ---------------------------------------------------------------------------

function helpersAt(isoNow) {
    const RealDate = Date;
    const fixed = new RealDate(isoNow).getTime();
    class FakeDate extends RealDate {
        constructor(...args) {
            super(...(args.length ? args : [fixed]));
        }
        static now() {
            return fixed;
        }
    }
    return runStatic(["car_page_helpers.js"], { Date: FakeDate }).CP;
}

test("FE-09: derived annual mileage follows the current year, not a baked-in 2026", () => {
    const meta = { year: 2022, mileage: 40000 };
    assert.equal(helpersAt("2026-06-15T12:00:00Z").computeAnnualMileage(meta), 10000);
    // Same car a year later: age 5, not 4.
    assert.equal(helpersAt("2027-06-15T12:00:00Z").computeAnnualMileage(meta), 8000);
});

test("FE-09: an explicit year argument wins over the clock", () => {
    const CP = helpersAt("2027-06-15T12:00:00Z");
    assert.equal(CP.computeAnnualMileage({ year: 2022, mileage: 40000 }, 2026), 10000);
});

// ---------------------------------------------------------------------------
// FE-08: finance calculator keeps a typed tax rate when the ZIP is not edited
// ---------------------------------------------------------------------------

function financeHarness(opts) {
    const o = opts || {};
    const store = Object.assign({}, o.store || {});
    const ids = [
        "display-monthly-payment",
        "calc-down-payment",
        "calc-credit-tier",
        "calc-term",
        "trade-in-toggle-no",
        "trade-in-toggle-yes",
        "trade-in-inputs-panel",
        "trade-vehicle-condition",
        "calc-trade-value",
        "trade-high-demand-bonus",
        "calc-zip",
        "calc-tax-rate",
        "calc-tax-rate-hint",
        "calc-fees",
    ];
    const els = {};
    ids.forEach((i) => (els[i] = stubEl(i)));
    els["calc-credit-tier"].value = "good";
    els["calc-term"].value = "60";
    els["calc-fees"].value = "500";
    els["calc-zip"].value = o.zipAttr || "";
    els["car-finance-calculator"] = stubEl("car-finance-calculator", { attrs: { "data-vehicle-price": "30000" } });
    const fetches = [];
    const win = runStatic(["ds_core.js", "car/car_finance.js"], {
        parseInt,
        parseFloat,
        isNaN,
        Date,
        Intl,
        encodeURIComponent,
        requestAnimationFrame: (fn) => fn(),
        localStorage: {
            getItem: (k) => (Object.prototype.hasOwnProperty.call(store, k) ? store[k] : null),
            setItem: (k, v) => {
                store[k] = String(v);
            },
            removeItem: (k) => {
                delete store[k];
            },
        },
        document: {
            getElementById: (id) => els[id] || null,
            querySelector: () => null,
            querySelectorAll: () => [],
            createElement: () => stubEl("x"),
        },
        fetch: (url) => {
            fetches.push(url);
            return Promise.resolve({ ok: true, json: async () => ({ rate_pct: 6.25, label: "State avg" }) });
        },
    });
    win.CarPage.initCarFinanceCalculator();
    return { els, store, fetches };
}

const ZIP_STORE = { pref_finance_zip: "27601" };

test("FE-08: tabbing through an unchanged ZIP keeps the shopper's own tax rate", async () => {
    const h = financeHarness({ store: ZIP_STORE });
    await flush();
    assert.equal(h.fetches.length, 1, "the stored ZIP is looked up once at load");
    const tax = h.els["calc-tax-rate"];
    tax.value = "9.5";
    tax.fire("input");
    assert.equal(h.store.pref_finance_tax_rate_manual, "1");
    h.els["calc-zip"].fire("blur");
    h.els["calc-zip"].fire("change");
    await flush();
    assert.equal(tax.value, "9.5");
    assert.equal(h.store.pref_finance_tax_rate_manual, "1");
    assert.equal(h.fetches.length, 1, "no new lookup for an unchanged ZIP");
});

test("FE-08: a restored manual rate survives a blur on the restored ZIP", async () => {
    const h = financeHarness({
        store: { pref_finance_zip: "27601", pref_finance_tax_rate: "8.25", pref_finance_tax_rate_manual: "1" },
    });
    await flush();
    h.els["calc-zip"].fire("blur");
    await flush();
    assert.equal(h.els["calc-tax-rate"].value, "8.25");
    assert.equal(h.store.pref_finance_tax_rate_manual, "1");
});

test("FE-08: changing the ZIP still starts a fresh estimate", async () => {
    const h = financeHarness({ store: ZIP_STORE });
    await flush();
    const tax = h.els["calc-tax-rate"];
    tax.value = "9.5";
    tax.fire("input");
    const zip = h.els["calc-zip"];
    zip.value = "90210";
    zip.fire("change");
    zip.fire("blur");
    await flush();
    assert.equal(h.fetches.length, 2, "one lookup for the new ZIP (the blur after change is a no-op)");
    assert.match(h.fetches[1], /zip=90210/);
    assert.equal(h.store.pref_finance_tax_rate_manual, "0");
    assert.equal(tax.value, "6.25");
});

test("FE-08: a server-rendered ZIP counts as the starting ZIP", async () => {
    const h = financeHarness({ zipAttr: "28202" });
    await flush();
    assert.equal(h.fetches.length, 1);
    const tax = h.els["calc-tax-rate"];
    tax.value = "7.75";
    tax.fire("input");
    h.els["calc-zip"].fire("blur");
    await flush();
    assert.equal(tax.value, "7.75");
    assert.equal(h.fetches.length, 1);
});

// ---------------------------------------------------------------------------
// FE-10: gallery arrow keys leave selects and the VDP tab bar alone
// ---------------------------------------------------------------------------

function galleryHarness() {
    const urls = ["https://cdn.example.com/1.jpg", "https://cdn.example.com/2.jpg", "https://cdn.example.com/3.jpg"];
    const img = stubEl("car-gallery-main-img", { src: urls[0], attrs: { src: urls[0] } });
    const hero = stubEl("car-gallery-hero");
    const els = {
        "car-gallery-json": stubEl("car-gallery-json", { textContent: JSON.stringify(urls) }),
        "car-gallery-main-img": img,
        "car-gallery-hero": hero,
    };
    const docListeners = {};
    const lightboxParts = {};
    const body = stubEl("body");
    const win = runStatic(["car/car_gallery.js"], {
        requestAnimationFrame: (fn) => fn(),
        document: {
            getElementById: (id) => els[id] || null,
            querySelector: () => null,
            querySelectorAll: () => [],
            createElement: () =>
                stubEl("lb", {
                    querySelector: (sel) => lightboxParts[sel] || (lightboxParts[sel] = stubEl(sel)),
                }),
            addEventListener: (type, fn) => (docListeners[type] = fn),
            activeElement: null,
            body,
        },
    });
    win.CarPage.initCarGallery();
    const press = (key, target, extra) => {
        const ev = Object.assign(
            {
                key,
                target,
                defaultPrevented: false,
                preventDefault() {
                    this.defaultPrevented = true;
                },
            },
            extra || {}
        );
        docListeners.keydown(ev);
        return ev;
    };
    return { img, urls, press, hero, body };
}

const plainTarget = () => stubEl("body", { matches: () => false });
const selectTarget = () => stubEl("select", { matches: (sel) => /\bselect\b/.test(sel) });
const vdpTabTarget = () => stubEl("tab", { closest: (sel) => (sel === ".car-vdp-tabs" ? {} : null) });
const galleryThumbTarget = () => stubEl("thumb", { closest: () => null });

test("FE-10: arrows still page the gallery from the page body", () => {
    const g = galleryHarness();
    assert.equal(g.img.src, g.urls[0]);
    g.press("ArrowRight", plainTarget());
    assert.equal(g.img.src, g.urls[1]);
    g.press("ArrowLeft", plainTarget());
    assert.equal(g.img.src, g.urls[0]);
});

test("FE-10: arrows still page the gallery from a focused gallery thumbnail", () => {
    const g = galleryHarness();
    g.press("ArrowRight", galleryThumbTarget());
    assert.equal(g.img.src, g.urls[1]);
});

test("FE-10: arrows on a <select> are left to the select", () => {
    const g = galleryHarness();
    const ev = g.press("ArrowRight", selectTarget());
    assert.equal(g.img.src, g.urls[0]);
    assert.equal(ev.defaultPrevented, false, "the native option change must not be cancelled");
});

test("FE-10: arrows on the VDP tab bar do not also flip the photo", () => {
    const g = galleryHarness();
    g.press("ArrowRight", vdpTabTarget());
    assert.equal(g.img.src, g.urls[0]);
});

test("FE-10: a key another handler already consumed does not page", () => {
    const g = galleryHarness();
    g.press("ArrowRight", plainTarget(), { defaultPrevented: true });
    assert.equal(g.img.src, g.urls[0]);
});

test("FE-10: with the lightbox open the arrows page whatever has focus", () => {
    const g = galleryHarness();
    g.hero.fire("click", { target: { closest: () => null } });
    assert.ok(g.body.classList.contains("car-lightbox-open"), "the lightbox opened");
    g.press("ArrowRight", selectTarget());
    assert.equal(g.img.src, g.urls[1]);
});

// ---------------------------------------------------------------------------
// FE-04: hidden chart panels must not spin a requestAnimationFrame loop
// ---------------------------------------------------------------------------

function rafCounter() {
    const state = { calls: 0, queue: [] };
    state.raf = (fn) => {
        state.calls += 1;
        state.queue.push(fn);
        return state.calls;
    };
    /** Run `n` display frames: every callback queued so far runs once per frame. */
    state.frames = (n) => {
        for (let i = 0; i < n; i++) {
            const q = state.queue;
            state.queue = [];
            q.forEach((fn) => fn());
        }
    };
    return state;
}

class FakeResizeObserver {
    constructor(cb) {
        this.cb = cb;
        FakeResizeObserver.instances.push(this);
    }
    observe() {}
    disconnect() {}
}
FakeResizeObserver.instances = [];

const CAR_PAGE_FILES = [
    "ds_core.js",
    "car_page_helpers.js",
    "car/cp_canvas.js",
    "car/car_tco_math.js",
    "car/car_tco.js",
    "car/car_finance.js",
    "car/car_gallery.js",
    "car_page.js",
];

/** car_page.js with a depreciation card inside a frame that has no layout width (hidden Specs panel). */
function carPageHarness(opts) {
    const o = opts || {};
    const raf = rafCounter();
    const frame = stubEl("frame", { clientWidth: 0 });
    const canvas = stubEl("depreciationCanvas", { closest: () => frame, getContext: () => noopCtx() });
    const card = stubEl("depreciation-forecast-card");
    const els = { "depreciation-forecast-card": card, depreciationCanvas: canvas };
    const props = {
        parseInt,
        parseFloat,
        isNaN,
        Date,
        Intl,
        devicePixelRatio: 1,
        requestAnimationFrame: raf.raf,
        requestIdleCallback: (fn) => fn(),
        history: { length: 1, replaceState() {} },
        localStorage: { getItem: () => null, setItem() {} },
        location: { href: "https://x.test/car/1", hash: "", origin: "https://x.test", search: "" },
        fetch: () => Promise.reject(new Error("no network")),
        addEventListener() {},
        document: {
            readyState: "complete",
            body: stubEl("body"),
            documentElement: stubEl("html"),
            getElementById: (id) => els[id] || null,
            querySelector: (sel) => (o.tablist && sel === ".car-vdp-tabs" ? o.tablist : null),
            querySelectorAll: (sel) => (o.panels && sel === ".car-vdp-panel" ? o.panels : []),
            addEventListener() {},
            createElement: () => stubEl("x"),
        },
    };
    if (o.resizeObserver) props.ResizeObserver = o.resizeObserver;
    runStatic(CAR_PAGE_FILES, props);
    return { raf, frame, canvas };
}

test("FE-04: the depreciation chart queues no frames while its panel is hidden, then draws on resize", () => {
    FakeResizeObserver.instances = [];
    const { raf, frame, canvas } = carPageHarness({ resizeObserver: FakeResizeObserver });

    // 10 simulated seconds on the default tab: nothing may keep re-queueing itself.
    raf.frames(600);
    assert.ok(raf.calls <= 2, "rAF callbacks queued while hidden: " + raf.calls);
    assert.equal(canvas.width, undefined, "nothing is drawn while the frame has no width");

    // The Specs tab opens: the frame gains a width, the ResizeObserver fires, the chart draws.
    frame.clientWidth = 600;
    assert.ok(FakeResizeObserver.instances.length >= 1, "a ResizeObserver watches the frame");
    FakeResizeObserver.instances.forEach((ro) => ro.cb());
    raf.frames(3);
    assert.equal(canvas.style.width, "408px");
    assert.ok(raf.calls <= 4, "drawing after reveal queues nothing further: " + raf.calls);
});

test("FE-04: without a ResizeObserver, opening the Specs tab draws the charts", () => {
    const mkTab = (name) => stubEl("tab-" + name, { attrs: { "data-tab": name } });
    const mkPanel = (name) => stubEl("panel-" + name, { attrs: { "data-panel": name } });
    const tabs = [mkTab("overview"), mkTab("specs")];
    const panels = [mkPanel("overview"), mkPanel("specs")];
    const tablist = stubEl("tablist", { querySelectorAll: (sel) => (sel === ".car-vdp-tab" ? tabs : []) });
    const { raf, frame, canvas } = carPageHarness({ tablist, panels });

    raf.frames(600);
    assert.ok(raf.calls <= 1, "rAF callbacks queued while hidden: " + raf.calls);
    assert.equal(canvas.width, undefined);

    frame.clientWidth = 600; // the panel is shown by the tab handler below
    tabs[1].fire("click");
    assert.equal(canvas.style.width, "408px", "the chart was drawn as the tab opened");
});

test("FE-04: the TCO cost chart queues no frames while its panel is hidden, then draws on resize", async () => {
    FakeResizeObserver.instances = [];
    const raf = rafCounter();
    const frame = stubEl("tco-frame", { clientWidth: 0 });
    const canvas = stubEl("tcoCostCanvas", { closest: () => frame, getContext: () => noopCtx() });
    const named = { tcoCostCanvas: canvas };
    const generic = {};
    const getById = (id) => named[id] || generic[id] || (generic[id] = stubEl(id));
    const win = runStatic(["ds_core.js", "car_page_helpers.js", "car/cp_canvas.js", "car/car_tco_math.js", "car/car_tco.js"], {
        parseInt,
        parseFloat,
        isNaN,
        Date,
        Intl,
        encodeURIComponent,
        devicePixelRatio: 1,
        requestAnimationFrame: raf.raf,
        ResizeObserver: FakeResizeObserver,
        localStorage: { getItem: () => null, setItem() {} },
        location: { href: "https://x.test/car/1", hash: "", origin: "https://x.test", search: "" },
        fetch: () =>
            Promise.resolve({
                ok: true,
                json: async () => ({ rate: 3.4, region_name: "NC", electricity_rate: 0.15, electricity_region_name: "NC" }),
            }),
        document: {
            getElementById: getById,
            querySelector: () => null,
            querySelectorAll: () => [],
            addEventListener() {},
            createElement: () => stubEl("x"),
            createTextNode: (t) => ({ textContent: t }),
        },
    });
    win.CarPage.initTcoCostChart();
    await win.CarPage.initTcoIntelligence();
    await flush();

    raf.frames(600);
    assert.ok(raf.calls <= 2, "rAF callbacks queued while hidden: " + raf.calls);
    assert.equal(canvas.width, undefined, "nothing is drawn while the frame has no width");

    frame.clientWidth = 600;
    assert.ok(FakeResizeObserver.instances.length >= 1, "a ResizeObserver watches the frame");
    FakeResizeObserver.instances.forEach((ro) => ro.cb());
    raf.frames(3);
    assert.equal(canvas.style.width, "408px");
    assert.ok(raf.calls <= 4, "drawing after reveal queues nothing further: " + raf.calls);
});

// ---------------------------------------------------------------------------
// FE-03 / FE-07: the nearby-dealer picker inline script in listings.html
// ---------------------------------------------------------------------------

function pickerHarness(opts) {
    const o = opts || {};
    const code = inlineScript("listings.html", 'const picker = document.getElementById("dealer-filter-group")', {
        "{{ (active.dealer_registry_ids or []) | tojson }}": JSON.stringify(o.ids || []),
    });

    const listEl = stubEl("dealer-filter-list");
    let boxes = [];
    let html = "";
    Object.defineProperty(listEl, "innerHTML", {
        get: () => html,
        set(h) {
            html = h;
            boxes = [];
            const re = /<input type="checkbox" name="dealer_registry_id" value="(\d+)" (checked)?>/g;
            let m;
            while ((m = re.exec(h))) boxes.push({ value: m[1], checked: !!m[2], addEventListener() {} });
        },
    });
    listEl.querySelectorAll = (sel) => {
        if (sel === 'input[name="dealer_registry_id"]') return boxes;
        if (sel === 'input[name="dealer_registry_id"]:checked') return boxes.filter((b) => b.checked);
        return [];
    };
    const zipEl = stubEl("listings-zip-input", { value: o.zip || "27601" });
    const radiusEl = stubEl("listings-radius-select", { value: o.radius || "25" });
    const searchEl = stubEl("smart-search-input", { value: "" });
    const els = {
        "dealer-filter-group": stubEl("dealer-filter-group"),
        "dealer-filter-list": listEl,
        "dealer-filter-premium": stubEl("dealer-filter-premium"),
        "ds-listings-paid-access": stubEl("ds-listings-paid-access", { textContent: "true" }),
        "dealer-filter-meta": stubEl("dealer-filter-meta"),
        "trigger-dealer_registry_id": stubEl("trigger"),
        "count-dealer_registry_id": stubEl("count"),
        "dropdown-dealer_registry_id": stubEl("dropdown"),
        "listings-zip-input": zipEl,
        "listings-radius-select": radiusEl,
        "smart-search-input": searchEl,
    };

    let timerSeq = 0;
    const timers = new Map();
    const pending = [];
    const docListeners = {};
    const sandbox = {
        console,
        parseInt,
        parseFloat,
        isNaN,
        Number,
        String,
        Set,
        Promise,
        encodeURIComponent,
        JSON,
        setTimeout: (fn) => {
            timers.set(++timerSeq, fn);
            return timerSeq;
        },
        clearTimeout: (id) => timers.delete(id),
        fetch: (url) => new Promise((resolve) => pending.push({ url, resolve })),
        document: {
            body: { getAttribute: (k) => (k === "data-logged-in" ? "1" : null) },
            getElementById: (id) => els[id] || null,
            querySelector: () => null,
            querySelectorAll: () => [],
            createElement: () => ({
                set textContent(t) {
                    this._t = t;
                },
                get innerHTML() {
                    return this._t;
                },
            }),
            addEventListener: (type, fn) => (docListeners[type] = fn),
        },
    };
    sandbox.window = sandbox;
    vm.createContext(sandbox);
    vm.runInContext(code, sandbox, { filename: "listings.html:dealer-picker" });

    const dealerList = {
        "radius=25": [1, 2, 3, 4],
        "radius=10": [9],
    };
    const harness = {
        sandbox,
        els,
        pending,
        checked: () => boxes.filter((b) => b.checked).map((b) => Number(b.value)),
        listed: () => boxes.map((b) => Number(b.value)),
        html: () => listEl.innerHTML,
        runTimers() {
            const due = [...timers.values()];
            timers.clear();
            due.forEach((fn) => fn());
        },
        /** Answer a pending request with the dealer list for its radius (or an HTTP error status). */
        answer(req, status) {
            if (status && status !== 200) {
                req.resolve({ status, ok: false, json: async () => ({}) });
                return;
            }
            const key = req.url.match(/radius=\d+/)[0];
            const dealers = (dealerList[key] || []).map((id) => ({ id, name: "Dealer " + id }));
            req.resolve({ status: 200, ok: true, json: async () => ({ ok: true, dealers }) });
        },
        reload() {
            sandbox.__DS_scheduleReloadNearbyDealers();
            harness.runTimers();
        },
        setRadius(v) {
            radiusEl.value = v;
            docListeners.change({ target: { name: "radius" } });
            harness.runTimers();
        },
        typeSearch(text) {
            searchEl.value = text;
            docListeners.input({ target: { id: "smart-search-input", name: "" } });
            harness.runTimers();
        },
    };
    return harness;
}

test("FE-03: dealer ids from the URL survive the reload that follows an area load", async () => {
    const h = pickerHarness({ ids: [1, 2] });
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.checked(), [1, 2], "boot load keeps the URL subset");

    // main.js asks for a reload (same ZIP and radius) after every area load.
    h.reload();
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.listed(), [1, 2, 3, 4]);
    assert.deepEqual(h.checked(), [1, 2], "the subset is still the selection after the reload");
});

test("FE-03: a manual narrowing also survives that reload", async () => {
    const h = pickerHarness({ ids: [] });
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.checked(), [1, 2, 3, 4]);
    // The shopper unticks two dealers (what the checkbox change handler does).
    h.sandbox.document.querySelectorAll = () => [];
    const boxes = h.sandbox.document.getElementById("dealer-filter-list").querySelectorAll('input[name="dealer_registry_id"]');
    boxes[2].checked = false;
    boxes[3].checked = false;
    h.sandbox.__DS_syncActiveDealerIdsFromDom();
    h.reload();
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.checked(), [1, 2]);
});

test("FE-03: a changed radius still resets the selection", async () => {
    const h = pickerHarness({ ids: [1, 2] });
    h.answer(h.pending.shift());
    await flush();
    h.setRadius("10");
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.listed(), [9]);
    assert.deepEqual(h.checked(), [9], "a new radius lists every dealer there, all selected");
    h.setRadius("25");
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.checked(), [1, 2, 3, 4], "and going back does not resurrect the old subset");
});

test("FE-03: typing in the search box still clears the selection", async () => {
    const h = pickerHarness({ ids: [1, 2] });
    h.answer(h.pending.shift());
    await flush();
    h.typeSearch("civic");
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.checked(), [1, 2, 3, 4]);
});

test("FE-07: a slow older answer cannot overwrite the newest dealer list", async () => {
    const h = pickerHarness({ ids: [] });
    h.answer(h.pending.shift());
    await flush();

    h.setRadius("10");
    h.setRadius("25");
    assert.equal(h.pending.length, 2, "two requests in flight");
    const [older, newer] = h.pending.splice(0);
    assert.match(older.url, /radius=10/);
    assert.match(newer.url, /radius=25/);
    h.answer(newer);
    await flush();
    h.answer(older);
    await flush();
    assert.deepEqual(h.listed(), [1, 2, 3, 4], "the radius=25 list stays on screen");
});

test("FE-07: a server error is an error message, not 'no dealerships'", async () => {
    const h = pickerHarness({ ids: [] });
    h.answer(h.pending.shift());
    await flush();
    h.reload();
    h.answer(h.pending.shift(), 500);
    await flush();
    assert.match(h.html(), /Could not load dealerships/);
    assert.doesNotMatch(h.html(), /No dealerships/);
    // And a retry of the same request is not swallowed by the de-dupe.
    h.reload();
    assert.equal(h.pending.length, 1, "the retry went out");
    h.answer(h.pending.shift());
    await flush();
    assert.deepEqual(h.listed(), [1, 2, 3, 4]);
});

// ---------------------------------------------------------------------------
// FE-06: admin dealers page shows the jobs table once polling finds a job
// ---------------------------------------------------------------------------

test("FE-06: renderJobs un-hides the table that started hidden with 'No jobs yet'", async () => {
    const code = inlineScript("admin/dealers.html", 'const tbody = document.getElementById("dealers-jobs-tbody")', {
        "{{ job_retry_enabled | tojson }}": "false",
    });
    const table = stubEl("jobs-table", { hidden: true });
    const tbody = stubEl("dealers-jobs-tbody", { closest: (sel) => (sel === "table" ? table : null) });
    const empty = stubEl("dealers-jobs-empty");
    const els = { "dealers-jobs-tbody": tbody, "dealers-jobs-empty": empty };
    let jobs = [{ id: 1, dealer_id: "d1", job_type: "scan", status: "running", worker_id: "w", created_at: "2026-12-01T00:00:00Z" }];
    const intervals = [];
    const sandbox = {
        console,
        Number,
        String,
        Array,
        Object,
        Map,
        Math,
        Date,
        Promise,
        encodeURIComponent,
        fetch: () => Promise.resolve({ ok: true, json: async () => ({ ok: true, jobs }) }),
        requestAnimationFrame: (fn) => fn(),
        document: {
            getElementById: (id) => els[id] || null,
            querySelector: () => null,
            addEventListener() {},
            createElement: () => ({
                set textContent(t) {
                    this._t = String(t).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
                },
                get innerHTML() {
                    return this._t;
                },
            }),
        },
    };
    sandbox.window = sandbox;
    sandbox.setInterval = (fn) => intervals.push(fn);
    vm.createContext(sandbox);
    vm.runInContext(code, sandbox, { filename: "admin/dealers.html:jobs" });
    await flush();

    assert.equal(tbody.innerHTML.match(/<tr /g).length, 1, "the polled job was rendered");
    assert.equal(empty.hidden, true);
    assert.equal(table.hidden, false, "the table is visible, so the admin sees the job");

    // The jobs vanish again: back to the empty message with the table hidden.
    jobs = [];
    await intervals[0]();
    assert.equal(empty.hidden, false);
    assert.equal(table.hidden, true);
});
