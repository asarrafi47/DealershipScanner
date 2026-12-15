"use strict";
/**
 * Regression tests for the S8_late audit bundle (WEB-10, LLM-13 / WEB-08 / MOB-11).
 *
 * Each test drives the real code (the inline script of admin/dealers.html, frontend/static/ai_chatbot.js)
 * inside a node:vm context with a small DOM stub. Only node is needed.
 */
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { STATIC_DIR } = require("./_load.js");

const TEMPLATES_DIR = path.resolve(STATIC_DIR, "..", "templates");

async function flush(times) {
    for (let i = 0; i < (times || 6); i++) await new Promise((r) => setImmediate(r));
}

// ---------------------------------------------------------------------------
// WEB-10: esc() in admin/dealers.html is safe inside a quoted attribute
// ---------------------------------------------------------------------------

function dealersEsc() {
    const html = fs.readFileSync(path.join(TEMPLATES_DIR, "admin/dealers.html"), "utf8");
    const m = /function esc\(s\) \{[\s\S]*?\n    \}/.exec(html);
    assert.ok(m, "esc() not found in admin/dealers.html");
    const sandbox = {
        String,
        document: {
            // Same contract as a browser element: textContent in, innerHTML out (& < > escaped only).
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
    vm.createContext(sandbox);
    return vm.runInContext("(" + m[0] + ")", sandbox, { filename: "admin/dealers.html:esc" });
}

test("WEB-10: esc() escapes quotes so a value cannot leave an href attribute", () => {
    const esc = dealersEsc();
    const url = 'https://dealer.example/inventory?x="y" data-z=\'q\'';
    const out = esc(url);
    assert.ok(!out.includes('"'), out);
    assert.ok(!out.includes("'"), out);
    const tag = '<a href="' + out + '" target="_blank">';
    assert.equal(tag.split('"').length - 1, 4, "the href and target attributes are the only quoted values: " + tag);
});

test("WEB-10: esc() keeps its existing text behaviour", () => {
    const esc = dealersEsc();
    assert.equal(esc(null), "");
    assert.equal(esc(undefined), "");
    assert.equal(esc(42), "42");
    assert.equal(esc("<b>&</b>"), "&lt;b&gt;&amp;&lt;/b&gt;");
    assert.equal(esc("https://dealer.example/a?b=1&c=2"), "https://dealer.example/a?b=1&amp;c=2");
});

// ---------------------------------------------------------------------------
// LLM-13 / WEB-08 / MOB-11: assistant transcript is per tab, per account, cleared on logout
// ---------------------------------------------------------------------------

function memoryStorage(seed) {
    const data = new Map(Object.entries(seed || {}));
    return {
        getItem: (k) => (data.has(k) ? data.get(k) : null),
        setItem: (k, v) => void data.set(k, String(v)),
        removeItem: (k) => void data.delete(k),
        has: (k) => data.has(k),
        raw: (k) => (data.has(k) ? data.get(k) : null),
    };
}

function el(tag, extra) {
    const listeners = {};
    const node = {
        tagName: tag || "DIV",
        className: "",
        textContent: "",
        hidden: false,
        disabled: false,
        value: "",
        style: {},
        attrs: {},
        children: [],
        scrollTop: 0,
        scrollHeight: 0,
        parent: null,
        classList: {
            contains: (c) => node.className.split(/\s+/).includes(c),
            toggle() {},
            add() {},
            remove() {},
        },
        setAttribute(k, v) {
            node.attrs[k] = String(v);
        },
        getAttribute(k) {
            return Object.prototype.hasOwnProperty.call(node.attrs, k) ? node.attrs[k] : null;
        },
        addEventListener(type, fn) {
            (listeners[type] = listeners[type] || []).push(fn);
        },
        appendChild(c) {
            c.parent = node;
            node.children.push(c);
            return c;
        },
        remove() {
            if (node.parent) node.parent.children = node.parent.children.filter((c) => c !== node);
        },
        focus() {},
        fire(type, ev) {
            const e = Object.assign({ target: node, preventDefault() {}, stopPropagation() {} }, ev || {});
            (listeners[type] || []).forEach((fn) => fn(e));
        },
        getBoundingClientRect: () => ({ height: 0 }),
    };
    Object.assign(node, extra || {});
    return node;
}

/**
 * Boot frontend/static/ai_chatbot.js against a stub page.
 * opts: {owner, session, local, reply}
 */
function bootChat(opts) {
    const o = opts || {};
    const sessionStorage = memoryStorage(o.session);
    const localStorage = memoryStorage(o.local);
    const log = el("DIV");
    Object.defineProperty(log, "innerHTML", {
        get: () => "",
        set: () => {
            log.children = [];
        },
    });
    log.querySelectorAll = () =>
        log.children.filter((c) => /ai-chat-msg--(user|bot)\b/.test(c.className) && !/--cards/.test(c.className));
    const panel = el("SECTION");
    if (o.owner !== undefined && o.owner !== null) panel.attrs["data-owner"] = String(o.owner);
    const form = el("FORM");
    const input = el("INPUT");
    const els = {
        "ai-chat-toggle": el("BUTTON"),
        "ai-chat-panel": panel,
        "ai-chat-hide": el("BUTTON"),
        "ai-chat-form": form,
        "ai-chat-input": input,
        "ai-chat-send": el("BUTTON"),
        "ai-chat-log": log,
        "ai-chat-context": el("SPAN"),
    };
    // The seeded greeting from _ai_chatbot.html.
    log.children.push(Object.assign(el("DIV"), { className: "ai-chat-msg ai-chat-msg--bot", textContent: "greeting" }));
    const docListeners = {};
    const fetches = [];
    const sandbox = {
        URL,
        console,
        Promise,
        JSON,
        Array,
        String,
        Number,
        Math,
        setTimeout,
        sessionStorage,
        localStorage,
        fetch: (url, init) => {
            fetches.push({ url, init });
            return Promise.resolve({ json: async () => ({ ok: true, reply: o.reply || "bot answer" }) });
        },
        document: {
            readyState: "complete",
            body: el("BODY"),
            getElementById: (id) => els[id] || null,
            querySelector: () => null,
            createElement: (t) => el(String(t).toUpperCase()),
            addEventListener(type, fn) {
                (docListeners[type] = docListeners[type] || []).push(fn);
            },
        },
        location: { href: "https://example.test/listings" },
        innerWidth: 1200,
        addEventListener() {},
    };
    sandbox.window = sandbox;
    sandbox.DS = { csrfToken: () => "tok" };
    vm.createContext(sandbox);
    vm.runInContext(fs.readFileSync(path.join(STATIC_DIR, "ai_chatbot.js"), "utf8"), sandbox, { filename: "ai_chatbot.js" });

    const texts = () => log.children.map((c) => c.textContent);
    return {
        sessionStorage,
        localStorage,
        texts,
        fetches,
        async send(message) {
            input.value = message;
            form.fire("submit");
            await flush();
        },
        submitForm(action) {
            const f = el("FORM", { attrs: { action } });
            (docListeners.submit || []).forEach((fn) => fn({ target: f }));
        },
    };
}

const HIST_KEY = "ds_ai_chat_history";

test("LLM-13: a new transcript is kept in sessionStorage tagged with the account, never in localStorage", async () => {
    const h = bootChat({ owner: "7" });
    await h.send("is the civic still available?");
    assert.deepEqual(h.texts(), ["greeting", "is the civic still available?", "bot answer"]);
    assert.equal(h.localStorage.has(HIST_KEY), false);
    const stored = JSON.parse(h.sessionStorage.raw(HIST_KEY));
    assert.equal(stored.o, "7");
    assert.deepEqual(
        stored.m.map((m) => m.t),
        ["greeting", "is the civic still available?", "bot answer"]
    );
});

test("LLM-13: the same account gets its transcript back on the next page load in that tab", () => {
    const seed = JSON.stringify({ o: "7", m: [{ t: "earlier question", u: true }, { t: "earlier answer", u: false }] });
    const h = bootChat({ owner: "7", session: { [HIST_KEY]: seed } });
    assert.deepEqual(h.texts(), ["earlier question", "earlier answer"]);
});

test("WEB-08: a transcript written by another account is dropped, not shown", () => {
    const seed = JSON.stringify({ o: "7", m: [{ t: "private budget question", u: true }] });
    const h = bootChat({ owner: "9", session: { [HIST_KEY]: seed } });
    assert.deepEqual(h.texts(), ["greeting"]);
    assert.equal(h.sessionStorage.has(HIST_KEY), false, "the other account's copy is removed");
});

test("WEB-08: a page without an account id neither restores nor stores a transcript", async () => {
    const seed = JSON.stringify({ o: "7", m: [{ t: "private budget question", u: true }] });
    const h = bootChat({ owner: "", session: { [HIST_KEY]: seed } });
    assert.deepEqual(h.texts(), ["greeting"]);
    await h.send("hello");
    assert.equal(h.sessionStorage.has(HIST_KEY), false);
    assert.equal(h.localStorage.has(HIST_KEY), false);
});

test("MOB-11: the old localStorage transcript is deleted and never restored", () => {
    const legacy = JSON.stringify([{ t: "previous user's question", u: true }]);
    const h = bootChat({ owner: "7", local: { [HIST_KEY]: legacy } });
    assert.deepEqual(h.texts(), ["greeting"]);
    assert.equal(h.localStorage.has(HIST_KEY), false);
});

test("LLM-13: submitting the logout form clears the transcript", async () => {
    const h = bootChat({ owner: "7" });
    await h.send("hello");
    assert.equal(h.sessionStorage.has(HIST_KEY), true);
    h.submitForm("/search");
    assert.equal(h.sessionStorage.has(HIST_KEY), true, "another form leaves it alone");
    h.submitForm("/logout");
    assert.equal(h.sessionStorage.has(HIST_KEY), false);
});

test("LLM-13: the API logout path and an absolute logout action clear it too", async () => {
    const h = bootChat({ owner: "7" });
    await h.send("hello");
    h.submitForm("https://example.test/api/auth/logout");
    assert.equal(h.sessionStorage.has(HIST_KEY), false);
    assert.equal(h.localStorage.has(HIST_KEY), false);
});
