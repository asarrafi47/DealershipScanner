"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { loadStatic, plain } = require("./_load.js");

function memStore() {
    const m = new Map();
    return {
        getItem: (k) => (m.has(k) ? m.get(k) : null),
        setItem: (k, v) => m.set(k, String(v)),
        removeItem: (k) => m.delete(k),
        has: (k) => m.has(k),
    };
}

const H = loadStatic(["ai_chatbot.js"]).DSChatHistory;

test("chat history is exposed with its storage key", () => {
    assert.ok(H, "window.DSChatHistory missing");
    assert.equal(H.KEY, "ds_ai_chat_history");
});

test("a transcript saved for one sign-in is not shown to the next", () => {
    const store = memStore();
    const a = H.ownerRef("token-of-first-session-aaaaaaaaaaaaaaaa");
    const b = H.ownerRef("token-of-second-session-bbbbbbbbbbbbbbb");
    assert.notEqual(a, b);
    H.save(store, a, [{ t: "hello", u: true }]);
    assert.deepEqual(plain(H.load(store, a)), [{ t: "hello", u: true }]);
    assert.deepEqual(plain(H.load(store, b)), []);
    assert.equal(store.has(H.KEY), false, "a mismatched transcript is deleted");
});

test("no owner means nothing is kept", () => {
    const store = memStore();
    assert.equal(H.ownerRef(""), "");
    H.save(store, "", [{ t: "x", u: true }]);
    assert.equal(store.has(H.KEY), false);
    assert.deepEqual(plain(H.load(store, "")), []);
});

test("a legacy untagged transcript is discarded", () => {
    const store = memStore();
    store.setItem(H.KEY, JSON.stringify([{ t: "old", u: true }]));
    assert.deepEqual(plain(H.load(store, H.ownerRef("t"))), []);
    assert.equal(store.has(H.KEY), false);
});

test("clear removes the transcript from every store given", () => {
    const s1 = memStore();
    const s2 = memStore();
    s1.setItem(H.KEY, "x");
    s2.setItem(H.KEY, "y");
    H.clear(s1, s2, null);
    assert.equal(s1.has(H.KEY), false);
    assert.equal(s2.has(H.KEY), false);
});

test("the transcript is capped", () => {
    const store = memStore();
    const o = H.ownerRef("t");
    const msgs = Array.from({ length: 40 }, (_, i) => ({ t: String(i), u: i % 2 === 0 }));
    H.save(store, o, msgs);
    const got = plain(H.load(store, o));
    assert.equal(got.length, H.MAX);
    assert.equal(got[got.length - 1].t, "39");
});
