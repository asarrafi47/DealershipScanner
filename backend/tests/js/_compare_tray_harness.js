"use strict";
/**
 * Run the real frontend/static/compare.js in a node:vm context and return what
 * syncTray() writes into #compare-tray-slots. Used by compare_tray.test.js and by
 * backend/tests/test_css_url_filter.py, so the tests see the markup the browser gets
 * rather than a re-typed copy of the template string.
 */
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const COMPARE_JS = path.resolve(__dirname, "..", "..", "..", "frontend", "static", "compare.js");

/**
 * @param {Array<{id:number,title?:string,image?:string}>} entries  seeded into localStorage ds_compare_ids
 * @param {{origin?: string}} [opts]
 * @returns {string} the slots container's innerHTML after syncTray()
 */
function renderTrayHtml(entries, opts) {
    const o = opts || {};
    const origin = o.origin || "https://example.test";
    const store = { ds_compare_ids: JSON.stringify(entries) };
    const slots = { innerHTML: "" };
    const els = {
        "compare-tray": { hidden: true },
        "compare-tray-slots": slots,
        "compare-tray-go": {},
        "compare-tray-clear": { addEventListener() {}, disabled: false },
    };
    const sandbox = {
        URL,
        URLSearchParams,
        console,
        setTimeout,
        clearTimeout,
        localStorage: {
            getItem: (k) => (Object.prototype.hasOwnProperty.call(store, k) ? store[k] : null),
            setItem: (k, v) => {
                store[k] = String(v);
            },
        },
        CustomEvent: class {
            constructor(name, init) {
                this.type = name;
                this.detail = init && init.detail;
            }
        },
        document: {
            readyState: "complete",
            body: {
                classList: { add() {}, remove() {}, contains: () => false },
                getAttribute: () => null,
            },
            getElementById: (id) => els[id] || null,
            querySelectorAll: () => [],
            querySelector: () => null,
            addEventListener() {},
        },
    };
    sandbox.window = sandbox;
    sandbox.window.location = { origin, search: "", href: origin + "/" };
    sandbox.window.addEventListener = () => {};
    sandbox.window.dispatchEvent = () => {};
    vm.createContext(sandbox);
    vm.runInContext(fs.readFileSync(COMPARE_JS, "utf8"), sandbox, { filename: "compare.js" });
    sandbox.__DS_compareSyncTray();
    return slots.innerHTML;
}

module.exports = { renderTrayHtml };
