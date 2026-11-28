/* Sidebar AI assistant. Show/hide persists across page loads (localStorage), and
   when the current page is a car detail (body[data-car-id]) the assistant sends
   that id so answers are about the car in view.

   The conversation is kept in sessionStorage (this tab only), tagged with a digest
   of the sign-in session's CSRF token: a new sign-in gets a new token, so the next
   account on the same browser never sees the previous transcript. It is removed
   when the logout form is submitted, and the logout response also sends
   Clear-Site-Data. Older builds kept it in localStorage; that copy is deleted. */
(function () {
    "use strict";
    var OPEN_KEY = "ds_ai_chat_open";
    var HIST_KEY = "ds_ai_chat_history";
    var HIST_MAX = 24;

    // Pure helpers, exposed for backend/tests/js/ai_chat_history.test.js.
    var History = {
        KEY: HIST_KEY,
        MAX: HIST_MAX,
        ownerRef: function (token) {
            var s = String(token || "");
            var h = 5381;
            for (var i = 0; i < s.length; i++) h = ((h * 33) ^ s.charCodeAt(i)) >>> 0;
            return s ? "o" + h.toString(36) : "";
        },
        load: function (store, owner) {
            if (!store || !owner) return [];
            try {
                var rec = JSON.parse(store.getItem(HIST_KEY) || "null");
                if (!rec || rec.owner !== owner || !Array.isArray(rec.msgs)) {
                    store.removeItem(HIST_KEY);
                    return [];
                }
                return rec.msgs.slice(-HIST_MAX);
            } catch (e) { return []; }
        },
        save: function (store, owner, msgs) {
            if (!store || !owner) return;
            try {
                store.setItem(HIST_KEY, JSON.stringify({ owner: owner, msgs: (msgs || []).slice(-HIST_MAX) }));
            } catch (e) {}
        },
        clear: function () {
            for (var i = 0; i < arguments.length; i++) {
                try { if (arguments[i]) arguments[i].removeItem(HIST_KEY); } catch (e) {}
            }
        }
    };
    window.DSChatHistory = History;

    function storeOf(name) {
        try { return window[name] || null; } catch (e) { return null; }
    }

    function ready(fn) {
        if (document.readyState !== "loading") fn();
        else document.addEventListener("DOMContentLoaded", fn);
    }

    ready(function () {
        // Apply filters handed off from the assistant on a previous page (once the
        // listings page's inventory has loaded).
        (function applyHandoff() {
            var raw;
            try { raw = sessionStorage.getItem("ds_assistant_search"); } catch (e) { return; }
            if (!raw) return;
            try { sessionStorage.removeItem("ds_assistant_search"); } catch (e) {}
            var payload;
            try { payload = JSON.parse(raw); } catch (e) { return; }
            if (!payload || !payload.filters) return;
            var tries = 0;
            (function tryApply() {
                if (typeof window.__DS_applySmartFilters === "function"
                    && Array.isArray(window.ALL_CARS) && window.ALL_CARS.length) {
                    var bar = document.getElementById("smart-search-input");
                    if (bar && payload.q) bar.value = payload.q;
                    try { window.__DS_applySmartFilters(payload.filters); } catch (e) {}
                } else if (tries++ < 25) {
                    setTimeout(tryApply, 200);
                }
            })();
        })();

        var toggle = document.getElementById("ai-chat-toggle");
        var panel = document.getElementById("ai-chat-panel");
        var hideBtn = document.getElementById("ai-chat-hide");
        var form = document.getElementById("ai-chat-form");
        var input = document.getElementById("ai-chat-input");
        var sendBtn = document.getElementById("ai-chat-send");
        var log = document.getElementById("ai-chat-log");
        var ctxEl = document.getElementById("ai-chat-context");
        if (!toggle || !panel || !form) return;

        // Sit the toggle just above the sidebar's account/logout footer (measured,
        // so it's robust to the footer's height). On mobile the sidebar is
        // off-canvas, so fall back to the CSS bottom.
        function positionToggle() {
            if (window.innerWidth <= 860) { toggle.style.bottom = ""; return; }
            var foot = document.querySelector(".app-sidebar__foot");
            // Clear the footer AND its top divider line with breathing room.
            toggle.style.bottom = foot
                ? (Math.round(foot.getBoundingClientRect().height) + 40) + "px"
                : "110px";
        }
        positionToggle();
        window.addEventListener("resize", positionToggle);

        // Current car context (car detail pages set body[data-car-id]).
        var carId = document.body ? document.body.getAttribute("data-car-id") : null;
        if (carId && ctxEl) {
            var title = (document.querySelector("h1") || {}).textContent || "";
            ctxEl.textContent = "This car" + (title ? ": " + title.trim().slice(0, 40) : "");
            ctxEl.hidden = false;
        }

        function setOpen(open) {
            panel.hidden = !open;
            toggle.classList.toggle("is-open", open);
            toggle.setAttribute("aria-expanded", open ? "true" : "false");
            try { localStorage.setItem(OPEN_KEY, open ? "1" : "0"); } catch (e) {}
            if (open && input) input.focus();
        }

        // Restore prior show/hide choice across navigation.
        var wasOpen = false;
        try { wasOpen = localStorage.getItem(OPEN_KEY) === "1"; } catch (e) {}
        setOpen(wasOpen);

        toggle.addEventListener("click", function () { setOpen(true); });
        if (hideBtn) hideBtn.addEventListener("click", function () { setOpen(false); });
        document.addEventListener("keydown", function (e) {
            if (e.key === "Escape" && !panel.hidden) setOpen(false);
        });

        // Conversation persists across page navigation in this tab, for this sign-in only.
        var tabStore = storeOf("sessionStorage");
        var owner = History.ownerRef(window.DS && window.DS.csrfToken ? window.DS.csrfToken() : "");
        History.clear(storeOf("localStorage"));  // copy left by older builds
        document.querySelectorAll("form.dev-logout-form").forEach(function (f) {
            f.addEventListener("submit", function () { History.clear(tabStore, storeOf("localStorage")); });
        });

        function saveHistory() {
            try {
                var msgs = [];
                log.querySelectorAll(".ai-chat-msg--user, .ai-chat-msg--bot").forEach(function (el) {
                    msgs.push({ t: el.textContent, u: el.classList.contains("ai-chat-msg--user") });
                });
                History.save(tabStore, owner, msgs);
            } catch (e) {}
        }

        function addMsg(text, cls, persist) {
            var d = document.createElement("div");
            d.className = "ai-chat-msg ai-chat-msg--" + cls;
            d.textContent = text;
            log.appendChild(d);
            log.scrollTop = log.scrollHeight;
            if (persist !== false && (cls === "user" || cls === "bot")) saveHistory();
            return d;
        }

        // Restore prior conversation (skip the seeded greeting if we have history).
        try {
            var hist = History.load(tabStore, owner);
            if (hist.length) {
                log.innerHTML = "";
                hist.forEach(function (m) { addMsg(m.t, m.u ? "user" : "bot", false); });
            }
        } catch (e) {}

        function csrf() {
            return window.DS.csrfToken();
        }

        // Mini result cards (top few matches) shown inline after a search applies.
        function addResultCards(cars) {
            if (!Array.isArray(cars) || !cars.length) return;
            var wrap = document.createElement("div");
            wrap.className = "ai-chat-msg ai-chat-msg--bot ai-chat-msg--cards";
            cars.slice(0, 3).forEach(function (c) {
                if (!c || c.id == null) return;
                var card = document.createElement("a");
                card.className = "ai-chat-card";
                card.href = "/car/" + c.id;
                var img = document.createElement("img");
                img.className = "ai-chat-card__img";
                img.src = c.image_url || "/static/placeholder.svg";
                img.alt = "";
                img.loading = "lazy";
                var body = document.createElement("div");
                body.className = "ai-chat-card__body";
                var title = document.createElement("div");
                title.className = "ai-chat-card__title";
                title.textContent = [c.year, c.make, c.model].filter(Boolean).join(" ");
                var price = document.createElement("div");
                price.className = "ai-chat-card__price";
                price.textContent = (c.price != null && Number(c.price) > 0)
                    ? "$" + Number(c.price).toLocaleString() : "";
                body.appendChild(title);
                body.appendChild(price);
                card.appendChild(img);
                card.appendChild(body);
                wrap.appendChild(card);
            });
            log.appendChild(wrap);
            log.scrollTop = log.scrollHeight;
        }

        var busy = false;
        form.addEventListener("submit", function (ev) {
            ev.preventDefault();
            var msg = (input.value || "").trim();
            if (!msg || busy) return;
            busy = true;
            sendBtn.disabled = true;
            input.value = "";
            addMsg(msg, "user");
            var pending = addMsg("Thinking…", "pending");

            fetch("/api/ai/chat", {
                method: "POST",
                credentials: "same-origin",
                headers: {
                    "Content-Type": "application/json",
                    "X-CSRF-Token": csrf(),
                },
                body: JSON.stringify({ message: msg, car_id: carId || null }),
            })
                .then(function (r) { return r.json().catch(function () { return { ok: false }; }); })
                .then(function (data) {
                    pending.remove();
                    if (data && data.ok && data.reply) {
                        var s = data.search;
                        if (s && s.filters && typeof window.__DS_applySmartFilters === "function") {
                            // On the listings page: select the matching filter controls
                            // (and re-render), then report the live match count.
                            try {
                                var bar = document.getElementById("smart-search-input");
                                if (bar && s.q) bar.value = s.q;
                                window.__DS_applySmartFilters(s.filters);
                            } catch (e) {}
                            var reply = data.reply;
                            var n = window.__DS_lastResultCount;
                            if (typeof n === "number") {
                                reply = reply.replace(/[.\s]*$/, "")
                                    + " (" + n + (n === 1 ? " match)." : " matches).");
                            }
                            addMsg(reply, "bot");
                            try { addResultCards(window.__DS_lastResults); } catch (e) {}
                        } else if (s && typeof s.url === "string" && s.url.indexOf("/listings") === 0) {
                            // Elsewhere: link to listings; hand the filters off so the
                            // controls get selected on arrival too.
                            addMsg(data.reply, "bot");
                            var d = document.createElement("div");
                            d.className = "ai-chat-msg ai-chat-msg--bot ai-chat-msg--action";
                            var a = document.createElement("a");
                            a.href = s.url;
                            a.className = "ai-chat-cta";
                            a.textContent = "View matching listings →";
                            a.addEventListener("click", function () {
                                try {
                                    sessionStorage.setItem("ds_assistant_search",
                                        JSON.stringify({ filters: s.filters, q: s.q }));
                                } catch (e) {}
                            });
                            d.appendChild(a);
                            log.appendChild(d);
                            log.scrollTop = log.scrollHeight;
                        } else {
                            addMsg(data.reply, "bot");
                        }
                    } else {
                        var e = (data && data.error) || "unavailable";
                        // Prefer whatever the server actually said. The old code collapsed
                        // every unrecognised failure into "unavailable right now", which hid
                        // the real cause for a whole session -- a dead API key read exactly
                        // the same as a model that simply is not running locally.
                        var serverMsg = (data && (data.error_message || data.message)) || "";
                        addMsg(
                            e === "rate_limited" ? "You're sending messages too fast — give it a moment."
                            : e === "message_too_long" ? "That message is too long."
                            : e === "not_logged_in" ? "Sign in to use the assistant."
                            : serverMsg ? serverMsg
                            : "The assistant isn't reachable right now.",
                            "error"
                        );
                    }
                })
                .catch(function () {
                    pending.remove();
                    addMsg("Network error — please try again.", "error");
                })
                .finally(function () {
                    busy = false;
                    sendBtn.disabled = false;
                    if (input) input.focus();
                });
        });
    });
})();
