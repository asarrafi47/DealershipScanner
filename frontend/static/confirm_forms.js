/**
 * Confirm prompt for destructive forms marked data-confirm="message".
 *
 * Replaces inline onsubmit="return confirm(...)" attributes: the production CSP
 * (script-src 'self' + nonce, no 'unsafe-inline') blocks inline event handlers, so
 * those forms used to post without asking. One delegated, capture-phase listener
 * covers every form on the page, including ones added after load.
 */
(function () {
    "use strict";

    document.addEventListener(
        "submit",
        function (e) {
            const form = e.target;
            const message = form && form.getAttribute ? form.getAttribute("data-confirm") : null;
            if (message && !window.confirm(message)) e.preventDefault();
        },
        true
    );
})();
