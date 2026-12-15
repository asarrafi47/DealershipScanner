"""Read-only inventory connector for AI apps: ``/mcp`` (MCP streamable HTTP, stateless). Design:
docs/connector/DESIGN.md.

  POST /mcp     one JSON-RPC request or notification per POST, bearer token

Off until ``CONNECTOR_TOKENS`` (``label:sha256hex``, see ``backend/connector/auth.py``) holds a valid entry:
every method then answers with the app's own 404, so the route cannot be told from an unknown page. The
caller is a server, not a browser: no cookie, no CSRF token (the bearer token proves the caller).
"""

from __future__ import annotations

import json
import os
from urllib.parse import urlparse

from flask import Blueprint, Response, abort, request
from werkzeug.exceptions import NotFound

from backend.config import Config
from backend.connector import auth as connector_auth
from backend.connector import protocol
from backend.utils.client_ip import canonical_ip, client_ip
from backend.utils.ip_rate_limit import allow_request
from backend.web.request_scope import NO_SERVER_TIMING_KEY

bp = Blueprint("mcp_api", __name__)

MAX_BODY_BYTES = 16 * 1024
_BASE_HEADERS = {"Cache-Control": "no-store"}


def _respond(status: int, body: dict | None, headers: dict[str, str] | None = None):
    # ensure_ascii: a lone surrogate in a caller-supplied string must not make the encode raise.
    data = b"" if body is None else json.dumps(body, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    resp = Response(data, status=status, mimetype="application/json" if body is not None else "text/plain")
    for k, v in {**_BASE_HEADERS, **(headers or {})}.items():
        resp.headers[k] = v
    return resp


def _error(status: int, code: str, message: str, headers: dict[str, str] | None = None):
    return _respond(status, {"error": {"code": code, "message": message}}, headers)


def _allowed_origins() -> set[str]:
    return {o.strip().rstrip("/").lower() for o in (os.environ.get("CONNECTOR_ALLOWED_ORIGINS") or "").split(",") if o.strip()}


def _origin_ok() -> bool:
    """No Origin header (an app's server, curl) passes: the bearer token is the gate. A browser Origin must be listed."""
    origin = request.headers.get("Origin")
    if origin is None:
        return True
    try:
        parsed = urlparse(origin)
    except ValueError:
        return False
    normalized = f"{parsed.scheme}://{parsed.netloc}".lower() if parsed.scheme and parsed.netloc else ""
    return bool(normalized) and normalized in _allowed_origins()


def hide_while_disabled():
    """App-level ``before_request`` hook (``backend/main.py`` registers it right after the session hook).

    While the connector is off, ``/mcp`` must be indistinguishable from any unknown path, for every method. Raising
    a 404 here would skip the hooks that run after this one (CSP nonce, device cookie) and the session handling
    keyed on the endpoint name, and the 404 page would differ in its headers and in its nonce. Instead the request is
    turned into one that matched no route: no rule, no endpoint, and a ``NotFound`` routing error that replaces
    Werkzeug's 405 for PUT, PATCH and the like. Every later hook and the app's own 404 handler then behave exactly as
    for an unknown URL."""
    if request.path == "/mcp" and not connector_auth.enabled():
        request.url_rule = None
        request.view_args = None
        request.routing_exception = NotFound()


def _throttle_ip(ip: str):
    """A 429 reply when this IP has used up its allowance for requests that did not present a valid token."""
    if not allow_request(f"connector-ip:{ip}", max_events=Config.RATE_LIMIT_CONNECTOR_IP_PER_MIN, window_seconds=60.0):
        return _error(429, "rate_limited", "Too many requests.", {"Retry-After": "30"})
    return None


@bp.route("/mcp", methods=["GET", "POST", "DELETE", "OPTIONS"], provide_automatic_options=False)
def mcp():
    """The connector endpoint. Server API: the caller proves itself with a bearer token from CONNECTOR_TOKENS
    (hashed, checked by ``authenticate``), not a cookie, so there is no CSRF token. Disabled: the app's 404."""
    if not connector_auth.enabled():
        abort(404)  # normally decided earlier by hide_while_disabled; kept so the view is safe on its own
    request.environ[NO_SERVER_TIMING_KEY] = True
    if not _origin_ok():
        return _error(403, "forbidden_origin", "Origin not allowed.")
    ip = canonical_ip(client_ip(request))
    # A request that is not a well-formed, authenticated call is charged to its IP (a shared vendor address is not
    # throttled by other callers once a valid token is presented: those are limited per token label instead).
    if request.method != "POST":
        return _throttle_ip(ip) or _error(405, "method_not_allowed", "Use POST.", {"Allow": "POST"})
    length = request.content_length
    if length is None:
        return _throttle_ip(ip) or _error(411, "length_required", "Content-Length is required.")
    if length > MAX_BODY_BYTES:
        return _throttle_ip(ip) or _error(413, "body_too_large", "Request body too large.")

    label = connector_auth.authenticate(request.headers.get("Authorization"))
    if label is None:
        throttled = _throttle_ip(ip)
        if throttled is not None:
            return throttled
        if not allow_request(f"connector-fail:{ip}", max_events=Config.RATE_LIMIT_CONNECTOR_FAIL_PER_MIN, window_seconds=60.0):
            return _error(429, "rate_limited", "Too many failed attempts.", {"Retry-After": "60"})
        return _error(401, "unauthorized", "A valid bearer token is required.", {"WWW-Authenticate": "Bearer"})

    payload, bad = protocol.parse_body(request.get_data(cache=False))
    if bad is not None:
        if not allow_request(f"connector:{label}", max_events=Config.RATE_LIMIT_CONNECTOR_CALL_PER_MIN, window_seconds=60.0):
            return _error(429, "rate_limited", "Rate limit reached. Retry in a minute.", {"Retry-After": "30"})
        return _respond(bad.status, bad.body, bad.headers)
    reply = protocol.handle(payload, label=label, protocol_header=request.headers.get("MCP-Protocol-Version"))
    return _respond(reply.status, reply.body, reply.headers)
