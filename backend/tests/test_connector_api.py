"""``/mcp`` through the real app: off by default, bearer auth, limits, protocol shapes, no cookies, no leaks."""

from __future__ import annotations

import ast
import io
import json
import logging
import re
from pathlib import Path

import pytest

from backend.config import Config
from backend.connector import auth, protocol, tools
from backend.db import geo as geo_mod
from backend.db.repositories import grid_cards_repo, listings_repo, search_repo
from backend.tests.test_connector_fields import make_card, make_row
from backend.utils import ip_rate_limit

ROOT = Path(__file__).resolve().parents[2]
TOKEN = "t" * 43
OTHER = "u" * 43
ENTRY = f"muse:{auth.hash_token(TOKEN)}"
ACCEPT = "application/json, text/event-stream"


class FakeScope:
    partial = False

    def __init__(self, cards):
        self._cards = cards

    def cards_json(self):
        return [json.dumps(c) for c in self._cards]


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    tools.SCOPE_CACHE.clear()
    ip_rate_limit.clear_rate_limit_state()
    monkeypatch.setattr(geo_mod, "zip_to_coords", lambda z: (35.2, -80.8))
    monkeypatch.setattr(
        grid_cards_repo, "cards_near",
        lambda *a, **k: FakeScope([make_card(i, distance_miles=float(i)) for i in range(1, 8)]),
    )
    yield
    tools.SCOPE_CACHE.clear()
    ip_rate_limit.clear_rate_limit_state()


@pytest.fixture
def client(app_factory):
    return app_factory(CONNECTOR_TOKENS=ENTRY).app.test_client()


def rpc(client, method, params=None, *, id=1, token=TOKEN, headers=None, **kw):
    body = {"jsonrpc": "2.0", "method": method}
    if id is not None:
        body["id"] = id
    if params is not None:
        body["params"] = params
    h = {"Authorization": f"Bearer {token}", "Accept": ACCEPT, **(headers or {})}
    if token is None:
        h.pop("Authorization")
    return client.post("/mcp", json=body, headers=h, **kw)


def call(client, name, arguments=None, **kw):
    return rpc(client, "tools/call", {"name": name, "arguments": arguments or {}}, **kw)


# --- off by default -------------------------------------------------------------------------------------------


def _shape(resp, path: bytes):
    """Everything an outside observer sees, minus values that are random or time-dependent by design."""
    headers = {}
    for key, value in resp.headers.items():
        if key.lower() in ("date", "content-length", "server-timing", "set-cookie"):
            continue
        headers[key.lower()] = re.sub(r"'nonce-[^']*'", "'nonce-X'", value)
    cookies = sorted(
        re.sub(r"(?i)expires=[^;]*", "expires=X", re.sub(r"^([^=]+)=[^;]*", r"\1=", c)) for c in resp.headers.getlist("Set-Cookie")
    )
    body = b"" if resp.request.method == "HEAD" else re.sub(rb'nonce="[^"]*"', b'nonce="X"', resp.get_data().replace(path, b"/X"))
    return resp.status_code, headers, cookies, body


@pytest.mark.parametrize("env", [
    {"CONNECTOR_TOKENS": None},
    {"CONNECTOR_TOKENS": ""},
    {"CONNECTOR_TOKENS": "muse:short, BAD:" + "0" * 64 + ", nocolon, :" + "0" * 64},
    {"CONNECTOR_TOKENS": ENTRY, "CONNECTOR_ENABLED": "0"},
])
def test_disabled_answers_exactly_like_an_unknown_page(app_factory, env):
    """Status, every header, every cookie and the body, for every method, signed out and with a stale site session,
    with CSP enforced (production's default), compared against a path that does not exist."""
    app = app_factory(CSP_ENFORCE="1", **env).app
    for with_session in (False, True):
        for method in ("get", "head", "post", "delete", "options", "put", "patch"):
            seen = []
            for path in ("/mcp", "/definitely-not-a-page"):
                c = app.test_client()
                if with_session:
                    with c.session_transaction() as sess:
                        sess["user_id"] = 123  # not a real account: the session policy ends it, as for any page
                resp = getattr(c, method)(path, headers={"Authorization": f"Bearer {TOKEN}"})
                seen.append(_shape(resp, path.encode()))
            assert seen[0][0] == 404 and seen[0] == seen[1], (method, with_session, seen)
    assert "Content-Security-Policy" in app.test_client().get("/definitely-not-a-page").headers, "the comparison must include CSP"


def test_enabled_state_follows_the_variable_per_request(app_factory, monkeypatch):
    c = app_factory(CONNECTOR_TOKENS=None).app.test_client()
    assert rpc(c, "ping").status_code == 404
    monkeypatch.setenv("CONNECTOR_TOKENS", ENTRY)
    assert rpc(c, "ping").status_code == 200
    monkeypatch.setenv("CONNECTOR_TOKENS", "")
    assert rpc(c, "ping").status_code == 404


# --- authentication -------------------------------------------------------------------------------------------


def test_missing_wrong_and_revoked_tokens_are_401(client):
    for token in (None, "wrong", OTHER, TOKEN[:-1], ""):
        r = rpc(client, "ping", token=token)
        assert r.status_code == 401, token
        assert r.headers["WWW-Authenticate"] == "Bearer"
        assert r.headers["Cache-Control"] == "no-store"
    assert rpc(client, "ping").status_code == 200


def test_a_revoked_label_stops_working_while_the_other_keeps_working(app_factory, monkeypatch):
    second = f"duet:{auth.hash_token(OTHER)}"
    c = app_factory(CONNECTOR_TOKENS=f"{ENTRY},{second}").app.test_client()
    assert rpc(c, "ping").status_code == 200 and rpc(c, "ping", token=OTHER).status_code == 200
    monkeypatch.setenv("CONNECTOR_TOKENS", second)  # the owner removes the first label
    assert rpc(c, "ping").status_code == 401
    assert rpc(c, "ping", token=OTHER).status_code == 200


def test_every_configured_entry_is_compared_even_after_a_match(monkeypatch):
    entries = ",".join(f"app{i}:{auth.hash_token(f'tok{i}' * 8)}" for i in range(4))
    monkeypatch.setenv("CONNECTOR_TOKENS", entries)
    seen = []
    real = auth.hmac.compare_digest
    monkeypatch.setattr(auth.hmac, "compare_digest", lambda a, b: seen.append(1) or real(a, b))
    assert auth.authenticate("Bearer " + "tok0" * 8) == "app0", "the first entry matches"
    assert len(seen) == 4, "yet all four entries were still compared (no early exit)"
    seen.clear()
    assert auth.authenticate("Bearer nope") is None and len(seen) == 4


def test_token_length_cap(app_factory):
    long_ok, too_long = "k" * 512, "k" * 513
    entries = f"a:{auth.hash_token(long_ok)},b:{auth.hash_token(too_long)}"
    c = app_factory(CONNECTOR_TOKENS=entries).app.test_client()
    assert rpc(c, "ping", token=long_ok).status_code == 200
    assert rpc(c, "ping", token=too_long).status_code == 401


def test_token_in_the_query_string_is_not_accepted(client):
    r = client.post("/mcp?access_token=" + TOKEN, json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
    assert r.status_code == 401


@pytest.mark.parametrize("header", ["Basic " + "x" * 20, "bearer", "Bearer", "Token " + TOKEN, TOKEN, "Bearer  "])
def test_other_authorization_shapes_are_401(client, header):
    r = client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}, headers={"Authorization": header})
    assert r.status_code == 401


def test_scheme_is_case_insensitive_and_second_label_works(app_factory):
    second = f"duet:{auth.hash_token(OTHER)}"
    c = app_factory(CONNECTOR_TOKENS=f"{ENTRY}, {second}").app.test_client()
    for tok in (TOKEN, OTHER):
        r = c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}, headers={"Authorization": f"BEARER {tok}"})
        assert r.status_code == 200


def _from(ip):
    return {"environ_overrides": {"REMOTE_ADDR": ip}}


def test_failed_attempts_are_limited_per_ip_but_valid_tokens_keep_working(client, monkeypatch):
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_FAIL_PER_MIN", 3)
    codes = [rpc(client, "ping", token="wrong", **_from("198.51.100.7")).status_code for _ in range(5)]
    assert codes == [401, 401, 401, 429, 429]
    assert rpc(client, "ping", token="wrong", **_from("198.51.100.8")).status_code == 401, "another address has its own allowance"
    assert rpc(client, "ping", **_from("198.51.100.7")).status_code == 200, "a valid token is not throttled by earlier failures"


def test_requests_without_a_valid_token_are_limited_per_ip_but_valid_ones_are_not(client, monkeypatch):
    """Design section 6: a shared vendor address is not throttled by other callers once a token is presented."""
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_IP_PER_MIN", 4)
    junk = [rpc(client, "ping", token=None, **_from("203.0.113.5")).status_code for _ in range(6)]
    assert junk[:4] == [401] * 4 and junk[4:] == [429, 429]
    assert rpc(client, "ping", token=None, **_from("203.0.113.5")).headers["Retry-After"]
    assert [rpc(client, "ping", **_from("203.0.113.5")).status_code for _ in range(10)] == [200] * 10
    assert rpc(client, "ping", token=None, **_from("203.0.113.6")).status_code == 401, "a different address is untouched"
    # An IPv6 caller is bucketed by its /64: two addresses in one /64 share the allowance.
    first = [rpc(client, "ping", token=None, **_from("2001:db8:1:2::1")).status_code for _ in range(4)]
    assert first == [401] * 4
    assert rpc(client, "ping", token=None, **_from("2001:db8:1:2::ffff")).status_code == 429
    assert rpc(client, "ping", token=None, **_from("2001:db8:1:3::1")).status_code == 401


# --- transport guards -----------------------------------------------------------------------------------------


@pytest.mark.parametrize("method", ["get", "delete", "options"])
def test_other_methods_are_405_with_allow_when_enabled(client, method):
    r = getattr(client, method)("/mcp", headers={"Authorization": f"Bearer {TOKEN}"})
    assert r.status_code == 405 and r.headers["Allow"] == "POST"
    assert "Set-Cookie" not in r.headers


def _padded_ping(total: int) -> bytes:
    base = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping", "params": {"pad": ""}}, separators=(",", ":")).encode()
    body = base.replace(b'"pad":""', b'"pad":"' + b"x" * (total - len(base)) + b'"')
    assert len(body) == total
    return body


def test_body_limit_is_exactly_sixteen_kib(client):
    h = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
    assert client.post("/mcp", data=_padded_ping(16 * 1024), headers=h).status_code == 200
    r = client.post("/mcp", data=_padded_ping(16 * 1024 + 1), headers=h)
    assert r.status_code == 413 and r.get_json()["error"]["code"] == "body_too_large"
    assert client.post("/mcp", data=b"x" * (1024 * 1024), headers={"Content-Type": "application/json"}).status_code == 413


def test_a_body_without_a_length_is_411(client):
    from werkzeug.test import EnvironBuilder

    h = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
    environ = EnvironBuilder("/mcp", method="POST", headers=h, data=b"{}").get_environ()
    environ.pop("CONTENT_LENGTH", None)  # a chunked-style body: no length (the test client would add one back)
    seen: dict = {}
    b"".join(client.application.wsgi_app(environ, lambda status, headers, exc=None: seen.update(status=status)))
    assert int(seen["status"].split()[0]) == 411


def test_bad_bodies(client):
    h = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
    r = client.post("/mcp", data=b"{nope", headers=h)
    assert r.status_code == 400 and r.get_json()["error"]["code"] == protocol.PARSE_ERROR
    r = client.post("/mcp", data=b"\xff\xfe", headers=h)
    assert r.status_code == 400
    batch = [{"jsonrpc": "2.0", "id": i, "method": "ping"} for i in range(5)]
    r = client.post("/mcp", data=json.dumps(batch), headers=h)
    assert r.status_code == 400 and r.get_json()["error"]["code"] == protocol.INVALID_REQUEST
    r = client.post("/mcp", data=b'"hello"', headers=h)
    assert r.status_code == 400
    r = client.post("/mcp", data=json.dumps({"id": 1, "method": "ping"}), headers=h)
    assert r.status_code == 400, "jsonrpc must be 2.0"


def test_hostile_but_authenticated_bodies_get_a_clean_answer_not_a_500(client, caplog):
    h = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
    with caplog.at_level(logging.ERROR):
        r = client.post("/mcp", data=b"[" * 16000, headers=h)  # json.loads recursion
        assert r.status_code == 400 and r.get_json()["error"]["code"] == protocol.PARSE_ERROR
        r = client.post("/mcp", data=b'{"jsonrpc":"2.0","id":1,"method":"ping","params":' + b"[" * 9000 + b"}", headers=h)
        assert r.status_code == 400
        # NaN, Infinity and 1e999 are accepted by Python's json: they must stay arguments the tool refuses.
        for literal in (b"NaN", b"Infinity", b"-Infinity", b"1e999", b"1" + b"0" * 400):
            body = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_vehicles","arguments":{"zip":"28173","max_price":' + literal + b"}}}"
            r = client.post("/mcp", data=body, headers=h)
            assert r.status_code == 200, literal
        # A lone surrogate in an argument name must not break the JSON encoder.
        body = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_vehicles","arguments":{"zip":"28173","\\ud800":1}}}'
        r = client.post("/mcp", data=body, headers=h)
        assert r.status_code == 200 and r.get_json()["result"]["isError"] is True
    assert not [rec for rec in caplog.records if rec.levelno >= logging.ERROR], "no traceback was logged for caller mistakes"


def test_origin_is_checked_when_present(app_factory, monkeypatch):
    c = app_factory(CONNECTOR_TOKENS=ENTRY).app.test_client()
    assert rpc(c, "ping", headers={"Origin": "https://evil.example"}).status_code == 403
    assert rpc(c, "ping", headers={"Origin": "null"}).status_code == 403
    assert rpc(c, "ping").status_code == 200
    monkeypatch.setenv("CONNECTOR_ALLOWED_ORIGINS", "https://inspector.example/, https://other.example")
    assert rpc(c, "ping", headers={"Origin": "https://inspector.example"}).status_code == 200
    assert rpc(c, "ping", headers={"Origin": "https://evil.example"}).status_code == 403


def test_responses_carry_no_cookie_session_id_or_timing_even_with_a_site_session(client):
    with client.session_transaction() as s:
        s["user_id"] = 123
    for r in (rpc(client, "ping"), call(client, "list_makes_models"), rpc(client, "ping", token="bad")):
        assert "Set-Cookie" not in r.headers, r.status_code
        assert "Mcp-Session-Id" not in r.headers and "Server-Timing" not in r.headers
        assert r.headers["Cache-Control"] == "no-store"


# --- protocol -------------------------------------------------------------------------------------------------


def test_initialize_legacy(client):
    r = rpc(client, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}})
    res = r.get_json()["result"]
    assert r.status_code == 200 and res["protocolVersion"] == "2025-06-18"
    assert res["capabilities"]["tools"] and res["serverInfo"]["name"] and "untrusted" in res["instructions"]
    assert rpc(client, "initialize", {"protocolVersion": "1999-01-01"}).get_json()["result"]["protocolVersion"] == protocol.LEGACY_LATEST
    assert rpc(client, "initialize").get_json()["result"]["protocolVersion"] == protocol.LEGACY_LATEST


def test_discover_and_new_era_markers(client):
    res = rpc(client, "server/discover", headers={"MCP-Protocol-Version": "2026-07-28"}).get_json()["result"]
    assert res["resultType"] == "complete" and "2026-07-28" in res["supportedVersions"] and res["capabilities"]["tools"] is not None
    listed = rpc(client, "tools/list", headers={"MCP-Protocol-Version": "2026-07-28"}).get_json()["result"]
    assert listed["resultType"] == "complete"
    legacy = rpc(client, "tools/list", headers={"MCP-Protocol-Version": "2025-06-18"}).get_json()["result"]
    assert "resultType" not in legacy and len(legacy["tools"]) == 3


def test_unsupported_protocol_version_header_is_400(client):
    r = rpc(client, "ping", headers={"MCP-Protocol-Version": "2020-01-01"})
    assert r.status_code == 400 and "Supported" in r.get_json()["error"]["message"]


def test_notifications_and_responses_are_202_without_a_body(client):
    r = rpc(client, "notifications/initialized", id=None)
    assert r.status_code == 202 and r.get_data() == b""
    r = client.post("/mcp", json={"jsonrpc": "2.0", "id": 9, "result": {}}, headers={"Authorization": f"Bearer {TOKEN}"})
    assert r.status_code == 202


@pytest.mark.parametrize("raw_id", ["1e999", "NaN", "Infinity", "1.5", "[1]", '{"a":1}', "true", '"abc"', "7"])
def test_error_replies_are_strict_json_whatever_the_request_id(client, raw_id):
    def strict(token):
        raise ValueError(f"not valid JSON: {token}")

    body = ('{"jsonrpc":"2.0","id":' + raw_id + ',"method":"ping"}').encode()
    h = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json", "MCP-Protocol-Version": "2020-01-01"}
    r = client.post("/mcp", data=body, headers=h)
    assert r.status_code == 400
    echoed = json.loads(r.get_data(), parse_constant=strict)["id"]
    assert echoed == {"7": 7, '"abc"': "abc"}.get(raw_id), (raw_id, echoed)


def test_ping_unknown_method_and_bad_params(client):
    assert rpc(client, "ping").get_json() == {"jsonrpc": "2.0", "id": 1, "result": {}}
    err = rpc(client, "resources/list").get_json()["error"]
    assert err["code"] == protocol.METHOD_NOT_FOUND
    assert rpc(client, "tools/call", {"name": "nope"}).get_json()["error"]["code"] == protocol.INVALID_PARAMS
    assert rpc(client, "tools/call", ["x"]).get_json()["error"]["code"] == protocol.INVALID_PARAMS
    assert rpc(client, "ping", id=True).status_code == 400
    assert rpc(client, "ping", id="abc").get_json()["id"] == "abc"


def test_tools_list_is_read_only_and_complete(client):
    tools_ = rpc(client, "tools/list").get_json()["result"]["tools"]
    assert {t["name"] for t in tools_} == {"search_vehicles", "get_vehicle", "list_makes_models"}
    assert all(t["annotations"]["readOnlyHint"] is True for t in tools_)


def test_search_through_the_wire(client):
    r = call(client, "search_vehicles", {"zip": "28173", "limit": 3})
    res = r.get_json()["result"]
    assert r.status_code == 200 and res["isError"] is False
    assert res["structuredContent"]["count"] == 3 and res["structuredContent"]["vehicles"][0]["id"] == 1
    assert json.loads(res["content"][0]["text"]) == res["structuredContent"]
    vehicle = res["structuredContent"]["vehicles"][0]
    assert "dealer_id" not in vehicle and "vin" not in vehicle and "title" not in vehicle


def test_get_vehicle_through_the_wire_and_its_own_limit(client, monkeypatch):
    monkeypatch.setattr(search_repo, "search_cars", lambda **kw: [make_row()])
    monkeypatch.setattr(
        listings_repo, "serialize_cars_for_listings_grid",
        lambda rows: [make_card(int(r["id"])) for r in rows],
    )
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_DETAIL_PER_MIN", 2)
    res = call(client, "get_vehicle", {"id": 1}).get_json()["result"]
    assert res["isError"] is False and res["structuredContent"]["vehicle"]["vin"] == "1HGCM82633A004352"
    assert call(client, "get_vehicle", {"vin": "1HGCM82633A004352"}).status_code == 200
    r = call(client, "get_vehicle", {"id": 1})
    assert r.status_code == 429 and r.headers["Retry-After"]
    assert call(client, "get_vehicle", {"id": "x"}).status_code == 429, "the bucket counts every call, valid or not"
    assert call(client, "search_vehicles", {"zip": "28173"}).status_code == 200, "other tools have their own bucket"


def test_list_makes_models_through_the_wire_and_its_own_limit(client, monkeypatch):
    monkeypatch.setattr(
        listings_repo, "get_filter_options",
        lambda: {"makes": ["Honda", "Toyota"], "fuel_types": ["Gasoline"], "body_styles": ["SUV"], "drivetrains": ["AWD"],
                 "model_rows": [("Toyota", "RAV4")]},
    )
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_FACETS_PER_MIN", 2)
    res = call(client, "list_makes_models", {"make": "Toyota"}).get_json()["result"]
    assert res["isError"] is False
    assert res["structuredContent"]["makes"] == ["Honda", "Toyota"] and res["structuredContent"]["models"] == ["RAV4"]
    assert call(client, "list_makes_models").status_code == 200
    assert call(client, "list_makes_models").status_code == 429


def test_every_tool_names_a_real_limit_and_the_defaults_match_the_design():
    for name, spec in tools.TOOLS.items():
        assert isinstance(getattr(Config, spec["limit_attr"]), int), name
    assert (
        Config.RATE_LIMIT_CONNECTOR_IP_PER_MIN, Config.RATE_LIMIT_CONNECTOR_FAIL_PER_MIN, Config.RATE_LIMIT_CONNECTOR_CALL_PER_MIN,
        Config.RATE_LIMIT_CONNECTOR_SEARCH_PER_MIN, Config.RATE_LIMIT_CONNECTOR_DETAIL_PER_MIN,
        Config.RATE_LIMIT_CONNECTOR_FACETS_PER_MIN, Config.RATE_LIMIT_CONNECTOR_BUILD_PER_MIN,
    ) == (120, 10, 60, 30, 10, 10, 6)


def test_tool_errors_are_results_not_protocol_errors(client):
    res = call(client, "search_vehicles", {"zip": "nope"}).get_json()["result"]
    assert res["isError"] is True and "5-digit" in res["content"][0]["text"]
    res = call(client, "search_vehicles", {"zip": "28173", "surprise": 1}).get_json()["result"]
    assert res["isError"] is True and "surprise" in res["content"][0]["text"]


def test_unexpected_failures_do_not_leak_details(client, monkeypatch, caplog):
    def boom(args):
        raise RuntimeError("password=hunter2 host=db.internal")

    monkeypatch.setitem(tools.TOOLS["list_makes_models"], "fn", boom)
    with caplog.at_level(logging.INFO):
        res = call(client, "list_makes_models").get_json()["result"]
    assert res["isError"] is True and "hunter2" not in json.dumps(res) and "internal" not in json.dumps(res)


# --- per-token limits and capacity ----------------------------------------------------------------------------


def test_per_tool_and_overall_limits_are_429_with_retry_after(client, monkeypatch):
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_SEARCH_PER_MIN", 2)
    assert [call(client, "search_vehicles", {"zip": "28173"}).status_code for _ in range(2)] == [200, 200]
    r = call(client, "search_vehicles", {"zip": "28173"})
    assert r.status_code == 429 and r.headers["Retry-After"] and r.get_json()["error"]["code"] == protocol.RATE_LIMITED
    assert call(client, "list_makes_models").status_code == 200, "other tools have their own bucket"
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_CALL_PER_MIN", 3)
    ip_rate_limit.clear_rate_limit_state()
    codes = [rpc(client, "ping").status_code for _ in range(5)]
    assert codes == [200, 200, 200, 429, 429]


def test_buckets_are_per_label(app_factory, monkeypatch):
    second = f"duet:{auth.hash_token(OTHER)}"
    c = app_factory(CONNECTOR_TOKENS=f"{ENTRY},{second}").app.test_client()
    monkeypatch.setattr(Config, "RATE_LIMIT_CONNECTOR_CALL_PER_MIN", 2)
    assert [rpc(c, "ping").status_code for _ in range(3)] == [200, 200, 429]
    assert rpc(c, "ping", token=OTHER).status_code == 200


def test_busy_service_is_503_with_retry_after(client):
    for _ in range(tools.MAX_INFLIGHT):
        assert tools._slots.acquire(blocking=False)
    try:
        r = call(client, "search_vehicles", {"zip": "28173"})
    finally:
        for _ in range(tools.MAX_INFLIGHT):
            tools._slots.release()
    assert r.status_code == 503 and r.headers["Retry-After"]
    assert call(client, "search_vehicles", {"zip": "28173"}).status_code == 200


def test_logs_never_contain_the_token_or_the_query(client, caplog):
    with caplog.at_level(logging.DEBUG):
        call(client, "search_vehicles", {"zip": "28173", "makes": ["Toyota"]})
        rpc(client, "ping", token="wrong-token-value")
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert TOKEN not in text and "wrong-token-value" not in text and "28173" not in text
    assert "label=muse" in text and "tool=search_vehicles" in text


# --- structure ------------------------------------------------------------------------------------------------

_FORBIDDEN_PREFIXES = (
    "backend.scanner", "backend.auth", "backend/db/users_db", "backend/db/users_sqlite", "backend/db/admin_users_db",
    "backend/db/dealer_portal_db", "backend/db/comments_db", "backend/db/user_history_db", "backend.dealer",
    "backend.billing", "backend.enrichment", "backend.llm", "backend.vision", "backend.dev",
    "requests", "httpx", "urllib.request", "urllib3", "aiohttp", "socket", "smtplib", "subprocess",
)


def _imports(path: Path) -> list[str]:
    out: list[str] = []
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            out += [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            out.append(node.module)
    return out


def test_connector_imports_nothing_personal_or_networked():
    files = sorted((ROOT / "backend" / "connector").glob("*.py")) + [ROOT / "backend" / "routes" / "mcp_api.py"]
    assert len(files) >= 7
    for f in files:
        for mod in _imports(f):
            assert not mod.startswith(tuple(x.replace("/", ".") for x in _FORBIDDEN_PREFIXES)), f"{f.name} imports {mod}"


def test_connector_code_has_no_write_or_egress_calls():
    """A text screen over the connector's own code (the data it reads through is the site's repositories: the grid-card
    store refreshes its own cache when a cold area is read, exactly as for any site request)."""
    forbidden = re.compile(
        r"(?i)\b(insert\s+into|update\s+\w+\s+set|delete\s+from|drop\s+table|alter\s+table|create\s+table)\b|\.write\(|\bopen\(|write_text|write_bytes|"
        r"\bshutil\b|os\.(remove|unlink|rename|makedirs)|\.commit\(|executemany|\bexecute\("
    )
    for f in sorted((ROOT / "backend" / "connector").glob("*.py")) + [ROOT / "backend" / "routes" / "mcp_api.py"]:
        assert not forbidden.search(f.read_text()), f.name


def test_the_area_read_uses_the_sites_default_store_call(client, monkeypatch):
    """cards_near is called with a position and a radius only: no hidden-dealer list, and the site's own default for
    background refresh (switching it off would make a cold area rebuild every card inline)."""
    calls: list = []

    def spy(*a, **k):
        calls.append((a, k))
        return FakeScope([make_card(1, distance_miles=1.0)])

    monkeypatch.setattr(grid_cards_repo, "cards_near", spy)
    assert call(client, "search_vehicles", {"zip": "28173"}).status_code == 200
    assert len(calls) == 1 and len(calls[0][0]) == 3 and calls[0][1] == {}
