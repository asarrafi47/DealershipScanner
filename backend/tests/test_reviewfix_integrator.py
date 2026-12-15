"""Regression tests for the review round that followed the 2026-12 audit fixes.

One section per review finding id (the findings are tracked privately; ids are kept so a reader
can match a test to its change log line). Nothing here touches the network or a real database.
"""

from __future__ import annotations

import pytest

import backend.utils.query_parser as qp


@pytest.fixture
def parser_vocab(monkeypatch):
    pairs = (("Toyota", "Camry"), ("Honda", "Civic"), ("BMW", "X5"))
    monkeypatch.setattr(qp, "_load_inventory_keywords", lambda key: (pairs, (), (), (), ("LX", "XLE")))
    monkeypatch.setattr(qp, "_load_package_names", lambda key: ("Sunroof",))


# --- SEARCH-01: a mileage cap leaves no dangling "under" behind ---------------------------


@pytest.mark.parametrize(
    "query",
    [
        "camry under 50k miles 2019",
        "camry under 50,000 miles 2019",
        "2019 camry under 50k mi",
        "civic less than 80,000 miles 2020 or newer",
    ],
)
def test_mileage_cap_next_to_a_year_is_not_a_price(parser_vocab, query):
    assert qp._extract_max_price(query)[0] is None
    assert "max_price" not in qp.parse_natural_query(query)


def test_price_cap_and_mileage_cap_in_one_query(parser_vocab):
    f = qp.parse_natural_query("civic under $20,000 under 50k miles")
    assert f["max_price"] == 20000
    assert f["max_mileage"] == 50000


# --- SEARCH-02: a bare "between A and B" is money only when both ends are price-sized -----


@pytest.mark.parametrize(
    "query",
    [
        "sedan between 30 and 40 mpg",
        "suv between 5 and 7 seats",
        "car between 4 and 6 cylinders",
        "car between 4 and 6 seats",
    ],
)
def test_bare_number_pair_with_a_unit_is_not_a_price(parser_vocab, query):
    assert qp._extract_max_price(query)[0] is None


def test_bare_price_sized_range_is_still_a_price(parser_vocab):
    assert qp._extract_max_price("civic between 15000 and 20000")[0] == 20000
    assert qp._extract_max_price("civic between $15,000 and $20,000")[0] == 20000
    assert qp._extract_max_price("civic between 15k and 20k")[0] == 20000


# --- WEBAUTH-01: a phone photo (a JPEG with a multi-picture index) is a JPEG ---------------


def _mpo_bytes() -> bytes:
    from io import BytesIO

    from PIL import Image

    a = Image.new("RGB", (8, 8), (200, 10, 10))
    b = Image.new("RGB", (8, 8), (10, 200, 10))
    buf = BytesIO()
    a.save(buf, format="MPO", save_all=True, append_images=[b])
    return buf.getvalue()


def test_dealer_upload_accepts_a_multi_picture_jpeg():
    from PIL import Image
    from io import BytesIO

    from backend.dealer.routes import _image_upload_problem

    data = _mpo_bytes()
    assert Image.open(BytesIO(data)).format == "MPO"  # the premise: Pillow names it MPO
    assert _image_upload_problem(data, "image/jpeg") is None


def test_dealer_upload_still_rejects_a_png_declared_as_jpeg():
    from io import BytesIO

    from PIL import Image

    from backend.dealer.routes import _image_upload_problem

    buf = BytesIO()
    Image.new("RGB", (4, 4)).save(buf, format="PNG")
    assert _image_upload_problem(buf.getvalue(), "image/jpeg") is not None
    assert _image_upload_problem(buf.getvalue(), "image/png") is None


# --- WEBAUTH-04: a failed geo read is served once and never cached ------------------------


def test_geo_coords_failed_read_is_not_cached(monkeypatch, tmp_path):
    import backend.db.dealer_geo as dg
    from backend.db import inventory_db
    from backend.db.repositories import listings_repo

    monkeypatch.setattr(inventory_db, "DB_PATH", str(tmp_path / "geo_retry_store"))
    inventory_db.clear_inventory_listings_cache()
    inventory_db.init_inventory_db()

    real = dg.load_registry_coords_map
    state = {"fail": True}

    def flaky(conn, *, strict=False):
        if strict and state["fail"]:
            raise RuntimeError("transient read failure")
        return real(conn, strict=strict)

    monkeypatch.setattr(dg, "load_registry_coords_map", flaky)

    first = listings_repo.listings_geo_coords_maps()
    assert set(first) >= {"dealer_coords", "registry_coords", "registry_id_by_host"}
    assert listings_repo._geo_coords_cache_value is None  # nothing stored from the failed read

    state["fail"] = False
    second = listings_repo.listings_geo_coords_maps()
    assert listings_repo._geo_coords_cache_value is second  # the retry succeeded and is cached
    inventory_db.clear_inventory_listings_cache()


# --- FETCH_FRONT_CFG-01: a redirect's body is never read ----------------------------------

from backend.tests import loopback_http as _loopback  # noqa: E402

allow_loopback = _loopback.allow_loopback
loopback_server = _loopback.loopback_server
no_env_proxy = _loopback.no_env_proxy
resolver = _loopback.resolver


def test_redirect_with_an_endless_body_is_not_read(loopback_server, resolver, allow_loopback, no_env_proxy):
    import backend.utils.guarded_fetch as gf

    resolver.table["feed.example.org"] = ["127.0.0.1"]
    sent = []
    declared = 256 * 1024 * 1024

    def hostile_redirect(h):
        h.send_response(302)
        h.send_header("Location", "/b")
        h.send_header("Content-Length", str(declared))
        h.end_headers()
        total = 0
        chunk = b"x" * 65536
        try:
            while total < declared:
                h.wfile.write(chunk)
                total += len(chunk)
        except OSError:
            pass
        sent.append(total)

    loopback_server.routes["/a"] = hostile_redirect
    loopback_server.routes["/b"] = (200, {}, b"done")
    r = gf.guarded_get(loopback_server.url("feed.example.org", "/a"), timeout=5)
    assert r.content == b"done"
    # The client hung up after the headers; it did not drain the body.
    for _ in range(100):
        if sent:
            break
        import time

        time.sleep(0.05)
    assert sent and sent[0] < declared // 4


# --- FETCH_FRONT_CFG-04: a mistyped host is not reported as a private address -------------

from backend.tests.test_secfix_s3_ssrf_media import PUBLIC_IP  # noqa: E402


def test_infer_says_unresolvable_for_a_name_with_no_address(resolver):
    from backend.dev import dealer_url_infer as infer

    resolver.table["gone.example.org"] = []
    reason = infer._host_blocked("gone.example.org", resolve=True)
    assert reason and "does not resolve" in reason
    assert "private" not in reason


def test_infer_still_says_private_for_a_name_that_resolves_privately(resolver):
    from backend.dev import dealer_url_infer as infer

    resolver.table["inside.example.org"] = ["10.0.0.5"]
    assert "private or loopback" in infer._host_blocked("inside.example.org", resolve=True)
    assert "private or loopback" in infer._host_blocked("10.0.0.5", resolve=True)
    assert infer._host_blocked("localhost", resolve=True) == "localhost targets are not allowed"
    resolver.table["ok.example.org"] = [PUBLIC_IP]
    assert infer._host_blocked("ok.example.org", resolve=True) is False


def test_infer_reports_a_host_that_stops_resolving_at_fetch_time(monkeypatch, resolver):
    import backend.utils.guarded_fetch as gf
    from backend.dev import dealer_url_infer as infer

    monkeypatch.setattr(infer, "_host_blocked", lambda host, resolve=False: False)

    def boom(*a, **kw):
        raise gf.FetchUnresolved("no address")

    monkeypatch.setattr(gf, "guarded_get", boom)
    out = infer.infer_dealer_from_url("https://dealer.example.org/")
    assert out["ok"] is False and "does not resolve" in out["error"]


# --- SEARCH-06: only a transient write failure is kept for another try --------------------


def _enricher_for_writes():
    import threading

    from backend.enrichment import service

    e = service.InventoryEnricher.__new__(service.InventoryEnricher)
    e._catalog_lock = threading.Lock()
    e._db_write_lock = threading.Lock()
    e._write_buffer = []
    e._prefetch_cache = None
    return service, e


def test_a_batch_that_can_never_be_written_is_dropped_not_requeued(monkeypatch):
    service, e = _enricher_for_writes()

    def poison(batch):
        raise ValueError("column rejects this value")

    monkeypatch.setattr(e, "_do_batch_write", poison)
    batch = [(i, {"cylinders": 4}) for i in range(1, service.BATCH_COMMIT_SIZE + 1)]
    with pytest.raises(ValueError):
        e._write_batch_or_requeue(batch)
    assert e._write_buffer == []  # not held for every later save to re-run


def test_a_transient_failure_is_kept_and_the_buffer_is_bounded(monkeypatch):
    service, e = _enricher_for_writes()
    # a driver's transient error is recognised by class name and module, as a psycopg OperationalError
    transient = type("OperationalError", (Exception,), {"__module__": "psycopg.errors"})

    def locked(batch):
        raise transient("connection dropped")

    monkeypatch.setattr(e, "_do_batch_write", locked)
    batch = [(i, {"cylinders": 4}) for i in range(1, 11)]
    with pytest.raises(transient):
        e._write_batch_or_requeue(batch)
    assert e._write_buffer == batch
    # a long outage cannot grow the buffer without bound
    big = [(i, {"cylinders": 4}) for i in range(service._WRITE_BUFFER_MAX + 25)]
    with pytest.raises(transient):
        e._write_batch_or_requeue(big)
    assert len(e._write_buffer) == service._WRITE_BUFFER_MAX


# --- SEARCH-07: compound secret parameter names are masked --------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "https://x.example/a?key=SECRETVALUE",
        "https://x.example/a?api_key=SECRETVALUE&q=1",
        "https://x.example/a?q=1&client_secret=SECRETVALUE",
        "https://x.example/a?api_token=SECRETVALUE",
        "https://x.example/a?auth_token=SECRETVALUE&z=2",
        "https://x.example/a?private_key=SECRETVALUE",
        "https://x.example/a?access_token=SECRETVALUE",
        "https://x.example/a?password=SECRETVALUE",
        "https://x.example/a?sig=SECRETVALUE",
        "HTTPSConnectionPool: Max retries (url: /a?X-Api-Key=SECRETVALUE)",
    ],
)
def test_url_secret_parameters_are_masked(url):
    from backend.utils.log_redact import redact_url_secrets

    out = redact_url_secrets(url)
    assert "SECRETVALUE" not in out
    assert "REDACTED" in out


def test_url_redaction_leaves_other_parameters_alone():
    from backend.utils.log_redact import redact_url_secrets

    url = "https://x.example/a?monkey=banana&token_type=bearer&q=civic&city=Charlotte"
    assert redact_url_secrets(url) == url
    assert redact_url_secrets("a_" * 5000 + "?q=1") == "a_" * 5000 + "?q=1"


# --- SEARCH-04: an average over other model years is context, not a price verdict ---------


def test_cross_year_average_gives_no_above_or_below_verdict(monkeypatch):
    import backend.utils.market_price as mp

    groups = {
        ("toyota", "camry", "le", 2025, "0-10k"): [30000.0, 30500.0],
        **{("toyota", "camry", "le", 2018 + i % 6, "50-75k"): [18000.0 + 100 * i] for i in range(15)},
    }
    idx = mp.CohortIndex(dict(groups), geo_label="nationwide inventory", region_count=0)
    monkeypatch.setattr(mp, "get_cohort_index", lambda **kw: idx)
    out = mp.market_price_for_car(
        {"make": "Toyota", "model": "Camry", "trim": "LE", "year": 2025, "mileage": 1000, "price": 31000}
    )
    assert out is not None
    assert out["vs_market"] == "insufficient_comparables"
    assert out["delta_pct"] is None and out["delta_dollars"] is None
    assert out["avg_price"] > 0  # the average is still shown for context


def test_same_year_cohort_still_gives_a_verdict(monkeypatch):
    import backend.utils.market_price as mp

    idx = mp.CohortIndex(
        {("honda", "civic", "lx", 2022, "25-50k"): [20000.0, 20000.0, 20000.0]},
        geo_label="nationwide inventory",
        region_count=0,
    )
    monkeypatch.setattr(mp, "get_cohort_index", lambda **kw: idx)
    out = mp.market_price_for_car(
        {"make": "Honda", "model": "Civic", "trim": "LX", "year": 2022, "mileage": 40000, "price": 24000}
    )
    assert out["vs_market"] == "above_market" and out["delta_pct"] == 20.0


# --- TESTS-isolation: a refused production boot must not leave backend.main half built ----


def test_app_factory_rebuilds_the_app_after_a_refused_boot(request, monkeypatch, tmp_path):
    """Found by shuffling: the reload of ``backend.main`` raises part way when a production guard
    refuses the boot, which left ``backend.main.app`` without a secret key or routes for whichever
    test imported it next. The fixture's teardown now rebuilds it."""
    import backend.main as main

    # drive the fixture's own generator by hand, so its teardown can be observed inside the test
    fixture_def = request._fixturemanager.getfixturedefs("app_factory", request.node)[-1]
    gen = fixture_def.func(monkeypatch, tmp_path)
    make = next(gen)
    with pytest.raises(RuntimeError, match="SECRET_KEY"):
        make(production=True, SECRET_KEY="changeme", FLASK_SECRET_KEY=None)
    assert not main.app.secret_key  # the premise: the refused boot left the module half built
    with pytest.raises(StopIteration):
        next(gen)  # the teardown runs the rebuild
    assert main.app.secret_key
    rules = {r.rule for r in main.app.url_map.iter_rules()}
    assert "/login" in rules and "/api/listings/cars" in rules
