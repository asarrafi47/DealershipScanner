"""Regression tests for the S8_late audit bundle.

* WEB-03: destructive forms carry ``data-confirm`` (no inline ``onsubmit``), also for a username
  that contains quote characters.
* WEB-06: dealer-sourced URLs are scheme-checked wherever they land in an ``href``.
* WEB-10 / LLM-13 / WEB-08 / MOB-11: the page-side behaviour is driven by
  ``backend/tests/js/secfix_s8_late.test.js`` (run here too); the sign-out cleanup in the iOS app
  is checked at source level.
* AUTHZ-04: the consumer premium webhook grants only for a paid premium session, and the org
  webhook does not let an old subscription ending overwrite the current one.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from backend.tests.test_admin_onboard_paused import _login, _make_app
from backend.utils.roles import ROLE_ADMIN

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATES = REPO_ROOT / "frontend" / "templates"
STATIC = REPO_ROOT / "frontend" / "static"
JS_TEST_DIR = Path(__file__).resolve().parent / "js"
SWIFT_BRIDGE = (
    REPO_ROOT / "ios" / "SarrafiCars" / "SarrafiCars" / "Networking" / "SessionCookieBridge.swift"
)

_INLINE_HANDLER_ATTR = re.compile(r"""\son(?:submit|click|error|load|change)\s*=""", re.IGNORECASE)


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_s8_late_node_suite_passes() -> None:
    proc = subprocess.run(
        [shutil.which("node"), "--test", str(JS_TEST_DIR / "secfix_s8_late.test.js")],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=str(JS_TEST_DIR),
        check=False,
    )
    assert proc.returncode == 0, proc.stdout[-6000:] + proc.stderr[-2000:]


# --------------------------------------------------------------------------- WEB-03

_HOSTILE_NAME = "x');alert(1);//"


def test_admin_users_page_has_no_inline_handler_for_a_username_with_quotes(monkeypatch, tmp_path, app_factory) -> None:
    from backend.db.users_db import save_user

    app = _make_app(app_factory, monkeypatch, tmp_path)
    client = app.test_client()
    with client:
        _login(client, email="siteadmin@example.com", role=ROLE_ADMIN)
        uid = save_user(_HOSTILE_NAME, "hostile@example.com", "long-enough-password")
        rv = client.get("/admin/users")
        assert rv.status_code == 200
        html = rv.get_data(as_text=True)
    assert not _INLINE_HANDLER_ATTR.search(html)
    # The name reaches the page only as escaped attribute text, read by confirm_forms.js.
    assert f'data-confirm="Delete user #{uid} (x&#39;);alert(1);//)?"' in html
    assert "confirm('" not in html


def test_no_template_carries_an_inline_event_handler_attribute() -> None:
    offenders = []
    for path in sorted(TEMPLATES.rglob("*.html")):
        text = re.sub(r"\{#.*?#\}", "", path.read_text(encoding="utf-8"), flags=re.S)
        if _INLINE_HANDLER_ATTR.search(text):
            offenders.append(path.relative_to(TEMPLATES).as_posix())
    assert offenders == []


def test_card_image_fallback_is_a_listener_not_an_attribute() -> None:
    src = (STATIC / "listings" / "card.js").read_text(encoding="utf-8")
    assert "onerror=" not in src
    assert "wireCardImageFallback" in src
    assert 'grid.addEventListener(\n            "error"' in src


# --------------------------------------------------------------------------- WEB-06


def test_http_url_filter_drops_non_http_schemes(app_factory) -> None:
    env = app_factory().app.jinja_env
    render = lambda v: env.from_string("{{ v | http_url }}").render(v=v)  # noqa: E731
    assert render("javascript:alert(1)") == ""
    assert render("data:text/html,x") == ""
    assert render("https://www.carfax.com/vehiclehistory/ar20/abc") == "https://www.carfax.com/vehiclehistory/ar20/abc"


def _admin_inventory_detail_html(monkeypatch, tmp_path, app_factory, carfax_url: str) -> str:
    app = _make_app(app_factory, monkeypatch, tmp_path)
    car = {
        "id": 4242,
        "vin": "1HGCV1F30LA000001",
        "year": 2020,
        "make": "Honda",
        "model": "Accord",
        "carfax_url": carfax_url,
        "source_url": "https://dealer.example/vdp/4242",
        "gallery": [],
        "history_highlights": [],
    }
    monkeypatch.setattr("backend.dealer.admin.routes.get_car_by_id", lambda *a, **k: dict(car))
    monkeypatch.setattr("backend.dealer.admin.inventory_queries.car_visible_to_profile", lambda *a, **k: True)
    client = app.test_client()
    with client:
        _login(client, email="siteadmin@example.com", role=ROLE_ADMIN)
        rv = client.get("/admin/inventory/4242")
        assert rv.status_code == 200
        return rv.get_data(as_text=True)


def test_admin_inventory_detail_does_not_link_a_non_http_carfax_url(monkeypatch, tmp_path, app_factory) -> None:
    html = _admin_inventory_detail_html(monkeypatch, tmp_path, app_factory, "javascript:alert(1)")
    assert 'href="javascript:' not in html  # the raw value may still be listed as plain text
    assert "Open Carfax link" not in html
    assert "No Carfax URL stored." in html


def test_admin_inventory_detail_links_an_http_carfax_url(monkeypatch, tmp_path, app_factory) -> None:
    url = "https://www.carfax.com/VehicleHistory/p/Report.cfx?partner=x&vin=1HGCV1F30LA000001"
    html = _admin_inventory_detail_html(monkeypatch, tmp_path, app_factory, url)
    assert 'href="https://www.carfax.com/VehicleHistory/p/Report.cfx?partner=x&amp;vin=1HGCV1F30LA000001"' in html
    assert "Open Carfax link" in html


@pytest.mark.parametrize(
    "rel,snippets",
    [
        (
            "car.html",
            [
                "{% set listing_vdp_url = (car.listing_vdp_url | http_url) or (car.source_url | http_url) %}",
                'href="{{ car.carfax_url | http_url }}"',
                'href="{{ window_sticker_oem_url | http_url }}"',
            ],
        ),
        ("dealership.html", ['href="{{ o.source_url | http_url }}"']),
        ("admin/inventory_detail.html", ['href="{{ car.carfax_url | http_url }}"']),
    ],
)
def test_dealer_sourced_hrefs_go_through_http_url(rel: str, snippets: list[str]) -> None:
    text = (TEMPLATES / rel).read_text(encoding="utf-8")
    for snippet in snippets:
        assert snippet in text, (rel, snippet)
    # No dealer-sourced value is printed into an href without the filter.
    raw = re.findall(r'href="\{\{\s*([^}|]+?)\s*\}\}"', text)
    dealer_sourced = {
        "car.carfax_url",
        "car.source_url",
        "car.listing_vdp_url",
        "car.dealer_url",
        "o.source_url",
        "window_sticker_oem_url",
    }
    assert dealer_sourced.isdisjoint(raw), sorted(dealer_sourced.intersection(raw))


# --------------------------------------------------------------------------- MOB-11


def test_ios_sign_out_wipes_the_web_view_data_store() -> None:
    src = SWIFT_BRIDGE.read_text(encoding="utf-8")
    clear = src.split("static func clearSessionCookies()", 1)[1].split("private static func allWebViewCookies", 1)[0]
    assert "await clearWebsiteData()" in clear
    assert "WKWebsiteDataStore.default().removeData(" in src
    assert "WKWebsiteDataStore.allWebsiteDataTypes()" in src


def test_assistant_panel_carries_the_account_it_belongs_to() -> None:
    html = (TEMPLATES / "_ai_chatbot.html").read_text(encoding="utf-8")
    panel = re.search(r'<section id="ai-chat-panel"[^>]*>', html)
    assert panel and "data-owner=" in panel.group(0)
    js = (STATIC / "ai_chatbot.js").read_text(encoding="utf-8")
    assert "sessionStorage.setItem(HIST_KEY" in js
    assert "localStorage.setItem(HIST_KEY" not in js


# --------------------------------------------------------------------------- AUTHZ-04


@pytest.fixture
def premium_user(monkeypatch, app_factory):
    monkeypatch.setenv("BILLING_STRIPE_ENABLED", "1")
    monkeypatch.setenv("STRIPE_SECRET_KEY", "sk_test_fake")
    monkeypatch.setenv("STRIPE_PREMIUM_WEBHOOK_SECRET", "whsec_premium")
    monkeypatch.setenv("STRIPE_WEBHOOK_SECRET", "whsec_org")
    app = app_factory().app
    from backend.db.users_db import save_user

    uid = save_user("s8premium", "s8premium@example.com", "long-enough-password")
    return app, uid


def _premium_event(app, event) -> None:
    with patch("backend.billing.routes.construct_premium_webhook_event", return_value=event):
        rv = app.test_client().post("/billing/premium/webhook", data=b"{}", headers={"Stripe-Signature": "x"})
    assert rv.status_code == 200


def _checkout_completed(uid: int, **overrides) -> dict:
    obj = {
        "id": "cs_s8",
        "mode": "subscription",
        "payment_status": "paid",
        "customer": "cus_s8",
        "subscription": "sub_s8",
        "metadata": {"user_id": str(uid), "premium": "1", "plan_id": "complete"},
    }
    obj.update(overrides)
    return {"type": "checkout.session.completed", "data": {"object": obj}}


def _snapshot(uid: int) -> dict:
    from backend.db.users_db import get_user_billing_snapshot

    return get_user_billing_snapshot(uid) or {}


def test_paid_premium_checkout_session_grants_premium(premium_user) -> None:
    app, uid = premium_user
    _premium_event(app, _checkout_completed(uid))
    snap = _snapshot(uid)
    assert snap["is_premium"] is True
    assert snap["premium_stripe_subscription_id"] == "sub_s8"
    assert snap["subscription_plan_id"] == "complete"


def test_checkout_session_without_payment_needed_still_grants(premium_user) -> None:
    app, uid = premium_user
    _premium_event(app, _checkout_completed(uid, payment_status="no_payment_required"))
    assert _snapshot(uid)["is_premium"] is True


@pytest.mark.parametrize(
    "overrides",
    [
        {"payment_status": "unpaid"},
        {"payment_status": None},
        {"mode": "payment"},
        {"metadata": {"user_id": "{uid}"}},
        {"metadata": {"user_id": "{uid}", "premium": "0"}},
        {"metadata": {"user_id": "{uid}", "org_id": "7"}},
        {"metadata": {"user_id": "{uid}", "org_id": "7", "premium": "1"}},
    ],
    ids=["unpaid", "no-status", "payment-mode", "no-marker", "marker-off", "org-checkout", "org-with-marker"],
)
def test_checkout_session_that_is_not_a_paid_premium_session_grants_nothing(premium_user, overrides) -> None:
    app, uid = premium_user
    overrides = {
        k: ({mk: (mv.format(uid=uid) if isinstance(mv, str) else mv) for mk, mv in v.items()} if k == "metadata" else v)
        for k, v in overrides.items()
    }
    _premium_event(app, _checkout_completed(uid, **overrides))
    snap = _snapshot(uid)
    assert snap["is_premium"] is False
    assert not snap.get("premium_stripe_subscription_id")


def test_unpaid_session_then_active_subscription_event_still_grants(premium_user) -> None:
    """A delayed payment method: the unpaid session grants nothing, the active subscription does."""
    app, uid = premium_user
    _premium_event(app, _checkout_completed(uid, payment_status="unpaid"))
    assert _snapshot(uid)["is_premium"] is False
    _premium_event(
        app,
        {
            "type": "customer.subscription.updated",
            "data": {
                "object": {
                    "id": "sub_s8",
                    "status": "active",
                    "metadata": {"user_id": str(uid), "premium": "1", "plan_id": "complete"},
                }
            },
        },
    )
    assert _snapshot(uid)["is_premium"] is True


def _post_org_event(app, etype: str, sub_id: str, status: str, *, held: str | None) -> MagicMock:
    update = MagicMock()
    event = {
        "type": etype,
        "data": {"object": {"id": sub_id, "customer": "cus_org", "status": status, "metadata": {"org_id": "7"}}},
    }
    with (
        patch("backend.billing.routes.construct_webhook_event", return_value=event),
        patch("backend.billing.routes.get_org", return_value={"id": 7, "stripe_subscription_id": held}),
        patch("backend.billing.routes.update_org_stripe_subscription", update),
        patch("backend.billing.routes.invalidate_org_billing_cache", MagicMock()),
    ):
        rv = app.test_client().post("/billing/webhook", data=b"{}", headers={"Stripe-Signature": "x"})
    assert rv.status_code == 200
    return update


def test_org_webhook_old_subscription_ending_does_not_overwrite_the_current_one(premium_user) -> None:
    app, _uid = premium_user
    assert _post_org_event(app, "customer.subscription.deleted", "sub_old", "canceled", held="sub_new").call_count == 0
    assert _post_org_event(app, "customer.subscription.updated", "sub_old", "past_due", held="sub_new").call_count == 0


def test_org_webhook_current_subscription_ending_and_new_active_subscription_still_write(premium_user) -> None:
    app, _uid = premium_user
    ended = _post_org_event(app, "customer.subscription.deleted", "sub_new", "canceled", held="sub_new")
    assert ended.call_count == 1 and ended.call_args.kwargs["status"] == "canceled"
    # No subscription held yet, or an active event for a different subscription: written as before.
    assert _post_org_event(app, "customer.subscription.updated", "sub_new", "active", held=None).call_count == 1
    replaced = _post_org_event(app, "customer.subscription.updated", "sub_new", "active", held="sub_old")
    assert replaced.call_count == 1 and replaced.call_args.kwargs["subscription_id"] == "sub_new"
