"""Regression tests for the test-health audit bundle (H_tests).

* Stripe webhooks: real signature verification end to end (TEST-01), and the
  ``StripeObject`` -> dict conversion that made a correctly signed event fail.
* ``os.environ`` isolation between tests (TEST-02, TEST-07).
* ``fake_redis`` behaving like Redis where the rate-limit and cache code can see it (TEST-16).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from unittest.mock import MagicMock, patch

import pytest

from backend.tests import fake_redis as fr

# --- Stripe webhooks: sign with the real scheme, post to the real routes ------------------------------

ORG_SECRET = "whsec_org_unit_secret"
PREMIUM_SECRET = "whsec_premium_unit_secret"


@pytest.fixture
def stripe_app(monkeypatch, app_factory):
    monkeypatch.setenv("BILLING_STRIPE_ENABLED", "1")
    monkeypatch.setenv("STRIPE_SECRET_KEY", "sk_test_unit")
    monkeypatch.setenv("STRIPE_WEBHOOK_SECRET", ORG_SECRET)
    monkeypatch.setenv("STRIPE_PREMIUM_WEBHOOK_SECRET", PREMIUM_SECRET)
    monkeypatch.setenv("STRIPE_PRICE_ID", "price_unit")
    return app_factory().app


def _event(etype: str, obj: dict) -> bytes:
    return json.dumps(
        {"id": "evt_unit", "object": "event", "type": etype, "data": {"object": obj}}
    ).encode()


def _sign(payload: bytes, secret: str, *, timestamp: int | None = None) -> str:
    """Stripe-Signature header: ``t=<unix>,v1=HMAC_SHA256(secret, "<t>.<payload>")``."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    digest = hmac.new(secret.encode(), f"{ts}.".encode() + payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def _post(app, path: str, payload: bytes, signature: str | None):
    headers = {"Content-Type": "application/json"}
    if signature is not None:
        headers["Stripe-Signature"] = signature
    return app.test_client().post(path, data=payload, headers=headers)


def _new_user(name: str) -> int:
    from backend.db.users_db import save_user

    return save_user(name, f"{name}@example.com", "long-enough-password")


def _premium_grant_event(uid: int) -> bytes:
    return _event(
        "checkout.session.completed",
        {
            "id": "cs_unit",
            "customer": "cus_unit",
            "subscription": "sub_unit",
            "payment_status": "paid",
            "metadata": {"user_id": str(uid), "premium": "1"},
        },
    )


@pytest.mark.parametrize("signature", ["t=1,v1=deadbeef", "", None], ids=["bad", "empty", "missing"])
def test_premium_webhook_rejects_a_forged_or_unsigned_event(stripe_app, signature):
    from backend.db.users_db import get_user_premium_status

    uid = _new_user("forged_premium")
    r = _post(stripe_app, "/billing/premium/webhook", _premium_grant_event(uid), signature)
    assert r.status_code == 400 and r.get_json()["error"] == "invalid_signature"
    assert get_user_premium_status(uid) is False


def test_premium_webhook_rejects_an_event_signed_with_the_other_secret(stripe_app):
    from backend.db.users_db import get_user_premium_status

    uid = _new_user("wrong_secret")
    body = _premium_grant_event(uid)
    r = _post(stripe_app, "/billing/premium/webhook", body, _sign(body, ORG_SECRET))
    assert r.status_code == 400
    assert get_user_premium_status(uid) is False


def test_premium_webhook_rejects_an_old_signed_event(stripe_app):
    from backend.db.users_db import get_user_premium_status

    uid = _new_user("replayed_premium")
    body = _premium_grant_event(uid)
    old = _sign(body, PREMIUM_SECRET, timestamp=time.time() - 3600)
    r = _post(stripe_app, "/billing/premium/webhook", body, old)
    assert r.status_code == 400
    assert get_user_premium_status(uid) is False


def test_premium_webhook_signed_checkout_completed_grants_premium(stripe_app):
    """A correctly signed event is accepted: the verified event (a StripeObject, not a dict)
    must convert to a plain dict before the route reads it."""
    from backend.db.users_db import get_user_premium_status

    uid = _new_user("signed_premium")
    body = _premium_grant_event(uid)
    assert get_user_premium_status(uid) is False
    r = _post(stripe_app, "/billing/premium/webhook", body, _sign(body, PREMIUM_SECRET))
    assert r.status_code == 200 and r.get_json() == {"ok": True}
    assert get_user_premium_status(uid) is True


def test_premium_webhook_signed_subscription_deleted_revokes_premium(stripe_app):
    from backend.db.users_db import get_user_premium_status, grant_user_premium

    uid = _new_user("signed_revoke")
    grant_user_premium(uid, subscription_id="sub_live")
    body = _event(
        "customer.subscription.deleted",
        {"id": "sub_live", "status": "canceled", "metadata": {"user_id": str(uid), "premium": "1"}},
    )
    r = _post(stripe_app, "/billing/premium/webhook", body, _sign(body, PREMIUM_SECRET))
    assert r.status_code == 200
    assert get_user_premium_status(uid) is False


def _org_event() -> bytes:
    return _event(
        "customer.subscription.updated",
        {
            "id": "sub_org_1",
            "customer": "cus_org_1",
            "status": "active",
            "current_period_end": 1_900_000_000,
            "metadata": {"org_id": "7"},
        },
    )


@pytest.fixture
def org_update(monkeypatch):
    update = MagicMock()
    monkeypatch.setattr("backend.billing.routes.update_org_stripe_subscription", update)
    monkeypatch.setattr("backend.billing.routes.invalidate_org_billing_cache", MagicMock())
    return update


@pytest.mark.parametrize("signature", ["t=1,v1=deadbeef", None], ids=["bad", "missing"])
def test_org_webhook_rejects_a_forged_or_unsigned_event(stripe_app, org_update, signature):
    r = _post(stripe_app, "/billing/webhook", _org_event(), signature)
    assert r.status_code == 400 and r.get_json()["error"] == "invalid_signature"
    org_update.assert_not_called()


def test_org_webhook_rejects_an_old_signed_event(stripe_app, org_update):
    body = _org_event()
    r = _post(stripe_app, "/billing/webhook", body, _sign(body, ORG_SECRET, timestamp=time.time() - 3600))
    assert r.status_code == 400
    org_update.assert_not_called()


def test_org_webhook_signed_subscription_event_reaches_the_org_update(stripe_app, org_update):
    body = _org_event()
    r = _post(stripe_app, "/billing/webhook", body, _sign(body, ORG_SECRET))
    assert r.status_code == 200
    org_update.assert_called_once()
    args, kwargs = org_update.call_args
    assert args == (7,)
    assert kwargs["customer_id"] == "cus_org_1"
    assert kwargs["subscription_id"] == "sub_org_1"
    assert kwargs["status"] == "active"
    assert kwargs["current_period_end_iso"]  # unix period end converted to an ISO timestamp


def test_stripe_event_objects_convert_to_plain_dicts():
    """stripe>=8 StripeObject is not a dict: ``dict(obj)`` raises TypeError."""
    import stripe

    from backend.billing.stripe_billing import _stripe_to_dict

    obj = stripe.StripeObject.construct_from(
        {"type": "ping", "data": {"object": {"metadata": {"user_id": "5"}}}}, "sk_test_unit"
    )
    out = _stripe_to_dict(obj)
    assert type(out) is dict and type(out["data"]) is dict
    assert out["data"]["object"]["metadata"] == {"user_id": "5"}
    plain = {"a": 1}
    assert _stripe_to_dict(plain) == plain


def test_checkout_session_helpers_accept_stripe_objects(monkeypatch):
    """verify_*_checkout_session and create_plan_checkout_session get StripeObjects from stripe."""
    import stripe

    from backend.billing.stripe_billing import checkout_session_subscription_active

    sub = stripe.StripeObject.construct_from({"id": "sub_1", "status": "active"}, "sk_test_unit")
    assert checkout_session_subscription_active({"subscription": sub}) is True
    canceled = stripe.StripeObject.construct_from({"id": "sub_1", "status": "canceled"}, "sk_test_unit")
    assert checkout_session_subscription_active({"subscription": canceled}) is False

    monkeypatch.setenv("BILLING_STRIPE_ENABLED", "1")
    monkeypatch.setenv("STRIPE_SECRET_KEY", "sk_test_unit")
    from backend.billing.stripe_billing import verify_premium_checkout_session

    session = stripe.StripeObject.construct_from(
        {
            "status": "complete",
            "mode": "subscription",
            "payment_status": "paid",
            "subscription": {"id": "sub_1", "status": "active"},
            "metadata": {"user_id": "42", "premium": "1"},
        },
        "sk_test_unit",
    )
    with patch("stripe.checkout.Session.retrieve", return_value=session):
        assert verify_premium_checkout_session(session_id="cs_x", user_id=42) is True


# --- os.environ isolation between tests -----------------------------------------------------------------

_LEAKED_BY_WRITER: dict[str, str | None] = {}


def test_env_writer_changes_os_environ_directly(monkeypatch):
    """Writes the three ways production code leaks into os.environ: a plain assignment,
    ``setdefault`` after ``delenv(raising=False)`` on an absent name (no undo is recorded),
    and a secret name the vault loader would set."""
    from backend.scanner.scan_efficiency import apply_scan_only_env_defaults

    names = ("AUDITFIX_H_LEAK_PROBE", "SCANNER_POST_REPAIR", "SCANNER_POST_WINDOW_STICKER", "DEV_USERS_DB_ENCRYPTION_KEY")
    _LEAKED_BY_WRITER.update({n: os.environ.get(n) for n in names})
    os.environ["AUDITFIX_H_LEAK_PROBE"] = "1"
    monkeypatch.delenv("SCANNER_POST_REPAIR", raising=False)
    monkeypatch.setenv("SCANNER_SCAN_ONLY", "1")
    apply_scan_only_env_defaults()
    os.environ["DEV_USERS_DB_ENCRYPTION_KEY"] = "leaked-key"
    assert os.environ["SCANNER_POST_REPAIR"] == "0"


def test_env_changes_of_the_previous_test_are_gone():
    """Runs right after the writer above (file order): the environment is what it was before it."""
    assert {n: os.environ.get(n) for n in _LEAKED_BY_WRITER} == _LEAKED_BY_WRITER
    assert "AUDITFIX_H_LEAK_PROBE" not in os.environ


# --- fake_redis keeps Redis semantics the app code can rely on ------------------------------------------


@pytest.fixture
def server(monkeypatch):
    srv = fr.install(monkeypatch)
    yield srv
    fr.uninstall()


def test_fake_redis_pipeline_matches_redis_return_values(server):
    r = server
    key = "auditfix:window"

    pipe = r.pipeline(transaction=True)
    pipe.zcard(key)
    assert pipe.execute() == [0]
    assert key not in r.z  # reading a missing key does not create it

    pipe = r.pipeline(transaction=True)
    pipe.zadd(key, {"a": 1.0, "b": 2.0})
    pipe.zadd(key, {"b": 2.5, "c": 3.0})
    assert pipe.execute() == [2, 1]  # ZADD counts new members only, not score updates

    pipe = r.pipeline(transaction=True)
    pipe.zremrangebyscore(key, "-inf", 10.0)
    pipe.zcard(key)
    assert pipe.execute() == [3, 0]
    assert key not in r.z  # Redis deletes a sorted set when its last member goes

    pipe = r.pipeline(transaction=True)
    pipe.expire("auditfix:missing", 30)
    assert pipe.execute() == [False]  # EXPIRE on a missing key is a no-op
    assert "auditfix:missing" not in r.ttl


def test_fake_redis_pipeline_expire_really_expires_the_key(server):
    r = server
    pipe = r.pipeline(transaction=True)
    pipe.zadd("auditfix:ttl", {"a": 1.0})
    pipe.expire("auditfix:ttl", 60)
    pipe.execute()
    assert r.exists("auditfix:ttl") == 1 and r.ttl["auditfix:ttl"] == 60
    r.now += 61
    assert r.exists("auditfix:ttl") == 0
