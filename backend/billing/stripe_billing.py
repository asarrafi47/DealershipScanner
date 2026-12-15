from __future__ import annotations

import os

from backend.config import Config
from datetime import datetime, timezone
from typing import Any

from backend.utils.runtime_env import is_production_env


def billing_enabled() -> bool:
    return Config.billing_stripe_enabled()


def _require_env(name: str) -> str:
    v = (os.environ.get(name) or "").strip()
    if not v and is_production_env() and billing_enabled():
        raise RuntimeError(f"{name} must be set when BILLING_STRIPE_ENABLED=1 in production.")
    return v


def stripe_secret_key() -> str:
    return _require_env("STRIPE_SECRET_KEY")


def stripe_webhook_secret() -> str:
    return _require_env("STRIPE_WEBHOOK_SECRET")


def stripe_price_id() -> str:
    return _require_env("STRIPE_PRICE_ID")


def stripe_premium_price_id() -> str:
    return _require_env("STRIPE_PREMIUM_PRICE_ID")


def stripe_premium_webhook_secret() -> str:
    return _require_env("STRIPE_PREMIUM_WEBHOOK_SECRET")


def stripe_subscription_active(status: str | None) -> bool:
    return (status or "").strip().lower() in ("active", "trialing")


def base_url_from_request(request) -> str:
    forced = Config.public_base_url().rstrip("/")
    if forced:
        return forced
    # Best-effort for local usage. For reverse proxies, set PUBLIC_BASE_URL.
    return (request.host_url or "").rstrip("/")


def unix_to_iso(ts: int | float | None) -> str | None:
    if ts is None:
        return None
    try:
        dt = datetime.fromtimestamp(float(ts), tz=timezone.utc)
    except Exception:
        return None
    return dt.isoformat()


def create_checkout_session(
    *,
    request: Any,
    org_id: int,
    user_id: int,
    user_email: str,
) -> dict[str, Any]:
    if not billing_enabled():
        raise RuntimeError("Billing is disabled.")
    import stripe  # type: ignore

    stripe.api_key = stripe_secret_key()
    price = stripe_price_id()
    if not price:
        raise RuntimeError("STRIPE_PRICE_ID is not set.")
    base = base_url_from_request(request)
    success = f"{base}/billing/success?session_id={{CHECKOUT_SESSION_ID}}"
    cancel = f"{base}/billing/required"
    cs = stripe.checkout.Session.create(
        mode="subscription",
        line_items=[{"price": price, "quantity": 1}],
        success_url=success,
        cancel_url=cancel,
        client_reference_id=str(int(org_id)),
        customer_email=(user_email or "").strip() or None,
        metadata={
            "org_id": str(int(org_id)),
            "user_id": str(int(user_id)),
        },
        subscription_data={
            "metadata": {
                "org_id": str(int(org_id)),
            }
        },
        allow_promotion_codes=True,
    )
    return cs


def create_premium_checkout_session(
    *,
    request: Any,
    user_id: int,
    user_email: str,
) -> dict[str, Any]:
    if not billing_enabled():
        raise RuntimeError("Billing is disabled.")
    import stripe  # type: ignore

    stripe.api_key = stripe_secret_key()
    price = stripe_premium_price_id()
    if not price:
        raise RuntimeError("STRIPE_PREMIUM_PRICE_ID is not set.")
    base = base_url_from_request(request)
    success = f"{base}/billing/premium/success?session_id={{CHECKOUT_SESSION_ID}}"
    cancel = f"{base}/premium"
    uid = str(int(user_id))
    premium_md = {"user_id": uid, "premium": "1"}
    cs = stripe.checkout.Session.create(
        mode="subscription",
        line_items=[{"price": price, "quantity": 1}],
        success_url=success,
        cancel_url=cancel,
        customer_email=(user_email or "").strip() or None,
        metadata=premium_md,
        subscription_data={"metadata": premium_md},
        allow_promotion_codes=True,
    )
    return cs


def _stripe_to_dict(obj: Any) -> dict[str, Any]:
    """Plain dict for a Stripe API object.

    In current stripe releases ``StripeObject`` is no longer a ``dict``, so
    ``dict(obj)`` raises TypeError; ``to_dict()`` is the supported conversion.
    Plain dicts (and older dict-based objects) keep the previous ``dict(obj)`` path.
    """
    to_dict = getattr(obj, "to_dict", None)
    if callable(to_dict):
        return to_dict()
    return dict(obj)


def construct_webhook_event(payload: bytes, sig_header: str) -> dict[str, Any]:
    import stripe  # type: ignore

    stripe.api_key = stripe_secret_key()
    secret = stripe_webhook_secret()
    if not secret:
        raise RuntimeError("STRIPE_WEBHOOK_SECRET is not set.")
    evt = stripe.Webhook.construct_event(payload=payload, sig_header=sig_header, secret=secret)
    return _stripe_to_dict(evt)


def checkout_session_subscription_active(cs: dict[str, Any]) -> bool:
    """True when the (expanded) Checkout Session's subscription is active or trialing.

    A completed session outlives its subscription, so a cancelled user could replay
    an old success URL; fail closed unless the subscription object was expanded
    and is still live (SEC-A-003 / B-032).
    """
    sub = cs.get("subscription")
    if not isinstance(sub, dict):
        try:
            sub = _stripe_to_dict(sub) if sub is not None and not isinstance(sub, str) else None
        except (TypeError, ValueError):
            sub = None
    if not sub:
        return False
    return stripe_subscription_active(sub.get("status"))


def verify_premium_checkout_session(*, session_id: str, user_id: int) -> bool:
    """
    Confirm a Stripe Checkout Session completed for consumer premium (recurring subscription).

    Returns False on any mismatch or Stripe error (caller should log).
    """
    sid = (session_id or "").strip()
    if not sid or not billing_enabled():
        return False
    try:
        uid = int(user_id)
    except (TypeError, ValueError):
        return False
    if uid <= 0:
        return False
    import stripe  # type: ignore

    stripe.api_key = stripe_secret_key()
    cs = stripe.checkout.Session.retrieve(sid, expand=["subscription"])
    if not isinstance(cs, dict):
        cs = _stripe_to_dict(cs)
    if (cs.get("status") or "").strip().lower() != "complete":
        return False
    pay = (cs.get("payment_status") or "").strip().lower()
    if pay not in ("paid", "no_payment_required"):
        return False
    mode = (cs.get("mode") or "").strip().lower()
    if mode and mode != "subscription":
        return False
    md = cs.get("metadata") if isinstance(cs.get("metadata"), dict) else {}
    if str(md.get("user_id") or "").strip() != str(uid):
        return False
    if str(md.get("premium") or "").strip() != "1":
        return False
    # This legacy route grants the Complete bundle; a Research/Assistant plan
    # session must not unlock it (B-032).
    from backend.billing.catalog import LEGACY_PREMIUM_PLAN_ID

    md_plan = str(md.get("plan_id") or "").strip().lower()
    if md_plan and md_plan != LEGACY_PREMIUM_PLAN_ID:
        return False
    return checkout_session_subscription_active(cs)


def construct_premium_webhook_event(payload: bytes, sig_header: str) -> dict[str, Any]:
    import stripe  # type: ignore

    stripe.api_key = stripe_secret_key()
    secret = stripe_premium_webhook_secret()
    if not secret:
        raise RuntimeError("STRIPE_PREMIUM_WEBHOOK_SECRET is not set.")
    evt = stripe.Webhook.construct_event(payload=payload, sig_header=sig_header, secret=secret)
    return _stripe_to_dict(evt)


def create_customer_portal_session(*, request: Any, customer_id: str) -> dict[str, Any]:
    """Stripe Billing Portal session for subscription self-service (C3)."""
    if not billing_enabled():
        raise RuntimeError("Billing is disabled.")
    cid = (customer_id or "").strip()
    if not cid:
        raise RuntimeError("Stripe customer id is required.")
    import stripe  # type: ignore

    stripe.api_key = stripe_secret_key()
    base = base_url_from_request(request)
    return_url = f"{base}/account/billing"
    portal = stripe.billing_portal.Session.create(
        customer=cid,
        return_url=return_url,
    )
    if not isinstance(portal, dict):
        portal = _stripe_to_dict(portal)
    return portal

