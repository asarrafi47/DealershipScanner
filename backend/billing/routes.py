from __future__ import annotations

import logging
from typing import Any

from flask import Blueprint, abort, jsonify, redirect, render_template, request, session, url_for

from backend.billing.checkout_service import create_plan_checkout_session, verify_plan_checkout_session
from backend.billing.access import invalidate_access, is_site_admin
from backend.billing.catalog import LEGACY_PREMIUM_PLAN_ID, get_plan, plan_display_list
from backend.billing.stripe_billing import (
    billing_enabled,
    construct_premium_webhook_event,
    construct_webhook_event,
    create_checkout_session,
    create_premium_checkout_session,
    stripe_subscription_active,
    unix_to_iso,
    verify_premium_checkout_session,
)
from backend.billing.entitlements import (
    invalidate_billing_cache,
    invalidate_org_billing_cache,
)
from backend.db.users_db import (
    get_org,
    get_user_billing_snapshot,
    grant_user_premium,
    revoke_user_premium,
    update_org_stripe_subscription,
)
from backend.utils.roles import is_admin_role  # noqa: F401  (re-export)

_log = logging.getLogger(__name__)

bp = Blueprint("billing", __name__, url_prefix="/billing")


def _require_app_login() -> int:
    uid = session.get("user_id")
    if not uid:
        return 0
    try:
        return int(uid)
    except (TypeError, ValueError):
        return 0


def _session_org_id() -> int:
    oid = session.get("org_id")
    if not oid:
        return 0
    try:
        return int(oid)
    except (TypeError, ValueError):
        return 0


@bp.route("/required")
def billing_required():
    if not billing_enabled():
        return redirect(url_for("app_home"))
    uid = _require_app_login()
    if not uid:
        return redirect(url_for("login_page"))
    if is_site_admin():
        return redirect(url_for("app_home"))
    org_id = _session_org_id()
    org = get_org(org_id) if org_id else None
    return render_template("billing_required.html", org=org, billing_enabled=True)


@bp.route("/checkout")
def billing_checkout():
    if not billing_enabled():
        return redirect(url_for("app_home"))
    uid = _require_app_login()
    if not uid:
        return redirect(url_for("login_page"))
    if is_site_admin():
        return redirect(url_for("app_home"))
    org_id = _session_org_id()
    if not org_id:
        return redirect(url_for("app_home"))
    user_email = (session.get("user_email") or "").strip() or ""
    if not user_email:
        # get_user_by_login returns email, but we don't store it in session currently
        user_email = ""
    try:
        cs = create_checkout_session(request=request, org_id=org_id, user_id=uid, user_email=user_email)
        return redirect(cs["url"])
    except Exception:
        _log.exception("billing checkout session creation failed")
        return redirect(url_for("billing.billing_required"))


@bp.route("/success")
def billing_success():
    if not billing_enabled():
        return redirect(url_for("app_home"))
    uid = _require_app_login()
    if not uid:
        return redirect(url_for("login_page"))
    if is_site_admin():
        return redirect(url_for("app_home"))
    org_id = _session_org_id()
    if not org_id:
        return redirect(url_for("app_home"))
    org = get_org(org_id)
    if org:
        session["org_subscription_status"] = (org.get("stripe_subscription_status") or "").strip().lower() or None
    return render_template("billing_success.html", org=org)


@bp.route("/webhook", methods=["POST"])
def stripe_webhook():
    if not billing_enabled():
        abort(404)
    payload = request.get_data(cache=False) or b""
    sig = request.headers.get("Stripe-Signature") or ""
    try:
        event = construct_webhook_event(payload, sig)
    except Exception:
        _log.warning("stripe webhook signature verification failed", exc_info=True)
        return jsonify({"ok": False, "error": "invalid_signature"}), 400

    etype = (event.get("type") or "").strip()
    obj = ((event.get("data") or {}).get("object") or {}) if isinstance(event.get("data"), dict) else {}

    # Only these event types carry a Subscription (or Checkout Session pointing to one) that
    # this handler knows how to translate into an org's subscription_id/status. Anything else
    # (e.g. invoice.*, which inherits the subscription's metadata) is acknowledged and ignored
    # rather than blindly written into the org row.
    _ALLOWED_ORG_WEBHOOK_EVENTS = (
        "checkout.session.completed",
        "customer.subscription.created",
        "customer.subscription.updated",
        "customer.subscription.deleted",
    )
    if etype not in _ALLOWED_ORG_WEBHOOK_EVENTS:
        return jsonify({"ok": True})

    def _org_id_from_metadata(o: dict[str, Any]) -> int:
        md = o.get("metadata") or {}
        if not isinstance(md, dict):
            return 0
        raw = (md.get("org_id") or "").strip()
        try:
            return int(raw)
        except (TypeError, ValueError):
            return 0

    org_id = _org_id_from_metadata(obj)
    customer = obj.get("customer")
    subscription_id = obj.get("id")
    status = obj.get("status")
    cpe = unix_to_iso(obj.get("current_period_end"))

    # Some event types send a Checkout Session object. Prefer the subscription it points to.
    if etype in ("checkout.session.completed",):
        org_id = _org_id_from_metadata(obj) or org_id
        customer = obj.get("customer") or customer
        subscription_id = obj.get("subscription") or subscription_id
        status = None
        cpe = None

    # An old, replaced subscription ending must not overwrite the status of the newer one
    # (same rule as the consumer webhook's B-041 revoke guard). Only ending events are held
    # back; an active event for a new subscription still becomes the org's subscription.
    if org_id and etype != "checkout.session.completed" and (
        etype == "customer.subscription.deleted" or not stripe_subscription_active(str(status or ""))
    ):
        held = str((get_org(org_id) or {}).get("stripe_subscription_id") or "").strip()
        if held and subscription_id and held != str(subscription_id):
            _log.info("org status write skipped for org_id=%d: sub %s is not the held sub", org_id, subscription_id)
            return jsonify({"ok": True})

    if org_id:
        update_org_stripe_subscription(
            org_id,
            customer_id=str(customer) if customer else None,
            subscription_id=str(subscription_id) if subscription_id else None,
            status=str(status) if status else None,
            current_period_end_iso=str(cpe) if cpe else None,
        )
        invalidate_org_billing_cache(org_id)

    return jsonify({"ok": True})


# ── Consumer premium (user-level subscription) ───────────────────────────────

@bp.route("/premium/checkout")
def premium_checkout():
    if not billing_enabled():
        return redirect(url_for("premium_page"))
    uid = _require_app_login()
    if not uid:
        return redirect(url_for("login_page") + "?next=/premium")
    user_email = (session.get("user_email") or "").strip()
    try:
        cs = create_premium_checkout_session(request=request, user_id=uid, user_email=user_email)
        return redirect(cs["url"])
    except Exception:
        _log.exception("premium checkout session creation failed")
        return redirect(url_for("premium_page"))


@bp.route("/premium/success")
def premium_success():
    uid = _require_app_login()
    if not uid:
        return redirect(url_for("login_page") + "?next=/premium")
    activated = False
    checkout_error = ""
    if billing_enabled():
        stripe_sid = (request.args.get("session_id") or "").strip()
        if not stripe_sid:
            checkout_error = "missing_session"
        elif verify_premium_checkout_session(session_id=stripe_sid, user_id=uid):
            grant_user_premium(uid, session_id=stripe_sid)
            invalidate_billing_cache(uid)
            invalidate_access()
            session["user_is_premium"] = True
            activated = True
        else:
            checkout_error = "payment_not_verified"
            _log.warning(
                "premium success: checkout session not verified (user_id=%s session_id=%s)",
                uid,
                stripe_sid[:24] + "…" if len(stripe_sid) > 24 else stripe_sid,
            )
    else:
        checkout_error = "billing_disabled"
    return render_template(
        "premium_success.html",
        premium_activated=activated,
        checkout_error=checkout_error,
    )


def _premium_checkout_session_grantable(obj: dict[str, Any]) -> bool:
    """True when a completed Checkout Session event may grant consumer premium.

    Same conditions the success-URL verifier applies: a consumer-premium subscription
    session (``metadata.premium == "1"``, not an org checkout) that is paid, or needs no
    payment (trial / 100% coupon). An unpaid session, e.g. a delayed payment method that
    has not settled yet, grants nothing until the subscription itself becomes active.
    """
    md = obj.get("metadata")
    if not isinstance(md, dict):
        return False
    if str(md.get("premium") or "").strip() != "1":
        return False
    if str(md.get("org_id") or "").strip():
        return False
    if str(obj.get("payment_status") or "").strip().lower() not in ("paid", "no_payment_required"):
        return False
    mode = str(obj.get("mode") or "").strip().lower()
    return not mode or mode == "subscription"


@bp.route("/premium/webhook", methods=["POST"])
def premium_webhook():
    if not billing_enabled():
        abort(404)
    payload = request.get_data(cache=False) or b""
    sig = request.headers.get("Stripe-Signature") or ""
    try:
        event = construct_premium_webhook_event(payload, sig)
    except Exception:
        _log.warning("premium webhook signature verification failed", exc_info=True)
        return jsonify({"ok": False, "error": "invalid_signature"}), 400

    etype = (event.get("type") or "").strip()
    obj = ((event.get("data") or {}).get("object") or {}) if isinstance(event.get("data"), dict) else {}

    def _premium_user_id_from_metadata(o: dict[str, Any]) -> int:
        md = o.get("metadata") or {}
        if not isinstance(md, dict):
            return 0
        raw_uid = (md.get("user_id") or "").strip()
        try:
            return int(raw_uid)
        except (TypeError, ValueError):
            return 0

    if etype == "checkout.session.completed":
        user_id = _premium_user_id_from_metadata(obj)
        customer = obj.get("customer")
        session_id = obj.get("id")
        subscription_id = obj.get("subscription")
        if user_id > 0 and not _premium_checkout_session_grantable(obj):
            _log.info(
                "premium grant ignored for user_id=%d: checkout session %s is not a paid premium session",
                user_id,
                session_id,
            )
        elif user_id > 0:
            md = obj.get("metadata") or {}
            plan_id = (md.get("plan_id") or "").strip().lower() or None
            grant_user_premium(
                user_id,
                customer_id=str(customer) if customer else None,
                session_id=str(session_id) if session_id else None,
                subscription_id=str(subscription_id) if subscription_id else None,
                plan_id=plan_id,
            )
            invalidate_billing_cache(user_id)
            _log.info("premium granted to user_id=%d via webhook plan=%s", user_id, plan_id)

    elif etype in ("customer.subscription.updated", "customer.subscription.deleted"):
        user_id = _premium_user_id_from_metadata(obj)
        if user_id <= 0:
            return jsonify({"ok": True})
        customer = obj.get("customer")
        subscription_id = obj.get("id")
        status = obj.get("status")
        if etype == "customer.subscription.deleted" or not stripe_subscription_active(status):
            # An old, replaced subscription ending must not revoke the newer one (B-041).
            held = str((get_user_billing_snapshot(user_id) or {}).get("premium_stripe_subscription_id") or "").strip()
            if held and subscription_id and held != str(subscription_id):
                _log.info("premium revoke skipped for user_id=%d: sub %s is not the held sub", user_id, subscription_id)
                return jsonify({"ok": True})
            revoke_user_premium(user_id)
            invalidate_billing_cache(user_id)
            _log.info("premium revoked for user_id=%d (status=%s)", user_id, status)
        elif str((obj.get("metadata") or {}).get("premium") or "").strip() != "1":
            _log.info("premium renew ignored for user_id=%d: subscription metadata lacks premium=1", user_id)
        else:
            # Same held-subscription rule as the revoke branch: an event for some OTHER live
            # subscription of this user must not overwrite the held subscription id and plan
            # (checkout.session.completed is what makes a newly bought subscription the held one).
            held = str((get_user_billing_snapshot(user_id) or {}).get("premium_stripe_subscription_id") or "").strip()
            if held and subscription_id and held != str(subscription_id):
                _log.info("premium renew skipped for user_id=%d: sub %s is not the held sub", user_id, subscription_id)
                return jsonify({"ok": True})
            md = obj.get("metadata") or {}
            plan_id = (md.get("plan_id") or "").strip().lower() or None
            grant_user_premium(
                user_id,
                customer_id=str(customer) if customer else None,
                subscription_id=str(subscription_id) if subscription_id else None,
                plan_id=plan_id,
            )
            invalidate_billing_cache(user_id)
            _log.info("premium renewed for user_id=%d (status=%s plan=%s)", user_id, status, plan_id)

    return jsonify({"ok": True})


# ── Multi-plan consumer checkout (catalog scaffold) ───────────────────────────

@bp.route("/plans")
def billing_plans_api():
    """JSON catalog for pricing UI (no secrets). 404 while billing is off (the site is free)."""
    if not billing_enabled():
        abort(404)
    return jsonify({"plans": plan_display_list(), "billing_enabled": billing_enabled()})


@bp.route("/plan/checkout")
def plan_checkout():
    if not billing_enabled():
        return redirect(url_for("premium_page"))
    uid = _require_app_login()
    if not uid:
        return redirect(url_for("login_page") + "?next=/premium")
    plan_id = (request.args.get("plan") or "complete").strip().lower()
    promo = (request.args.get("promo") or request.args.get("code") or "").strip() or None
    plan = get_plan(plan_id)
    if not plan or plan.monthly_cents <= 0:
        return redirect(url_for("premium_page"))
    user_email = (session.get("user_email") or "").strip()
    try:
        cs = create_plan_checkout_session(
            request=request,
            user_id=uid,
            user_email=user_email,
            plan_id=plan_id,
            promo_code=promo,
        )
        return redirect(cs["url"])
    except Exception:
        _log.exception("plan checkout failed plan_id=%s", plan_id)
        return redirect(url_for("premium_page", plan=plan_id))


@bp.route("/plan/success")
def plan_checkout_success():
    uid = _require_app_login()
    if not uid:
        return redirect(url_for("login_page") + "?next=/premium")
    plan_id = (request.args.get("plan") or "complete").strip().lower()
    activated = False
    checkout_error = ""
    if billing_enabled():
        stripe_sid = (request.args.get("session_id") or "").strip()
        if not stripe_sid:
            checkout_error = "missing_session"
        elif verify_plan_checkout_session(session_id=stripe_sid, user_id=uid, plan_id=plan_id):
            grant_user_premium(uid, session_id=stripe_sid, plan_id=plan_id)
            invalidate_billing_cache(uid)
            invalidate_access()
            # The plan decides the features (backend.billing.access reads it from
            # the DB); the legacy "premium" flag means the Complete bundle only.
            session["user_is_premium"] = plan_id == LEGACY_PREMIUM_PLAN_ID
            session["subscription_plan_id"] = plan_id
            activated = True
        else:
            checkout_error = "payment_not_verified"
    else:
        checkout_error = "billing_disabled"
    return render_template(
        "premium_success.html",
        premium_activated=activated,
        checkout_error=checkout_error,
        plan_id=plan_id,
    )

