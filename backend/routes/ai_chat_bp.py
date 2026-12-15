"""
Global AI assistant endpoint for the sidebar chatbot.

POST /api/ai/chat  {message, car_id?}

Works from any page (unlike the car-page-only /api/car/<id>/chat). When the user
is viewing a car, the frontend passes its id so the assistant answers with that
car as context ("is this a good deal?"); otherwise it answers general car-shopping
questions. Gated to paid/dev users via the ai_car_chat entitlement, same as the
existing car chat. CSRF is enforced the same way as the sibling api_car_chat /
api_compare_chat endpoints: main.py's before_request validates the header CSRF
token for this route's endpoint name ("ai_chat_bp.api_ai_chat").
"""
from __future__ import annotations

import logging

from flask import Blueprint, jsonify, request, session

from backend.billing.catalog import FEATURE_AI_CAR_CHAT
from backend.billing import access as paid_access
from backend.chat_budget import ChatDenied
from backend.chat_budget import web as chat_web
from backend.utils.car_chat_policy import web_research_playwright_allowed
from backend.utils.client_ip import rate_limit_ip

logger = logging.getLogger("ai_chat")

ai_chat_bp = Blueprint("ai_chat_bp", __name__)

_MAX_MESSAGE = 2000

_GENERAL_SYSTEM = (
    "You are a concise, honest car-shopping assistant for the Sarrafi Cars "
    "marketplace. Answer the user's question helpfully in 1-4 sentences. If the "
    "question is about a specific vehicle's details you were not given, say you'd "
    "need them to open that listing. Do not invent specific prices, specs, or "
    "inventory you have not been shown."
)

# Narrow task the local model handles reliably: rewrite a fuzzy shopping request
# into a concrete search phrase, or NONE. The phrase is re-parsed by the local
# parser, so no hallucinated filter ever reaches results; NONE routes to a normal
# conversational answer (so questions are never misclassified as searches).
_REWRITE_PROMPT = (
    'A car shopper said: "{msg}"\n\n'
    "If they are looking for a vehicle, rewrite it as a short concrete search "
    "phrase using standard filters: make, model, body type "
    "(SUV/sedan/coupe/truck/van/convertible/hatchback/wagon/minivan), drivetrain "
    "(AWD/FWD/RWD), fuel (gas/hybrid/electric/diesel), a max price like "
    "'under $30,000', a max mileage, or a year. Translate lifestyle to filters: "
    "family -> SUV or minivan; sporty/fast -> coupe or convertible; good on gas -> "
    "hybrid; cheap / first car / budget -> a low max price.\n"
    "If it is NOT a car search (a question, greeting, or chit-chat), reply with "
    "exactly NONE.\n\n"
    "Output only the rewritten phrase, or NONE."
)


def _client_ip() -> str:
    return rate_limit_ip(request)


# Filter keys that signal the user is searching inventory (not asking a question).
_SEARCH_SIGNAL_KEYS = frozenset({
    "make", "model", "max_price", "max_mileage", "body_style", "drivetrain",
    "fuel_type", "min_year", "max_year", "exterior_color", "cylinders", "transmission",
})
_QUESTION_STARTS = ("how ", "what ", "why ", "is ", "are ", "does ", "do ", "can ",
                    "should ", "which ", "who ", "when ", "tell me", "explain")


def _looks_like_search(filters: dict, message: str) -> bool:
    """Non-empty structured filters + not phrased purely as a question → a search."""
    if not any(k in filters for k in _SEARCH_SIGNAL_KEYS):
        return False
    m = message.strip().lower()
    if any(k in filters for k in ("max_price", "max_mileage")) or m.startswith(
        ("show", "find", "list", "search", "looking for", "i want", "i need")
    ):
        return True
    return not m.startswith(_QUESTION_STARTS)


def _summarize_filters(filters: dict) -> str:
    """Human phrase of what was understood, e.g. 'BMW X5, under $50,000, AWD'."""
    parts: list[str] = []

    def _first(v):
        return v[0] if isinstance(v, list) and v else v

    yr_lo, yr_hi = filters.get("min_year"), filters.get("max_year")
    if yr_lo and yr_hi and yr_lo == yr_hi:
        parts.append(str(yr_lo))
    elif yr_lo:
        parts.append(f"{yr_lo}+")
    if filters.get("make"):
        parts.append(str(_first(filters["make"])))
    if filters.get("model"):
        parts.append(str(_first(filters["model"])))
    if filters.get("body_style"):
        parts.append(str(_first(filters["body_style"])).split("/")[0])
    if filters.get("drivetrain"):
        parts.append(str(_first(filters["drivetrain"])))
    if filters.get("fuel_type"):
        parts.append(str(filters["fuel_type"]))
    if filters.get("exterior_color"):
        parts.append(str(_first(filters["exterior_color"])))
    if filters.get("max_price"):
        try:
            parts.append(f"under ${int(float(filters['max_price'])):,}")
        except (TypeError, ValueError):
            pass
    if filters.get("max_mileage"):
        try:
            parts.append(f"under {int(float(filters['max_mileage'])):,} mi")
        except (TypeError, ValueError):
            pass
    return ", ".join(parts)


_GENERIC_FAILURE = (
    "I can't reach a language model right now, so I can't answer that. "
    "The site's own data (prices, specs, deal ratings) is unaffected."
)


def _viewer_may_see_provider_detail() -> bool:
    """Only an operator (site admin or the /dev operator) is shown which provider piece failed."""
    try:
        ctx = paid_access.current_access()
    except Exception:
        return False
    return bool(ctx.is_admin or ctx.dev_operator)


def _degraded(message: str | None, code: str, **extra):
    """Answer an LLM outage in the reply the user actually sees.

    The chat widget only renders ``reply`` on ``ok: true``; an ``ok: false`` body
    collapses to "the assistant is unavailable right now", which hides that the
    site itself is fine. So a model outage is a successful request carrying a
    reply, flagged ``degraded`` for callers that care.

    The *reason* (which provider failed, the configured model-server address, the
    exception class) is shown to operators only; every other viewer gets the generic
    sentence, and the detail goes to the server log instead.
    """
    if message and not _viewer_may_see_provider_detail():
        logger.warning("ai chat degraded (%s): %s", code, message[:300])
        message = None
    return jsonify({
        "ok": True, "degraded": True, "error_code": code,
        "reply": (message or _GENERIC_FAILURE), **extra,
    })


@ai_chat_bp.route("/api/ai/chat", methods=["POST"])
def api_ai_chat():
    # Same gate as the car-page chat (backend.billing.access): dev operator passes,
    # anonymous callers need an account in production or with billing on, and with
    # billing on the plan must include ai_car_chat.
    ok, err = paid_access.check_feature(FEATURE_AI_CAR_CHAT)
    if not ok:
        status = 401 if err == paid_access.LOGIN_REQUIRED else 403
        return jsonify(paid_access.denied_json(FEATURE_AI_CAR_CHAT, err)), status

    # Per-minute burst guard (in memory, the one function every chat route uses). The daily
    # allowance and the site budget are counted in Postgres by the chat gate below, shared with
    # the car page and compare chat, and only once the request is known to need a model.
    if not chat_web.burst_allowed(chat_web.BURST_SIDEBAR, _client_ip()):
        return jsonify({"ok": False, "error": "rate_limited"}), 429

    body = request.get_json(silent=True)
    if body is None:
        body = {}
    if not isinstance(body, dict):
        return jsonify({"ok": False, "error": "json_object"}), 400
    message = body.get("message") or ""
    if not isinstance(message, str):
        return jsonify({"ok": False, "error": "message_required"}), 400
    message = message.strip()
    if not message:
        return jsonify({"ok": False, "error": "message_required"}), 400
    if len(message) > _MAX_MESSAGE:
        return jsonify({"ok": False, "error": "message_too_long"}), 400

    # A request whose subject is the assistant's own prompt is answered without a
    # model on every branch of this route — the car branch, the search branch, and
    # the general branch below all sit behind this. ``run_car_page_chat`` refuses
    # the same messages independently (it is also reachable from /api/car/<id>/chat);
    # this check keeps the sidebar's general answer, which uses _GENERAL_SYSTEM,
    # from being the way around it.
    from backend.intelligence.ai.agent import _is_prompt_probe, _PROMPT_REFUSAL

    if _is_prompt_probe(message):
        return jsonify({"ok": True, "reply": _PROMPT_REFUSAL, "context": "general"})

    car_id = body.get("car_id")
    context_car = None
    if car_id not in (None, "", "null"):
        try:
            cid = int(car_id)
        except (TypeError, ValueError):
            cid = None
        if cid is not None:
            try:
                from backend.db.inventory_db import get_car_by_id

                row = get_car_by_id(cid, include_inactive=False)
                if row:
                    context_car = dict(row)
            except Exception as e:
                logger.warning("ai chat car lookup failed (id=%s): %s", cid, str(e)[:150])

    try:
        if context_car is not None:
            from backend.intelligence.ai.agent import run_car_page_chat

            # Honor the same web-research policy as the car-page chat: when the row
            # doesn't answer it, look it up (the "go find out" fallback).
            allow_web = web_research_playwright_allowed(session.get("user_id"))
            # Same per-car allowance as the car page (one shared set of buckets).
            with chat_web.open_guard(
                chat_web.KIND_SIDEBAR,
                listing_id=context_car.get("id"),
                weight=chat_web.message_weight(message, allow_web),
            ) as chat_guard:
                out = run_car_page_chat(context_car, message, allow_web_research=allow_web)
                chat_web.give_back_if_unanswered(chat_guard, out)
            reply = (out.get("reply") or "").strip()
            if out.get("error") and not reply:
                return _degraded(out.get("error_message"), out["error"], context="car",
                                 car_id=context_car.get("id"))
            return jsonify({"ok": True, "reply": reply, "context": "car",
                            "car_id": context_car.get("id")})
        # No car in view — search intent first (proven local parser), else a general answer.
        try:
            from backend.utils.query_parser import parse_natural_query

            filters = parse_natural_query(message) or {}
        except Exception:
            filters = {}
        if _looks_like_search(filters, message):
            from urllib.parse import quote

            summary = _summarize_filters(filters)
            reply = (f"Here are matching listings — {summary}." if summary
                     else "Here are matching listings.")
            return jsonify({
                "ok": True, "context": "search", "reply": reply,
                "search": {"url": "/listings?q=" + quote(message), "summary": summary,
                           "filters": filters, "q": message},
            })

        # Parser found nothing concrete. Try to rewrite fuzzy intent into a search
        # phrase (narrow task); only if that yields real filters is it a search —
        # otherwise answer conversationally, so questions are never mis-routed.
        from backend.utils.llm_client import complete

        # From here the model is used: the rewrite and the answer are ONE message under one guard.
        with chat_web.open_guard(chat_web.KIND_SIDEBAR):
            return _rewrite_or_answer(message, complete)
    except ChatDenied as denied:
        return chat_web.denial_response(denied.denial)
    except Exception as e:
        logger.warning("ai chat failed: %s", str(e)[:200], exc_info=True)
        from backend.intelligence.ai.agent import unavailable_message

        return _degraded(unavailable_message(e), "assistant_unavailable", context="general")


def _rewrite_or_answer(message: str, complete):
    """No car in view and the local parser found no search: rewrite into a search, else answer."""
    from backend.utils.query_parser import parse_natural_query

    rewritten = complete(_REWRITE_PROMPT.format(msg=message[:500]),
                         temperature=0.0, max_tokens=48)
    if getattr(rewritten, "truncated", False):
        # 48 tokens is a deliberately tight budget, so the rewrite is the
        # likeliest call in the repo to be cut off mid-phrase — and a cut
        # phrase can silently change the query's meaning ("under $30" for
        # "under $30,000"). Search on what the user actually typed instead.
        logger.info("search rewrite truncated (stop_reason=%s); using raw query",
                    getattr(rewritten, "stop_reason", None))
        rewrite = message
    else:
        rewrite = rewritten.strip().strip('"').strip()
    if rewrite and not rewrite.upper().startswith("NONE"):
        try:
            rf = parse_natural_query(rewrite) or {}
        except Exception:
            rf = {}
        if any(k in rf for k in _SEARCH_SIGNAL_KEYS):
            from urllib.parse import quote

            summary = _summarize_filters(rf)
            reply = (f"Here are matching listings — {summary}." if summary
                     else "Here are matching listings.")
            return jsonify({
                "ok": True, "context": "search", "reply": reply,
                "search": {"url": "/listings?q=" + quote(rewrite), "summary": summary,
                           "filters": rf, "q": rewrite},
            })

    # Same plain-text treatment as the car-page answer: chat bubbles are text
    # nodes, so a model that reaches for **bold** or `backticks` would show
    # the punctuation. Only the car path stripped it before.
    from backend.intelligence.ai.agent import _guard_prompt_disclosure, _plain_chat_reply

    reply = _guard_prompt_disclosure(
        _plain_chat_reply(
            complete(message, system=_GENERAL_SYSTEM, temperature=0.4, max_tokens=300)
        ),
        _GENERAL_SYSTEM,
        context="ai_chat_general",
    )
    return jsonify({"ok": True, "reply": reply, "context": "general"})
