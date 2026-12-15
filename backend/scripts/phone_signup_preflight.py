"""Go or no-go for opening phone sign-up to everyone (names and numbers only, never a secret value).

    python -m backend.scripts.phone_signup_preflight [--target-signups N] [--json] [--print-profile]

Run it where the production web service's variables are present (for example ``railway run -s web
python -m backend.scripts.phone_signup_preflight``), or against any environment. It changes nothing,
sends nothing, and reads the database at most to see the editable limits (``app_settings`` rows) when a
database address is set. It judges the environment AS IF ``AUTH_PHONE_LOGIN_ENABLED`` were on, so it can be
run before the flag is flipped.

Each row has a status:

    ok       fine
    blocker  phone sign-up will not serve everyone until this is fixed
    owner    only the owner can do it (a secret to paste, legal text, a spend decision)
    warn     works, but a person will hit a wall at a busy time, or it is easy to get wrong
    info     a fact to know

Exit code 0: no blocker and no owner item. 1: at least one blocker. 2: no blocker, but owner items remain.
The row texts carry variable NAMES, plain counts and cents, and the first six characters of the Twilio Verify
service id (an identifier, not a secret) so the owner can see which service the site uses. Nothing else of any
value is printed.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterator

EXIT_OK = 0
EXIT_BLOCKED = 1
EXIT_OWNER = 2

STATUSES = ("ok", "blocker", "owner", "warn", "info")

# Variables whose value only the owner can supply: a secret he pastes by hand, or a decision.
OWNER_SECRET = frozenset(
    {"TURNSTILE_SECRET_KEY", "PHONE_HASH_PEPPER", "TWILIO_ACCOUNT_SID", "TWILIO_API_KEY_SID",
     "TWILIO_API_KEY_SECRET", "TWILIO_AUTH_TOKEN"}
)
OWNER_DECISION = frozenset({"LEGAL_PAGES_APPROVED_VERSION", "SUPPORT_CONTACT", "TWILIO_VERIFY_SERVICE_SID"})

_TEMPLATES = Path(__file__).resolve().parents[2] / "frontend" / "templates"
LEGAL_TEMPLATES = ("terms.html", "privacy.html", "sms_consent.html")

# Twilio's price for one verification text, Lookup line-type check and the prepaid guard come from the app's
# own settings (``backend/auth/phone/limits.py``): this script only restates what they allow.


# The limits the owner would set for an open launch of about 300 new sign-ups a day (``docs/auth_sms/OPEN_TO_EVERYONE.md``
# explains each). Numbers only, in the order they must be set: the two ceilings first, or the caps are silently clamped
# to them. SMS_PREPAID_CENTS and SMS_TOPUP_AT are not here: they are the Twilio balance and the date of the last top-up.
OPEN_PROFILE: tuple[tuple[str, str], ...] = (
    ("SMS_DAILY_SEND_HARD_MAX", "800"),
    ("SMS_DAILY_SPEND_HARD_MAX_CENTS", "5000"),
    ("SMS_DAILY_SEND_CAP", "600"),
    ("SMS_DAILY_SPEND_CAP_CENTS", "4000"),
    ("SMS_NEW_NUMBER_SHARE_PCT", "65"),
    ("SMS_RESEND_SHARE_PCT", "10"),
    ("SMS_DEALER_SIGNUP_SHARE_PCT", "5"),
    ("SMS_NEW_POOL_PREFIX_PER_DAY", "60"),
    ("SMS_PREFIX_PER_DAY", "120"),
    ("SMS_IP_PER_HOUR", "10"),
    ("SMS_IP_PER_DAY", "25"),
    ("SMS_REFUSED_LOOKUP_CENTS", "300"),
)


@dataclass
class Row:
    status: str
    name: str
    note: str


@contextmanager
def _as_if_flag_on() -> Iterator[None]:
    """Judge the environment as if ``AUTH_PHONE_LOGIN_ENABLED`` were on, then put the process back."""
    saved = os.environ.get("AUTH_PHONE_LOGIN_ENABLED")
    os.environ["AUTH_PHONE_LOGIN_ENABLED"] = "1"
    try:
        yield
    finally:
        if saved is None:
            os.environ.pop("AUTH_PHONE_LOGIN_ENABLED", None)
        else:
            os.environ["AUTH_PHONE_LOGIN_ENABLED"] = saved


def _problem_name(problem: str) -> str:
    """The variable name at the front of a ``config`` problem text (``NAME (why)`` or ``NAME``)."""
    return problem.split(" (", 1)[0].strip()


def _problem_rows() -> list[Row]:
    from backend.auth.phone import config

    rows: list[Row] = []
    hard = config.hard_problems_for_production()
    soft = config.soft_problems_for_production()
    for problem in hard + soft:
        tokens = set(re.findall(r"[A-Z][A-Z0-9_]{3,}", problem))
        status = "owner" if tokens & (OWNER_SECRET | OWNER_DECISION) else "blocker"
        if problem.startswith("legal pages missing") and "owner text left" in problem and "template " not in problem:
            status = "owner"  # only the owner's answers are missing; the rows below say where
        name = "legal pages" if problem.startswith("legal pages missing") else _problem_name(problem)
        rows.append(Row(status, name, problem))
    if not rows:
        rows.append(Row("ok", "production config", "every variable the boot check needs is set and usable"))
    return rows


def _allow_list_row() -> Row:
    from backend.auth.phone import config

    if config.allow_list_set():
        return Row(
            "blocker", "AUTH_PHONE_ALLOWED_NUMBERS",
            "set: only the listed numbers may sign up and /login stays the password form. Unset it to open sign-up to everyone",
        )
    return Row("ok", "AUTH_PHONE_ALLOWED_NUMBERS", "unset: every allowed number may sign up")


def _country_row() -> Row:
    from backend.auth.phone import config

    countries = ", ".join(sorted(config.allowed_countries()))
    return Row("info", "SMS_ALLOWED_COUNTRIES", f"numbers from {countries} only; every other country is refused before any text")


def _twilio_service_row() -> Row | None:
    from backend.auth.phone import config

    sid = config.twilio_verify_service_sid()
    if not sid:
        return None  # the problem rows already say it is not set
    return Row(
        "info", "TWILIO_VERIFY_SERVICE_SID",
        f"the site uses the Verify service starting {sid[:6]}... (the owner confirms it is the one with the Sarrafi Cars name and the US-only geo permissions)",
    )


def _proxy_row() -> Row:
    from backend.utils import client_ip as cip

    if not cip.trust_proxy_headers():
        return Row(
            "blocker", "TRUST_PROXY_HEADERS",
            "unset: behind Cloudflare and Railway every visitor would share the edge's address, so the per-address limits "
            "(a few texts a day per address) would lock everyone out after the first few sign-ups",
        )
    hops = cip.trusted_proxy_hops()
    if hops < 2:
        return Row(
            "blocker", "TRUSTED_PROXY_HOPS",
            f"{hops}: the site is behind Cloudflare and then Railway's edge, so the visitor is two entries from the right of "
            "X-Forwarded-For; with one hop every visitor would count as Cloudflare's address and the per-address limits would turn nearly everyone away. Set it to 2",
        )
    if hops >= 2 and cip.trusted_proxy_cidrs() is None:
        return Row(
            "blocker", "TRUSTED_PROXY_CIDRS",
            f"unset with TRUSTED_PROXY_HOPS={hops}: a request sent straight to the origin picks its own address and escapes every per-address limit; set it to cloudflare",
        )
    return Row("ok", "proxy trust", f"TRUST_PROXY_HEADERS on, {hops} hop(s), ranges set" if cip.trusted_proxy_cidrs() is not None else f"TRUST_PROXY_HEADERS on, {hops} hop(s)")


def _origin_row() -> Row:
    """``CF_ORIGIN_SECRET`` is the second lock on the visitor's address (rollout card S18, precondition 1)."""
    from backend.utils import client_ip as cip

    if (os.environ.get("CF_ORIGIN_SECRET") or "").strip():
        return Row("ok", "CF_ORIGIN_SECRET", "set: the Cloudflare header address is trusted only with the shared secret")
    cidrs = "set" if cip.trusted_proxy_cidrs() is not None else "unset"
    return Row(
        "info", "CF_ORIGIN_SECRET",
        f"unset: production then ignores CF-Connecting-IP and reads the forwarded-for chain (TRUSTED_PROXY_CIDRS is {cidrs}). "
        "Before the flag goes on, confirm the *.up.railway.app address is turned off or the Cloudflare origin rule is live",
    )


def _placeholder_rows() -> list[Row]:
    from backend.auth.phone import legal

    rows: list[Row] = []
    for name in LEGAL_TEMPLATES:
        if not (_TEMPLATES / name).is_file():
            rows.append(Row("blocker", name, "the legal page template is missing"))
    for name, number, note in legal.owner_notes(_TEMPLATES):
        rows.append(Row("owner", f"{name}:{number}", "owner text still in the page: " + note))
    if not rows:
        rows.append(Row("ok", "legal pages", "no bracketed owner text is left in /terms, /privacy and /sms-consent"))
    return rows


def capacity(limits=None) -> dict:
    """What the day's limits let through, from the same ``Limits`` the service reads.

    ``new_signups`` is how many NEW numbers can get a first code in one day: the smallest of the new-number pool, the
    shoppers' share of the day's sends, the day's send cap, and what the day's spend cap and the prepaid guard allow
    at the estimated cost of one text plus one line-type lookup. A second code for the same number uses a send of the
    same pool, so real sign-ups are fewer when people ask for a resend."""
    from backend.auth.phone import config
    from backend.auth.phone import limits as lim

    L = limits or lim.load_limits()
    per_new = max(1, config.est_cost_cents() + config.est_lookup_cents())
    by_spend = L.daily_spend_cap_cents // per_new
    stop_at = L.prepaid_cents * L.prepaid_stop_pct // 100
    by_prepaid = stop_at // per_new
    new_signups = min(L.new_pool_sends, L.shopper_sends, L.daily_send_cap, by_spend)
    return {
        "daily_send_cap": L.daily_send_cap,
        "daily_spend_cap_cents": L.daily_spend_cap_cents,
        "new_pool_sends": L.new_pool_sends,
        "shopper_sends": L.shopper_sends,
        "new_pool_prefix_per_day": L.new_pool_prefix_per_day,
        "cents_per_new_number": per_new,
        "new_signups_per_day": int(new_signups),
        "prepaid_sends_until_topup": int(by_prepaid),
        "prepaid_cents": L.prepaid_cents,
    }


def _capacity_rows(target: int) -> list[Row]:
    from backend import settings_store

    cap = capacity()
    rows = [
        Row(
            "info", "send limits",
            f"{cap['daily_send_cap']} texts and {cap['daily_spend_cap_cents']} cents a day; the new-number pool takes {cap['new_pool_sends']} of them; "
            f"one new number costs about {cap['cents_per_new_number']} cents (text plus line check)",
        )
    ]
    n = cap["new_signups_per_day"]
    if n < target:
        rows.append(
            Row(
                "owner", "daily capacity",
                f"these limits let about {n} new numbers a day through (fewer when people ask for a second code); the target is {target}. "
                "Raise SMS_DAILY_SEND_CAP, SMS_DAILY_SPEND_CAP_CENTS and SMS_NEW_NUMBER_SHARE_PCT, with the hard ceilings SMS_DAILY_SEND_HARD_MAX and "
                "SMS_DAILY_SPEND_HARD_MAX_CENTS above them: a spend decision only the owner makes",
            )
        )
    else:
        rows.append(Row("ok", "daily capacity", f"about {n} new numbers a day (target {target})"))
    send_ceiling = settings_store.hard_ceiling("sms.daily_send_cap")
    spend_ceiling = settings_store.hard_ceiling("sms.daily_spend_cap_cents")
    if send_ceiling is not None and spend_ceiling is not None:
        worst = min(send_ceiling * (cap["cents_per_new_number"]), spend_ceiling)
        rows.append(Row("info", "hard ceilings", f"no setting can pass {send_ceiling} texts or {spend_ceiling} cents a day; worst day about {worst} cents"))
    if cap["prepaid_sends_until_topup"] < max(target, 1):
        rows.append(
            Row(
                "owner", "prepaid guard",
                f"all texts stop once the spend counted since SMS_TOPUP_AT (send rows are kept 30 days) reaches {cap['prepaid_cents'] * 90 // 100} cents, "
                f"about {cap['prepaid_sends_until_topup']} new numbers at this cost. "
                "Set SMS_PREPAID_CENTS to the Twilio balance and SMS_TOPUP_AT to the time of the last top-up (SMS_PREPAID_STOP_PCT is the share used before the stop)",
            )
        )
    if cap["new_pool_prefix_per_day"] < 5:
        rows.append(
            Row(
                "warn", "per-network limit",
                f"only {cap['new_pool_prefix_per_day']} new numbers a day may sign up from one /24 network (/48 for IPv6). Phones on one carrier often share a "
                "network, so a launch day may turn people away; raise SMS_NEW_POOL_PREFIX_PER_DAY and SMS_PREFIX_PER_DAY if the nightly totals show it",
            )
        )
    return rows


def collect(target: int = 300) -> list[Row]:
    rows: list[Row] = []
    with _as_if_flag_on():
        rows.extend(_problem_rows())
        rows.append(_allow_list_row())
        rows.append(_country_row())
        service_row = _twilio_service_row()
        if service_row is not None:
            rows.append(service_row)
        rows.append(_proxy_row())
        rows.append(_origin_row())
        rows.extend(_placeholder_rows())
        try:
            rows.extend(_capacity_rows(target))
        except Exception as exc:  # noqa: BLE001 - a row, never a crash
            rows.append(Row("warn", "capacity", "could not be computed (%s)" % type(exc).__name__))
    return rows


def exit_code(rows: list[Row]) -> int:
    if any(r.status == "blocker" for r in rows):
        return EXIT_BLOCKED
    if any(r.status == "owner" for r in rows):
        return EXIT_OWNER
    return EXIT_OK


def render(rows: list[Row]) -> str:
    width = max(len(s) for s in STATUSES)
    lines = ["%-*s  %-34s  %s" % (width, r.status.upper(), r.name, r.note) for r in rows]
    counts = {s: sum(1 for r in rows if r.status == s) for s in STATUSES}
    summary = ", ".join("%d %s" % (counts[s], s) for s in STATUSES if counts[s])
    verdict = {EXIT_OK: "GO", EXIT_BLOCKED: "NO-GO (blockers)", EXIT_OWNER: "NOT YET (owner items)"}[exit_code(rows)]
    return "\n".join(lines + ["", "%s: %s" % (verdict, summary)])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--target-signups", type=int, default=300, help="new numbers a day the limits should allow (default 300)")
    parser.add_argument("--json", action="store_true", help="print the rows as JSON")
    parser.add_argument("--print-profile", action="store_true", help="print the open-launch limits (NAME=value, in the order to set them) and exit")
    args = parser.parse_args(argv)
    if args.print_profile:
        print("\n".join("%s=%s" % pair for pair in OPEN_PROFILE))
        return EXIT_OK
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass
    rows = collect(max(0, args.target_signups))
    if args.json:
        print(json.dumps([asdict(r) for r in rows], indent=2))
    else:
        print(render(rows))
    return exit_code(rows)


if __name__ == "__main__":
    sys.exit(main())
