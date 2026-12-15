#!/usr/bin/env python3
"""Allow-list guard for the ``vars`` action of the "Release and deploy" workflow.

The ``vars`` action sets a small, named set of NON-SECRET Railway variables from a cloud session, so
the owner does not have to open the dashboard for each phone sign-up limit. This repository is public
and the workflow log shows what was set, so the guard refuses anything that is not on the list below:
no secret name (a pepper, a key, a token, a password) can pass, a value must match its pattern, and a
name may only be set on the service it belongs to.

    SETTINGS="SMS_DAILY_SEND_CAP=300 AUTH_PHONE_LOGIN_ENABLED=1" SERVICE=web \\
        VARS_OUT=/tmp/plan python3 -I deploy/railway/vars_guard.py

Writes the plan to ``VARS_OUT`` (one tab-separated line per change: ``set NAME VALUE`` or ``delete
NAME``) and prints the same lines. Exit 0 = every item allowed, 1 = refused (nothing written),
2 = bad invocation. ``--verify FILE`` compares the plan with ``railway variable list --json`` output
read from FILE and prints only names (never a value). Stdlib only.
"""

from __future__ import annotations

import json
import os
import re
import sys
from collections.abc import Callable
from pathlib import Path

EXIT_OK, EXIT_REFUSED, EXIT_USAGE = 0, 1, 2

SERVICES = ("web", "scanner-nightly")
MAX_ITEMS = 40


def _int(lo: int, hi: int) -> Callable[[str], bool]:
    return lambda v: bool(re.fullmatch(r"[0-9]{1,7}", v)) and lo <= int(v) <= hi


def _re(pattern: str) -> Callable[[str], bool]:
    rx = re.compile(pattern)
    return lambda v: bool(rx.fullmatch(v))


_EMAIL = re.compile(r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,120}\.[A-Za-z]{2,}")
_HTTPS = re.compile(r"https://[A-Za-z0-9.-]{1,120}(/[A-Za-z0-9._~%/#?=&+-]{0,150})?")


def _support_contact(v: str) -> bool:
    return len(v) <= 200 and bool(_EMAIL.fullmatch(v) or _HTTPS.fullmatch(v))


# name -> (service, validator). Money and limits have sane ceilings: a larger value is a pull request.
ALLOWED: dict[str, tuple[str, Callable[[str], bool]]] = {
    "AUTH_PHONE_LOGIN_ENABLED": ("web", _re(r"[01]")),
    "LEGAL_PAGES_APPROVED_VERSION": ("web", _re(r"[0-9]{1,3}")),
    "SUPPORT_CONTACT": ("web", _support_contact),
    "SMS_ALLOWED_COUNTRIES": ("web", _re(r"[A-Z]{2}(,[A-Z]{2}){0,9}")),
    "SMS_DAILY_SEND_HARD_MAX": ("web", _int(0, 2000)),
    "SMS_DAILY_SPEND_HARD_MAX_CENTS": ("web", _int(0, 20000)),
    "SMS_DAILY_SEND_CAP": ("web", _int(0, 2000)),
    "SMS_DAILY_SPEND_CAP_CENTS": ("web", _int(0, 20000)),
    "SMS_NEW_NUMBER_SHARE_PCT": ("web", _int(0, 100)),
    "SMS_RESEND_SHARE_PCT": ("web", _int(0, 100)),
    "SMS_DEALER_SIGNUP_SHARE_PCT": ("web", _int(0, 100)),
    "SMS_NEW_POOL_PREFIX_PER_DAY": ("web", _int(0, 10000)),
    "SMS_PREFIX_PER_DAY": ("web", _int(0, 10000)),
    "SMS_IP_PER_HOUR": ("web", _int(0, 1000)),
    "SMS_IP_PER_DAY": ("web", _int(0, 1000)),
    "SMS_REFUSED_LOOKUP_CENTS": ("web", _int(0, 20000)),
    "SMS_PREPAID_CENTS": ("web", _int(0, 1_000_000)),
    "SMS_TOPUP_AT": ("web", _re(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(:[0-9]{2})?(Z|[+-][0-9]{2}:[0-9]{2})")),
    # scanner-nightly: only CLEARING the leftover roster of a supervised scan (an empty value deletes it).
    # Starting a scan stays with the `scan` action.
    "SCAN_DEALERS": ("scanner-nightly", _re(r"")),
}

# Names only the `delete` form may touch (an empty value). The value pattern above matches only "".
DELETE_ONLY = frozenset({"SCAN_DEALERS"})

_NAME = re.compile(r"[A-Z][A-Z0-9_]{2,63}")


class Refused(Exception):
    pass


def parse(settings: str, service: str) -> list[tuple[str, str, str]]:
    """``[(op, name, value)]`` for a space-separated ``NAME=value`` string, or raise ``Refused``."""
    if service not in SERVICES:
        raise Refused("service must be one of: " + ", ".join(SERVICES))
    if settings != settings.strip() or "\n" in settings or "\r" in settings or "\t" in settings:
        raise Refused("settings must be one line of NAME=value pairs separated by single spaces")
    tokens = settings.split(" ") if settings else []
    if not tokens or any(not t for t in tokens):
        raise Refused("settings is empty or has a double space")
    if len(tokens) > MAX_ITEMS:
        raise Refused(f"at most {MAX_ITEMS} variables at a time")
    plan: list[tuple[str, str, str]] = []
    seen: set[str] = set()
    for token in tokens:
        name, sep, value = token.partition("=")
        if not sep or not _NAME.fullmatch(name):
            raise Refused(f"not a NAME=value pair: {name[:40]!r}")
        if name in seen:
            raise Refused(f"{name} appears twice")
        seen.add(name)
        if name not in ALLOWED:
            raise Refused(f"{name} is not on the allow-list (secrets and unlisted settings are never set from here)")
        want_service, valid = ALLOWED[name]
        if want_service != service:
            raise Refused(f"{name} belongs to the {want_service} service, not {service}")
        if name in DELETE_ONLY:
            if value != "":
                raise Refused(f"{name} can only be cleared (empty value) from here; start a scan with the scan action")
            plan.append(("delete", name, ""))
            continue
        if value == "" or not valid(value):
            raise Refused(f"the value for {name} does not match what that setting accepts")
        plan.append(("set", name, value))
    return plan


def render(plan: list[tuple[str, str, str]]) -> str:
    return "\n".join(f"{op}\t{name}\t{value}" if op == "set" else f"{op}\t{name}" for op, name, value in plan) + "\n"


def _read_back(raw: str) -> dict[str, str] | None:
    """Name -> value from ``railway variable list --json`` in any of the shapes the CLI has used, else None."""
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if isinstance(data, dict) and all(isinstance(k, str) for k in data) and not {"variables", "name", "key"} & set(data):
        return {k: ("" if v is None else str(v)) for k, v in data.items()}
    if isinstance(data, dict) and isinstance(data.get("variables"), (dict, list)):
        return _read_back(json.dumps(data["variables"]))
    if isinstance(data, list):
        out: dict[str, str] = {}
        for item in data:
            if not isinstance(item, dict):
                return None
            key = item.get("name") or item.get("key")
            if not isinstance(key, str):
                return None
            value = item.get("value")
            out[key] = "" if value is None else str(value)
        return out
    return None


def verify(plan: list[tuple[str, str, str]], raw: str) -> tuple[int, list[str]]:
    """Compare the plan with the listing. Names only in the messages; an unreadable listing is not a failure."""
    now = _read_back(raw)
    if now is None:
        return EXIT_OK, ["read-back skipped: the variable list was in a shape this guard does not know"]
    problems: list[str] = []
    for op, name, value in plan:
        if op == "set" and now.get(name) != value:
            problems.append(f"{name}: not set to the requested value")
        if op == "delete" and now.get(name):
            problems.append(f"{name}: still set")
    if problems:
        return EXIT_REFUSED, problems
    return EXIT_OK, [f"read-back ok: {len(plan)} change(s) are in place"]


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    settings = os.environ.get("SETTINGS", "")
    service = os.environ.get("SERVICE", "")
    out = os.environ.get("VARS_OUT", "")
    try:
        plan = parse(settings, service)
    except Refused as exc:
        print(f"refused: {exc}")
        return EXIT_REFUSED
    if args[:1] == ["--verify"]:
        if len(args) != 2:
            print("usage: vars_guard.py --verify LISTING.json")
            return EXIT_USAGE
        code, lines = verify(plan, Path(args[1]).read_text(encoding="utf-8"))
        print("\n".join(lines))
        return code
    if args:
        print("usage: vars_guard.py [--verify LISTING.json]")
        return EXIT_USAGE
    if not out:
        print("VARS_OUT is not set")
        return EXIT_USAGE
    Path(out).write_text(render(plan), encoding="utf-8")
    print(f"service: {service}")
    for op, name, value in plan:
        print(f"  {op:6s} {name}" + (f"={value}" if op == "set" else ""))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
