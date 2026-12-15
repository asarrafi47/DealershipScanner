"""Real effects for ``ops_tick``: the recipe store, the validation gate and the scan child process.

Kept apart from ``ops_tick`` so the orchestration imports nothing heavy and the tests never touch a database. Nothing
here runs unless ``ops_tick.main`` is started on Railway with the data repository configured.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import tempfile
from dataclasses import asdict
from pathlib import Path

from backend.scanner.loop.config import ENV_RUN_KIND

logger = logging.getLogger("scanner")

SCAN_TIMEOUT_S = 25 * 60


class RealIO:
    """``apply_proposal`` effects against the production recipe store."""

    def __init__(self, env, roster=None):
        self.env = env
        self.roster = roster or {}  # {dealer_id: roster row with ``url`` and ``name``}

    def current_rows(self, dealer_id):
        from backend.scanner import recipes

        return [asdict(r) for r in recipes.load_recipes(dealer_id)]

    def _recipes(self, rows):
        from backend.scanner import recipes

        return recipes._rows_to_recipes(rows)

    def _site(self, dealer_id) -> dict:
        """``gate_recipes`` keywords for this dealer, as ``pipeline.recipes.ensure_recipe`` passes them: the site URL
        (Origin and Referer of the replay), the dealer's name and its postal place for the rooftop gate. Without
        them the gate takes the API host of the first recipe as the site and the dealer id as its name, and a good
        group or API-hosted feed fails the rooftop attribution."""
        row = self.roster.get(dealer_id) or {}
        site = {"dealer_name": str(row.get("name") or "").strip() or dealer_id}
        url = str(row.get("url") or "").strip().rstrip("/")
        if url:
            site["base_url"] = url
            place = _place(dealer_id, url)
            if place:
                site["place"] = place
        return site

    def gate(self, dealer_id, rows):
        from backend.scanner import recipe_validation as rv

        _kept, report = rv.gate_recipes(dealer_id, self._recipes(rows), record=False, **self._site(dealer_id))
        return report.verdict

    def save(self, dealer_id, rows):
        from backend.scanner import recipes

        recipes.save_recipes(dealer_id, self._recipes(rows))

    def active_rows(self, dealer_id):
        """The dealer's active car rows now, or ``None`` when the database cannot be read."""
        try:
            from backend.scripts.fleet_scan import active_rows

            return int(active_rows([dealer_id]).get(dealer_id, 0))
        except Exception as exc:  # noqa: BLE001
            logger.warning("canary: active rows of %s unreadable: %s", dealer_id, type(exc).__name__)
            return None

    def canary(self, dealer_id):
        """Rescan the dealer, then replay the saved set live: ``(verdict, ratio)``.

        ``ratio`` is what BUNDLE.md section 6 asks for: the rows the rescan stamped over the dealer's active rows
        before it (an apply writes recipes only, so the count just before the rescan is the count before the apply).
        ``None`` means it cannot be judged (the verdict is then at best ``uncertain`` and ``apply_proposal`` rolls the
        apply back). The replay reads two pages per recipe, so its coverage of the site total says nothing about the
        whole lot and is not used for the ratio.
        """
        before = self.active_rows(dealer_id)
        with tempfile.TemporaryDirectory(prefix="loop-canary-") as tmp:
            ok, _detail = scan(self.env, "rescan", [dealer_id], out_root=Path(tmp))
            if not ok:
                return "reject", 0.0
            stamped = stamped_rows(Path(tmp), dealer_id)
        from backend.scanner import recipe_validation as rv

        _kept, report = rv.gate_recipes(dealer_id, self._recipes(self.current_rows(dealer_id)), record=False,
                                        **self._site(dealer_id))
        if report.vins_total <= 0:
            return "reject", 0.0
        ratio = stamped_ratio(stamped, before)
        verdict = report.verdict
        if ratio is None:  # the rescan ran but a count is missing: say which, and never report a plain "ok"
            logger.warning("canary: stamped ratio of %s unreadable (rows stamped: %s, active rows before: %s)", dealer_id,
                           "missing" if stamped is None else stamped, "missing" if before is None else before)
            verdict = "uncertain" if verdict == "ok" else verdict
        return verdict, ratio


def _place(dealer_id, url) -> dict:
    """The dealer's postal place from the roster registry or its stored hints (no page is fetched, nothing saved)."""
    try:
        from backend.scanner.dealer_place import learn_place, place_kwargs

        return place_kwargs(learn_place(dealer_id, url, None, save=False))
    except Exception as exc:  # noqa: BLE001
        logger.warning("gate: place of %s unavailable: %s", dealer_id, type(exc).__name__)
        return {}


def stamped_rows(out_root: Path, dealer_id: str):
    """``rows_stamped`` of the dealer's triage row in a rescan's output directory; ``None`` without such a row."""
    for path in sorted(out_root.glob("fleet_*/s*/triage.json")):
        try:
            dealers = json.loads(path.read_text(encoding="utf-8")).get("dealers") or []
        except (OSError, ValueError, AttributeError):
            continue
        for entry in dealers:
            if isinstance(entry, dict) and entry.get("dealer_id") == dealer_id:
                try:
                    return int(entry.get("rows_stamped") or 0)  # absent when the feed gave no rows
                except (TypeError, ValueError):
                    return None
    return None


def stamped_ratio(stamped, before):
    """Stamped rows over active rows before; ``None`` when either count is unknown. A dealer that had no active rows
    has nothing to fall under, so any stamped row passes and none fails."""
    if stamped is None or before is None:
        return None
    if before <= 0:
        return 1.0 if stamped > 0 else 0.0
    return stamped / before


def scan(env, kind, dealers, out_root=None):
    """Run ``fleet_scan`` for exactly these dealers (one shard, no post steps, no reconcile). ``(ok, detail)``.

    The run is an ad-hoc one: it publishes as kind ``requested`` and never becomes the fleet baseline. ``out_root``
    points the run directory somewhere else (the canary reads the triage file from there).
    """
    child = dict(env)
    child.update({"SCAN_DEALERS": ",".join(dealers), "SCAN_SHARDS": "1", "SCAN_BATCH": str(min(len(dealers), 6)),
                  "SCAN_POST_STEPS": "0", "SCAN_PIPELINE_ARGS": "--no-reconcile", "SCAN_FLEET": "0",
                  ENV_RUN_KIND: "requested"})
    if out_root is not None:
        child["SCAN_OUT_ROOT"] = str(out_root)
    try:
        proc = subprocess.run([sys.executable, "-m", "backend.scripts.fleet_scan"], env=child, timeout=SCAN_TIMEOUT_S,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    except subprocess.TimeoutExpired:
        return False, kind + " timed out"
    return proc.returncode == 0, kind + " exit " + str(proc.returncode)


def blocked_dealers(ids, hints_by_dealer=None):
    """The dealers of ``ids`` whose recipe status says this host is blocked from their site."""
    from backend.scanner import recipes

    hints_by_dealer = read_hints() if hints_by_dealer is None else hints_by_dealer
    return {d for d, hints in hints_by_dealer.items()
            if d in ids and recipes.blocked_on_this_host(str((hints or {}).get("recipe_status") or ""))}


def read_hints() -> dict:
    """``{dealer_id: scan_hints}`` for every dealer that has any, in one query (the table holds the dealers with
    recipes or hints, not the whole roster). A read failure is logged and reads as no hints."""
    try:
        from backend.db.inventory_db import get_conn

        conn = get_conn()
        try:
            cur = conn.cursor()
            cur.execute("SELECT dealer_id, scan_hints FROM dealer_recipes WHERE scan_hints IS NOT NULL")
            rows = cur.fetchall()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        logger.warning("tick: scan hints unreadable, egress blocks not checked: %s", type(exc).__name__)
        return {}
    out = {}
    for dealer_id, raw in rows:
        try:
            parsed = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            parsed = None
        if isinstance(parsed, dict):
            out[str(dealer_id)] = parsed
    return out


def site_domain(url) -> str:
    """The host of a roster site URL without a leading ``www.``; empty when it has none."""
    from urllib.parse import urlsplit

    try:
        host = (urlsplit(str(url or "").strip()).hostname or "").lower().rstrip(".")
    except ValueError:
        return ""
    return host[4:] if host.startswith("www.") else host


def stored_recipe_hosts() -> set:
    """Every host a stored recipe's URL names, in one query. A read failure is logged and reads as none, so a
    proposal is then held to the dealer's own site."""
    from urllib.parse import urlsplit

    try:
        from backend.db.inventory_db import get_conn

        conn = get_conn()
        try:
            cur = conn.cursor()
            cur.execute("SELECT recipes_json FROM dealer_recipes WHERE recipes_json IS NOT NULL")
            rows = cur.fetchall()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        logger.warning("tick: stored recipe hosts unreadable, proposals are held to the dealer's site: %s",
                       type(exc).__name__)
        return set()
    hosts = set()
    for (raw,) in rows:
        try:
            parsed = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            continue
        for row in parsed if isinstance(parsed, list) else ():
            try:
                host = (urlsplit(str(row.get("url") or "")).hostname or "").lower().rstrip(".")
            except (AttributeError, ValueError):
                continue
            if host:
                hosts.add(host)
    return hosts


def build(env, config, clone: Path):
    """``(io, probe_rescan, ctx)`` for ``ops_tick.main``."""
    from backend.scanner import manifest

    roster = manifest.load_manifest(explicit_dealer_ids=True)
    by_id = {str(d["dealer_id"]): d for d in roster if d.get("dealer_id")}
    ids = set(by_id)
    ctx = {"manifest_ids": ids, "do_not_scan": manifest.load_do_not_scan_ids(),
           "recipe_only_not_revived": set(), "blocked": blocked_dealers(ids),
           "recipe_hosts": {d: {site_domain(row.get("url"))} - {""} for d, row in by_id.items()},
           "platform_hosts": stored_recipe_hosts()}
    return RealIO(env, by_id), (lambda kind, dealers: scan(env, kind, dealers)), ctx
