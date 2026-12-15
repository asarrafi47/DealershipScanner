#!/usr/bin/env python3
"""
Link every active listing to its canonical ``epa_master`` catalog row.

Adds ``cars.epa_master_id`` / ``epa_match_confidence`` / ``epa_match_method``
(idempotent), seeds ``model_generations``, then runs the single catalog
resolver over the fleet. Low-confidence cars stay unlinked — they render with
dealer-observed data only.

A catalog read error (``CatalogUnavailableError``) stops the run before any
UPDATE, with exit status 2: a half-read catalog must never decide links.

Usage::

  PYTHONPATH=. python backend/scripts/link_cars_to_catalog.py --dry-run
  PYTHONPATH=. python backend/scripts/link_cars_to_catalog.py
  PYTHONPATH=. python backend/scripts/link_cars_to_catalog.py --only-missing
"""
from __future__ import annotations

import argparse
import re
import sys
from collections import Counter
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT))

from backend.utils.project_env import load_project_dotenv

load_project_dotenv()

from backend.catalog.generations import seed_model_generations  # noqa: E402
from backend.catalog.resolver import (  # noqa: E402
    CatalogUnavailableError,
    candidates_for,
    resolve_from_candidates,
)
from backend.db.inventory_db import get_conn  # noqa: E402

_LINK_COLUMNS = (
    ("epa_master_id", "BIGINT"),
    ("epa_match_confidence", "DOUBLE PRECISION"),
    ("epa_match_method", "TEXT"),
)


def ensure_link_columns() -> None:
    """Add the link columns once. Probe first: ``ALTER TABLE ... IF NOT EXISTS`` still
    takes an ACCESS EXCLUSIVE lock even when the column exists, and on 2026-09-23 it
    queued behind a 4-hour idle-in-transaction session from the nightly invariants
    job and parked every web query behind it."""
    conn = get_conn()
    cur = conn.cursor()
    for col, ctype in _LINK_COLUMNS:
        try:
            cur.execute(f"SELECT {col} FROM cars LIMIT 1")
            cur.fetchall()
            continue  # present: no DDL, no lock
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
        try:
            cur.execute(f"ALTER TABLE cars ADD COLUMN IF NOT EXISTS {col} {ctype}")
        except Exception:
            # SQLite: no IF NOT EXISTS — probe and add
            try:
                cur.execute(f"SELECT {col} FROM cars LIMIT 1")
            except Exception:
                sq_type = "REAL" if ctype == "DOUBLE PRECISION" else ("INTEGER" if ctype == "BIGINT" else ctype)
                cur.execute(f"ALTER TABLE cars ADD COLUMN {col} {sq_type}")
    conn.commit()
    conn.close()


def link_fleet(*, dry_run: bool, only_missing: bool, dealers: tuple[str, ...] = (), years: tuple[int, ...] = ()) -> dict:
    conn = get_conn()
    cur = conn.cursor()
    where = "COALESCE(listing_active,1)=1"
    if only_missing:
        where += " AND epa_master_id IS NULL"
    if dealers:
        where += " AND dealer_id IN (" + ",".join("?" * len(dealers)) + ")"
    if years:
        where += " AND year IN (" + ",".join("?" * len(years)) + ")"
    cur.execute(
        "SELECT id, year, make, model, trim, cylinders, engine_l, engine_description, "
        f"drivetrain, fuel_type, title, vin FROM cars WHERE {where}",
        tuple(dealers) + tuple(years),
    )
    cols = ("id", "year", "make", "model", "trim", "cylinders", "engine_l",
            "engine_description", "drivetrain", "fuel_type", "title", "vin")
    rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    try:
        from backend.enrichment.knowledge_engine import prime_vpic_cache

        prime_vpic_cache([r.get("vin") for r in rows])
    except Exception:  # noqa: BLE001
        pass

    cand_cache: dict[tuple, list] = {}
    stats = Counter()
    conf_buckets = Counter()
    updates: list[tuple] = []

    for car in rows:
        stats["examined"] += 1
        try:
            y = int(car.get("year"))
        except (TypeError, ValueError):
            stats["no_year"] += 1
            continue
        mk = (car.get("make") or "").strip()
        md = (car.get("model") or "").strip()
        if not mk or not md:
            stats["no_make_model"] += 1
            continue
        key = (y, mk.lower(), md.lower())
        if key not in cand_cache:
            try:
                cand_cache[key] = candidates_for(cur, y, mk, md)
            except CatalogUnavailableError:
                # Every UPDATE runs after this loop, so nothing has been written.
                for step in (conn.rollback, conn.close):
                    try:
                        step()
                    except Exception:  # noqa: BLE001 - re-raising the catalog error
                        pass
                raise
        match = resolve_from_candidates(car, cand_cache[key])
        if match is None:
            stats["unlinked"] += 1
            continue
        stats["linked"] += 1
        conf_buckets[f"{int(match.confidence * 10) / 10:.1f}"] += 1
        updates.append((match.epa_master_id, match.confidence, match.method, car["id"]))

    if not dry_run and updates:
        for i in range(0, len(updates), 1000):
            for u in updates[i : i + 1000]:
                cur.execute(
                    "UPDATE cars SET epa_master_id=?, epa_match_confidence=?, epa_match_method=? WHERE id=?",
                    u,
                )
            conn.commit()
            print(f"  wrote {min(i + 1000, len(updates))}/{len(updates)} links", flush=True)
    conn.close()
    return {"stats": dict(stats), "confidence_hist": dict(sorted(conf_buckets.items()))}


def _parse_dealers(ap: argparse.ArgumentParser, raw: str | None) -> tuple[str, ...]:
    """``()`` (the whole fleet) only when ``--dealers`` was not given; a given but empty list is a usage error."""
    if raw is None:
        return ()
    dealers = tuple(d.strip() for d in raw.split(",") if d.strip())
    if not dealers:
        ap.error("--dealers is empty; name the dealers, or leave the option out to relink the whole fleet")
    return dealers


def _parse_years(ap: argparse.ArgumentParser, raw: str | None) -> tuple[int, ...]:
    """``()`` (every model year) only when ``--years`` was not given; a token that is not an integer is a usage error
    (a typo must not widen the run to every year)."""
    if raw is None:
        return ()
    tokens = [t.strip() for t in raw.split(",") if t.strip()]
    if not tokens:
        ap.error("--years is empty; list model years, or leave the option out to relink every year")
    bad = [t for t in tokens if not re.fullmatch(r"[0-9]+", t)]
    if bad:
        ap.error("--years has a value that is not a year: " + ", ".join(repr(t) for t in bad))
    return tuple(int(t) for t in tokens)


def main() -> None:
    ap = argparse.ArgumentParser(description="Link cars to the epa_master catalog")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only-missing", action="store_true", help="Skip cars already linked")
    ap.add_argument("--dealers", default=None, help="comma-separated dealer_ids to relink (default: whole fleet)")
    ap.add_argument("--years", default=None, help="comma-separated model years to relink (default: all)")
    args = ap.parse_args()
    dealers = _parse_dealers(ap, args.dealers)
    years = _parse_years(ap, args.years)

    if not args.dry_run:
        ensure_link_columns()
        n = seed_model_generations()
        print(f"model_generations seeded (+{n} rows)", flush=True)

    try:
        out = link_fleet(
            dry_run=args.dry_run, only_missing=args.only_missing,
            dealers=dealers, years=years,
        )
    except CatalogUnavailableError as exc:
        print(f"catalog unavailable, no links written: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(2) from exc
    print(f"link stats: {out['stats']}", flush=True)
    print(f"confidence histogram: {out['confidence_hist']}", flush=True)


if __name__ == "__main__":
    main()
