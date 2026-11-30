#!/usr/bin/env python3
"""Seed a SCRATCH inventory database with fictional dealers, cars and users.

Used by the mobile-browser audit (docs/MOBILE_BROWSER.md). It never reads a dealer site and never
touches a real database: it refuses unless the inventory DSN is a local socket/loopback database
whose name starts with ``pytest_`` or ``mobile_audit_``.

    INVENTORY_DATABASE_URL=postgresql:///pytest_...?host=/tmp/pgtu.X&port=5439&user=postgres \
    USERS_DB_PATH=... DEV_USERS_DB_PATH=... python scripts/mobile_audit/seed.py

The data is deterministic (no clock, no randomness) so two runs draw the same pages. A few cars are
deliberately awkward: a very long title and dealer name, a car with no photo and no price, a car with
a long description and many packages, so layout bugs that real inventory would show are visible here.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from urllib.parse import urlparse, parse_qs

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

FIXTURE_HOST = "https://fixtures.mobile-audit.test"

# name, city, zip, lat, lon, rating, reviews, brand
DEALERS = [
    ("Harbor Motors of Irvine", "Irvine", "92618", 33.6846, -117.8265, 4.6, 812, "Toyota"),
    ("Coastline BMW", "Newport Beach", "92660", 33.6189, -117.8700, 4.4, 391, "BMW"),
    ("Saddleback Ford", "Mission Viejo", "92691", 33.6000, -117.6720, 4.2, 267, "Ford"),
    ("Pacific Crest Automotive Group Mercedes-Benz and Porsche of Laguna Hills", "Laguna Hills", "92653", 33.5997, -117.6999, 3.9, 128, "Mercedes-Benz"),
    ("Orange County Honda", "Santa Ana", "92705", 33.7455, -117.8677, 4.7, 1520, "Honda"),
    ("Tustin Subaru", "Tustin", "92780", 33.7458, -117.8261, 4.5, 604, "Subaru"),
]

# make, model, trim, body, fuel, cyl, drive, year, price, miles, msrp
CARS = [
    ("Toyota", "Camry", "SE", "Sedan", "Gasoline", 4, "FWD", 2023, 26990, 18420, 29100),
    ("Toyota", "RAV4", "XLE Premium", "SUV", "Gasoline", 4, "AWD", 2022, 31450, 24110, 33800),
    ("Toyota", "RAV4 Prime", "XSE", "SUV", "Plug-in Hybrid", 4, "AWD", 2023, 44900, 9120, 48500),
    ("Toyota", "Tacoma", "TRD Off-Road", "Truck", "Gasoline", 6, "4WD", 2021, 38900, 41200, 41000),
    ("Honda", "Civic", "Sport", "Sedan", "Gasoline", 4, "FWD", 2022, 22500, 21300, 25300),
    ("Honda", "CR-V", "EX-L", "SUV", "Hybrid", 4, "AWD", 2023, 33800, 12800, 36900),
    ("Honda", "Accord", "Touring", "Sedan", "Hybrid", 4, "FWD", 2024, 36900, 5100, 39800),
    ("BMW", "3 Series", "330i xDrive", "Sedan", "Gasoline", 4, "AWD", 2022, 35995, 27840, 46500),
    ("BMW", "X5", "xDrive40i", "SUV", "Gasoline", 6, "AWD", 2021, 47990, 36100, 66000),
    ("BMW", "i4", "eDrive40", "Sedan", "Electric", 0, "RWD", 2023, 41990, 11200, 56300),
    ("Ford", "F-150", "Lariat", "Truck", "Gasoline", 6, "4WD", 2022, 52900, 29800, 63500),
    ("Ford", "Mustang", "GT Premium", "Coupe", "Gasoline", 8, "RWD", 2021, 38500, 17900, 44800),
    ("Ford", "Mustang Mach-E", "Premium", "SUV", "Electric", 0, "AWD", 2022, 33900, 22400, 52000),
    ("Chevrolet", "Silverado 1500", "LT Trail Boss", "Truck", "Gasoline", 8, "4WD", 2023, 49900, 14500, 58000),
    ("Jeep", "Wrangler", "Rubicon 4xe", "SUV", "Plug-in Hybrid", 4, "4WD", 2022, 46900, 19800, 59000),
    ("Subaru", "Outback", "Limited XT", "Wagon", "Gasoline", 4, "AWD", 2023, 36250, 15600, 40500),
    ("Subaru", "Crosstrek", "Premium", "SUV", "Gasoline", 4, "AWD", 2022, 24800, 28900, 27700),
    ("Porsche", "Macan", "S", "SUV", "Gasoline", 6, "AWD", 2021, 54900, 31200, 66000),
    ("Mercedes-Benz", "C-Class", "C 300 4MATIC", "Sedan", "Gasoline", 4, "AWD", 2022, 38950, 24300, 47000),
    ("Mercedes-Benz", "AMG GT", "63 S E Performance 4MATIC+ Coupe Edition 1 with Carbon Ceramic Brakes", "Coupe", "Plug-in Hybrid", 8, "AWD", 2024, 189900, 1200, 206000),
    ("Audi", "Q5", "Premium Plus 45 TFSI quattro", "SUV", "Gasoline", 4, "AWD", 2022, 39500, 26700, 49900),
    ("Kia", "Telluride", "SX Prestige X-Line", "SUV", "Gasoline", 6, "AWD", 2023, 47200, 11900, 54000),
    ("Tesla", "Model 3", "Long Range", "Sedan", "Electric", 0, "AWD", 2022, 32900, 20100, 51000),
    ("Hyundai", "Ioniq 5", "Limited", "SUV", "Electric", 0, "AWD", 2023, 36500, 9800, 55000),
    ("Lexus", "RX", "350h Luxury", "SUV", "Hybrid", 4, "AWD", 2023, 53900, 8700, 59000),
    ("Mazda", "CX-5", "Turbo Signature", "SUV", "Gasoline", 4, "AWD", 2022, 30900, 19400, 38900),
    ("Nissan", "Altima", "SR", "Sedan", "Gasoline", 4, "FWD", 2021, 19900, 38200, 28000),
    ("Volkswagen", "ID.4", "Pro S", "SUV", "Electric", 0, "AWD", 2023, 31900, 13300, 47000),
    ("GMC", "Sierra 1500", "Denali Ultimate", "Truck", "Gasoline", 8, "4WD", 2022, 64900, 22000, 80000),
    ("Land Rover", "Defender", "110 X-Dynamic SE", "SUV", "Gasoline", 6, "4WD", 2022, 68900, 17600, 75000),
    ("Toyota", "Prius", "XLE", "Hatchback", "Hybrid", 4, "FWD", 2024, 31200, 3100, 33000),
    ("Honda", "Pilot", "TrailSport", "SUV", "Gasoline", 6, "AWD", 2023, 45800, 10200, 50000),
    ("Ford", "Bronco", "Wildtrak", "SUV", "Gasoline", 6, "4WD", 2022, 54900, 16800, 59000),
    ("Subaru", "WRX", "Limited", "Sedan", "Gasoline", 4, "AWD", 2022, 33700, 14900, 36000),
    ("BMW", "M3", "Competition xDrive", "Sedan", "Gasoline", 6, "AWD", 2023, 87500, 6800, 90000),
    ("Chevrolet", "Corvette", "Stingray 3LT", "Coupe", "Gasoline", 8, "RWD", 2022, 83900, 4200, 88000),
    ("Dodge", "Charger", "R/T Scat Pack", "Sedan", "Gasoline", 8, "RWD", 2021, 41900, 25600, 47000),
    ("Toyota", "Sienna", "XLE", "Minivan", "Hybrid", 4, "AWD", 2023, 43900, 14100, 47000),
    ("Rivian", "R1T", "Adventure", "Truck", "Electric", 0, "AWD", 2023, 72900, 9300, 80000),
    ("Honda", "Odyssey", "Elite", "Minivan", "Gasoline", 6, "FWD", 2021, 38900, 31400, 48000),
]

COLORS = [("Midnight Black Metallic", "Black"), ("Pearl White", "Ivory"), ("Celestial Silver", "Gray"),
          ("Ruby Flare Pearl", "Tan"), ("Blueprint", "Black"), ("Lunar Rock", "Brown")]

DESC_LONG = (
    "One-owner, California car with a clean history report and complete service records. "
    "Equipped with the Premium Package, panoramic roof, heated and ventilated seats, adaptive cruise control, "
    "a 360 degree camera, wireless smartphone projection and a premium audio system. "
    "Fresh oil service, new tires all round, and both keys included. "
    "Certified by our shop with a 172 point inspection. Ask about our extended coverage and "
    "same-day delivery within Orange County. Financing available for every credit tier; trade-ins welcome. "
) * 3

FEATURES = ["Panoramic Moonroof", "Heated Front Seats", "Ventilated Front Seats", "Adaptive Cruise Control",
            "Blind Spot Monitoring", "Wireless Apple CarPlay", "Head-Up Display", "360 Degree Camera",
            "Power Liftgate", "Premium Audio", "Navigation System", "Leather Seating Surfaces"]


def _refuse_unless_scratch(dsn: str) -> None:
    if not dsn:
        raise SystemExit("seed: INVENTORY_DATABASE_URL is not set")
    u = urlparse(dsn)
    name = (u.path or "").lstrip("/")
    q = parse_qs(u.query)
    host = (q.get("host") or [u.hostname or ""])[0]
    local = host.startswith("/") or host in ("", "localhost", "127.0.0.1", "::1")
    bad_port = (q.get("port") or [str(u.port or "")])[0] == "15432"
    if not local or bad_port or not (name.startswith("pytest_") or name.startswith("mobile_audit_")):
        raise SystemExit(f"seed: refusing {name!r} on host {host!r}: only a local scratch database may be seeded")


def _img(i: int, k: int = 0) -> str:
    return f"{FIXTURE_HOST}/car/{i}/{k}.jpg"


REG_IDS: list[int] = []


def seed_inventory() -> list[int]:
    import psycopg

    from backend.db.inventory_pg import inventory_postgres_dsn
    from backend.routes.dealership_page import _host_to_dealer_id  # the site's own host -> dealer_id rule

    dsn = inventory_postgres_dsn()
    _refuse_unless_scratch(dsn)
    ids: list[int] = []
    with psycopg.connect(dsn) as conn:
        conn.execute("TRUNCATE listings_grid_cards")
        conn.execute("DELETE FROM cars")
        conn.execute("DELETE FROM dealerships")
        reg_ids: list[int] = []
        for name, city, zipc, lat, lon, rating, nrev, brand in DEALERS:
            slug = "".join(ch if ch.isalnum() else "-" for ch in name.lower()).strip("-")[:40]
            row = conn.execute(
                "INSERT INTO dealerships (name, website_url, city, state, latitude, longitude, is_active, street_address,"
                " zip_code, dealer_website_url, google_rating, google_review_count, oem_brand, phone, created_at)"
                " VALUES (%s,%s,%s,'CA',%s,%s,1,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                (name, f"https://{slug}.test", city, lat, lon, f"{1200 + len(name)} Auto Center Dr", zipc,
                 f"https://{slug}.test", rating, nrev, brand, "(949) 555-01%02d" % len(name), "2026-11-01 00:00:00"),
            ).fetchone()
            reg_ids.append(int(row[0]))
        for i, (make, model, trim, body, fuel, cyl, drive, year, price, miles, msrp) in enumerate(CARS):
            d = i % len(DEALERS)
            dname, city, zipc, lat, lon, *_ = DEALERS[d]
            slug = "".join(ch if ch.isalnum() else "-" for ch in dname.lower()).strip("-")[:40]
            ext, intr = COLORS[i % len(COLORS)]
            vin = f"MOBAUD{year % 100:02d}{i:09d}"[:17].ljust(17, "0")
            title = f"{year} {make} {model} {trim}"
            n_gallery = 0 if i == 5 else (1 if i == 6 else 8 if i % 3 == 0 else 5)
            gallery = [_img(i, k) for k in range(n_gallery)]
            no_price = i == 7
            packages = {"packages_normalized": [
                {"canonical_name": "Premium Package", "name": "Premium Package", "features": FEATURES[:6], "price": 2450},
                {"canonical_name": "Technology Package", "name": "Technology Package", "features": FEATURES[6:10], "price": 1800},
                {"canonical_name": "Cold Weather Package", "name": "Cold Weather Package", "features": FEATURES[1:3]},
            ]} if i % 2 == 0 else {"packages_normalized": []}
            history = ["1 owner", "No accidents reported", "Service records available", "Personal use"]
            conn.execute(
                "INSERT INTO cars (vin, title, year, make, model, trim, price, mileage, fuel_type, cylinders, transmission,"
                " drivetrain, exterior_color, interior_color, image_url, dealer_name, dealer_url, scraped_at, dealer_id,"
                " stock_number, gallery, carfax_url, history_highlights, msrp, dealership_registry_id, source_url,"
                " body_style, engine_description, transmission_type, condition, description, data_quality_score, is_cpo,"
                " mpg_city, mpg_highway, packages, listing_active, first_seen_at, zip_code, rooftop_tier)"
                " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,1,%s,%s,'none')"
                " RETURNING id",
                (vin, title, year, make, model, trim, None if no_price else float(price), miles, fuel, cyl or None,
                 "Automatic", drive, ext, intr, gallery[0] if gallery else None, dname, f"https://{slug}.test",
                 "2026-11-29 08:00:00", _host_to_dealer_id(f"https://{slug}.test") or slug, f"S{10000 + i}", json.dumps(gallery),
                 f"https://carfax.test/{vin}", json.dumps(history), float(msrp), reg_ids[d],
                 f"https://{slug}.test/vdp/{vin}", body,
                 "2.0L Turbocharged 4-Cylinder" if cyl == 4 else "Electric Motor" if cyl == 0 else f"{cyl}-Cylinder",
                 "Automatic", "Certified Pre-Owned" if i % 4 == 0 else "Used",
                 DESC_LONG if i in (0, 1, 19) else f"Clean {make} {model} in excellent condition.",
                 0.9, 1 if i % 4 == 0 else 0, 22 + i % 9, 30 + i % 11, json.dumps(packages),
                 "2026-11-01 00:00:00", zipc),
            ).fetchone()
            ids.append(int(conn.execute("SELECT id FROM cars WHERE vin=%s", (vin,)).fetchone()[0]))
        conn.commit()
    REG_IDS[:] = reg_ids
    return ids


def build_grid_cards(ids: list[int]) -> int:
    from backend.db.repositories import grid_cards_repo as gc

    gc.reset_grid_cards_state()
    return gc.refresh_cards(ids)


USERS = [
    # username, email, role, premium
    ("audit_free", "audit_free@example.test", "general_user", False),
    ("audit_premium", "audit_premium@example.test", "general_user", True),
    ("audit_admin", "audit_admin@example.test", "admin", True),
    ("audit_dealer", "audit_dealer@example.test", "dealership_owner", True),
]
DEV_CONSOLE_SECRET = "audit-dev-console-secret"
PASSWORD = "Audit-Pass-9!x"


def seed_users() -> dict[str, int]:
    from backend.db.users_db import get_user_by_login, init_users_db, save_user

    init_users_db()
    out: dict[str, int] = {}
    for username, email, role, premium in USERS:
        existing = get_user_by_login(email)
        uid = int(existing["id"]) if existing else int(save_user(username, email, PASSWORD, role=role, org_id=None))
        if premium:
            import sqlite3
            from backend.db.users_sqlite import users_db_path

            conn = sqlite3.connect(users_db_path(), timeout=30)
            conn.execute("UPDATE users SET is_premium = 1 WHERE id = ?", (uid,))
            conn.commit()
            conn.close()
        out[username] = uid
    return out


def seed_community(ids: list[int], users: dict[str, int]) -> None:
    """A few comments and saved cars so the car page, dashboard and dealer page have something to show."""
    try:
        from backend.db.users_db import get_conn
    except Exception:
        return
    # Best effort: community tables differ between schema versions; the audit still runs without them.
    try:
        import psycopg
        from backend.db.inventory_pg import inventory_postgres_dsn

        with psycopg.connect(inventory_postgres_dsn()) as conn:
            cols = [r[0] for r in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name='car_comments'").fetchall()]
            if {"car_id", "body"} <= set(cols):
                for cid in ids[:3]:
                    fields = {"car_id": cid, "body": "Drove this last weekend. Clean car, honest dealer, test drive was easy."}
                    for opt, val in (("user_id", users.get("audit_free")), ("username", "audit_free"),
                                     ("created_at", "2026-11-20 10:00:00")):
                        if opt in cols:
                            fields[opt] = val
                    conn.execute(
                        f"INSERT INTO car_comments ({','.join(fields)}) VALUES ({','.join(['%s'] * len(fields))})",
                        tuple(fields.values()),
                    )
            conn.commit()
    except Exception as exc:  # pragma: no cover - fixture only
        print(f"seed: community rows skipped: {exc}", file=sys.stderr)


DEALER_VEHICLES = [
    # vin, title, year, make, model, trim, price, miles, body, fuel, photos
    ("MOBDLR2401000001A", "2024 Toyota Camry SE", 2024, "Toyota", "Camry", "SE", 27995, 9100, "Sedan", "Gasoline", 4),
    ("MOBDLR2301000002B", "2023 BMW X5 xDrive40i M Sport Package with Executive Package and Driving Assistance Professional", 2023, "BMW", "X5", "xDrive40i M Sport", 58990, 14200, "SUV", "Gasoline", 6),
    ("MOBDLR2201000003C", "2022 Ford F-150 Lariat", 2022, "Ford", "F-150", "Lariat", None, 31800, "Truck", "Gasoline", 0),
    ("MOBDLR2101000004D", "2021 Honda Accord Touring", 2021, "Honda", "Accord", "Touring", 24500, 42750, "Sedan", "Hybrid", 1),
    ("MOBDLR2401000005E", "2024 Subaru Outback Limited XT", 2024, "Subaru", "Outback", "Limited XT", 38200, 6800, "Wagon", "Gasoline", 9),
]


def seed_dealer_portal(users: dict[str, int]) -> int:
    """Stock for the dealer portal user, so inventory-listings and the vehicle form have rows to lay out."""
    uid = users.get("audit_dealer")
    if not uid:
        return 0
    try:
        from backend.db.dealer_portal_db import init_dealer_portal_db, insert_vehicle, list_vehicles_for_user
    except Exception as exc:  # pragma: no cover - fixture only
        print(f"seed: dealer portal skipped: {exc}", file=sys.stderr)
        return 0
    init_dealer_portal_db()
    have = {str(v.get("vin")) for v in list_vehicles_for_user(uid)}
    n = 0
    for i, (vin, title, year, make, model, trim, price, miles, body, fuel, photos) in enumerate(DEALER_VEHICLES):
        if vin in have:
            continue
        insert_vehicle(uid, {
            "vin": vin, "title": title, "year": year, "make": make, "model": model, "trim": trim, "price": price,
            "mileage": miles, "transmission": "Automatic", "drivetrain": "AWD", "fuel_type": fuel,
            "exterior_color": "Alpine White", "interior_color": "Black", "cylinders": 4, "body_style": body,
            "engine_description": "2.0L Turbocharged 4-Cylinder", "stock_number": f"D{500 + i}",
            "notes": "Dealer notes: one owner, clean title, dealer maintained since new.",
            "gallery": [_img(60 + i, k) for k in range(photos)],
        })
        n += 1
    return n


def seed_attribution() -> int:
    """Group-fed dealers with confirmed / conflicting / unverified cars, so the attribution page has rows."""
    import psycopg

    from backend.db.inventory_pg import inventory_postgres_dsn

    dsn = inventory_postgres_dsn()
    _refuse_unless_scratch(dsn)
    n = 0
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute("DELETE FROM car_attribution")
            conn.execute("DELETE FROM dealer_feed_scope")
            dealers = [r[0] for r in conn.execute(
                "SELECT dealer_id FROM cars GROUP BY dealer_id ORDER BY dealer_id").fetchall()]
            rooftops = ["Hendrick Porsche Northlake", "Rick Hendrick Chevrolet Duluth", "Stevenson-Hendrick Mazda of Mall of Georgia"]
            for di, dealer_id in enumerate(dealers[:4]):
                conn.execute(
                    "INSERT INTO dealer_feed_scope (dealer_id, scope, photos_naming_self, photos_naming_other, distinct_rooftops)"
                    " VALUES (%s,'group',%s,%s,%s)", (dealer_id, 3 + di, 40 + 7 * di, 3 + di))
                car_ids = [r[0] for r in conn.execute(
                    "SELECT id FROM cars WHERE dealer_id=%s ORDER BY id", (dealer_id,)).fetchall()]
                for ci, car_id in enumerate(car_ids):
                    status = ("confirmed", "conflicting", "unverified")[(ci + di) % 3]
                    rooftop = rooftops[(ci + di) % len(rooftops)] if status == "conflicting" else None
                    conn.execute(
                        "INSERT INTO car_attribution (car_id, status, observed_rooftop, filed_dealer_id, evidence)"
                        " VALUES (%s,%s,%s,%s,%s)",
                        (car_id, status, rooftop, dealer_id,
                         "plate frame names another rooftop" if status == "conflicting" else None))
                    n += 1
            conn.commit()
    except Exception as exc:  # pragma: no cover - fixture only
        print(f"seed: attribution skipped: {exc}", file=sys.stderr)
    return n


def mint_sessions(users: dict[str, int]) -> dict[str, dict]:
    """A signed session cookie per role, made by the real login code (finalize_app_session)."""
    from backend.main import app

    out: dict[str, dict] = {}
    for role, uname in (("free", "audit_free"), ("premium", "audit_premium"), ("admin", "audit_admin"),
                        ("dealer", "audit_dealer")):
        uid = users.get(uname)
        if not uid:
            continue
        from flask import session as flask_session
        from backend.auth.session import finalize_app_session

        with app.test_request_context("/"):
            if not finalize_app_session(uid):
                continue
            resp = app.make_response("")
            app.session_interface.save_session(app, flask_session, resp)
        for header in resp.headers.getlist("Set-Cookie"):
            if header.startswith("session="):
                out[role] = {"name": "session", "value": header.split(";", 1)[0].split("=", 1)[1]}
    # Developer console: it signs in with a secret, not an account (backend/dev/console.py).
    if os.environ.get("DEV_CONSOLE_SECRET"):
        import secrets as _secrets
        from flask import session as flask_session
        from backend.auth.session import _now

        with app.test_request_context("/"):
            flask_session["dev_console_ok"] = True
            flask_session["dev_console_at"] = _now()
            flask_session["dev_console_nonce"] = _secrets.token_urlsafe(16)
            resp = app.make_response("")
            app.session_interface.save_session(app, flask_session, resp)
        for header in resp.headers.getlist("Set-Cookie"):
            if header.startswith("session="):
                out["devconsole"] = {"name": "session", "value": header.split(";", 1)[0].split("=", 1)[1]}
    return out


def main() -> int:
    ids = seed_inventory()
    n = build_grid_cards(ids)
    if "--inventory-only" in sys.argv:  # the scan lab's own scratch database needs only the cars
        print(json.dumps({"cars": len(ids), "grid_cards": n}))
        return 0
    users = seed_users()
    seed_community(ids, users)
    dealer_rows = seed_dealer_portal(users)
    attribution_rows = seed_attribution()
    fixture = {
        "cars": len(ids),
        "grid_cards": n,
        "dealer_vehicles": dealer_rows,
        "attribution_rows": attribution_rows,
        "users": users,
        "car_ids": ids,
        "car_id": ids[0],
        "car_id_long_title": ids[19],  # the AMG GT with the very long trim
        "car_id_no_photo": ids[5],
        "car_id_no_price": ids[7],
        "car_id_ev": ids[9],
        "compare_ids": ids[:3],
        "dealer_key": str(REG_IDS[0]),
        "dealer_key_long": str(REG_IDS[3]),  # the dealer with the very long name
        "zip": "92618",
        "sessions": mint_sessions(users),
    }
    out = os.environ.get("AUDIT_FIXTURE")
    if out:
        Path(out).parent.mkdir(parents=True, exist_ok=True)
        Path(out).write_text(json.dumps(fixture, indent=1))
    print(json.dumps({k: v for k, v in fixture.items() if k != "sessions"} | {"sessions": sorted(fixture["sessions"])}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
