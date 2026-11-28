"""Spreadsheet-safe CSV cells: the store-admin inventory export."""

from __future__ import annotations

import csv
import io
from decimal import Decimal

import pytest
from flask import Flask

from backend.utils.csv_cells import spreadsheet_safe_cell, spreadsheet_safe_row


@pytest.mark.parametrize("value", ["=1+2", "+1", "-1", "@A1", "\t=1", "\r=1", "\n=1", "＝1"])
def test_formula_leading_text_gets_a_quote(value):
    assert spreadsheet_safe_cell(value) == "'" + value


@pytest.mark.parametrize("value", ["Civic", "1HGCM82633A004352", "", "a=1", "Sport+", None, 5, -5, 2.5, -2.5,
                                   Decimal("-1.5"), True])
def test_other_values_pass_unchanged(value):
    assert spreadsheet_safe_cell(value) == value


def test_row_helper():
    assert spreadsheet_safe_row(["=1+2", -3, None, "ok"]) == ["'=1+2", -3, None, "ok"]


def test_inventory_export_quotes_formula_cells(monkeypatch):
    from backend.dealer.admin import inventory_queries as invq
    from backend.dealer.admin import routes

    car = {"id": 7, "vin": "1HGCM82633A004352", "stock_number": "-1", "year": 2020, "make": "Honda",
           "model": "+1", "trim": "=1+2", "condition": "used", "mileage": 12000, "price": -5, "msrp": None,
           "dealer_id": "d1", "dealer_name": "@A1", "listing_active": 1}
    monkeypatch.setattr(routes, "_session_profile", lambda: {"id": 1, "role": "admin", "is_active": True})
    monkeypatch.setattr(invq, "export_inventory_rows", lambda p, limit=5000: [car])
    monkeypatch.setattr(routes, "merchandising_issue_codes", lambda r: [])
    app = Flask(__name__)
    app.secret_key = "t"
    app.add_url_rule("/login", "login_page", lambda: "x")
    app.add_url_rule("/dashboard", "dashboard", lambda: "x")
    app.register_blueprint(routes.store_admin_bp)
    r = app.test_client().get("/admin/inventory/export.csv")
    assert r.status_code == 200
    rows = list(csv.reader(io.StringIO(r.get_data(as_text=True))))
    header, row = rows[0], rows[1]
    got = dict(zip(header, row))
    assert got["trim"] == "'=1+2"
    assert got["model"] == "'+1"
    assert got["stock"] == "'-1"
    assert got["dealer_name"] == "'@A1"
    assert got["price"] == "-5"  # a real number stays a number
    assert got["make"] == "Honda" and got["mileage"] == "12000"
