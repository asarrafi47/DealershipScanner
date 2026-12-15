"""Regression tests for the B_serialize audit bundle.

UTIL-01/02/04  analytics_ep fuel-type guess, fuel-type label, cylinder parse
UTIL-07        grid price-drop badge uses the VDP's per-day history
UTIL-06        read-time drivetrain: a disagreeing vPIC decode outranks the feed
UTIL-15        Chevy/GMC six-cylinder trucks are not forced to I6
UTIL-09        extract_cylinder_count accepts "4-Cyl" / "6-Cylinder"
CONC-08, NUM-05, UTIL-13
               msrp_trust band cache is retried after a failed load
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from backend.utils import msrp_trust
from backend.utils.analytics_ep import (
    _norm_fuel_type,
    merge_analytics_ep_into_vehicle,
    parse_cylinders_from_engine,
)
from backend.utils.car_serialize import build_engine_display
from backend.utils.car_serialize.api_specs import resolve_drivetrain_display
from backend.utils.car_serialize.engine import _cylinder_layout_token
from backend.utils.car_serialize.serialize import _latest_price_drop_for_grid
from backend.utils.spec_field_normalize import (
    collect_raw_spec_heuristic_updates,
    extract_cylinder_count,
)

# ---------------------------------------------------------------------------
# UTIL-01: the fuel-type guess for a row with no fuel type
# ---------------------------------------------------------------------------


def _merge(vehicle: dict, ep: dict | None = None) -> dict:
    # A non-empty ep is required: an empty one returns before any merge.
    merge_analytics_ep_into_vehicle(vehicle, {"exterior_color": "Red", **(ep or {})})
    return vehicle


def test_inline_four_engine_text_is_not_electric() -> None:
    v = _merge({"make": "Honda", "model": "Civic", "engine_description": "2.0L I4"})
    assert v.get("fuel_type") in (None, "")


def test_inline_four_in_ep_engine_is_not_electric() -> None:
    v = _merge({"make": "Audi", "model": "A4"}, {"engine": "2.0L TFSI I4 Turbo"})
    assert v.get("fuel_type") in (None, "")


def test_plug_in_hybrid_label_is_not_electric() -> None:
    v = _merge({"make": "Toyota", "model": "RAV4 Prime", "trim": "Plug-In Hybrid"})
    assert v["fuel_type"] == "Plug-In Hybrid"


def test_truncated_chev_make_is_not_an_ev() -> None:
    v = _merge({"make": "Chevrolet", "model": "Malibu", "title": "2020 Chev Malibu"})
    assert v.get("fuel_type") in (None, "")


def test_electric_word_with_a_combustion_engine_is_not_electric() -> None:
    v = _merge({"make": "Audi", "model": "A3 e-tron", "engine_description": "1.4L I4 Turbo"})
    assert v.get("fuel_type") in (None, "")


def test_bmw_i4_nameplate_is_still_electric() -> None:
    v = _merge({"make": "BMW", "model": "i4", "trim": "eDrive40"})
    assert v["fuel_type"] == "Electric"


def test_bmw_gas_car_with_i4_engine_in_title_is_not_electric() -> None:
    v = _merge(
        {
            "make": "BMW",
            "model": "3 Series",
            "title": "2019 BMW 330i xDrive 2.0L I4 Turbo",
            "engine_description": "2.0L I4",
        }
    )
    assert v.get("fuel_type") in (None, "")


def test_bmw_title_is_read_only_when_the_model_is_empty() -> None:
    v = _merge({"make": "BMW", "title": "2023 BMW i4 eDrive40 Gran Coupe"})
    assert v["fuel_type"] == "Electric"
    v = _merge({"make": "BMW", "title": "2019 BMW 330i xDrive 2.0L I4 Turbo"})
    assert v.get("fuel_type") in (None, "")


def test_non_bmw_i4_nameplate_is_not_electric() -> None:
    v = _merge({"make": "Hyundai", "model": "i4"})
    assert v.get("fuel_type") in (None, "")


def test_plain_electric_text_is_still_electric() -> None:
    v = _merge({"make": "Tesla", "model": "Model 3", "engine_description": "Electric Motor"})
    assert v["fuel_type"] == "Electric"
    v = _merge({"make": "Chevrolet", "model": "Bolt EV", "title": "2022 Chevrolet Bolt EV LT"})
    assert v["fuel_type"] == "Electric"


# ---------------------------------------------------------------------------
# UTIL-02: _norm_fuel_type keeps hybrids out of "Electric"
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Gas/Electric Hybrid", "Hybrid"),
        ("Gasoline / Electric", "Hybrid"),
        ("Electric/Gas", "Hybrid"),
        ("Hybrid Electric (FHEV)", "Hybrid"),
        ("Plug-In Hybrid Electric", "Plug-In Hybrid"),
        ("Electric", "Electric"),
        ("Battery Electric", "Electric"),
        ("Diesel", "Diesel"),
    ],
)
def test_norm_fuel_type_electric_labels(raw: str, expected: str) -> None:
    assert _norm_fuel_type(raw) == expected


def test_prius_gasoline_feed_is_not_rewritten_to_electric() -> None:
    v = {"make": "Toyota", "model": "Prius", "fuel_type": "Gasoline"}
    merge_analytics_ep_into_vehicle(v, {"fuel_type": "Gas/Electric Hybrid"})
    assert v["fuel_type"] == "Hybrid"


# ---------------------------------------------------------------------------
# UTIL-04: cylinder count from ep engine text
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("5.2L 10-Cyl", 10),
        ("6.0L 12 Cylinder", 12),
        ("5.2L V10", 10),
        ("6.0L V12", 12),
        ("3.5L V-6", 6),
        ("V8", 8),
        ("4 Cyl", 4),
        ("2.0L 4-Cyl", 4),
        ("0 Cyl", None),
        ("20 Cyl", None),
        ("EV6 Electric", None),
        ("2.0L Turbo", None),
    ],
)
def test_parse_cylinders_from_engine(text: str, expected: int | None) -> None:
    assert parse_cylinders_from_engine(text) == expected


def test_merge_sets_ten_cylinders_not_zero() -> None:
    v = {"make": "Lamborghini", "model": "Huracan", "cylinders": None}
    merge_analytics_ep_into_vehicle(v, {"engine": "5.2L 10-Cyl"})
    assert v["cylinders"] == 10


# ---------------------------------------------------------------------------
# UTIL-07: grid price-drop badge
# ---------------------------------------------------------------------------


def _at(days_ago: int, hour: int | None = None) -> str:
    """``days_ago`` whole days back from now; with ``hour``, that UTC hour of that day."""
    day = datetime.now(timezone.utc) - timedelta(days=days_ago)
    if hour is not None:
        day = day.replace(hour=hour, minute=0, second=0, microsecond=0)
    return day.isoformat()


def _grid_car(history: list[dict]) -> dict:
    return {"year": 2022, "price_provenance_json": json.dumps(history)}


def test_alternating_same_day_prices_make_no_grid_drop() -> None:
    # 39,900 three days ago, then 41,200 and 39,900 again on one day: the price
    # never changed, and the VDP history collapses to one flat point.
    hist = [
        {"price": 39900, "date": _at(4)},
        {"price": 41200, "date": _at(1, 10)},
        {"price": 39900, "date": _at(1, 11)},
    ]
    assert _latest_price_drop_for_grid(_grid_car(hist)) == (None, None)


def test_real_drop_between_days_still_shows() -> None:
    hist = [
        {"price": 41200, "date": _at(2)},
        {"price": 39900, "date": (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()},
    ]
    assert _latest_price_drop_for_grid(_grid_car(hist)) == (1300.0, 0)


def test_payment_shaped_snapshot_is_not_a_price_drop() -> None:
    hist = [
        {"price": 41200, "date": _at(5)},
        {"price": 650, "date": _at(1)},
    ]
    assert _latest_price_drop_for_grid(_grid_car(hist)) == (None, None)


def test_payment_shaped_snapshot_between_real_prices_is_skipped() -> None:
    hist = [
        {"price": 41200, "date": _at(5)},
        {"price": 650, "date": _at(3)},
        {"price": 40200, "date": _at(2)},
    ]
    assert _latest_price_drop_for_grid(_grid_car(hist)) == (1000.0, 2)


# ---------------------------------------------------------------------------
# UTIL-06: read-time drivetrain, vPIC outranks the feed
# ---------------------------------------------------------------------------

_VIN = "WBAJB0C51JB084264"


def _vpic_decode(monkeypatch: pytest.MonkeyPatch, drive_type: str | None) -> None:
    from backend.utils import vpic_specs

    specs = {"drive_type": drive_type} if drive_type else {}
    monkeypatch.setattr(vpic_specs, "vpic_specs_for_vin", lambda vin: dict(specs))


def test_vpic_awd_outranks_dealer_fwd(monkeypatch: pytest.MonkeyPatch) -> None:
    _vpic_decode(monkeypatch, "AWD/All-Wheel Drive")
    car = {"drivetrain": "FWD", "vin": _VIN, "body_style": "Sedan"}
    assert resolve_drivetrain_display(car, {"drivetrain_display": "FWD"}) == "AWD"


def test_vpic_rwd_outranks_dealer_4wd(monkeypatch: pytest.MonkeyPatch) -> None:
    _vpic_decode(monkeypatch, "RWD/Rear-Wheel Drive")
    assert resolve_drivetrain_display({"drivetrain": "4WD", "vin": _VIN}, {}) == "RWD"


def test_vpic_4wd_does_not_replace_dealer_awd(monkeypatch: pytest.MonkeyPatch) -> None:
    _vpic_decode(monkeypatch, "4WD/4-Wheel Drive/4x4")
    assert resolve_drivetrain_display({"drivetrain": "AWD", "vin": _VIN}, {}) == "AWD"


def test_vpic_two_wheel_decode_names_no_end_and_keeps_dealer(monkeypatch: pytest.MonkeyPatch) -> None:
    _vpic_decode(monkeypatch, "4x2")
    assert resolve_drivetrain_display({"drivetrain": "FWD", "vin": _VIN}, {}) == "FWD"


def test_no_vpic_decode_keeps_dealer_value(monkeypatch: pytest.MonkeyPatch) -> None:
    _vpic_decode(monkeypatch, None)
    assert resolve_drivetrain_display({"drivetrain": "RWD", "vin": _VIN}, {"drivetrain_display": "4WD"}) == "RWD"


# ---------------------------------------------------------------------------
# UTIL-15: Chevy/GMC six-cylinder layout
# ---------------------------------------------------------------------------


def test_silverado_1500_v6_is_not_forced_to_i6() -> None:
    car = {"make": "Chevrolet", "model": "Silverado 1500", "cylinders": 6, "engine_description": "4.3L V6"}
    assert _cylinder_layout_token(6, "4.3L V6", car=car) == "V6"
    assert build_engine_display(car, {}) == "4.3L V6"


def test_sierra_1500_ecotec3_v6_is_not_forced_to_i6() -> None:
    car = {"make": "GMC", "model": "Sierra 1500", "cylinders": 6, "engine_description": "4.3L EcoTec3 V6"}
    assert build_engine_display(car, {}) == "4.3L V6"


def test_express_2500_v6_is_not_forced_to_i6() -> None:
    car = {"make": "Chevrolet", "model": "Express 2500", "cylinders": 6, "engine_description": "4.3L V6"}
    assert _cylinder_layout_token(6, "4.3L V6", car=car) == "V6"


def test_silverado_duramax_inline_six_stays_i6() -> None:
    car = {
        "make": "Chevrolet",
        "model": "Silverado 1500",
        "cylinders": 6,
        "engine_description": "3.0L Duramax Turbo-Diesel I6",
    }
    assert build_engine_display(car, {}).startswith("3.0L I6")
    # A dealer that drops the layout token still gets the inline six.
    car["engine_description"] = "3.0L Duramax Turbo-Diesel"
    car["title"] = "2021 Chevrolet Silverado 1500 LT Duramax Diesel"
    assert build_engine_display(car, {}).startswith("3.0L I6")


def test_ram_2500_cummins_still_i6() -> None:
    car = {
        "year": 2018,
        "make": "Ram",
        "model": "2500",
        "trim": "Laramie",
        "engine_l": 6.7,
        "cylinders": 6,
        "engine_description": "6.7L V6 Turbo",
        "fuel_type": "Diesel",
    }
    assert _cylinder_layout_token(6, "6.7L V6 Turbo", car=car) == "I6"


# ---------------------------------------------------------------------------
# UTIL-09: "4-Cyl" / "6-Cylinder"
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2.0L 4-Cyl Turbo", 4),
        ("2.0L 4-Cylinder", 4),
        ("3.0L 6-Cyl", 6),
        ("1.5L 4 Cylinder", 4),
        ("3.0L 6 cyl", 6),
    ],
)
def test_extract_cylinder_count_accepts_hyphen(text: str, expected: int) -> None:
    assert extract_cylinder_count(text, None) == expected


def test_heuristic_updates_record_the_count_before_the_text_is_cut() -> None:
    patch = collect_raw_spec_heuristic_updates({"engine_description": "2.0L 4-Cylinder", "cylinders": None})
    assert patch.get("cylinders") == 4
    assert patch.get("engine_description") == "2.0L"


# ---------------------------------------------------------------------------
# CONC-08 / NUM-05 / UTIL-13: msrp_trust band cache survives a failed first load
# ---------------------------------------------------------------------------

_BAND_ROW = (2025, "Honda", "Accord", "Touring", 35_000, 45_000, 12)
_BAND_CAR = {"year": 2025, "make": "Honda", "model": "Accord", "trim": "Touring"}


class _FakeConn:
    def __init__(self, rows, on_execute=None):
        self._rows = rows
        self._on_execute = on_execute
        self.closed = False

    def cursor(self):
        return self

    def execute(self, *_a, **_k):
        if self._on_execute:
            self._on_execute()

    def fetchall(self):
        return list(self._rows)

    def close(self):
        self.closed = True


@pytest.fixture
def band_env(monkeypatch: pytest.MonkeyPatch):
    """A fresh band cache, a controllable clock and a scripted pg_connect."""
    from backend.db import inventory_pg

    clock = [1000.0]
    state = SimpleNamespace(connects=0, failures=0, rows=[_BAND_ROW], on_execute=None, clock=clock)

    def fake_connect():
        state.connects += 1
        if state.failures > 0:
            state.failures -= 1
            raise RuntimeError("db blip")
        return _FakeConn(state.rows, state.on_execute)

    monkeypatch.setattr(msrp_trust, "_BAND_LOADED", False)
    monkeypatch.setattr(msrp_trust, "_BAND_CACHE", {})
    monkeypatch.setattr(msrp_trust, "_BAND_RETRY_AT", 0.0, raising=False)
    monkeypatch.setattr(msrp_trust, "time", SimpleNamespace(monotonic=lambda: clock[0]), raising=False)
    monkeypatch.setattr(inventory_pg, "is_inventory_postgres", lambda: True)
    monkeypatch.setattr(inventory_pg, "pg_connect", fake_connect)
    return state


def test_failed_first_load_is_retried_after_the_backoff(band_env, caplog: pytest.LogCaptureFixture) -> None:
    band_env.failures = 1
    with caplog.at_level(logging.WARNING, logger="backend.utils.msrp_trust"):
        assert msrp_trust.implausible_for_trim(_BAND_CAR, 4_000_000) is None
    assert band_env.connects == 1
    assert msrp_trust._BAND_LOADED is False
    assert "trim_msrp_bands load failed" in caplog.text

    # Inside the backoff window a dead database is not queried again.
    band_env.clock[0] += 10
    assert msrp_trust.implausible_for_trim(_BAND_CAR, 4_000_000) is None
    assert band_env.connects == 1

    # After it, the load is retried and the out-of-band MSRP is flagged.
    band_env.clock[0] += 61
    reason = msrp_trust.implausible_for_trim(_BAND_CAR, 4_000_000)
    assert reason is not None and "far above" in reason
    assert band_env.connects == 2
    assert msrp_trust._BAND_LOADED is True

    # A successful load is final: no further queries.
    assert msrp_trust.implausible_for_trim(_BAND_CAR, 4_000_000) is not None
    assert band_env.connects == 2


def test_observed_band_also_recovers_after_a_failed_load(band_env) -> None:
    band_env.failures = 1
    assert msrp_trust.observed_trim_msrp_band(_BAND_CAR) is None
    band_env.clock[0] += 61
    assert msrp_trust.observed_trim_msrp_band(_BAND_CAR) == (35_000, 45_000, 12)


def test_a_caller_during_the_load_neither_queries_again_nor_sees_a_partial_table(band_env) -> None:
    seen: dict = {}

    def mid_load() -> None:
        # Another thread's render arrives while the table is being read.
        seen["cache_during_load"] = dict(msrp_trust._BAND_CACHE)
        seen["result"] = msrp_trust.implausible_for_trim(_BAND_CAR, 4_000_000)

    band_env.on_execute = mid_load
    assert msrp_trust.implausible_for_trim(_BAND_CAR, 4_000_000) is not None
    assert band_env.connects == 1
    assert seen == {"cache_during_load": {}, "result": None}


def test_a_non_postgres_database_is_final_not_a_failure(band_env, monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.db import inventory_pg

    monkeypatch.setattr(inventory_pg, "is_inventory_postgres", lambda: False)
    assert msrp_trust.implausible_for_trim(_BAND_CAR, 4_000_000) is None
    assert msrp_trust._BAND_LOADED is True
    assert band_env.connects == 0
