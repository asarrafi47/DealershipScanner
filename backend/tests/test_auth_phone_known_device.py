"""Recognised-device tags for phone sign-in (offline): bound to the number and the device, keyed."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from backend.auth.phone import known_device as kd
from backend.auth.phone import numbers

PH = "a1" * 32
DEV = "e5" * 32
OTHER_DEV = "e6" * 32


NOW = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def pepper(monkeypatch):
    monkeypatch.setenv("PHONE_HASH_PEPPER", "p" * 40)
    monkeypatch.delenv("FLASK_ENV", raising=False)
    monkeypatch.delenv("AUTH_PHONE_KNOWN_DEVICE_DAYS", raising=False)


def test_a_tag_matches_only_its_number_and_device():
    tag = kd.tag_for(PH, DEV)
    assert kd.matches((tag,), PH, DEV)
    assert len(tag) == 26 and tag[:4].isdigit() and PH not in tag
    assert kd.matches((tag,), PH, DEV)
    assert not kd.matches((tag,), PH, OTHER_DEV)  # copied to another browser
    assert not kd.matches((tag,), "b2" * 32, DEV)  # another number
    assert not kd.matches((tag,), PH, None)  # no device cookie


def test_a_tag_cannot_be_made_without_the_key(monkeypatch):
    tag = kd.tag_for(PH, DEV)
    monkeypatch.setenv("PHONE_HASH_PEPPER", "q" * 40)
    assert kd.tag_for(PH, DEV) != tag
    forged = ("2611" + "A" * 22, "2611" + "_" * 22, tag[:-1] + ("A" if tag[-1] != "A" else "B"),
              "2612" + tag[4:])  # another month with the same digest
    assert not kd.matches(forged, PH, DEV)


def test_parse_keeps_only_well_formed_tags_and_at_most_five():
    good = [kd.tag_for(PH, f"{i:02x}" * 32, NOW) for i in range(7)]
    assert kd.parse(".".join(good[:5])) == tuple(good[:5])
    assert kd.parse("junk.<script>." + good[0]) == (good[0],)
    assert kd.parse(".".join(good)) == ()  # longer than five tags can be: ignored
    assert kd.parse(None) == () and kd.parse("") == ()


def test_updated_puts_the_newest_first_and_keeps_five():
    tags = tuple(kd.tag_for(f"{i:02x}" * 32, DEV, NOW) for i in range(5))
    value = kd.updated(tags, PH, DEV, NOW)
    out = kd.parse(value)
    assert out[0] == kd.tag_for(PH, DEV, NOW) and len(out) == 5 and out[1:] == tags[:4]
    again = kd.parse(kd.updated(out, PH, DEV, NOW))
    assert again == out  # no duplicate
    assert numbers.hash_phone("+12025550123") not in value


def test_a_tag_counts_for_the_window_after_its_issue_month(monkeypatch):
    issued = datetime(2026, 8, 20, tzinfo=timezone.utc)
    tag = kd.tag_for(PH, DEV, issued)
    assert tag.startswith("2608")
    assert kd.matches((tag,), PH, DEV, issued + timedelta(days=60))
    assert not kd.matches((tag,), PH, DEV, issued + timedelta(days=130))  # past 90 days and the month
    monkeypatch.setenv("AUTH_PHONE_KNOWN_DEVICE_DAYS", "400")
    assert kd.matches((tag,), PH, DEV, issued + timedelta(days=130))
    assert not kd.matches((tag,), PH, DEV, issued - timedelta(days=60))  # a month in the future


def test_renewing_replaces_the_older_tag_of_the_same_pair_and_drops_stale_tags():
    old = kd.tag_for(PH, DEV, NOW - timedelta(days=40))
    stale = kd.tag_for(PH, OTHER_DEV, NOW - timedelta(days=200))
    other = kd.tag_for("b2" * 32, DEV, NOW - timedelta(days=10))
    out = kd.parse(kd.updated((old, stale, other), PH, DEV, NOW))
    assert out == (kd.tag_for(PH, DEV, NOW), other)
    assert kd.known_device_days() == 90


def test_the_cookie_lifetime_is_the_window_plus_one_issue_month(monkeypatch):
    monkeypatch.delenv("AUTH_PHONE_KNOWN_DEVICE_DAYS", raising=False)
    assert kd.known_device_days() == 90
    assert kd.cookie_max_age_seconds() == 121 * 24 * 60 * 60
    monkeypatch.setenv("AUTH_PHONE_KNOWN_DEVICE_DAYS", "30")
    assert kd.cookie_max_age_seconds() == 61 * 24 * 60 * 60
