"""Recognised-device tags for phone sign-in (offline): bound to the number and the device, keyed."""
from __future__ import annotations

import pytest

from backend.auth.phone import known_device as kd
from backend.auth.phone import numbers

PH = "a1" * 32
DEV = "e5" * 32
OTHER_DEV = "e6" * 32


@pytest.fixture(autouse=True)
def pepper(monkeypatch):
    monkeypatch.setenv("PHONE_HASH_PEPPER", "p" * 40)
    monkeypatch.delenv("FLASK_ENV", raising=False)


def test_a_tag_matches_only_its_number_and_device():
    tag = kd.tag_for(PH, DEV)
    assert len(tag) == 22 and PH not in tag
    assert kd.matches((tag,), PH, DEV)
    assert not kd.matches((tag,), PH, OTHER_DEV)  # copied to another browser
    assert not kd.matches((tag,), "b2" * 32, DEV)  # another number
    assert not kd.matches((tag,), PH, None)  # no device cookie


def test_a_tag_cannot_be_made_without_the_key(monkeypatch):
    tag = kd.tag_for(PH, DEV)
    monkeypatch.setenv("PHONE_HASH_PEPPER", "q" * 40)
    assert kd.tag_for(PH, DEV) != tag
    forged = ("A" * 22, "_" * 22, tag[:-1] + ("A" if tag[-1] != "A" else "B"))
    assert not kd.matches(forged, PH, DEV)


def test_parse_keeps_only_well_formed_tags_and_at_most_five():
    good = [kd.tag_for(PH, f"{i:02x}" * 32) for i in range(7)]
    assert kd.parse(".".join(good[:5])) == tuple(good[:5])
    assert kd.parse("junk.<script>." + good[0]) == (good[0],)
    assert kd.parse(".".join(good)) == ()  # longer than five tags can be: ignored
    assert kd.parse(None) == () and kd.parse("") == ()


def test_updated_puts_the_newest_first_and_keeps_five():
    tags = tuple(kd.tag_for(f"{i:02x}" * 32, DEV) for i in range(5))
    value = kd.updated(tags, PH, DEV)
    out = kd.parse(value)
    assert out[0] == kd.tag_for(PH, DEV) and len(out) == 5 and out[1:] == tags[:4]
    again = kd.parse(kd.updated(out, PH, DEV))
    assert again == out  # no duplicate
    assert numbers.hash_phone("+12025550123") not in value
