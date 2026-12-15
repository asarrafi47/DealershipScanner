"""backend/auth/phone/legal.py (card S14, contract 4): consent text, approval, support contact, boot helper."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from backend.auth.phone import config as phone_config
from backend.auth.phone import legal


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LEGAL_PAGES_APPROVED_VERSION", raising=False)
    monkeypatch.delenv("SUPPORT_CONTACT", raising=False)


def _text(html: str) -> str:
    return re.sub(r"<[^>]+>", "", html)


def test_consent_text_carries_every_required_item() -> None:
    t = legal.CONSENT_TEXT
    assert t.startswith("I agree to receive one-time login codes by text message from Sarrafi Cars")
    for piece in (
        "Message and data rates may apply.",
        "Message frequency: only when I request a code.",
        "Reply STOP to opt out or HELP for help.",
        "Carriers are not liable for delayed or undelivered messages.",
        "See our Terms and Privacy Policy.",
        "We do not sell or share your phone number or opt-in data with third parties for marketing.",
        "You must be 13 or older to use Sarrafi Cars.",
    ):
        assert piece in t


def test_consent_version_unchanged() -> None:
    # Nothing was ever approved, so the wording change keeps version "1".
    assert phone_config.CONSENT_TEXT_VERSION == "1"


def test_consent_html_same_words_with_real_links() -> None:
    html = str(legal.consent_html())
    assert _text(html) == legal.CONSENT_TEXT
    assert '<a href="/terms">Terms</a>' in html
    assert '<a href="/privacy">Privacy Policy</a>' in html
    from backend.auth.phone import consent

    assert legal.CONSENT_TEXT == consent.CONSENT_TEXT  # one wording for the phone page and /sms-consent


@pytest.mark.parametrize(
    ("value", "href"),
    [
        ("help@example.com", "mailto:help@example.com"),
        ("https://example.com/help", "https://example.com/help"),
        ("Call the office", "/sms-consent#help"),
        ("javascript:alert(1)", "/sms-consent#help"),
    ],
)
def test_support_link_target(monkeypatch: pytest.MonkeyPatch, value: str, href: str) -> None:
    monkeypatch.setenv("SUPPORT_CONTACT", value)
    assert legal.support_contact() == value
    assert legal.support_href() == href


def test_support_contact_placeholder_when_unset() -> None:
    assert legal.support_contact() is None
    assert legal.support_contact_display() == legal.SUPPORT_PLACEHOLDER
    assert "@" not in legal.SUPPORT_PLACEHOLDER


def test_legal_approved_only_on_exact_version(monkeypatch: pytest.MonkeyPatch) -> None:
    assert legal.legal_approved() is False
    monkeypatch.setenv("LEGAL_PAGES_APPROVED_VERSION", "2")
    assert legal.legal_approved() is False
    monkeypatch.setenv("LEGAL_PAGES_APPROVED_VERSION", phone_config.CONSENT_TEXT_VERSION)
    assert legal.legal_approved() is True


def _without_owner_text(missing: list[str]) -> list[str]:
    """The draft pages still carry bracketed owner notes; those are checked on their own below."""
    return [m for m in missing if not m.startswith("owner text left")]


def test_missing_legal_pages_without_app_checks_templates_only() -> None:
    # The support contact is the config check's job (SUPPORT_CONTACT in missing_for_production).
    assert _without_owner_text(legal.missing_legal_pages()) == []


def test_missing_legal_pages_with_app(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.main import app

    monkeypatch.setenv("SUPPORT_CONTACT", "help@example.com")
    assert _without_owner_text(legal.missing_legal_pages(app)) == []


def test_owner_notes_found_in_the_shipped_drafts_and_named_by_file_and_line_only() -> None:
    notes = legal.owner_notes()  # empty once the owner's answers are in the text; the checks below then hold trivially
    assert all(name.endswith(".html") for name, _n, _t in notes)
    assert all(text.startswith("[") and text.endswith("]") and "owner" in text.lower() for _f, _n, text in notes)
    named = [m for m in legal.missing_legal_pages() if m.startswith("owner text left")]
    assert len(named) == len(notes)
    # file and line only: the sentence itself is never in a boot log line
    assert all("confirms" not in m and "[" not in m for m in named)


def test_owner_notes_clear_once_the_text_has_the_owners_answers(tmp_path) -> None:
    for template, _endpoint in legal.LEGAL_PAGES:
        (tmp_path / template).write_text("<p>Final text. Logs are kept 14 days.</p>\n", encoding="utf-8")
    assert legal.owner_notes(tmp_path) == []
    (tmp_path / "privacy.html").write_text(
        "<p>Kept 30 days.</p>\n<p>Backups: [The owner states the backup retention.]</p>\n", encoding="utf-8"
    )
    assert legal.owner_notes(tmp_path) == [("privacy.html", 2, "[The owner states the backup retention.]")]


def test_owner_text_is_not_found_in_ordinary_brackets(tmp_path) -> None:
    for template, _endpoint in legal.LEGAL_PAGES:
        (tmp_path / template).write_text("<p>See [section 4] and the car's owner (you).</p>\n", encoding="utf-8")
    assert legal.owner_notes(tmp_path) == []


def test_missing_legal_pages_names_missing_endpoints_and_templates(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    from flask import Flask

    monkeypatch.setenv("SUPPORT_CONTACT", "help@example.com")
    bare = Flask("legal_probe", template_folder=str(tmp_path))
    missing = legal.missing_legal_pages(bare)
    for template, endpoint in legal.LEGAL_PAGES:
        assert "template " + template in missing
        assert "endpoint " + endpoint in missing


def test_missing_legal_pages_never_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_a, **_k):
        raise RuntimeError("x")

    monkeypatch.setattr(legal, "_template_exists", boom)
    assert legal.missing_legal_pages() == ["legal pages (check failed)"]
    monkeypatch.undo()
    got = legal.missing_legal_pages(object())  # no jinja_env, no view_functions: still a list
    assert "endpoint terms" in got


def test_the_shipped_pages_carry_no_bracketed_owner_text_and_state_the_retention_they_rely_on() -> None:
    assert legal.owner_notes() == []
    privacy = (Path(legal.__file__).resolve().parents[3] / "frontend" / "templates" / "privacy.html").read_text(encoding="utf-8")
    for needle in ("Twilio", "Cloudflare", "Railway", "Anthropic", "up to 90 days", "about 3 months", "providers' statements, not ours"):
        assert needle in privacy, needle
