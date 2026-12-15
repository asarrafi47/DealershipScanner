"""Regression tests for the frontend audit bundle G_frontend (FE-01 .. FE-12).

The behavior tests are node:test files (backend/tests/js/auditfix_g_frontend.test.js, which
test_js_unit.py also picks up with the rest of backend/tests/js); this module runs that file
on its own, and adds the checks that need Python: the production CSP rule for inline
handlers (FE-02, FE-12) and the server-rendered rows of the admin dealers page (FE-06).
"""

from __future__ import annotations

import re
import shutil
import subprocess
from html.parser import HTMLParser
from pathlib import Path

import pytest

from backend.tests.test_admin_onboard_paused import FAILED_JOB, _login, _make_app, _pretend_postgres
from backend.utils.roles import ROLE_ADMIN

REPO_ROOT = Path(__file__).resolve().parents[2]
FRONTEND = REPO_ROOT / "frontend"
TEMPLATES = FRONTEND / "templates"
STATIC = FRONTEND / "static"
JS_TEST_DIR = Path(__file__).resolve().parent / "js"


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_auditfix_g_frontend_node_suite_passes() -> None:
    proc = subprocess.run(
        [shutil.which("node"), "--test", str(JS_TEST_DIR / "auditfix_g_frontend.test.js")],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=str(JS_TEST_DIR),
        check=False,
    )
    assert proc.returncode == 0, proc.stdout[-6000:] + proc.stderr[-2000:]


# ---- FE-02 / FE-12: no inline event-handler attributes -------------------------------------

# Production serves script-src 'self' 'nonce-...' with no 'unsafe-inline' (backend/web/security.py),
# so an onclick="..." / onsubmit="..." / onerror="..." attribute never runs.
_INLINE_HANDLER = re.compile(r"""[\s"']on[a-z]{3,}\s*=\s*["']""", re.IGNORECASE)


def _without_comments(text: str, suffix: str) -> str:
    if suffix == ".html":
        text = re.sub(r"\{#.*?#\}", "", text, flags=re.S)
        text = re.sub(r"<!--.*?-->", "", text, flags=re.S)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S) if suffix == ".js" else text
    if suffix == ".js":
        text = re.sub(r"(?m)^\s*//.*$", "", text)
    return text


def _inline_handler_hits() -> list[str]:
    hits = []
    files = list(TEMPLATES.rglob("*.html")) + [
        p for p in STATIC.rglob("*.js") if "vendor" not in p.relative_to(STATIC).parts and ".min." not in p.name
    ]
    for path in files:
        text = _without_comments(path.read_text(encoding="utf-8", errors="ignore"), path.suffix)
        for m in _INLINE_HANDLER.finditer(text):
            hits.append(f"{path.relative_to(FRONTEND)}: ...{m.group(0)}{text[m.end() : m.end() + 40]!r}")
    return hits


def test_no_template_or_script_emits_an_inline_event_handler_attribute() -> None:
    assert _inline_handler_hits() == []


_DATA_CONFIRM_FORMS = {
    "admin/users.html": 1,
    "admin/user_form.html": 1,
    "admin/reviews.html": 1,
    "inventory/listings.html": 2,
}


@pytest.mark.parametrize("rel,count", sorted(_DATA_CONFIRM_FORMS.items()))
def test_destructive_forms_carry_data_confirm(rel: str, count: int) -> None:
    text = (TEMPLATES / rel).read_text(encoding="utf-8")
    assert text.count("data-confirm=") == count
    assert "onsubmit" not in text


@pytest.mark.parametrize("rel", ["admin/base_admin.html", "inventory/base_inventory.html"])
def test_shells_that_hold_those_forms_load_the_confirm_script(rel: str) -> None:
    text = (TEMPLATES / rel).read_text(encoding="utf-8")
    tag = re.search(r"<script[^>]*confirm_forms\.js[^>]*>", text)
    assert tag, rel
    assert 'nonce="{{ csp_nonce }}"' in tag.group(0)
    assert (STATIC / "confirm_forms.js").is_file()


def test_user_form_delete_confirm_message_is_escaped_not_script_quoted() -> None:
    # The username used to be spliced into a JS string inside an attribute; it is now a plain
    # (autoescaped) attribute value read by confirm_forms.js.
    text = (TEMPLATES / "admin/users.html").read_text(encoding="utf-8")
    assert 'data-confirm="Delete user #{{ u.id }} ({{ u.username }})?"' in text


# ---- FE-06: server-rendered job rows line up with the table header -------------------------


class _TableShape(HTMLParser):
    """Counts <th> in the header and <td> per body row, and records each table's hidden flag."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[dict] = []
        self._row: list | None = None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "table":
            self.tables.append({"hidden": "hidden" in a, "th": 0, "rows": []})
        elif self.tables and tag == "th":
            self.tables[-1]["th"] += 1
        elif self.tables and tag == "tr" and "dealers-job-row" in (a.get("class") or ""):
            self._row = [0]
            self.tables[-1]["rows"].append(self._row)
        elif tag == "td" and self._row is not None:
            self._row[0] += 1

    def handle_endtag(self, tag):
        if tag == "tr":
            self._row = None


def _hub_html(monkeypatch, tmp_path, app_factory, jobs: list[dict]) -> str:
    app = _make_app(app_factory, monkeypatch, tmp_path)
    client = app.test_client()
    with client:
        _login(client, email="siteadmin@example.com", role=ROLE_ADMIN)
        _pretend_postgres(monkeypatch)
        monkeypatch.setattr("backend.dealer.admin.dealers_hub.list_recent_jobs", lambda limit=30: jobs)
        rv = client.get("/admin/dealers")
    assert rv.status_code == 200
    return rv.get_data(as_text=True)


def _shape(html: str) -> _TableShape:
    p = _TableShape()
    p.feed(html)
    return p


def test_hub_job_row_has_one_cell_per_header_column(monkeypatch, tmp_path, app_factory) -> None:
    job = dict(FAILED_JOB, result_json='{"vehicle_count": 12}')
    html = _hub_html(monkeypatch, tmp_path, app_factory, [job])
    jobs_table = next(t for t in _shape(html).tables if t["rows"])
    assert jobs_table["th"] == 10
    assert [n[0] for n in jobs_table["rows"]] == [10]
    assert jobs_table["hidden"] is False
    # Cars column carries the count, Result column the error text.
    row = re.search(r'<tr class="dealers-job-row".*?</tr>', html, re.S).group(0)
    cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)
    assert cells[7].strip() == "12"
    assert cells[8].strip() == "boom"


def test_hub_job_row_without_a_count_shows_a_dash_in_cars(monkeypatch, tmp_path, app_factory) -> None:
    html = _hub_html(monkeypatch, tmp_path, app_factory, [dict(FAILED_JOB)])
    row = re.search(r'<tr class="dealers-job-row".*?</tr>', html, re.S).group(0)
    cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)
    assert len(cells) == 10
    assert cells[7].strip() == "—"


def test_hub_with_no_jobs_renders_the_hidden_table_next_to_the_empty_message(monkeypatch, tmp_path, app_factory) -> None:
    html = _hub_html(monkeypatch, tmp_path, app_factory, [])
    assert '<p id="dealers-jobs-empty">No jobs yet.</p>' in html
    hidden = [t for t in _shape(html).tables if t["hidden"]]
    assert hidden, "the poller's table starts hidden together with the empty message"
    # renderJobs finds that table through the tbody, so the tbody must sit inside it.
    assert re.search(r"<table hidden>.*?<tbody id=\"dealers-jobs-tbody\"></tbody>.*?</table>", html, re.S)
