"""A migration that fails at web boot stops the boot; every other boot is unchanged.

``migrate --exit-code-on-apply-failure CODE`` reports "a pending file was attempted
and rolled back" with its own status, and the web entrypoint refuses to boot on it.
No Postgres configured, an unreachable database, a refused plan and the up-to-date
case keep their previous outcome.
"""
from __future__ import annotations

import logging
import shutil
import subprocess
from pathlib import Path

import pytest

from backend.scripts import migrate
from backend.tests.test_migrate import _TEST_RULES, _applied, _chain, _FakePg, _LockNotAvailable

REPO = Path(__file__).resolve().parents[2]
ENTRYPOINT = REPO / "scripts" / "docker-entrypoint-web.sh"


# ── migrate exit status ──────────────────────────────────────────────────────

@pytest.fixture
def run(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(migrate, "RECORD_ONLY", dict(_TEST_RULES))
    monkeypatch.setenv("INVENTORY_DATABASE_URL", "postgresql:///scratch?host=/tmp")
    caplog.set_level(logging.INFO, logger="migrate")

    def _run(db, *argv: str) -> int:
        monkeypatch.setattr(migrate, "_connect", lambda: db)
        return migrate.main(["--dir", str(tmp_path), *argv])

    return _run


def test_lock_timeout_on_a_pending_file_uses_the_requested_status(tmp_path, run):
    chain = _chain(tmp_path, 3, overrides={3: "ALTER TABLE cars ADD COLUMN x int; -- LOCKED\n"})
    db = _FakePg(applied=_applied(chain, {1, 2}))
    assert run(db, "--apply", "--exit-code-on-apply-failure", "3") == 3
    assert sorted(db.rows) == [1, 2]


def test_failed_file_uses_the_requested_status(tmp_path, run):
    chain = _chain(tmp_path, 4, overrides={3: "SELECT 'FAIL';\n"})
    db = _FakePg(applied=_applied(chain, {1, 2}))
    assert run(db, "--apply", "--exit-code-on-apply-failure", "3") == 3


def test_failure_status_defaults_to_1(tmp_path, run):
    chain = _chain(tmp_path, 4, overrides={3: "SELECT 'FAIL';\n"})
    db = _FakePg(applied=_applied(chain, {1, 2}))
    assert run(db, "--apply") == 1


def test_up_to_date_keeps_status_0(tmp_path, run):
    chain = _chain(tmp_path, 3)
    assert run(_FakePg(applied=_applied(chain, {1, 2, 3})), "--apply", "--exit-code-on-apply-failure", "3") == 0


def test_migration_lock_wait_expiry_uses_the_requested_status(tmp_path, run):
    """Another migrate kept the migration lock past --lock-wait: the pending files are
    still pending, so the schema did not converge either."""
    chain = _chain(tmp_path, 3)
    db = _FakePg(applied=_applied(chain, {1, 2}))

    def held_elsewhere(d):
        raise _LockNotAvailable("canceling statement due to lock timeout")

    db.on_lock = held_elsewhere
    assert run(db, "--apply", "--lock-wait", "1s", "--exit-code-on-apply-failure", "3") == 3
    assert sorted(db.rows) == [1, 2]


def test_plan_refused_before_any_write_keeps_status_1(tmp_path, run):
    chain = _chain(tmp_path, 3)
    # V002 pending below the applied V003: the plan is refused before any lock or write.
    db = _FakePg(applied=_applied(chain, {1, 3}))
    assert run(db, "--apply", "--exit-code-on-apply-failure", "3") == 1
    assert sorted(db.rows) == [1, 3]


def test_no_postgres_configured_is_not_the_apply_failure_status(tmp_path, monkeypatch):
    monkeypatch.delenv("INVENTORY_DATABASE_URL", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr(migrate, "load_project_dotenv", lambda: None)
    _chain(tmp_path, 1)
    proc = subprocess.run(
        ["python3", "-m", "backend.scripts.migrate", "--apply", "--dir", str(tmp_path),
         "--exit-code-on-apply-failure", "3"],
        cwd=REPO, capture_output=True, text=True, timeout=60,
        env={"PATH": "/opt/ds-venv/bin:/usr/bin:/bin", "PYTHONPATH": str(REPO), "HOME": str(tmp_path),
             "DOTENV_DISABLE": "1"},
    )
    assert proc.returncode not in (0, 3), proc.stderr


# ── the web entrypoint ───────────────────────────────────────────────────────

needs_sh = pytest.mark.skipif(shutil.which("sh") is None, reason="needs a POSIX sh")


def _boot(tmp_path: Path, migrate_rc: int, **env: str) -> subprocess.CompletedProcess:
    shims = tmp_path / "bin"
    shims.mkdir(exist_ok=True)
    log = tmp_path / "calls.log"
    (shims / "python3").write_text(
        "#!/bin/sh\n"
        f'echo "python3 $*" >> "{log}"\n'
        'if [ "$1" = "-m" ] && [ "$2" = "backend.scripts.migrate" ]; then exit "$MIGRATE_STUB_RC"; fi\n'
        "exit 0\n"
    )
    (shims / "gunicorn").write_text(f'#!/bin/sh\necho "gunicorn" >> "{log}"\n')
    for f in shims.iterdir():
        f.chmod(0o755)
    base = {
        "PATH": f"{shims}:/usr/bin:/bin",
        "KMAC_VAULT_AUTO": "0",
        "GUNICORN_CONF": "/dev/null",
        "PORT": "8123",
        "MIGRATE_STUB_RC": str(migrate_rc),
    }
    return subprocess.run(["sh", str(ENTRYPOINT)], env={**base, **env}, capture_output=True,
                          text=True, timeout=30, cwd=tmp_path)


def _calls(tmp_path: Path) -> list[str]:
    log = tmp_path / "calls.log"
    return log.read_text().splitlines() if log.exists() else []


@needs_sh
def test_boot_runs_migrate_with_the_apply_failure_status(tmp_path):
    proc = _boot(tmp_path, 0)
    assert proc.returncode == 0, proc.stderr
    calls = _calls(tmp_path)
    assert calls[0] == "python3 -m backend.scripts.migrate --apply --exit-code-on-apply-failure 3"
    assert calls[-1] == "gunicorn"
    assert "WARN" not in proc.stderr and "ERROR" not in proc.stderr


@needs_sh
@pytest.mark.parametrize("rc", [1, 2])
def test_other_migrate_failures_still_warn_and_boot(tmp_path, rc):
    proc = _boot(tmp_path, rc)
    assert proc.returncode == 0, proc.stderr
    assert "WARN: migration apply FAILED" in proc.stderr
    assert _calls(tmp_path)[-1] == "gunicorn"


@needs_sh
def test_a_rolled_back_migration_stops_the_boot(tmp_path):
    proc = _boot(tmp_path, 3)
    assert proc.returncode != 0
    assert "ERROR: migration apply FAILED" in proc.stderr
    calls = _calls(tmp_path)
    assert "gunicorn" not in calls
    assert not any("bootstrap_site_admin" in c for c in calls)


@needs_sh
def test_migrate_on_boot_off_skips_migrate(tmp_path):
    proc = _boot(tmp_path, 3, MIGRATE_ON_BOOT="0")
    assert proc.returncode == 0, proc.stderr
    assert not any("backend.scripts.migrate" in c for c in _calls(tmp_path))
    assert _calls(tmp_path)[-1] == "gunicorn"
