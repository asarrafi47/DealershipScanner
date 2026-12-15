"""Configuration and CI hardening: production detection, boot checks, log hygiene, bind addresses.

Offline. Covers:

- ``is_production_env`` treats anything but an explicit development name as production;
- the fake phone provider needs an opt-in on a Railway deploy;
- log/test mail mode is refused in production and never logs the body there;
- the production session key and ``ADMIN_PASSWORD`` are checked for placeholders and length;
- the static-token vault path has no hard-coded public hostname;
- ``run.py`` serves without the Werkzeug debugger when it binds all interfaces;
- API keys in request URLs are masked before they reach a log line;
- local and example deploy files bind loopback, and credential files stay out of git and images;
- the release workflow validates dispatch inputs as whole strings and pins what it installs.
"""

from __future__ import annotations

import importlib.util
import logging
import re
import runpy
import secrets
import subprocess
from pathlib import Path

import pytest
import requests
import yaml

from backend.utils import runtime_env

REPO_ROOT = Path(__file__).resolve().parents[2]
RAILWAY_VARS = ("RAILWAY_PROJECT_ID", "RAILWAY_ENVIRONMENT_NAME", "RAILWAY_ENVIRONMENT")


@pytest.fixture
def clean_env(monkeypatch):
    """No deployment variables at all; each test sets what it is about."""
    for name in ("FLASK_ENV", "ENV", *RAILWAY_VARS):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(runtime_env, "_warned_unrecognized_env", False)
    return monkeypatch


# --- is_production_env ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "value", ["production", "Production", " production ", "PRODUCTION", "prod", "staging", "Production-eu", "live"]
)
def test_flask_env_other_than_a_development_name_is_production(clean_env, value):
    clean_env.setenv("FLASK_ENV", value)
    assert runtime_env.is_production_env() is True
    assert runtime_env.session_cookie_secure_default() is True


@pytest.mark.parametrize("value", ["development", "Development", " dev ", "test", "testing", "local"])
@pytest.mark.parametrize("on_railway", [False, True])
def test_explicit_development_names_are_not_production(clean_env, value, on_railway):
    clean_env.setenv("FLASK_ENV", value)
    if on_railway:
        clean_env.setenv("RAILWAY_PROJECT_ID", "p")
    assert runtime_env.is_production_env() is False


def test_nothing_set_is_not_production_off_railway(clean_env):
    assert runtime_env.is_production_env() is False
    clean_env.setenv("FLASK_ENV", "   ")
    assert runtime_env.is_production_env() is False


@pytest.mark.parametrize("marker", RAILWAY_VARS)
def test_nothing_set_on_railway_is_production(clean_env, marker):
    clean_env.setenv(marker, "x")
    assert runtime_env.is_production_env() is True


@pytest.mark.parametrize("value", ["dev", "staging", "/home/me/.shrc", "development"])
def test_generic_env_variable_cannot_switch_production_off(clean_env, value):
    clean_env.setenv("ENV", value)
    clean_env.setenv("RAILWAY_PROJECT_ID", "p")
    assert runtime_env.is_production_env() is True


def test_generic_env_variable_is_ignored_off_railway(clean_env):
    clean_env.setenv("ENV", "dev")
    assert runtime_env.is_production_env() is False
    clean_env.setenv("ENV", "production")
    assert runtime_env.is_production_env() is True


def test_an_unrecognized_value_warns_once_without_naming_the_value(clean_env, caplog):
    clean_env.setenv("FLASK_ENV", "Productoin-typo-9f3")
    with caplog.at_level(logging.WARNING, logger="backend.utils.runtime_env"):
        assert runtime_env.is_production_env() is True
        assert runtime_env.is_production_env() is True
    records = [r for r in caplog.records if r.name == "backend.utils.runtime_env"]
    assert len(records) == 1
    assert "FLASK_ENV" in records[0].getMessage()
    assert "Productoin-typo-9f3" not in caplog.text
    # the known names never warn
    caplog.clear()
    clean_env.setattr(runtime_env, "_warned_unrecognized_env", False)
    clean_env.setenv("FLASK_ENV", "production")
    assert runtime_env.is_production_env() is True
    clean_env.setenv("FLASK_ENV", "development")
    assert runtime_env.is_production_env() is False
    assert not caplog.records


# --- fake phone provider on a hosted deploy --------------------------------------------------


@pytest.fixture
def phone_registry(clean_env):
    from backend.auth.phone import registry

    clean_env.delenv("AUTH_PHONE_ALLOW_FAKE_PROVIDER", raising=False)
    clean_env.setenv("AUTH_PHONE_PROVIDER", "fake")
    registry.reset()
    yield registry
    registry.reset()


def test_fake_provider_still_loads_off_railway(phone_registry, clean_env):
    clean_env.setenv("FLASK_ENV", "development")
    from backend.auth.phone.fake_provider import FakePhoneProvider

    assert isinstance(phone_registry.get_provider(), FakePhoneProvider)


def test_fake_provider_needs_an_opt_in_on_railway_even_with_a_development_flask_env(phone_registry, clean_env):
    clean_env.setenv("FLASK_ENV", "development")
    clean_env.setenv("RAILWAY_PROJECT_ID", "p")
    with pytest.raises(phone_registry.ProviderUnavailable, match="fake_provider_needs_opt_in_on_railway"):
        phone_registry.get_provider()


def test_fake_provider_loads_on_a_railway_dev_service_with_the_opt_in(phone_registry, clean_env, caplog):
    clean_env.setenv("FLASK_ENV", "development")
    clean_env.setenv("RAILWAY_PROJECT_ID", "p")
    clean_env.setenv("AUTH_PHONE_ALLOW_FAKE_PROVIDER", "1")
    from backend.auth.phone.fake_provider import FakePhoneProvider

    with caplog.at_level(logging.WARNING, logger="backend.auth.phone.registry"):
        assert isinstance(phone_registry.get_provider(), FakePhoneProvider)
    assert "fake phone provider is active on a Railway deploy" in caplog.text


@pytest.mark.parametrize("flask_env", ["production", "staging"])
def test_fake_provider_stays_forbidden_in_production(phone_registry, clean_env, flask_env):
    clean_env.setenv("FLASK_ENV", flask_env)
    clean_env.setenv("RAILWAY_PROJECT_ID", "p")
    clean_env.setenv("AUTH_PHONE_ALLOW_FAKE_PROVIDER", "1")
    with pytest.raises(phone_registry.ProviderUnavailable, match="fake_provider_forbidden_in_production"):
        phone_registry.get_provider()


# --- log/test mail mode in production -------------------------------------------------------

RESET_LINK = "https://example.test/reset-password?token=SENTINEL-RESET-TOKEN-123"


@pytest.fixture
def mail_env(clean_env, tmp_path):
    clean_env.setenv("MFA_ACTION_LOG_PATH", str(tmp_path / "mfa.jsonl"))
    for name in ("MFA_EMAIL_PROVIDER", "RESEND_API_KEY", "SMTP_HOST", "SMTP_FROM", "SMTP_USERNAME"):
        clean_env.delenv(name, raising=False)
    return tmp_path / "mfa.jsonl"


@pytest.mark.parametrize("mode", ["log", "test"])
def test_log_and_test_mail_modes_are_refused_in_production_and_never_log_the_body(mail_env, clean_env, caplog, mode):
    from backend.utils.mfa_delivery import send_transactional_email

    clean_env.setenv("FLASK_ENV", "production")
    clean_env.setenv("MFA_DELIVERY_MODE", mode)
    with caplog.at_level(logging.DEBUG):
        with pytest.raises(RuntimeError, match="MFA_DELIVERY_MODE"):
            send_transactional_email(
                to_email="person@example.com", subject="Reset your password", text=f"Open {RESET_LINK}\n"
            )
    assert "SENTINEL-RESET-TOKEN-123" not in caplog.text
    jsonl = mail_env.read_text(encoding="utf-8") if mail_env.exists() else ""
    assert "SENTINEL-RESET-TOKEN-123" not in jsonl
    assert "refused_in_production" in jsonl


def test_log_mail_mode_keeps_working_outside_production(mail_env, clean_env, caplog):
    """Development's documented use of log mode: the message, link included, goes to the log."""
    from backend.utils.mfa_delivery import send_transactional_email

    clean_env.setenv("FLASK_ENV", "development")
    clean_env.setenv("MFA_DELIVERY_MODE", "log")
    with caplog.at_level(logging.INFO, logger="backend.utils.mfa_delivery"):
        send_transactional_email(to_email="person@example.com", subject="Reset", text=f"Open {RESET_LINK}\n")
    assert "SENTINEL-RESET-TOKEN-123" in caplog.text


# --- production session key and ADMIN_PASSWORD ---------------------------------------------


def test_session_secret_policy_refuses_weak_keys_and_accepts_random_ones():
    from backend.utils.session_secret import (
        ENV_EXAMPLE_SECRET_KEY,
        MIN_SECRET_KEY_LEN,
        assert_production_secret_key,
        secret_key_problem,
    )

    for weak in ("", "   ", ENV_EXAMPLE_SECRET_KEY, ENV_EXAMPLE_SECRET_KEY + "-2", "changeme", "CHANGE_ME", "test-secret",
                 "x" * (MIN_SECRET_KEY_LEN - 1)):
        assert secret_key_problem(weak), weak
        with pytest.raises(RuntimeError) as exc:
            assert_production_secret_key(weak)
        if weak.strip():
            assert weak.strip() not in str(exc.value), "the error must not echo the key"
    for ok in (secrets.token_hex(32), secrets.token_urlsafe(48), "k" * MIN_SECRET_KEY_LEN):
        assert secret_key_problem(ok) is None
        assert_production_secret_key(ok)


def test_long_key_that_starts_like_a_placeholder_boots_with_a_warning(caplog):
    """Weak, not known: a refused boot is a failed deploy, so only a warning is logged (review round)."""
    import logging

    from backend.utils.session_secret import assert_production_secret_key, secret_key_problem

    for key in ("local-dev-" + "y" * 40, "dev-secret-" + "z" * 40, "change-me-" + "q" * 30):
        assert secret_key_problem(key) is None
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="backend.utils.session_secret"):
            assert_production_secret_key(key)
        assert any("placeholder" in r.getMessage() for r in caplog.records), key
        assert key not in caplog.text, "the warning must not echo the key"


def test_session_secret_between_the_floor_and_the_recommendation_boots_with_a_warning(caplog):
    import logging

    from backend.utils.session_secret import (
        MIN_SECRET_KEY_LEN,
        RECOMMENDED_SECRET_KEY_LEN,
        assert_production_secret_key,
        secret_key_advice,
    )

    mid = secrets.token_hex(MIN_SECRET_KEY_LEN // 2 + 2)[: RECOMMENDED_SECRET_KEY_LEN - 1]
    assert MIN_SECRET_KEY_LEN <= len(mid) < RECOMMENDED_SECRET_KEY_LEN
    with caplog.at_level(logging.WARNING, logger="backend.utils.session_secret"):
        assert_production_secret_key(mid)
    assert any("recommended" in r.getMessage() for r in caplog.records)
    assert mid not in caplog.text, "the warning must not echo the key"
    assert secret_key_advice(secrets.token_hex(32)) is None


def test_env_example_secret_key_is_the_value_the_policy_refuses():
    from backend.utils.session_secret import ENV_EXAMPLE_SECRET_KEY

    lines = (REPO_ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    values = {
        m.group(2).strip()
        for line in lines
        if (m := re.fullmatch(r"(SECRET_KEY|FLASK_SECRET_KEY)=(.*)", line.strip()))
    }
    assert values <= {ENV_EXAMPLE_SECRET_KEY}


@pytest.mark.parametrize("key", ["changeme", "short-key", "local-dev-secret-change-me-not-for-production"])
def test_production_boot_refuses_a_weak_session_key(app_factory, key):
    with pytest.raises(RuntimeError, match="SECRET_KEY"):
        app_factory(production=True, SECRET_KEY=key, FLASK_SECRET_KEY=None)


def test_production_boot_refuses_a_weak_legacy_flask_secret_key(app_factory):
    with pytest.raises(RuntimeError, match="SECRET_KEY"):
        app_factory(production=True, SECRET_KEY=None, FLASK_SECRET_KEY="changeme")


def test_production_boot_accepts_a_random_session_key(app_factory):
    key = secrets.token_hex(32)
    main = app_factory(production=True, SECRET_KEY=key, FLASK_SECRET_KEY=None)
    assert main.app.secret_key == key


def test_development_boot_keeps_any_session_key(app_factory):
    main = app_factory(SECRET_KEY="short", FLASK_SECRET_KEY=None)
    assert main.app.secret_key == "short"


@pytest.mark.parametrize("password", ["changeme", "ChangeMe", "CHANGE_ME", "change-me", "password", " Password "])
def test_production_boot_refuses_a_placeholder_admin_password(app_factory, password):
    with pytest.raises(RuntimeError) as exc:
        app_factory(production=True, ADMIN_PASSWORD=password)
    assert "ADMIN_PASSWORD" in str(exc.value)
    assert password.strip() not in str(exc.value).replace("ADMIN_PASSWORD", "").replace("'changeme'", "")


@pytest.mark.parametrize("password", ["short", "vault-default-password", "env-admin-password"])
def test_production_boot_does_not_apply_a_length_rule_to_admin_password(app_factory, password):
    main = app_factory(production=True, ADMIN_PASSWORD=password)
    assert main.app.secret_key


def test_development_boot_still_defaults_the_admin_password(app_factory):
    main = app_factory(ADMIN_PASSWORD=None)
    assert main.app


def test_pg_admin_seed_refuses_a_placeholder_password_in_production(clean_env):
    from backend.db import admin_users_db

    class _NoSql:
        def execute(self, *a, **kw):  # pragma: no cover - must not be reached
            raise AssertionError("the placeholder password must be refused before any statement runs")

    clean_env.setenv("FLASK_ENV", "production")
    clean_env.setenv("ADMIN_PASSWORD", "changeme")
    with pytest.raises(RuntimeError, match="placeholder ADMIN_PASSWORD"):
        admin_users_db._pg_seed_env_admin(_NoSql(), force_password=False)


# --- vault address --------------------------------------------------------------------------


def test_static_token_vault_path_has_no_built_in_public_hostname(clean_env):
    from backend.utils import kmac_vault

    clean_env.delenv("VAULT_ADDR", raising=False)
    clean_env.delenv("KMAC_VAULT_RAILWAY_ADDR", raising=False)
    clean_env.setenv("RAILWAY_PROJECT_ID", "p")
    addrs = kmac_vault._vault_addrs()
    assert addrs
    assert not [a for a in addrs if "up.railway.app" in a]
    assert not hasattr(kmac_vault, "_RAILWAY_VAULT_PUBLIC_ADDR")


def _load_push_script():
    path = REPO_ROOT / "deploy" / "railway" / "push-dealer-secrets-to-vault.py"
    spec = importlib.util.spec_from_file_location("push_dealer_secrets_to_vault", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_push_script_needs_an_explicit_https_or_private_vault_url(clean_env):
    mod = _load_push_script()
    clean_env.setenv("VAULT_TOKEN", "t")
    clean_env.delenv("VAULT_URL", raising=False)
    with pytest.raises(SystemExit, match="VAULT_URL is required"):
        mod._remote_vault_config()
    for bad in ("http://vault.example.com", "ftp://vault.example.com", "https://user:pw@vault.example.com", "vault.example.com"):
        clean_env.setenv("VAULT_URL", bad)
        with pytest.raises(SystemExit, match="VAULT_URL must be"):
            mod._remote_vault_config()
    for good in ("https://vault.example.com/", "http://vault.railway.internal:9999", "http://127.0.0.1:9999"):
        clean_env.setenv("VAULT_URL", good)
        assert mod._remote_vault_config() == (good.rstrip("/"), "t")
    assert "kmac-vault-production" not in (REPO_ROOT / "deploy/railway/push-dealer-secrets-to-vault.py").read_text(
        encoding="utf-8"
    )


# --- run.py ---------------------------------------------------------------------------------


@pytest.fixture
def run_py(app_factory, monkeypatch):
    """Run ``run.py`` as ``__main__`` against the test app and report what ``app.run`` was given."""
    main = app_factory()
    from backend.utils import local_llm

    monkeypatch.setattr(local_llm, "ensure_server_running", lambda: False)
    werkzeug_log = logging.getLogger("werkzeug")
    saved = (list(werkzeug_log.handlers), werkzeug_log.propagate)
    calls: list[dict] = []
    monkeypatch.setattr(main.app, "run", lambda **kw: calls.append(kw), raising=False)

    def _go() -> dict:
        calls.clear()
        runpy.run_path(str(REPO_ROOT / "run.py"), run_name="__main__")
        assert len(calls) == 1
        return calls[0]

    yield _go
    werkzeug_log.handlers[:] = saved[0]
    werkzeug_log.propagate = saved[1]


def test_run_py_public_binding_turns_the_debugger_off(run_py, monkeypatch, capsys):
    monkeypatch.setenv("FLASK_ENV", "development")
    monkeypatch.setenv("PUBLIC", "1")
    kw = run_py()
    assert kw["host"] == "0.0.0.0"
    assert kw["debug"] is False
    assert "debugger is off" in capsys.readouterr().err


def test_run_py_local_binding_keeps_the_debugger(run_py, monkeypatch):
    monkeypatch.setenv("FLASK_ENV", "development")
    monkeypatch.delenv("PUBLIC", raising=False)
    kw = run_py()
    assert kw["host"] == "localhost"
    assert kw["debug"] is True


# --- credentials in request URLs ------------------------------------------------------------

KEY = "SENTINELKEY123"


def test_redact_url_secrets_masks_key_like_query_parameters():
    from backend.utils.log_redact import redact_url_secrets

    text = (
        "HTTPConnectionPool(host='h', port=1): Max retries exceeded with url: "
        f"/v2/x/data/?api_key={KEY}&frequency=weekly&key={KEY}B (Caused by X) "
        f"500 Server Error for url: https://h/p?Token={KEY}C&monkey=banana&q=1)"
    )
    out = redact_url_secrets(text)
    assert KEY not in out
    assert "api_key=REDACTED&frequency=weekly&key=REDACTED " in out
    assert "Token=REDACTED&" in out
    assert "monkey=banana" in out and "q=1" in out
    assert redact_url_secrets(ValueError("plain")) == "plain"


def _http_500(url: str) -> requests.Response:
    resp = requests.Response()
    resp.status_code = 500
    resp.url = url
    resp.reason = "Server Error"
    return resp


@pytest.fixture
def eia(monkeypatch):
    from backend.cron import sync_gas_prices as sgp

    monkeypatch.setenv("EIA_API_KEY", KEY)
    monkeypatch.setattr(sgp.time, "sleep", lambda *_: None)
    return sgp


def test_eia_latest_failure_log_does_not_contain_the_key(eia, monkeypatch, caplog):
    def boom(url, params=None, timeout=None):
        raise requests.ConnectionError(f"Max retries exceeded with url: /v2/x/data/?api_key={params['api_key']}&frequency=weekly")

    monkeypatch.setattr(eia.requests, "get", boom)
    with caplog.at_level(logging.WARNING, logger="sync_gas_prices"):
        assert eia.fetch_eia_weekly_rate("petroleum/x", {"series": "S"}) is None
    assert "EIA request failed" in caplog.text
    assert KEY not in caplog.text
    assert "api_key=REDACTED" in caplog.text


def test_eia_bulk_failure_log_does_not_contain_the_key(eia, monkeypatch, caplog):
    def http_500(url, params=None, timeout=None):
        return _http_500(f"{url}?api_key={params['api_key']}&frequency=weekly")

    monkeypatch.setattr(eia.requests, "get", http_500)
    with caplog.at_level(logging.WARNING, logger="sync_gas_prices"):
        assert eia._fetch_eia_bulk_rows("petroleum/x", facets={}, data_field="value", frequency="weekly") == []
    assert "EIA bulk request failed" in caplog.text
    assert KEY not in caplog.text


def test_google_cse_failure_log_does_not_contain_the_key(monkeypatch, caplog):
    from backend.enrichment import spec_search_client as ssc

    monkeypatch.setenv("GOOGLE_CSE_API_KEY", KEY)
    monkeypatch.setenv("GOOGLE_CSE_ID", "cx-id")

    def boom(url, params=None, timeout=None, headers=None):
        raise requests.ConnectionError(f"Max retries exceeded with url: /customsearch/v1?key={params['key']}&cx=cx-id&q=a")

    monkeypatch.setattr(ssc.requests, "get", boom)
    with caplog.at_level(logging.DEBUG, logger=ssc.log.name):
        assert ssc.google_custom_search_links("a car") == []
    assert "Google CSE request failed" in caplog.text
    assert KEY not in caplog.text


# --- bind addresses and ignore files --------------------------------------------------------


def _read(rel: str) -> str:
    return (REPO_ROOT / rel).read_text(encoding="utf-8")


def test_compose_publishes_ports_on_loopback_only():
    compose = yaml.safe_load(_read("deploy/docker-compose.yml"))
    for name, service in compose["services"].items():
        for port in service.get("ports", []):
            assert str(port).startswith("127.0.0.1:"), (name, port)


def test_always_on_examples_bind_gunicorn_to_loopback():
    for rel in ("deploy/always-on/systemd/sarraficars-web.service", "deploy/always-on/launchd/com.sarraficars.web.plist"):
        binds = re.findall(r"-b\s+(\S+)", _read(rel))
        assert binds, rel
        assert all(b.startswith("127.0.0.1:") for b in binds), (rel, binds)


def test_local_scripts_bind_loopback_by_default():
    local = _read("scripts/run-web-local.sh")
    assert "FLASK_ENV=development" in local
    assert "0.0.0.0" not in local
    assert '-b "127.0.0.1:${PORT}"' in local
    start = _read("start.sh")
    assert '-b "${BIND_HOST}:${PORT}"' in start
    default_branch = start.split('if [ "${BIND_ALL:-0}" = "1" ]; then')[1]
    assert default_branch.index('BIND_HOST="0.0.0.0"') < default_branch.index('BIND_HOST="127.0.0.1"')
    assert len(re.findall(r"0\.0\.0\.0", start)) == 1  # only the BIND_ALL=1 branch


def test_no_script_pairs_development_flask_env_with_an_all_interfaces_bind():
    for path in sorted((REPO_ROOT / "scripts").glob("*.sh")) + [REPO_ROOT / "start.sh"]:
        text = path.read_text(encoding="utf-8")
        if re.search(r"FLASK_ENV=development\b", text):
            assert not re.search(r"-b\s+\S*0\.0\.0\.0", text), path.name


def test_k8s_kustomization_does_not_apply_the_placeholder_secret():
    kustomization = yaml.safe_load(_read("deploy/k8s/kustomization.yaml"))
    assert "secret.yaml" not in kustomization["resources"]
    assert "SECRET_KEY\": \"changeme\"" not in _read("deploy/k8s/secret.yaml")
    assert 'ADMIN_PASSWORD="changeme"' not in _read("deploy/k8s/secret.yaml")


def _check_ignore(ignore_file: str, names: list[str], tmp_path: Path) -> set[str]:
    """Names the given ignore file would ignore, evaluated in an empty scratch repo."""
    scratch = tmp_path / ignore_file.lstrip(".").replace("/", "_")
    scratch.mkdir()
    subprocess.run(["git", "init", "-q", str(scratch)], check=True, capture_output=True, timeout=30)
    proc = subprocess.run(
        ["git", "-c", f"core.excludesFile={REPO_ROOT / ignore_file}", "check-ignore", "--no-index", *names],
        cwd=scratch, capture_output=True, text=True, timeout=30, check=False,
    )
    assert proc.returncode in (0, 1), proc.stderr
    return set(proc.stdout.split("\n")) - {""}


SECRET_LOOKING = [
    ".env.production", ".env.local", "deploy/.env.staging", "id.pem", "keys/AuthKey_ABC.p8", "service.key",
    "prod.dump", "backup.sql.gz", "capture.har",
]


@pytest.mark.parametrize("ignore_file", [".gitignore", ".dockerignore", ".railwayignore"])
def test_credential_files_and_dumps_are_ignored(ignore_file, tmp_path):
    ignored = _check_ignore(ignore_file, SECRET_LOOKING, tmp_path)
    assert ignored == set(SECRET_LOOKING), set(SECRET_LOOKING) - ignored


def test_env_example_and_build_files_stay_tracked_and_unignored(tmp_path):
    assert _check_ignore(".gitignore", [".env.example", "VERSION", "BUILD_COMMIT"], tmp_path) == set()
    for ignore_file in (".dockerignore", ".railwayignore"):
        assert _check_ignore(ignore_file, ["VERSION", "BUILD_COMMIT", "BUILD_TAG", "requirements-web.txt"], tmp_path) == set()


def test_xcode_per_user_state_is_not_tracked_and_is_ignored(tmp_path):
    tracked = subprocess.run(
        ["git", "ls-files"], cwd=REPO_ROOT, capture_output=True, text=True, timeout=60, check=True
    ).stdout.splitlines()
    assert not [p for p in tracked if "xcuserdata" in p or p.endswith(".xcuserstate")]
    names = ["ios/App.xcodeproj/xcuserdata/dev.xcuserdatad/x.plist", "ios/App.xcodeproj/project.xcworkspace/UserInterfaceState.xcuserstate"]
    assert _check_ignore(".gitignore", names, tmp_path) == set(names)


# --- demo account script --------------------------------------------------------------------


def _load_demo_script():
    path = REPO_ROOT / "scripts" / "create_demo_free_user.py"
    spec = importlib.util.spec_from_file_location("create_demo_free_user", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_demo_account_script_has_no_fixed_password_and_refuses_production(clean_env, capsys):
    assert "Demo-Free-Test" not in _read("scripts/create_demo_free_user.py")
    mod = _load_demo_script()
    clean_env.delenv("DEMO_FREE_PASSWORD", raising=False)
    first, second = mod._demo_password(), mod._demo_password()
    assert first != second and len(first) >= 20
    clean_env.setenv("DEMO_FREE_PASSWORD", " chosen-by-the-developer ")
    assert mod._demo_password() == "chosen-by-the-developer"
    clean_env.setenv("FLASK_ENV", "production")
    assert mod.main() == 1
    assert "refusing to run" in capsys.readouterr().err


# --- release workflow and dependabot --------------------------------------------------------

RELEASE_YML = REPO_ROOT / ".github" / "workflows" / "release.yml"


def _release_steps() -> dict[str, list[dict]]:
    wf = yaml.safe_load(RELEASE_YML.read_text(encoding="utf-8"))
    return {name: job["steps"] for name, job in wf["jobs"].items()}


def _validator_script(job: str, marker: str, env_name: str) -> str:
    """The part of a step's script that validates ``env_name``: everything before the first install."""
    for step in _release_steps()[job]:
        run = step.get("run", "")
        if marker in run and env_name in (step.get("env") or {}):
            return run.split("npm install")[0] if "npm install" in run else run
    raise AssertionError(f"{job}: no step validating {env_name}")


def _bash_exit(script: str, **env: str) -> int:
    return subprocess.run(
        ["bash", "-c", "set -euo pipefail\n" + script], env={"PATH": "/usr/bin:/bin", **env},
        capture_output=True, text=True, timeout=30, check=False,
    ).returncode


@pytest.mark.parametrize(
    ("job", "marker", "var", "good", "bad"),
    [
        ("gate", "dev|main|hotfix", "REF", ["dev", "main", "hotfix/1.2.3"],
         ["", "feature/x", "hotfix/1.2", "other-branch\ndev", "dev\nfoo", "foo\ndev", "dev\n"]),
        ("migrate", "migration number", "TARGET", ["7", "0042", "1234"],
         ["", "a7", "12345", "7\nfoo", "7\n", "\n7"]),
        ("scan", "comma-separated dealer ids", "SCAN_DEALERS", ["abc", "a_b.c-1,d2"],
         ["", "a,,b", ",a", "a b", "ok\n$(id)", "ok\n", "a;b"]),
    ],
)
def test_dispatch_input_validators_match_the_whole_value(job, marker, var, good, bad):
    script = _validator_script(job, marker, var)
    assert "grep -E" not in script, "a line-by-line grep would pass a multi-line value"
    for value in good:
        assert _bash_exit(script, **{var: value}) == 0, repr(value)
    for value in bad:
        assert _bash_exit(script, **{var: value}) != 0, repr(value)


def test_release_workflow_installs_exact_wheel_versions_only():
    raw = RELEASE_YML.read_text(encoding="utf-8")
    installs = [line.strip() for line in raw.splitlines() if line.strip().startswith("pip install")]
    assert len(installs) == 2
    for line in installs:
        assert "--only-binary :all:" in line, line
        assert ">=" not in line and "<" not in line and "~=" not in line, line
        specs = re.findall(r'"([^"]+)"', line)
        assert specs and all("==" in s for s in specs), line
    assert "psycopg[binary]>=" not in raw


def test_dependabot_has_a_cooldown_on_every_block_and_watches_docker_bases():
    cfg = yaml.safe_load((REPO_ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8"))
    ecos = {u["package-ecosystem"]: u for u in cfg["updates"]}
    assert {"pip", "npm", "github-actions", "docker"} <= set(ecos)
    for update in cfg["updates"]:
        assert update["cooldown"]["default-days"] >= 7, update["package-ecosystem"]
        assert update["target-branch"] == "dev", update["package-ecosystem"]
    assert ecos["docker"]["directory"] == "/"
    assert list(REPO_ROOT.glob("Dockerfile*"))
