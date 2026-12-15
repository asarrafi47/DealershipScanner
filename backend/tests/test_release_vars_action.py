"""The ``vars`` action of the release workflow and its allow-list guard (``deploy/railway/vars_guard.py``).

Offline tier. The action sets a small list of NON-SECRET Railway variables from a cloud session; in a public
repository the log shows what was set, so the guard must refuse every secret name, every unlisted name, a
value that does not match its pattern and a name sent to the wrong service. The workflow pins live next to
``test_release_workflow.py``.
"""

from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
GUARD_PATH = REPO_ROOT / "deploy" / "railway" / "vars_guard.py"
RELEASE_YML = REPO_ROOT / ".github" / "workflows" / "release.yml"

_spec = importlib.util.spec_from_file_location("vars_guard", GUARD_PATH)
guard = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(guard)


def _refused(settings, service="web"):
    with pytest.raises(guard.Refused) as exc:
        guard.parse(settings, service)
    return str(exc.value)


# ---------------------------------------------------------------- the allow-list


def test_a_day_one_phone_profile_passes_as_one_plan():
    settings = (
        "SMS_DAILY_SEND_HARD_MAX=800 SMS_DAILY_SPEND_HARD_MAX_CENTS=5000 SMS_DAILY_SEND_CAP=300 "
        "SMS_DAILY_SPEND_CAP_CENTS=2000 SMS_NEW_NUMBER_SHARE_PCT=65 SMS_RESEND_SHARE_PCT=10 "
        "SMS_DEALER_SIGNUP_SHARE_PCT=5 SMS_NEW_POOL_PREFIX_PER_DAY=60 SMS_PREFIX_PER_DAY=120 "
        "SMS_IP_PER_HOUR=10 SMS_IP_PER_DAY=25 SMS_REFUSED_LOOKUP_CENTS=300 SMS_PREPAID_CENTS=5000 "
        "SMS_TOPUP_AT=2026-12-15T09:00:00-05:00 SUPPORT_CONTACT=https://sarraficars.com/contact "
        "LEGAL_PAGES_APPROVED_VERSION=1 AUTH_PHONE_LOGIN_ENABLED=1 SMS_ALLOWED_COUNTRIES=US,PR"
    )
    plan = guard.parse(settings, "web")
    assert len(plan) == 18 and all(op == "set" for op, _, _ in plan)
    assert ("set", "AUTH_PHONE_LOGIN_ENABLED", "1") in plan


def test_every_name_of_the_documented_open_profile_is_allowed_with_its_value():
    from backend.scripts import phone_signup_preflight as pf

    for name, value in pf.OPEN_PROFILE:
        if name in ("SMS_PREPAID_CENTS", "SMS_TOPUP_AT"):
            continue
        assert guard.parse(f"{name}={value}", "web") == [("set", name, str(value))], name


@pytest.mark.parametrize(
    "name",
    [
        "PHONE_HASH_PEPPER", "TURNSTILE_SECRET_KEY", "TWILIO_API_KEY_SECRET", "TWILIO_AUTH_TOKEN", "SECRET_KEY",
        "ADMIN_PASSWORD", "DATABASE_URL", "RAILWAY_API_TOKEN", "CF_ORIGIN_SECRET", "AUTH_PHONE_ALLOWED_NUMBERS",
        "TRUST_PROXY_HEADERS", "FLASK_ENV", "AUTH_PHONE_PROVIDER", "AUTH_PHONE_ALLOW_FAKE_PROVIDER",
        "TWILIO_VERIFY_SERVICE_SID", "SCAN_FLEET", "LD_PRELOAD", "PATH",
    ],
)
def test_secrets_and_unlisted_names_are_refused(name):
    assert "allow-list" in _refused(f"{name}=1")


def test_no_allowed_name_looks_like_a_secret():
    for name in guard.ALLOWED:
        assert not re.search(r"PEPPER|SECRET|TOKEN|PASSWORD|DATABASE|_KEY|PRIVATE|CREDENTIAL", name), name


@pytest.mark.parametrize(
    "settings",
    [
        "SMS_DAILY_SEND_CAP=-1", "SMS_DAILY_SEND_CAP=abc", "SMS_DAILY_SEND_CAP=", "SMS_DAILY_SEND_CAP=5000",
        "SMS_DAILY_SPEND_CAP_CENTS=999999", "SMS_NEW_NUMBER_SHARE_PCT=101", "AUTH_PHONE_LOGIN_ENABLED=true",
        "AUTH_PHONE_LOGIN_ENABLED=2", "LEGAL_PAGES_APPROVED_VERSION=1.0", "SMS_TOPUP_AT=2026-12-15",
        "SMS_TOPUP_AT=2026-12-15T09:00:00", "SMS_ALLOWED_COUNTRIES=usa", "SMS_ALLOWED_COUNTRIES=US;PR",
        "SUPPORT_CONTACT=help", "SUPPORT_CONTACT=http://example.com/help", "SUPPORT_CONTACT=javascript:alert(1)",
        "SUPPORT_CONTACT=a@b", "SMS_PREPAID_CENTS=2000000",
    ],
)
def test_a_value_that_does_not_match_its_setting_is_refused(settings):
    assert "does not match" in _refused(settings)


@pytest.mark.parametrize(
    "settings",
    [
        "SMS_IP_PER_DAY=25;id", "SMS_IP_PER_DAY=$(id)", "SMS_IP_PER_DAY=25`id`", "SMS_IP_PER_DAY=25&&id",
        "SMS_IP_PER_DAY=25\nAUTH_PHONE_LOGIN_ENABLED=0", "SMS_IP_PER_DAY=25 \nSECRET_KEY=x", "SUPPORT_CONTACT=a@b.co\"x",
        "SUPPORT_CONTACT=https://x.co/a b", "SUPPORT_CONTACT='x'@b.co",
    ],
)
def test_shell_and_line_tricks_never_reach_the_plan(settings):
    with pytest.raises(guard.Refused):
        guard.parse(settings, "web")


def test_shape_of_the_input_line():
    assert "empty" in _refused("")
    assert "double space" in _refused("SMS_IP_PER_DAY=25  SMS_IP_PER_HOUR=3")
    assert "single spaces" in _refused(" SMS_IP_PER_DAY=25")
    assert "single spaces" in _refused("SMS_IP_PER_DAY=25 ")
    assert "twice" in _refused("SMS_IP_PER_DAY=25 SMS_IP_PER_DAY=26")
    assert "NAME=value" in _refused("sms_ip_per_day=25")
    assert "NAME=value" in _refused("SMS_IP_PER_DAY")
    assert "at most" in _refused(" ".join(f"SMS_IP_PER_DAY={i}" for i in range(41)))


def test_a_name_must_go_to_its_own_service():
    assert "belongs to the web service" in _refused("SMS_IP_PER_DAY=25", "scanner-nightly")
    assert "belongs to the scanner-nightly service" in _refused("SCAN_DEALERS=", "web")
    assert "service must be one of" in _refused("SMS_IP_PER_DAY=25", "Postgres")
    assert "service must be one of" in _refused("SMS_IP_PER_DAY=25", "")


def test_scan_dealers_can_only_be_cleared_never_set():
    assert guard.parse("SCAN_DEALERS=", "scanner-nightly") == [("delete", "SCAN_DEALERS", "")]
    assert "scan action" in _refused("SCAN_DEALERS=a-com,b-com", "scanner-nightly")


def test_the_plan_text_has_no_value_for_a_delete_and_one_line_per_change():
    plan = guard.parse("SMS_IP_PER_DAY=25", "web") + guard.parse("SCAN_DEALERS=", "scanner-nightly")
    lines = guard.render(plan).splitlines()
    assert lines == ["set\tSMS_IP_PER_DAY\t25", "delete\tSCAN_DEALERS"]


# ---------------------------------------------------------------- the entry point


def test_main_writes_the_plan_and_prints_names_and_plain_values(tmp_path, monkeypatch, capsys):
    out = tmp_path / "plan"
    monkeypatch.setenv("SETTINGS", "SMS_IP_PER_DAY=25 AUTH_PHONE_LOGIN_ENABLED=1")
    monkeypatch.setenv("SERVICE", "web")
    monkeypatch.setenv("VARS_OUT", str(out))
    assert guard.main([]) == guard.EXIT_OK
    assert out.read_text(encoding="utf-8") == "set\tSMS_IP_PER_DAY\t25\nset\tAUTH_PHONE_LOGIN_ENABLED\t1\n"
    text = capsys.readouterr().out
    assert "SMS_IP_PER_DAY=25" in text and "service: web" in text


def test_main_refuses_without_writing_anything(tmp_path, monkeypatch, capsys):
    out = tmp_path / "plan"
    monkeypatch.setenv("SETTINGS", "SMS_IP_PER_DAY=25 PHONE_HASH_PEPPER=x")
    monkeypatch.setenv("SERVICE", "web")
    monkeypatch.setenv("VARS_OUT", str(out))
    assert guard.main([]) == guard.EXIT_REFUSED
    assert not out.exists()
    assert "refused:" in capsys.readouterr().out


def test_main_usage_errors(tmp_path, monkeypatch):
    monkeypatch.setenv("SETTINGS", "SMS_IP_PER_DAY=25")
    monkeypatch.setenv("SERVICE", "web")
    monkeypatch.delenv("VARS_OUT", raising=False)
    assert guard.main([]) == guard.EXIT_USAGE
    monkeypatch.setenv("VARS_OUT", str(tmp_path / "p"))
    assert guard.main(["--nope"]) == guard.EXIT_USAGE
    assert guard.main(["--verify"]) == guard.EXIT_USAGE


# ---------------------------------------------------------------- read-back


PLAN = [("set", "SMS_IP_PER_DAY", "25"), ("delete", "SCAN_DEALERS", "")]


def test_read_back_accepts_every_listing_shape_and_checks_each_change():
    shapes = [
        {"SMS_IP_PER_DAY": "25", "OTHER": "x"},
        [{"name": "SMS_IP_PER_DAY", "value": "25"}, {"name": "OTHER", "value": "x"}],
        [{"key": "SMS_IP_PER_DAY", "value": "25"}],
        {"variables": {"SMS_IP_PER_DAY": "25"}},
        {"variables": [{"name": "SMS_IP_PER_DAY", "value": "25"}]},
    ]
    for shape in shapes:
        code, lines = guard.verify(PLAN, json.dumps(shape))
        assert code == guard.EXIT_OK and "read-back ok" in lines[0], shape


def test_read_back_fails_on_a_missing_changed_or_uncleared_variable_and_names_no_value():
    code, lines = guard.verify(PLAN, json.dumps({"SMS_IP_PER_DAY": "26", "SCAN_DEALERS": "a-com,b-com"}))
    assert code == guard.EXIT_REFUSED
    text = "\n".join(lines)
    assert "SMS_IP_PER_DAY" in text and "SCAN_DEALERS" in text
    assert "26" not in text and "a-com" not in text
    code, _ = guard.verify(PLAN, json.dumps({}))
    assert code == guard.EXIT_REFUSED


def test_read_back_of_an_unknown_shape_or_garbage_is_skipped_not_failed():
    for raw in ("not json", json.dumps(7), json.dumps([1, 2]), json.dumps([{"nope": 1}])):
        code, lines = guard.verify(PLAN, raw)
        assert code == guard.EXIT_OK and "skipped" in lines[0], raw


# ---------------------------------------------------------------- the workflow


@pytest.fixture(scope="module")
def raw() -> str:
    return RELEASE_YML.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def wf(raw) -> dict:
    return yaml.safe_load(raw)


@pytest.fixture(scope="module")
def job(wf) -> dict:
    return wf["jobs"]["vars"]


def _on(wf) -> dict:
    # PyYAML reads the key `on` as the boolean True.
    return wf.get("on") or wf[True]


def test_the_action_is_offered_and_defaults_to_a_dry_run(wf):
    inputs = _on(wf)["workflow_dispatch"]["inputs"]
    assert "vars" in inputs["action"]["options"]
    assert inputs["apply"]["default"] == "dry-run" and inputs["apply"]["options"] == ["dry-run", "apply"]
    assert inputs["service"]["options"] == ["web", "scanner-nightly"]
    assert inputs["settings"]["default"] == ""


def test_the_job_is_gated_in_production_and_runs_only_for_its_action(job):
    assert job["needs"] == ["gate"] and job["environment"] == "production"
    assert job["if"] == "${{ inputs.action == 'vars' }}"
    assert job["timeout-minutes"] <= 15


def test_the_guard_step_holds_no_secret_and_inputs_reach_it_through_env_only(job):
    steps = [s for s in job["steps"] if "vars_guard.py" in s.get("run", "") and "--verify" not in s.get("run", "")]
    assert len(steps) == 1
    step = steps[0]
    assert "secrets." not in yaml.safe_dump(step)
    assert step["env"]["SETTINGS"] == "${{ inputs.settings }}" and step["env"]["SERVICE"] == "${{ inputs.service }}"
    assert "python3 -I deploy/railway/vars_guard.py" in step["run"]
    for s in job["steps"]:
        assert "${{ inputs." not in s.get("run", ""), s.get("name")


def test_only_the_apply_and_read_back_steps_see_the_token_and_both_wait_for_apply(job):
    with_token = [s for s in job["steps"] if "RAILWAY_TOKEN" in yaml.safe_dump(s)]
    assert [s.get("name") for s in with_token] == ["Set the variables without redeploying (apply only)", "Read back, names only"]
    for s in with_token:
        assert s["if"] == "${{ inputs.apply == 'apply' }}"
        assert s["env"]["RAILWAY_TOKEN"] == "${{ secrets.RAILWAY_TOKEN }}"
        assert "railway " in s["run"] and "set -x" not in s["run"]


def test_the_apply_step_hides_railway_output_and_never_redeploys(job):
    step = next(s for s in job["steps"] if s.get("name", "").startswith("Set the variables"))
    run = step["run"]
    assert "--skip-deploys" in run and "railway up" not in run and "railway redeploy" not in run
    for line in run.splitlines():
        if re.search(r"\brailway (variables|variable delete)\b", line):
            assert ">/dev/null" in line, line


def test_the_guard_that_runs_is_the_released_one(job):
    install = next(s for s in job["steps"] if "npm install" in s.get("run", ""))
    run = install["run"]
    assert "secrets." not in yaml.safe_dump(install)
    assert 'git rev-parse "v$V^{commit}"' in run and "git rev-parse origin/main" in run
    assert run.index("git rev-parse origin/main") < run.index('git checkout --detach "v$V"')
    assert "sha256sum -c" in run and run.index("sha256sum -c") < run.index("tar -xzf")


def test_the_scan_action_still_starts_scans_and_the_vars_action_cannot(wf, job):
    runs = "\n".join(s.get("run", "") for s in job["steps"])
    assert "SCAN_FLEET" not in runs and "deploy_scanner_nightly" not in runs
    assert "SCAN_DEALERS" in yaml.safe_dump(wf["jobs"]["scan"])
