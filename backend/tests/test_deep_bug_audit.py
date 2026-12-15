"""The deep bug audit workflow and its ratchet stay what docs/DEEP_BUG_AUDIT.md says they are.

.github/workflows/deep-bug-audit.yml is a scheduled, read-only audit with no secrets. This module pins the
parts that keep it that way (triggers, permissions, SHA-pinned actions, timeouts, exact tool pins, no
security rule families) and unit-tests the ratchet comparison in scripts/audit/deep_bug_audit.py.
PyYAML parses the bare key ``on`` as the boolean ``True`` (YAML 1.1), hence ``d.get("on", d.get(True))``.
"""

from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "deep-bug-audit.yml"
CI_YML = REPO_ROOT / ".github" / "workflows" / "ci.yml"
SCRIPT = REPO_ROOT / "scripts" / "audit" / "deep_bug_audit.py"
BASELINE = REPO_ROOT / "scripts" / "audit" / "baseline.json"
ESLINT_DIR = REPO_ROOT / "scripts" / "audit" / "eslint"
DOC = REPO_ROOT / "docs" / "DEEP_BUG_AUDIT.md"

JOBS = {"static": 15, "tests-shuffled": 45}


@pytest.fixture(scope="module")
def wf() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def audit():
    spec = importlib.util.spec_from_file_location("deep_bug_audit", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _steps(job: dict) -> list[dict]:
    return job.get("steps") or []


def test_triggers_are_schedule_dispatch_and_pr_on_the_audit_paths(wf):
    on = wf.get("on", wf.get(True))
    assert set(on) == {"schedule", "workflow_dispatch", "pull_request"}, on
    assert on["pull_request"]["branches"] == ["dev", "main"]
    assert on["pull_request"]["paths"], "a pull_request trigger without paths would run on every PR"
    assert all(p.startswith((".github/workflows/deep-bug-audit", "scripts/audit/", "docs/DEEP_BUG_AUDIT")) for p in on["pull_request"]["paths"])
    assert len(on["schedule"]) == 1


def test_read_only_and_no_secrets(wf):
    assert wf["permissions"] == {"contents": "read"}
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "secrets." not in text and "${{ secrets" not in text
    assert "pull_request_target" not in text
    # what the steps execute, not the comments that explain them
    executed = json.dumps([s for job in wf["jobs"].values() for s in _steps(job)]).lower()
    assert "railway" not in executed and "deploy" not in executed
    for job in wf["jobs"].values():
        assert "permissions" not in job and "environment" not in job


def test_jobs_and_timeouts(wf):
    assert {k: v["timeout-minutes"] for k, v in wf["jobs"].items()} == JOBS
    for job in wf["jobs"].values():
        assert "if" not in job, "a skipped job reports success and would mask a red run"


def test_every_action_is_pinned_by_full_sha(wf):
    uses = [s["uses"] for job in wf["jobs"].values() for s in _steps(job) if "uses" in s]
    assert uses
    for u in uses:
        assert re.fullmatch(r"[\w.-]+/[\w.-]+@[0-9a-f]{40}", u), u
    for job in wf["jobs"].values():
        for s in _steps(job):
            if str(s.get("uses", "")).startswith("actions/checkout@"):
                assert s["with"]["persist-credentials"] is False


def test_tool_pins_are_exact_and_ruff_matches_ci(wf):
    runs = "\n".join(s["run"] for job in wf["jobs"].values() for s in _steps(job) if "run" in s)
    ci_ruff = re.search(r"pip install ruff==([\d.]+)", CI_YML.read_text(encoding="utf-8")).group(1)
    assert f"ruff=={ci_ruff}" in runs
    for pin in ("shellcheck-py", "actionlint-py", "pytest-random-order"):
        assert re.search(rf"{pin}==\d+(\.\d+)+", runs), pin


def test_shuffled_run_replays_by_seed_and_blocks_the_network(wf):
    step = next(s for s in _steps(wf["jobs"]["tests-shuffled"]) if "random-order-seed" in s.get("run", ""))
    assert step["env"]["TESTS_BLOCK_NETWORK"] == "1"
    assert "--random-order-bucket=global" in step["run"]
    assert '-m "not integration and not slow and not pg"' in step["run"]


def test_eslint_is_locked_with_exact_versions():
    pkg = json.loads((ESLINT_DIR / "package.json").read_text(encoding="utf-8"))
    for name, version in pkg["devDependencies"].items():
        assert re.fullmatch(r"\d+\.\d+\.\d+", version), (name, version)
    assert (ESLINT_DIR / "package-lock.json").is_file()
    assert (ESLINT_DIR / "eslint.config.mjs").is_file()


def test_no_security_rule_families_are_selected(audit):
    selected = audit.RUFF_SELECT.split(",")
    assert not [r for r in selected if r.startswith("S")], selected
    wf_runs = json.dumps(yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]).lower()
    assert "bandit" not in wf_runs and "semgrep" not in wf_runs


def test_baseline_is_well_formed(audit):
    data = json.loads(BASELINE.read_text(encoding="utf-8"))
    assert set(data) <= set(audit.TOOLS)
    for tool, counts in data.items():
        assert all(isinstance(n, int) and n > 0 for n in counts.values()), tool
    assert BASELINE.read_text(encoding="utf-8").endswith("}\n")


def test_doc_exists_and_names_the_workflow():
    text = DOC.read_text(encoding="utf-8")
    assert "deep-bug-audit.yml" in text and "baseline.json" in text


@pytest.mark.parametrize(
    "current,baseline,regressions,improvements",
    [
        ({"B": 3}, {"B": 3}, [], []),
        ({"B": 4}, {"B": 3}, [("B", 3, 4)], []),
        ({"B": 2}, {"B": 3}, [], [("B", 3, 2)]),
        ({"NEW": 1}, {}, [("NEW", 0, 1)], []),
        ({}, {"GONE": 2}, [], [("GONE", 2, 0)]),
        ({"A": 1, "B": 5}, {"A": 2, "B": 4}, [("B", 4, 5)], [("A", 2, 1)]),
    ],
)
def test_compare(audit, current, baseline, regressions, improvements):
    assert audit.compare(current, baseline) == (regressions, improvements)
