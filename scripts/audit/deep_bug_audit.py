#!/usr/bin/env python3
"""Deep bug audit: broad static checks held to a per-rule ratchet.

The CI lint gate is deliberately narrow (ruff F and E9). This script runs the wider families that
find real defects (ruff bugbear, pylint-style errors and warnings, shellcheck, ESLint's recommended
set, byte-compiling every Python file with warnings as errors) and compares the number of findings
per rule with ``scripts/audit/baseline.json``:

* a rule whose count is above its baseline, or a rule that is not in the baseline at all, FAILS;
* a rule below its baseline passes and says so: lower the baseline with ``update`` so the gain is kept;
* nothing here ever fails on debt that was already counted, so a first run on a clean tree is green.

    python scripts/audit/deep_bug_audit.py check            # every tool
    python scripts/audit/deep_bug_audit.py check ruff       # one tool
    python scripts/audit/deep_bug_audit.py update ruff      # accept the current counts as the baseline

Tools: ``ruff`` (``pip install ruff==<pin in .github/workflows/deep-bug-audit.yml>``), ``shellcheck``
(``pip install shellcheck-py``), ``eslint`` (``cd scripts/audit/eslint && npm ci --ignore-scripts``),
``compile`` (stdlib). The versions CI uses are pinned in the workflow, because a new rule or a new
release of a tool changes the counts without any code change.

The full findings per tool are written to ``reports/deep-bug-audit/<tool>.json`` (uploaded as a CI
artifact), and a Markdown table goes to ``$GITHUB_STEP_SUMMARY`` when GitHub sets it. The repository is
public: only rule ids, counts and file locations of ordinary defects are produced here, no security
rule families (ruff ``S``, bandit) are selected on purpose.

Stdlib only; runs on any Python 3.9 or newer.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import warnings
from pathlib import Path
from typing import Callable, Dict, List, Tuple

ROOT = Path(__file__).resolve().parents[2]
BASELINE_PATH = ROOT / "scripts" / "audit" / "baseline.json"
REPORT_DIR = ROOT / "reports" / "deep-bug-audit"
ESLINT_DIR = ROOT / "scripts" / "audit" / "eslint"

# Trees that are data, notes or generated, not code that runs.
EXCLUDE_DIRS = ("docs", "DICTIONARY", "workspace", ".agents", ".cursor", ".claude", ".idea", "node_modules")

# ruff: bug-finding families only. Style-only rules are left out so a count means something.
RUFF_SELECT = "F,E4,E7,E9,B,PLE,PLW,RUF,ASYNC,PGH,T10"
RUFF_IGNORE = (
    "RUF001,RUF002,RUF003"  # ambiguous unicode in text: dealer-facing strings use real typography
    ",RUF100"  # unused noqa: housekeeping
    ",RUF005,RUF046,RUF059"  # style
    ",PLW0603,PLW2901"  # global statement / loop variable overwrite: style
    ",B905,B007,PGH003"  # zip strict, unused loop variable, blanket type: ignore
)

Counts = Dict[str, int]


def compare(current: Counts, baseline: Counts) -> Tuple[List[Tuple[str, int, int]], List[Tuple[str, int, int]]]:
    """(regressions, improvements) as (rule, baseline, now). A rule absent from the baseline is 0."""
    regressions = []
    improvements = []
    for rule in sorted(set(current) | set(baseline)):
        now = current.get(rule, 0)
        was = baseline.get(rule, 0)
        if now > was:
            regressions.append((rule, was, now))
        elif now < was:
            improvements.append((rule, was, now))
    return regressions, improvements


def _run(cmd: List[str], **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, **kw)  # noqa: PLW1510 - rc read by callers


def _tracked(*patterns: str) -> List[str]:
    out = _run(["git", "ls-files", *patterns]).stdout.splitlines()
    return [f for f in out if f.split("/", 1)[0] not in EXCLUDE_DIRS]


def run_ruff() -> Tuple[Counts, list]:
    exe = shutil.which("ruff")
    if not exe:
        raise RuntimeError("ruff is not installed (pip install ruff==<pin from the workflow>)")
    cmd = [exe, "check", "--isolated", "--target-version", "py312", "--line-length", "120",
           "--select", RUFF_SELECT, "--ignore", RUFF_IGNORE, "--output-format", "json", "--exit-zero", "."]
    for d in EXCLUDE_DIRS:
        cmd[2:2] = ["--extend-exclude", d]
    proc = _run(cmd)
    if proc.returncode not in (0, 1):
        raise RuntimeError(f"ruff failed ({proc.returncode}): {proc.stderr.strip()[:500]}")
    items = json.loads(proc.stdout or "[]")
    counts: Counts = {}
    findings = []
    for it in items:
        code = it.get("code") or "syntax-error"
        counts[code] = counts.get(code, 0) + 1
        findings.append({"rule": code, "file": os.path.relpath(it["filename"], ROOT),
                         "line": it["location"]["row"], "message": it["message"]})
    return counts, findings


def run_shellcheck() -> Tuple[Counts, list]:
    exe = shutil.which("shellcheck")
    if not exe:
        raise RuntimeError("shellcheck is not installed (pip install shellcheck-py==<pin from the workflow>)")
    files = _tracked("*.sh")
    if not files:
        return {}, []
    proc = _run([exe, "--severity=warning", "--format=json1", *files])
    if proc.returncode not in (0, 1):
        raise RuntimeError(f"shellcheck failed ({proc.returncode}): {proc.stderr.strip()[:500]}")
    comments = json.loads(proc.stdout or "{}").get("comments", [])
    counts: Counts = {}
    findings = []
    for c in comments:
        rule = f"SC{c['code']}"
        counts[rule] = counts.get(rule, 0) + 1
        findings.append({"rule": rule, "file": c["file"], "line": c["line"], "message": c["message"]})
    return counts, findings


def run_eslint() -> Tuple[Counts, list]:
    exe = ESLINT_DIR / "node_modules" / ".bin" / "eslint"
    if not exe.exists():
        raise RuntimeError("eslint is not installed (cd scripts/audit/eslint && npm ci --ignore-scripts)")
    proc = _run([str(exe), "--config", str(ESLINT_DIR / "eslint.config.mjs"), "--no-warn-ignored",
                 "--format", "json", "frontend/static"])
    if proc.returncode not in (0, 1):
        raise RuntimeError(f"eslint failed ({proc.returncode}): {proc.stderr.strip()[:500]}")
    counts: Counts = {}
    findings = []
    for f in json.loads(proc.stdout or "[]"):
        for m in f.get("messages", []):
            rule = m.get("ruleId") or "parse-error"
            counts[rule] = counts.get(rule, 0) + 1
            findings.append({"rule": rule, "file": os.path.relpath(f["filePath"], ROOT),
                             "line": m.get("line", 0), "message": m.get("message", "")})
    return counts, findings


def run_compile() -> Tuple[Counts, list]:
    """Byte-compile every tracked Python file with warnings as errors (invalid escapes and the like)."""
    counts: Counts = {}
    findings = []
    for rel in _tracked("*.py"):
        try:
            src = (ROOT / rel).read_bytes()
            with warnings.catch_warnings():
                warnings.simplefilter("error")
                compile(src, rel, "exec")
        except Exception as exc:  # noqa: BLE001 - every kind of failure is a finding
            rule = type(exc).__name__
            counts[rule] = counts.get(rule, 0) + 1
            findings.append({"rule": rule, "file": rel, "line": getattr(exc, "lineno", 0) or 0,
                             "message": str(exc)[:200]})
    return counts, findings


TOOLS: Dict[str, Callable[[], Tuple[Counts, list]]] = {
    "ruff": run_ruff,
    "shellcheck": run_shellcheck,
    "eslint": run_eslint,
    "compile": run_compile,
}


def load_baseline() -> Dict[str, Counts]:
    if not BASELINE_PATH.exists():
        return {}
    return json.loads(BASELINE_PATH.read_text(encoding="utf-8"))


def save_baseline(data: Dict[str, Counts]) -> None:
    ordered = {tool: dict(sorted(data[tool].items())) for tool in sorted(data)}
    BASELINE_PATH.write_text(json.dumps(ordered, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _summary(lines: List[str]) -> None:
    text = "\n".join(lines) + "\n"
    sys.stdout.write(text)
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(text)


def cmd_check(tools: List[str]) -> int:
    baseline = load_baseline()
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    failed = False
    for tool in tools:
        try:
            counts, findings = TOOLS[tool]()
        except RuntimeError as exc:
            _summary([f"### {tool}", "", f"**tool error:** {exc}", ""])
            failed = True
            continue
        (REPORT_DIR / f"{tool}.json").write_text(
            json.dumps({"tool": tool, "counts": counts, "findings": findings}, indent=1) + "\n", encoding="utf-8")
        regressions, improvements = compare(counts, baseline.get(tool, {}))
        total = sum(counts.values())
        lines = [f"### {tool}: {total} findings across {len(counts)} rules, "
                 + ("**REGRESSION**" if regressions else "no regression"), ""]
        if regressions:
            lines += ["| rule | baseline | now |", "|---|---|---|"]
            lines += [f"| {r} | {was} | {now} |" for r, was, now in regressions]
            lines.append("")
            new_rules = {r for r, _, _ in regressions}
            shown = [f for f in findings if f["rule"] in new_rules][:50]
            lines += [f"- `{f['file']}:{f['line']}` {f['rule']}: {f['message']}" for f in shown]
            lines.append("")
            failed = True
        if improvements:
            lines += ["Below baseline (run `update` to keep the gain): "
                      + ", ".join(f"{r} {was}->{now}" for r, was, now in improvements), ""]
        _summary(lines)
    return 1 if failed else 0


def cmd_update(tools: List[str]) -> int:
    baseline = load_baseline()
    for tool in tools:
        counts, _ = TOOLS[tool]()
        baseline[tool] = counts
        print(f"{tool}: baseline set to {sum(counts.values())} findings in {len(counts)} rules")
    save_baseline(baseline)
    return 0


def main(argv: List[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("action", choices=("check", "update"))
    ap.add_argument("tools", nargs="*", help="subset of: " + ", ".join(sorted(TOOLS)) + " (default: all)")
    args = ap.parse_args(argv)
    unknown = [t for t in args.tools if t not in TOOLS]
    if unknown:
        ap.error(f"unknown tool(s) {unknown}; choose from {sorted(TOOLS)}")
    tools = args.tools or sorted(TOOLS)
    return cmd_check(tools) if args.action == "check" else cmd_update(tools)


if __name__ == "__main__":
    sys.exit(main())
