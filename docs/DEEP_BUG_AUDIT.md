# Deep bug audit

A wider net than the CI lint gate. `.github/workflows/deep-bug-audit.yml` runs weekly (Monday 05:23 UTC),
on demand (Actions tab, "Run workflow"), and on a pull request that touches the audit itself
(`scripts/audit/**`, the workflow file, this page). It takes no secret, never deploys and never touches
Railway or a dealer site. The CI gate (`ruff check .`, rules F and E9 only) stays the required check.

The repository is public, so the audit selects **no security rule families** (no ruff `S`, no bandit):
what it prints is ordinary defects only. Security review has its own track (`docs/SECURITY_MASTER_TODO.md`).

## What runs

| Job | What | Fails when |
|-----|------|------------|
| `static` | `scripts/audit/deep_bug_audit.py check`: ruff bug families (F, E4, E7, E9, bugbear B, pylint-style PLE and PLW, RUF, ASYNC, T10), shellcheck at warning level on every tracked `*.sh`, ESLint's recommended rules over `frontend/static`, and a byte-compile of every tracked `*.py` with warnings as errors. Then `actionlint -shellcheck=` on the workflow files (its own pass over `run:` scripts is off). | any rule's count is above `scripts/audit/baseline.json`, a rule is new, or actionlint reports anything |
| `tests-shuffled` | the offline test tier (`-m "not integration and not slow and not pg"`) in a random order (`pytest-random-order`, global bucket), `pip check`, and an import sweep of the scanner and discovery images (`scripts/scanner_import_sweep.py`) | a test only passes in file order, a requirement conflicts, or a module fails to import |

The template wiring checks (`backend/tests/test_template_wiring.py`: every template compiles in the app's
own Jinja environment, every literal `url_for` names a registered endpoint, every literal static file
exists) run in the normal CI test tier, so they gate every push.

## The ratchet

`scripts/audit/baseline.json` holds, per tool, how many findings each rule has today. The run fails only
when a rule goes **above** its baseline (or a rule that is not listed shows up), so existing debt never
turns the run red and new debt always does. When a count goes down the run says so; keep the gain:

```bash
python scripts/audit/deep_bug_audit.py update ruff       # or shellcheck, eslint, compile
git add scripts/audit/baseline.json
```

Never raise a baseline to make a new finding pass: fix the finding, or write down why in the commit.
Tool versions are pinned in the workflow (ruff, shellcheck-py, actionlint-py, `scripts/audit/eslint/package-lock.json`)
because a new release adds rules and changes counts without any code change. Bump a pin together with a
`update` run, in one commit.

## Run it locally (before pushing anything)

```bash
pip install ruff==0.15.22 shellcheck-py==0.11.0.1 actionlint-py==1.7.12.25
(cd scripts/audit/eslint && npm ci --ignore-scripts)
python scripts/audit/deep_bug_audit.py check            # all tools, or name one
actionlint -shellcheck=
```

Full findings per tool land in `reports/deep-bug-audit/<tool>.json` (gitignored; the workflow uploads the
folder as an artifact kept 14 days), and a table goes to the job summary.

Replay a shuffled-order failure with the seed the run printed:

```bash
pip install pytest-random-order==1.2.0
TESTS_BLOCK_NETWORK=1 python -m pytest backend/tests -m "not integration and not slow and not pg" \
  --random-order --random-order-bucket=global --random-order-seed=<seed>
```

## Changing it

`backend/tests/test_deep_bug_audit.py` pins the triggers, the read-only permissions, SHA-pinned actions,
timeouts, the tool pins and the no-security-rules rule. Change both together. A new job must run offline
and green on a clean checkout of `dev` before it is merged (run its commands locally first).
