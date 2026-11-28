#!/usr/bin/env bash
# Audit every hashed lock in requirements/ with pip-audit (CI's pytest job; run it locally the same way).
#
#   PIP_AUDIT=/path/to/pip-audit scripts/ci/audit_locks.sh   # default: pip-audit on PATH
#
# Auditing the locks, not an installed env, covers what every image installs (web, scanner,
# discovery) plus CI's own env, without installing any of them. torch is pinned as the PyTorch CPU
# build (2.15.0+cpu); PyPI's advisory data knows torch only by its public version, so each lock is
# audited through a copy with the +cpu local suffix stripped (same release, same advisories).
# --strict turns "could not be audited" into a failure, so a package can never drop out of the audit.
#
# A finding is fixed by raising the floor in the requirements*.txt input and rerunning
# scripts/lock_requirements.sh. An advisory no floor can fix is ignored by id in AUDIT_IGNORES below,
# with its reason, and backend/tests/test_requirements_hygiene.py pins that list (it is empty today).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PIP_AUDIT="${PIP_AUDIT:-pip-audit}"
AUDIT_IGNORES=()

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

status=0
for lock in "$ROOT"/requirements/*.lock; do
  name="$(basename "$lock")"
  sed -E 's/^([A-Za-z0-9._-]+==[0-9][0-9A-Za-z.]*)\+cpu /\1 /' "$lock" > "$tmp/$name"
  echo "== pip-audit requirements/$name"
  ignore_args=()
  for id in ${AUDIT_IGNORES[@]+"${AUDIT_IGNORES[@]}"}; do ignore_args+=(--ignore-vuln "$id"); done
  if ! "$PIP_AUDIT" -r "$tmp/$name" --require-hashes --disable-pip --strict --progress-spinner off \
      ${ignore_args[@]+"${ignore_args[@]}"}; then
    status=1
  fi
done
exit "$status"
