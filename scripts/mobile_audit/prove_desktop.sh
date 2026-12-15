#!/usr/bin/env bash
# Prove the desktop look did not change: draw every page at 1280, 1440 and 1920 px from a pristine copy of
# the base branch and from this checkout, against the same data, and compare the screenshots pixel by pixel.
#
#   scripts/mobile_audit/prove_desktop.sh [BASE_REF]      default origin/dev
#
# Needs the stack (scripts/mobile_audit/stack.sh up). Exit 0 only when every screenshot is identical.
# Output: $AUDIT_STATE/proof/{base,after}/ and a summary on stdout.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
STATE="${AUDIT_STATE:-/tmp/mobile-audit}"
BASE_REF="${1:-origin/dev}"
PORT_BASE="${AUDIT_BASE_PORT:-8766}"
PORT="${AUDIT_PORT:-8765}"
PY="${AUDIT_PYTHON:-/opt/ds-venv/bin/python}"
[ -x "$PY" ] || PY="$(command -v python3)"
TREE="$STATE/base-tree"
OUT="$STATE/proof"

bash "$ROOT/scripts/mobile_audit/stack.sh" status >/dev/null || { echo "stack is not up: run scripts/mobile_audit/stack.sh up" >&2; exit 2; }
[ -f "$STATE/fixture.json" ] || { echo "no fixture" >&2; exit 2; }

cleanup() {
  [ -n "${SPID:-}" ] && kill -TERM "$SPID" 2>/dev/null || true
  git -C "$ROOT" worktree remove --force "$TREE" >/dev/null 2>&1 || true
}
trap cleanup EXIT

git -C "$ROOT" worktree remove --force "$TREE" >/dev/null 2>&1 || true
git -C "$ROOT" worktree add --detach "$TREE" "$BASE_REF" >/dev/null
echo "base: $(git -C "$TREE" rev-parse --short HEAD) ($BASE_REF)   after: $(git -C "$ROOT" rev-parse --short HEAD)$(git -C "$ROOT" diff --quiet || echo '+uncommitted')"

# the base copy of the site, on its own port, against the same databases and users
eval "$(bash "$ROOT/scripts/mobile_audit/stack.sh" env)"
export PYTHONPATH="$TREE" ALLOW_UNENCRYPTED_USER_DB=1
AUDIT_APP_ROOT="$TREE" AUDIT_PORT="$PORT_BASE" "$PY" "$ROOT/scripts/mobile_audit/serve.py" >"$STATE/serve-base.log" 2>&1 &
SPID=$!
for _ in $(seq 1 120); do curl -fsS -o /dev/null --max-time 3 "http://127.0.0.1:$PORT_BASE/health" 2>/dev/null && break; sleep 0.5; done
curl -fsS -o /dev/null "http://127.0.0.1:$PORT_BASE/health" || { tail -20 "$STATE/serve-base.log" >&2; echo "base site did not start" >&2; exit 2; }

rm -rf "$OUT"
JOBS="${AUDIT_JOBS:-2}"
# the consoles print the directory they run from; the base copy lives elsewhere, so mask both roots
MASK=(--mask-root "$TREE" --mask-root "$ROOT")
"$PY" "$ROOT/scripts/mobile_audit/audit.py" run --fixture "$STATE/fixture.json" --base-url "http://127.0.0.1:$PORT_BASE" --widths desktop --out "$OUT/base" --jobs "$JOBS" "${MASK[@]}" ${AUDIT_EXTRA:-}
"$PY" "$ROOT/scripts/mobile_audit/audit.py" run --fixture "$STATE/fixture.json" --base-url "http://127.0.0.1:$PORT" --widths desktop --out "$OUT/after" --jobs "$JOBS" "${MASK[@]}" ${AUDIT_EXTRA:-}
echo
"$PY" "$ROOT/scripts/mobile_audit/audit.py" compare "$OUT/base" "$OUT/after" --write-diffs && echo "DESKTOP PROOF: PASS (every screenshot identical)"
