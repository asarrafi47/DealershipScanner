#!/usr/bin/env bash
# The scratch stack for the mobile-browser audit (docs/MOBILE_BROWSER.md).
#
#   scripts/mobile_audit/stack.sh up      throwaway Postgres + migrations + fictional data + the site on 127.0.0.1:8765
#   scripts/mobile_audit/stack.sh status
#   scripts/mobile_audit/stack.sh down
#   scripts/mobile_audit/stack.sh audit [audit.py run args]   up if needed, then audit.py run with the stack's fixture
#
# Everything lives in $AUDIT_STATE (default /tmp/mobile-audit). Nothing touches a real database, a dealer
# site or a secret: the database is a unix-socket cluster that scripts/cloud/with_pg.sh starts and deletes,
# the data is fictional (seed.py refuses any other database), and the only credentials are made up here.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
STATE="${AUDIT_STATE:-/tmp/mobile-audit}"
PORT="${AUDIT_PORT:-8765}"
PY="${AUDIT_PYTHON:-}"
if [ -z "$PY" ]; then
  for c in /opt/ds-venv/bin/python "$ROOT/.venv/bin/python" python3; do
    if [ -x "$c" ] || command -v "$c" >/dev/null 2>&1; then PY="$c"; break; fi
  done
fi
die() { echo "stack.sh: $*" >&2; exit 1; }

# Every variable the app needs is set through setx, so `env` (below) can print exactly what was set.
AUDIT_VARS=()
setx() { export "$1=$2"; AUDIT_VARS+=("$1"); }

env_exports() {
  AUDIT_VARS=()
  setx PYTHONPATH "$ROOT"; setx FLASK_ENV development; setx ALLOW_UNENCRYPTED_USER_DB 1
  # the app's users stores are SQLite files; these two are the only way to point it away from the repo root
  setx USERS_DB_PATH "$STATE/users_store"; setx DEV_USERS_DB_PATH "$STATE/dev_users_store"
  setx SECRET_KEY mobile-audit-not-a-secret; setx FLASK_SECRET_KEY mobile-audit-not-a-secret
  setx APP_ADMIN_USERNAMES audit_admin; setx DEV_CONSOLE 1; setx DEV_CONSOLE_SECRET audit-dev-console-secret
  # Phone sign-in is flagged off in production today; turn it on here (fake provider, refused in production) so
  # its pages (/login, /login/phone, /staff/login) are drawn too. Nothing is ever sent.
  setx AUTH_PHONE_LOGIN_ENABLED 1; setx AUTH_PHONE_PROVIDER fake
  setx AUDIT_FIXTURE "$STATE/fixture.json"; setx AUDIT_PORT "$PORT"
  setx INVENTORY_DATABASE_URL "$(cat "$STATE/inventory_dsn")"
  [ -f "$STATE/lab_dsn" ] && setx SCAN_LAB_DATABASE_URL "$(cat "$STATE/lab_dsn")"
  return 0
}

healthy() { curl -fsS -o /dev/null --max-time 3 "http://127.0.0.1:$PORT/health" 2>/dev/null; }

cmd_up() {
  if healthy && [ -f "$STATE/fixture.json" ]; then echo "stack already up on :$PORT"; return 0; fi
  cmd_down quiet
  mkdir -p "$STATE"
  rm -f "$STATE"/users_store* "$STATE"/dev_users_store* "$STATE/fixture.json" "$STATE/admin_dsn" "$STATE/inventory_dsn" "$STATE/lab_dsn"
  # 1. throwaway Postgres: with_pg.sh holds the cluster for as long as this command runs.
  nohup setsid bash "$ROOT/scripts/cloud/with_pg.sh" -- bash -c \
    "echo \"\$TEST_PG_ADMIN_DSN\" > '$STATE/admin_dsn'; while :; do sleep 3600; done" \
    >"$STATE/pg.log" 2>&1 &
  echo $! > "$STATE/pg.pid"
  for _ in $(seq 1 120); do [ -s "$STATE/admin_dsn" ] && break; sleep 0.5; done
  [ -s "$STATE/admin_dsn" ] || { cat "$STATE/pg.log" >&2; die "Postgres did not start"; }
  # 2. a scratch database named like the pg test tier's (pytest_<epoch>_<hex>), migrated by the real chain
  "$PY" - "$STATE" <<'PYEOF'
import os, secrets, sys, time
from pathlib import Path
state = Path(sys.argv[1])
admin = (state / "admin_dsn").read_text().strip()
os.environ["TEST_PG_ADMIN_DSN"] = admin
import psycopg
from backend.tests import pg_harness as h
from backend.scripts import capture_module_ddl_golden as cmdg
from backend.scripts import migrate
stamp = f"pytest_{int(time.time())}_{secrets.token_hex(4)}"
# the inventory database, and a second one for the developer scan lab (it refuses to share the first)
for suffix, fname in (("", "inventory_dsn"), ("0", "lab_dsn")):
    name = stamp + suffix if not suffix else f"pytest_{int(time.time())}_{secrets.token_hex(4)}"
    with psycopg.connect(admin, autocommit=True) as c:
        c.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')
    dsn = h.dsn_for(admin, name)
    with cmdg.inventory_env(dsn):
        rc = migrate.main(["--apply"])
    if rc:
        raise SystemExit(f"migrate exited {rc}")
    (state / fname).write_text(dsn)
PYEOF
  env_exports
  # 3. fictional data + signed session cookies
  "$PY" "$ROOT/scripts/mobile_audit/seed.py" >"$STATE/seed.log" 2>&1 || { tail -20 "$STATE/seed.log" >&2; die "seed failed"; }
  INVENTORY_DATABASE_URL="$(cat "$STATE/lab_dsn")" "$PY" "$ROOT/scripts/mobile_audit/seed.py" --inventory-only >>"$STATE/seed.log" 2>&1 \
    || { tail -20 "$STATE/seed.log" >&2; die "lab seed failed"; }
  # 4. the site
  nohup setsid "$PY" "$ROOT/scripts/mobile_audit/serve.py" >"$STATE/serve.log" 2>&1 &
  echo $! > "$STATE/serve.pid"
  for _ in $(seq 1 120); do healthy && break; sleep 0.5; done
  healthy || { tail -20 "$STATE/serve.log" >&2; die "the site did not come up"; }
  echo "stack up: http://127.0.0.1:$PORT  fixture: $STATE/fixture.json"
}

cmd_down() {
  for f in serve pg; do
    if [ -f "$STATE/$f.pid" ]; then
      pid="$(cat "$STATE/$f.pid")"
      kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
      rm -f "$STATE/$f.pid"
    fi
  done
  [ "${1:-}" = quiet ] || echo "stack down"
}

cmd_status() {
  if healthy; then echo "up: http://127.0.0.1:$PORT (fixture $STATE/fixture.json)"; else echo "down"; return 1; fi
}

cmd_audit() {
  cmd_up
  exec "$PY" "$ROOT/scripts/mobile_audit/audit.py" run --fixture "$STATE/fixture.json" --base-url "http://127.0.0.1:$PORT" "$@"
}

[ -n "$PY" ] || die "no python found (run scripts/cloud/setup.sh)"
case "${1:-}" in
  up) cmd_up ;;
  down) cmd_down ;;
  status) cmd_status ;;
  audit) shift; cmd_audit "$@" ;;
  env) env_exports
       for v in "${AUDIT_VARS[@]}"; do
         [ -n "${!v:-}" ] && printf 'export %s=%q\n' "$v" "${!v}"
       done; true ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
