#!/usr/bin/env bash
# Smoke-test a built image as its runtime user. CI's docker-images job runs it after `docker build`;
# run it locally the same way:
#
#   docker build -f Dockerfile.web -t ds-web:smoke .
#   scripts/ci/docker_smoke.sh web ds-web:smoke        # or scanner / discovery
#
# Every container runs with --network none (web: an internal network shared only with a throwaway
# Postgres) and throwaway settings (a random SECRET_KEY and database password made here, SQLite files
# on a scratch volume, vault preload off), so nothing leaves the machine.
#
# Each kind is checked twice:
#   1. started as root (Docker's default, which is how Railway starts it) with a root-owned volume at
#      /data that already holds a root-owned file from an "earlier deploy": the process must end up as
#      uid 10001 with no_new_privs set and be able to write the old file and new ones;
#   2. started with --user 10001 directly and no volume: the image's own dirs must be enough.
# Both times every directory in the image's APP_WRITABLE_DIRS (set in its Dockerfile, the one list of
# what app writes) must be app-owned and take a new file, while /app and the code under it refuse one.
# What each kind must do on top:
#   web        gunicorn answers GET /health with 200, every process in the container is uid 10001,
#              and the baked embedding model loads offline as app;
#   scanner    scripts/scanner_import_sweep.py passes, /app/workspace points at /data/workspace and
#              the scan lock (workspace/scanner.lock) can be taken there;
#   discovery  Chromium launches WITH its sandbox and renders a data: URL (never a real site) where
#              the host allows user namespaces (seccomp=unconfined here), and under Docker's default
#              seccomp profile the sandboxed launch fails loudly and only the explicit opt-out
#              (DISCOVERY_CHROMIUM_NO_SANDBOX=1) launches without it.
set -euo pipefail

APP_UID=10001
kind="${1:-}"
image="${2:-}"
if [ -z "$kind" ] || [ -z "$image" ]; then
  echo "usage: $0 web|scanner|discovery <image>" >&2
  exit 2
fi

# The web app needs a reachable Postgres at import (SEC-102: no SQLite inventory). The smoke gives it a
# throwaway pgvector server (the image CI's pytest-pg job uses, pinned by index digest) on an internal
# Docker network, which has no route out.
PG_IMAGE="${SMOKE_PG_IMAGE:-pgvector/pgvector:0.8.1-pg18@sha256:508c5290cda481d4f5f846446a26e9c1b804766828a394a5861de1b348a18b4c}"

vol="ds-smoke-$kind-$$"
cname="ds-smoke-$kind-$$"
net="ds-smoke-net-$$"
pgname="ds-smoke-pg-$$"
cleanup() {
  docker rm -f "$cname" "$pgname" >/dev/null 2>&1 || true
  docker volume rm -f "$vol" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

fail() { echo "SMOKE FAIL ($kind): $*" >&2; exit 1; }
step() { echo "== smoke $kind: $*"; }

# A named volume is created root-owned, like Railway's. Seed it as root, bypassing the entrypoint.
docker volume create "$vol" >/dev/null
docker run --rm --network none --user 0 --entrypoint sh -v "$vol:/data" "$image" -c '
  set -e
  echo seed > /data/seed-from-an-old-deploy
  mkdir -p /data/workspace/dealer_logs/old && echo old > /data/workspace/dealer_logs/old/summary.md
  chown -R 0:0 /data && chmod 755 /data
' || fail "could not seed the volume"

# The probe every kind runs inside the container, as whatever user the entrypoint left it as.
probe_user='
  set -e
  test "$(id -u)" = '"$APP_UID"' || { echo "uid is $(id -u), want '"$APP_UID"'" >&2; exit 1; }
  test "$(id -g)" = '"$APP_UID"' || { echo "gid is $(id -g), want '"$APP_UID"'" >&2; exit 1; }
  touch "$HOME/.smoke" && rm "$HOME/.smoke"
  t="$(mktemp)" && rm "$t"
'
# Every directory the image says app writes (APP_WRITABLE_DIRS, from its Dockerfile) is app-owned and
# takes a new file; /app itself and the code stay read-only.
probe_dirs='
  test -n "${APP_WRITABLE_DIRS:-}" || { echo "APP_WRITABLE_DIRS is not set in the image" >&2; exit 1; }
  for d in $APP_WRITABLE_DIRS; do
    test "$(stat -L -c %u "$d")" = '"$APP_UID"' || { echo "$d is owned by uid $(stat -L -c %u "$d")" >&2; exit 1; }
    f="$d/.smoke-write.$$"
    { touch "$f" && rm "$f"; } || { echo "$d is not writable as uid $(id -u)" >&2; exit 1; }
    echo "writable as $(id -u): $d"
  done
  ! touch /app/.smoke-write 2>/dev/null || { echo "/app is writable as uid $(id -u)" >&2; exit 1; }
  ! touch /app/backend/.smoke-write 2>/dev/null || { echo "/app/backend is writable as uid $(id -u)" >&2; exit 1; }
'
# Root start only: the wrapper's setpriv sets no_new_privs, so no setuid binary can raise privileges.
probe_nnp='
  grep -q "^NoNewPrivs:[[:space:]]*1" /proc/self/status || { echo "no_new_privs is not set" >&2; exit 1; }
'
probe_volume='
  echo more >> /data/seed-from-an-old-deploy
  echo new > /data/smoke-new
  test "$(stat -c %u /data/seed-from-an-old-deploy)" = '"$APP_UID"'
'

# run_wrapped <user-args...> -- <shell probe>: the probe runs through the image's privilege-drop wrapper.
run_wrapped() {
  local args=()
  while [ "$1" != "--" ]; do args+=("$1"); shift; done
  shift
  docker run --rm --network none "${args[@]}" \
    --entrypoint /app/scripts/docker-entrypoint-app-user.sh "$image" sh -c "$1"
}

case "$kind" in
  web)
    secret="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
    pgpass="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
    docker network create --internal "$net" >/dev/null
    docker run -d --name "$pgname" --network "$net" -e POSTGRES_PASSWORD="$pgpass" "$PG_IMAGE" >/dev/null
    for _ in $(seq 1 60); do
      docker exec "$pgname" pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1 && break
      sleep 1
    done
    docker exec "$pgname" pg_isready -U postgres -h 127.0.0.1 >/dev/null || fail "postgres did not start"
    # MIGRATE_ON_BOOT stays on: the migration chain runs as app before gunicorn, like on Railway.
    web_env=(
      --network "$net"
      -e SECRET_KEY="$secret" -e KMAC_VAULT_AUTO=0 -e GUNICORN_WORKERS=1
      -e INVENTORY_DATABASE_URL="postgresql://postgres:$pgpass@$pgname:5432/postgres"
      -e USERS_DB_PATH=/data/users.db -e DEV_USERS_DB_PATH=/data/dev_users.db
      -e DEALER_PORTAL_DB_PATH=/data/dealer_portal.db -e BACKGROUND_WARM=0 -e AGGREGATE_WARM_CAP_S=5
    )

    step "root start, root-owned volume: user, volume and every writable dir"
    run_wrapped -v "$vol:/data" -- "$probe_user $probe_nnp $probe_volume $probe_dirs
      touch /opt/pgeocode/.w" || fail "root start probe"

    step "--user $APP_UID, no volume: every writable dir"
    run_wrapped --user "$APP_UID" -- "$probe_user $probe_dirs touch /opt/pgeocode/.w" || fail "--user dirs probe"

    step "root start: gunicorn answers /health and runs as $APP_UID"
    docker run -d --name "$cname" -v "$vol:/data" "${web_env[@]}" "$image" >/dev/null
    ok=""
    for _ in $(seq 1 90); do
      if docker exec --user "$APP_UID" "$cname" python -c "
import sys, urllib.request
r = urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=5)
sys.exit(0 if r.status == 200 else 1)" >/dev/null 2>&1; then ok=1; break; fi
      if [ "$(docker inspect -f '{{.State.Running}}' "$cname")" != "true" ]; then break; fi
      sleep 2
    done
    if [ -z "$ok" ]; then docker logs "$cname" 2>&1 | tail -60; fail "/health never answered 200"; fi
    # The migration chain ran as app against the throwaway server before gunicorn started.
    if docker logs "$cname" 2>&1 | grep -q "migration apply FAILED"; then
      docker logs "$cname" 2>&1 | tail -60; fail "migrations failed as $APP_UID"
    fi
    docker exec --user "$APP_UID" "$cname" python -c "
import os
uids = {}
for pid in filter(str.isdigit, os.listdir('/proc')):
    try:
        with open(f'/proc/{pid}/status') as fh:
            uids[pid] = next(l.split()[1] for l in fh if l.startswith('Uid:'))
    except OSError:
        pass
bad = {p: u for p, u in uids.items() if u != '$APP_UID'}
assert uids.get('1') == '$APP_UID', uids
assert not bad, f'processes not running as $APP_UID: {bad}'
print('processes:', len(uids), 'all uid $APP_UID')" || fail "a process runs as another user"
    docker exec --user "$APP_UID" "$cname" sh -c 'ls -ln /data'
    docker rm -f "$cname" >/dev/null

    step "a start command (web-cards style) also runs as $APP_UID"
    docker run --rm --network none "$image" "$probe_user $probe_dirs" || fail "start command probe"

    step "baked embedding model loads offline as $APP_UID"
    docker run --rm --network none "$image" python -c "
from backend.vector.embedding_model import load_sentence_transformer
m = load_sentence_transformer()
dim = getattr(m, 'get_embedding_dimension', None) or m.get_sentence_embedding_dimension
print('embedding dim', dim())" || fail "embedding model load"

    step "--user $APP_UID, no volume: /health answers 200"
    docker run -d --name "$cname" --user "$APP_UID" "${web_env[@]}" "$image" >/dev/null
    ok=""
    for _ in $(seq 1 90); do
      if docker exec "$cname" python -c "
import sys, urllib.request
sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=5).status == 200 else 1)" >/dev/null 2>&1; then ok=1; break; fi
      if [ "$(docker inspect -f '{{.State.Running}}' "$cname")" != "true" ]; then break; fi
      sleep 2
    done
    if [ -z "$ok" ]; then docker logs "$cname" 2>&1 | tail -60; fail "/health never answered 200 under --user"; fi
    docker rm -f "$cname" >/dev/null
    ;;

  scanner)
    scanner_probe='
      python scripts/scanner_import_sweep.py
      test "$(readlink /app/workspace)" = /data/workspace
      echo more >> /app/workspace/dealer_logs/old/summary.md
      python -c "
from backend.scanner import scan_lock
assert str(scan_lock.LOCK_PATH) == \"/app/workspace/scanner.lock\", scan_lock.LOCK_PATH
assert scan_lock.acquire_scan_lock(), \"could not take the scan lock\"
import os; assert os.path.exists(\"/data/workspace/scanner.lock\")
scan_lock.release_scan_lock()
print(\"scan lock ok\")"
      touch /app/workspace/.smoke-write && rm /app/workspace/.smoke-write
    '
    step "root start, root-owned volume: import sweep, workspace link, scan lock, writable dirs"
    docker run --rm --network none -v "$vol:/data" -e KMAC_VAULT_AUTO=0 "$image" \
      sh -c "$probe_user $probe_nnp $probe_volume $probe_dirs $scanner_probe" || fail "root start probe"

    step "root start: the default command runs (idle without SCAN_FLEET) as $APP_UID"
    out="$(docker run --rm --network none -v "$vol:/data" -e KMAC_VAULT_AUTO=0 -e SCAN_FLEET=0 "$image" 2>&1)" \
      || { echo "$out" | tail -30; fail "default command exited non-zero"; }
    echo "$out" | tail -5

    step "--user $APP_UID, no volume: import sweep, workspace link, scan lock, writable dirs"
    docker run --rm --network none --user "$APP_UID" -e KMAC_VAULT_AUTO=0 "$image" \
      sh -c "mkdir -p /app/workspace/dealer_logs/old && touch /app/workspace/dealer_logs/old/summary.md
             $probe_user $probe_dirs $scanner_probe" || fail "--user probe"
    ;;

  discovery)
    # expect=sandbox: launches with the sandbox and no --no-sandbox flag; expect=refused: the launch
    # fails with BrowserSandboxError naming the opt-out; expect=optout: DISCOVERY_CHROMIUM_NO_SANDBOX=1
    # launches without the sandbox. The launch goes through the same helpers as discovery_capture.
    browser_probe() {  # browser_probe <expect>
      echo "
      python - $1 <<'PY'
import asyncio, os, sys
from playwright.async_api import async_playwright
from backend.scanner.browser_gate import (
    NO_SANDBOX_ENV, BrowserSandboxError, chromium_sandbox_kwargs, sandbox_launch_error,
)
expect = sys.argv[1]

def no_sandbox_flags():
    flags = []
    for pid in filter(str.isdigit, os.listdir('/proc')):
        try:
            with open(f'/proc/{pid}/cmdline', 'rb') as fh:
                argv = fh.read().split(b'\0')
        except OSError:
            continue
        if argv and b'chrom' in argv[0]:
            flags.extend(a for a in argv if a.startswith(b'--no-sandbox'))
    return flags

async def main():
    kw = chromium_sandbox_kwargs()
    assert kw == {'chromium_sandbox': expect != 'optout'}, kw
    async with async_playwright() as p:
        try:
            try:
                browser = await p.chromium.launch(headless=True, **kw)
            except Exception as exc:
                raise sandbox_launch_error('smoke', exc)
        except BrowserSandboxError as exc:
            assert expect == 'refused', f'sandboxed launch failed: {exc}'
            assert NO_SANDBOX_ENV in str(exc), exc
            print('sandboxed launch refused loudly, naming', NO_SANDBOX_ENV)
            return
        assert expect != 'refused', 'the sandboxed launch was expected to fail on this host'
        page = await browser.new_page()
        await page.goto('data:text/html,<title>smoke-ok</title><p>local page</p>')
        assert await page.title() == 'smoke-ok'
        flags = no_sandbox_flags()
        if expect == 'sandbox':
            assert not flags, f'Chromium runs with {flags}'
        else:
            assert flags, 'opt-out launch should carry --no-sandbox'
        await browser.close()
    print('chromium launched (' + expect + ') and rendered a data: URL')

asyncio.run(main())
PY
      "
    }
    # Docker's default seccomp profile refuses the unprivileged user namespace Chromium's sandbox
    # needs, so the sandboxed launches run with seccomp=unconfined (what a host that allows user
    # namespaces looks like). Under the default profile the launch must fail loudly, never fall back.
    # apparmor=unconfined too: on Ubuntu 23.10+ hosts (GitHub's ubuntu-latest runners) AppArmor can
    # also refuse unprivileged user namespaces (kernel.apparmor_restrict_unprivileged_userns=1);
    # where AppArmor is off, Docker ignores the option. The default-profile checks below keep both.
    userns=(--security-opt seccomp=unconfined --security-opt apparmor=unconfined)

    step "root start, root-owned volume, host allows user namespaces: sandboxed Chromium as $APP_UID"
    run_wrapped -v "$vol:/data" "${userns[@]}" -- "$probe_user $probe_nnp $probe_volume $probe_dirs $(browser_probe sandbox)" \
      || fail "root start sandbox probe"

    step "--user $APP_UID, host allows user namespaces: sandboxed Chromium"
    run_wrapped --user "$APP_UID" "${userns[@]}" -- "$probe_user $probe_dirs $(browser_probe sandbox)" \
      || fail "--user sandbox probe"

    step "Docker's default seccomp profile: the sandboxed launch is refused loudly"
    run_wrapped -- "$probe_user $(browser_probe refused)" || fail "default seccomp probe"

    step "operator opt-out (DISCOVERY_CHROMIUM_NO_SANDBOX=1) under the default profile"
    run_wrapped -e DISCOVERY_CHROMIUM_NO_SANDBOX=1 -- "$probe_user $(browser_probe optout)" || fail "opt-out probe"
    ;;

  *)
    echo "unknown kind: $kind (web|scanner|discovery)" >&2
    exit 2
    ;;
esac

echo "SMOKE OK ($kind)"
