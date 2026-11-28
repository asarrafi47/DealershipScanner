#!/bin/sh
# Web container entrypoint: optional vault preload, then gunicorn on Railway/Docker PORT.
set -eu

export PYTHONPATH="${PYTHONPATH:-/app}"

# A command on the container (a Railway start command, `docker run IMAGE cmd`) runs
# instead of the web server and skips the vault check, migrations and admin bootstrap
# below: the web-cards cron service starts `python -m
# backend.scripts.build_listings_grid_cards` this way (docs/RELEASING.md, web-cards).
# The web service has no start command, so it never gets here.
if [ "$#" -gt 0 ]; then
  if [ "$#" -eq 1 ]; then
    exec sh -c "$1"
  fi
  exec "$@"
fi

export KMAC_VAULT_AUTO="${KMAC_VAULT_AUTO:-1}"

# Fail-fast reachability check only: this subprocess's env writes die with it
# and are never inherited by the gunicorn process below, so it exists purely
# to surface a vault problem early via the WARN line. The real, single load
# that workers actually run on happens later, once, in the gunicorn master
# (see --preload on the exec gunicorn call).
# With the role login configured (VAULT_ROLE_ID set; backend/utils/vault_role.py) the
# check is skipped: it would spend the whole VAULT_BOOT_WAIT_SECONDS budget on a sealed
# vault and then the gunicorn master would spend it again. The role load reports for
# itself (one INFO summary line, CRITICAL lines by name), and the admin bootstrap below
# runs its own capped role load so it sees the resolved ADMIN_PASSWORD and SQLCipher keys.
if [ -n "${VAULT_ROLE_ID:-}" ]; then
  :
elif [ "${KMAC_VAULT_AUTO}" != "0" ]; then
  python3 -c "from backend.utils.kmac_vault import load_kmac_vault_secrets; load_kmac_vault_secrets()" \
    || echo "WARN: kmac vault preload skipped (vault unreachable or token missing)" >&2
fi

# Converge the schema before serving: the versioned chain in migrations/ is the
# authoritative schema source; runtime CREATE TABLE passes only re-assert it.
# Idempotent (checksummed schema_migrations tracking). Opt out: MIGRATE_ON_BOOT=0.
# migrate exits 3 (--exit-code-on-apply-failure 3) only after its plan passed and it
# started writing, in exactly these cases:
#   * schema_migrations did not exist and creating it failed (the migration advisory
#     lock was not had within --lock-wait, or the CREATE itself failed);
#   * run_one raised for a pending file (applied or recorded), the file's transaction
#     rolled back: the migration lock was not had within --lock-wait; the file's SQL
#     failed, including its lock_timeout (--lock-timeout) expiring; a concurrent
#     migrate recorded the same version with a different checksum; a record-only file
#     found the objects it requires missing; the bookkeeping INSERT or the connection
#     failed.
# Files earlier in the same run stay applied (each commits on its own); the failing
# file and every later one are not. The code in this image then expects a schema the
# database does not have, so the boot stops here (exit 1) instead of serving with
# every dependent write failing. The web service's healthcheckPath is /health
# (deploy/railway/service_settings.json): a deployment that never serves never passes
# it, so Railway keeps the previous deployment serving.
# Every other non-zero exit keeps the previous behaviour, a warning and then a boot on
# the existing schema: no Postgres DSN, connect failure, missing migrations directory
# or bad arguments, an --apply refused on a frozen database, a blocked plan (an
# applied file's checksum drifted, or a pending file is numbered below the highest
# applied version), a file the planner refused (REFUSE), or an error while reading or
# planning (nothing was written in any of these).
if [ "${MIGRATE_ON_BOOT:-1}" != "0" ]; then
  migrate_rc=0
  python3 -m backend.scripts.migrate --apply --exit-code-on-apply-failure 3 || migrate_rc=$?
  if [ "$migrate_rc" -eq 3 ]; then
    echo "ERROR: migration apply FAILED and was rolled back; refusing to boot on a schema behind this code. See the migrate log above; retry the deploy in a quiet window or apply the migration by hand (MIGRATE_ON_BOOT=0 skips this step)." >&2
    exit 1
  elif [ "$migrate_rc" -ne 0 ]; then
    echo "WARN: migration apply FAILED — booting on the existing schema" >&2
  fi
fi

# Reads ADMIN_PASSWORD and the users.db SQLCipher key: with the role login configured it
# loads them from the vault itself first (capped at 10 s of wall time in total, so boot never pays the full
# budget twice; values stay inside that Python process, nothing is echoed or exported).
python3 scripts/bootstrap_site_admin.py \
  || echo "WARN: site admin bootstrap skipped" >&2

PORT="${PORT:-8000}"
GUNICORN_RELOAD=""
if [ "${FLASK_ENV:-}" = "development" ]; then
  # poll: reliable reload when /app is a Docker bind mount (inotify misses host edits on macOS)
  GUNICORN_RELOAD="--reload --reload-engine poll"
fi
# -w 1 means every CPU-bound request (e.g. serializing the full listings
# catalog to JSON, or a heavy Jinja render) holds the GIL and blocks every
# other request, regardless of thread count -- threads only help I/O waits.
# More worker PROCESSES parallelize, but each duplicates this process's
# in-memory caches (listings grid, filter options, etc.), and --preload does
# not share them (refcounting breaks copy-on-write). Railway bills memory, so
# PRODUCTION RUNS GUNICORN_WORKERS=1 (set in the service variables): 3 workers
# held 13.7 GB flat, 1 worker 4.92 GB, and with the arbiter no longer
# prewarming (gunicorn.conf.py) ~3.3 GB warm. The default below is only the
# fallback for an unset variable (local/Docker runs); an earlier note here
# sizing 3 workers at ~18 GB against a 24 GB limit predates that measurement.
# Re-measure RSS before raising it, and check `cat /sys/fs/cgroup/memory.max`.
GUNICORN_WORKERS="${GUNICORN_WORKERS:-3}"

# Multi-worker fallout #1: the in-memory IP rate limiter (backend/utils/ip_rate_limit.py)
# keeps its sliding-window state per-process (N37.11: the shared SQLite file option is
# gone), so with >1 worker the effective ceiling on login/register/smart-search/recalls
# is the configured limit times GUNICORN_WORKERS. Set GUNICORN_WORKERS=1 for exact limits.

# Multi-worker fallout #2: --max-requests recycles a worker mid-run with no
# awareness of the daemon threads it owns (bulk import queue, vector reindex,
# listings/grid cache rebuild) — a job in flight on that worker just vanishes,
# no error ever reaches the job dict. Default to disabled (0 = never recycle)
# so background jobs are safe by default; opt in via env only if you've moved
# those jobs off in-process daemon threads or accept the risk.
GUNICORN_MAX_REQUESTS="${GUNICORN_MAX_REQUESTS:-0}"
GUNICORN_MAX_REQUESTS_JITTER="${GUNICORN_MAX_REQUESTS_JITTER:-0}"

# Threads per worker, the worker (silent-request) timeout and the graceful shutdown window.
# The defaults are the values this script always hardcoded (4 / 120 s / 30 s). Threads only
# overlap I/O waits (Postgres, Redis, outbound HTTP): a GIL-bound request still stalls every
# other thread of the one worker. GUNICORN_TIMEOUT also bounds post_fork, where the aggregate
# warm-up waits up to AGGREGATE_WARM_CAP_S (keep it well under the timeout).
GUNICORN_THREADS="${GUNICORN_THREADS:-4}"
GUNICORN_TIMEOUT="${GUNICORN_TIMEOUT:-120}"
GUNICORN_GRACEFUL_TIMEOUT="${GUNICORN_GRACEFUL_TIMEOUT:-30}"

# --preload loads backend.main (and its module-level load_kmac_vault_secrets()
# call) once in the gunicorn master before forking, so every worker inherits
# the SAME populated os.environ instead of each independently re-fetching
# vault secrets and possibly diverging on a transient vault failure.
# -c gunicorn.conf.py: moves the listings prewarm out of the --preload arbiter
# (which otherwise builds a ~2GB grid it never serves) into post_fork per worker.
exec gunicorn -c "${GUNICORN_CONF:-/app/gunicorn.conf.py}" \
  -w "${GUNICORN_WORKERS}" --threads "${GUNICORN_THREADS}" -b "0.0.0.0:${PORT}" \
  --preload \
  --timeout "${GUNICORN_TIMEOUT}" --graceful-timeout "${GUNICORN_GRACEFUL_TIMEOUT}" \
  --max-requests "${GUNICORN_MAX_REQUESTS}" --max-requests-jitter "${GUNICORN_MAX_REQUESTS_JITTER}" \
  ${GUNICORN_RELOAD} \
  backend.main:app
