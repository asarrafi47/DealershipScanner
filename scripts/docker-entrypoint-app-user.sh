#!/bin/sh
# Privilege drop shared by Dockerfile.web, Dockerfile.scanner and Dockerfile.discovery.
#
# Every image has a fixed user `app` (uid/gid 10001). The code under /app is owned by root and
# read-only to it; the image creates the few directories the app writes (uploads, logs, caches,
# the scanner workspace) owned by app at build time.
#
# Railway starts containers as root and mounts the service volume at /data owned by root, with
# whatever an earlier root-run deploy left in it (users.db and its WAL files on web, the
# workspace/ logs on scanner-nightly). Started as root, this script:
#   1. makes the data directory (APP_DATA_DIR, default /data, and SCAN_DATA_DIR when set) and
#      every file under it that is not yet app-owned belong to app. One find walk: files that
#      are already app-owned are only stat'ed, so after the first boot this costs a stat per file,
#      never a chown -R of a volume full of logs;
#   2. with APP_LINK_WORKSPACE=1 (the scanner image), points /app/workspace at
#      $SCAN_DATA_DIR/workspace (default /data/workspace), as scripts/railway_scan_fleet.sh expects;
#   3. runs the command as app through setpriv (util-linux, part of the Debian base image), with
#      HOME=/home/app, no inheritable capabilities and no_new_privs set (no setuid binary can raise
#      privileges again; Chromium's namespace sandbox works with it).
# Started as any other user (`docker run --user 10001`, or a platform that already dropped root),
# it runs the command unchanged.
#
# The arguments are the command, exactly as given: the image's own entrypoint script plus whatever
# Railway or `docker run IMAGE ...` appended, so a start command such as
# `python -m backend.scripts.build_listings_grid_cards` (web-cards) runs as app too.
set -eu

APP_UID=10001
APP_GID=10001

if [ "$#" -eq 0 ]; then
  echo "docker-entrypoint-app-user: no command given" >&2
  exit 64
fi

if [ "$(id -u)" != 0 ]; then
  exec "$@"
fi

own_tree() {  # own_tree <dir>: create it, then chown what app does not own yet (never follows symlinks)
  dir="$1"
  if ! mkdir -p "$dir" 2>/dev/null; then
    echo "WARN: docker-entrypoint-app-user: cannot create $dir" >&2
    return 0
  fi
  find "$dir" -xdev \( ! -user "$APP_UID" -o ! -group "$APP_GID" \) -exec chown -h "$APP_UID:$APP_GID" {} + \
    || echo "WARN: docker-entrypoint-app-user: could not chown everything under $dir to app" >&2
}

data_dir="${APP_DATA_DIR:-/data}"
own_tree "$data_dir"
scan_dir="${SCAN_DATA_DIR:-/data}"
if [ "$scan_dir" != "$data_dir" ] && { [ -n "${SCAN_DATA_DIR:-}" ] || [ "${APP_LINK_WORKSPACE:-0}" = "1" ]; }; then
  own_tree "$scan_dir"
fi

if [ "${APP_LINK_WORKSPACE:-0}" = "1" ]; then
  ws="$scan_dir/workspace"
  # Under a tree walked above; only a workspace dir created just now needs its owner set.
  mkdir -p "$ws" && chown -h "$APP_UID:$APP_GID" "$ws" \
    || echo "WARN: docker-entrypoint-app-user: cannot prepare $ws" >&2
  if [ -L /app/workspace ]; then
    [ "$(readlink /app/workspace)" = "$ws" ] || ln -sfn "$ws" /app/workspace
  elif [ ! -e /app/workspace ]; then
    ln -s "$ws" /app/workspace
  fi
fi

case "${HOME:-/root}" in
  /root|/) export HOME=/home/app ;;
esac
export USER=app LOGNAME=app

exec setpriv --reuid="$APP_UID" --regid="$APP_GID" --init-groups --inh-caps=-all --no-new-privs -- "$@"
