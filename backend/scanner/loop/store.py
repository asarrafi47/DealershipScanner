"""The scan loop's file store: a virtual file tree in the Railway database (table ``loop_files``, V032).

Railway publishes dealer logs, run bundles, the recipe mirror, statuses and ``fix_cycles/`` into it. Cloud sessions
read it and submit requests, proposals and their own dealer notes through ``/api/loop`` (``backend/routes/loop_api.py``).
Nothing in git, nothing on a public host.

Two implementations share one interface: ``MemStore`` (tests, offline tools) and ``PgStore`` (Postgres).

Rules enforced here, not in the callers:
  * ``path_ok``: only the roots in ``ROOTS``, safe components, no ``..``, at most 200 characters.
  * ``MAX_FILE_BYTES`` per file by root, ``MAX_TOTAL_BYTES`` for the whole table (a put that would pass it is refused).
  * ``writer`` is ``railway`` or ``cloud``; ``cloud`` writes go through ``submit_check`` first and then ``submit``,
    which applies the cloud quota (``LOOP_CLOUD_MAX_TOTAL_BYTES``, default 32 MiB, and
    ``LOOP_CLOUD_MAX_FILES_PER_ROOT``, default 2000, counting cloud files written in the last
    ``LOOP_CLOUD_QUOTA_WINDOW_DAYS``, default 30, except processed requests) so Railway's own writes keep their
    headroom, and which decides
    "new file only" and the unprocessed-request limit in the same lock or transaction as the write.
"""

from __future__ import annotations

import hashlib
import io
import os
import re
import tarfile
import threading
import time
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass

from backend.scanner.loop import requests as req

ROOTS = ("workspace/dealer_logs/", "runs/", "mirror/", "requests/", "proposals/", "fix_cycles/", "config/",
         "findings/", "evidence/")
MAX_PATH = 200
MAX_FILE_BYTES = {"runs/": 2 * 1024 * 1024, "mirror/": 1024 * 1024, "evidence/": 1024 * 1024,
                  "workspace/dealer_logs/": 512 * 1024, "findings/": 64 * 1024, "proposals/": req.MAX_PROPOSAL_BYTES,
                  "requests/": 16 * 1024, "fix_cycles/": 64 * 1024, "config/": 4 * 1024}
MAX_TOTAL_BYTES = 256 * 1024 * 1024
MAX_EXPORT_BYTES = 48 * 1024 * 1024
RETAIN_FLEET_RUNS = 30
SESSION_LOG_FILES = ("summary.md", "location.md")
# Roots a cloud session may only create, never overwrite.
WRITE_ONCE_ROOTS = ("requests/", "proposals/")
DEFAULT_CLOUD_MAX_TOTAL_BYTES = 32 * 1024 * 1024
DEFAULT_CLOUD_MAX_FILES_PER_ROOT = 2000
# Only cloud files written within this many days count against the cloud quota
# (``LOOP_CLOUD_QUOTA_WINDOW_DAYS``), and processed requests (a ``.status.json`` beside them) never do.
DEFAULT_CLOUD_QUOTA_WINDOW_DAYS = 30
ERR_EXISTS = "exists"
ERR_TOO_MANY_REQUESTS = "too many unprocessed requests"
ERR_FULL = "store is full"
ERR_CLOUD_FULL = "session quota is full"
_COMPONENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


class StoreError(Exception):
    """A refused or failed store operation; the message never carries file content."""


@dataclass(frozen=True)
class Entry:
    path: str
    sha256: str
    size: int


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def path_ok(path) -> bool:
    if not isinstance(path, str) or not path or len(path) > MAX_PATH or path.endswith("/"):
        return False
    if not any(path.startswith(root) for root in ROOTS):
        return False
    return all(_COMPONENT_RE.fullmatch(part) is not None for part in path.split("/"))


def file_limit(path: str) -> int:
    for root, limit in MAX_FILE_BYTES.items():
        if path.startswith(root):
            return limit
    return 0


def prefix_ok(prefix) -> bool:
    return (isinstance(prefix, str) and len(prefix) <= MAX_PATH and any(prefix.startswith(r) for r in ROOTS)
            and ".." not in prefix and "//" not in prefix and "\\" not in prefix)


def check_put(path, data) -> None:
    if not path_ok(path):
        raise StoreError("path not allowed")
    if not isinstance(data, (bytes, bytearray)):
        raise StoreError("body must be bytes")
    if len(data) > file_limit(path):
        raise StoreError("file too large for its folder")


def submit_check(path: str, data: bytes, exists: bool) -> None:
    """What a cloud session may write: new request and proposal files (strictly parsed, never overwritten), its own
    summary and location notes, and findings. Everything else is Railway's. Raises ``StoreError``."""
    check_put(path, data)
    parts = path.split("/")
    try:
        if path.startswith("requests/"):
            name = parts[1][:-5] if parts[1].endswith(".json") else ""
            if len(parts) != 2 or not req.request_name_ok(name):
                raise StoreError("request name not allowed")
            if exists:
                raise StoreError("exists")
            req.parse_request(data)
        elif path.startswith("proposals/"):
            if len(parts) != 3 or not req.proposal_path_ok(path, parts[1]):
                raise StoreError("proposal path not allowed")
            if exists:
                raise StoreError("exists")
            req.parse_proposal(data, parts[1])
        elif path.startswith("workspace/dealer_logs/"):
            if len(parts) != 4 or parts[3] not in SESSION_LOG_FILES:
                raise StoreError("only summary.md and location.md are writable")
        elif path.startswith("findings/"):
            if len(parts) != 2 or not parts[1].endswith(".md"):
                raise StoreError("findings are .md files")
        else:
            raise StoreError("folder is not writable by a session")
    except req.ParseError as exc:
        raise StoreError("schema: " + str(exc)) from None


def _env_int(name: str, default: int) -> int:
    raw = (os.environ.get(name) or "").strip()
    try:
        v = int(raw) if raw else default
    except ValueError:
        return default
    return v if v > 0 else default


def cloud_max_total_bytes() -> int:
    return _env_int("LOOP_CLOUD_MAX_TOTAL_BYTES", DEFAULT_CLOUD_MAX_TOTAL_BYTES)


def cloud_max_files_per_root() -> int:
    return _env_int("LOOP_CLOUD_MAX_FILES_PER_ROOT", DEFAULT_CLOUD_MAX_FILES_PER_ROOT)


def cloud_quota_window_days() -> int:
    return _env_int("LOOP_CLOUD_QUOTA_WINDOW_DAYS", DEFAULT_CLOUD_QUOTA_WINDOW_DAYS)


def is_processed_request(path: str, has) -> bool:
    """A ``requests/<name>.json`` that Railway has answered (a ``.status.json`` beside it)."""
    return (path.startswith("requests/") and path.endswith(".json") and not path.endswith(".status.json")
            and has(path[:-5] + ".status.json"))


def root_of(path: str) -> str:
    for root in ROOTS:
        if path.startswith(root):
            return root
    return ""


def is_pending_request(path: str, has) -> bool:
    """A ``requests/<name>.json`` with no ``.status.json`` beside it; ``has(path)`` tells whether a path exists."""
    return (path.startswith("requests/") and path.endswith(".json") and not path.endswith(".status.json")
            and not has(path[:-5] + ".status.json"))


def _check_quota(*, total, cloud_total, cloud_root_files, old_size, old_counted, new_size, writer, is_new,
                 max_total, cloud_max_total, cloud_max_files) -> None:
    """``cloud_total`` / ``cloud_root_files``: the cloud files that count (written within the window, not a
    processed request); ``old_counted``: the file being replaced is one of them."""
    if total - old_size + new_size > max_total:
        raise StoreError(ERR_FULL)
    if writer != "cloud":
        return
    if cloud_total - (old_size if old_counted else 0) + new_size > cloud_max_total:
        raise StoreError(ERR_CLOUD_FULL)
    if is_new and cloud_root_files >= cloud_max_files:
        raise StoreError(ERR_CLOUD_FULL)


class MemStore:
    """In-memory store with the same rules as ``PgStore``."""

    def __init__(self, max_total: int = MAX_TOTAL_BYTES, cloud_max_total: int | None = None,
                 cloud_max_files: int | None = None, clock=time.time):
        self.files: dict = {}
        self.written_at: dict = {}  # path -> epoch seconds of the last write
        self.max_total = max_total
        self.cloud_max_total = cloud_max_total
        self.cloud_max_files = cloud_max_files
        self.clock = clock
        self._lock = threading.RLock()

    def _counts_for_cloud_quota(self, path: str, cutoff: float) -> bool:
        row = self.files.get(path)
        return (row is not None and row[1] == "cloud" and self.written_at.get(path, 0.0) >= cutoff
                and not is_processed_request(path, self.files.__contains__))

    def _cloud_limits(self) -> tuple[int, int]:
        return (self.cloud_max_total if self.cloud_max_total is not None else cloud_max_total_bytes(),
                self.cloud_max_files if self.cloud_max_files is not None else cloud_max_files_per_root())

    def get(self, path):
        row = self.files.get(path)
        return row[0] if row else None

    def exists(self, path) -> bool:
        return path in self.files

    def list(self, prefix=""):
        return [Entry(p, sha(b), len(b)) for p, (b, _w) in sorted(self.files.items()) if p.startswith(prefix)]

    def total_bytes(self) -> int:
        return sum(len(b) for b, _w in self.files.values())

    def put(self, path, data, writer="railway") -> bool:
        """Store ``data``; ``False`` when identical content is already there."""
        return self._write(path, data, writer, create_only=False, count_pending=False)

    def submit(self, path, data) -> bool:
        """A cloud session's write (after ``submit_check``): new-file-only roots, the unprocessed-request limit and
        the quotas are decided under the same lock as the write."""
        return self._write(path, data, "cloud", create_only=path.startswith(WRITE_ONCE_ROOTS),
                           count_pending=path.startswith("requests/"))

    def _write(self, path, data, writer, *, create_only, count_pending) -> bool:
        check_put(path, data)
        data = bytes(data)
        with self._lock:
            old = self.files.get(path)
            if old and create_only:
                raise StoreError(ERR_EXISTS)
            if old and old[0] == data:
                return False
            if count_pending and old is None:
                pending = sum(1 for p in self.files if is_pending_request(p, self.files.__contains__))
                if pending >= req.MAX_UNPROCESSED:
                    raise StoreError(ERR_TOO_MANY_REQUESTS)
            cloud_max_total, cloud_max_files = self._cloud_limits()
            root = root_of(path)
            now = self.clock()
            cutoff = now - cloud_quota_window_days() * 86400
            counted = [p for p in self.files if self._counts_for_cloud_quota(p, cutoff)]
            _check_quota(
                total=self.total_bytes(),
                cloud_total=sum(len(self.files[p][0]) for p in counted),
                cloud_root_files=sum(1 for p in counted if p.startswith(root)),
                old_size=len(old[0]) if old else 0, old_counted=path in counted,
                new_size=len(data), writer=writer, is_new=old is None, max_total=self.max_total,
                cloud_max_total=cloud_max_total, cloud_max_files=cloud_max_files)
            self.files[path] = (data, writer)
            self.written_at[path] = now
            return True

    def delete_prefix(self, prefix) -> int:
        if not prefix_ok(prefix):
            raise StoreError("prefix not allowed")
        with self._lock:
            gone = [p for p in self.files if p.startswith(prefix)]
            for p in gone:
                del self.files[p]
                self.written_at.pop(p, None)
        return len(gone)


# Arbitrary constant key for the loop_files write lock (pg_advisory_xact_lock, released at commit or rollback).
_WRITE_LOCK_KEY = 0x6C6F6F70  # "loop"
_PENDING_REQUESTS_SQL = (
    "SELECT COUNT(*) FROM public.loop_files r WHERE starts_with(r.path, 'requests/') AND r.path LIKE '%.json' "
    "AND r.path NOT LIKE '%.status.json' AND NOT EXISTS (SELECT 1 FROM public.loop_files s "
    "WHERE s.path = left(r.path, -5) || '.status.json')"
)


# A loop_files row (alias ``f``) that counts against the cloud quota; one %s: the window cut-off.
_COUNTED_SQL = (
    "f.writer = 'cloud' AND f.updated_at >= %s AND NOT (starts_with(f.path, 'requests/') "
    "AND f.path LIKE '%%.json' AND f.path NOT LIKE '%%.status.json' AND EXISTS (SELECT 1 FROM public.loop_files s "
    "WHERE s.path = left(f.path, -5) || '.status.json'))"
)


class PgStore:
    """Postgres store over ``loop_files``. ``connect`` returns a new psycopg connection (autocommit not required)."""

    def __init__(self, connect=None, max_total: int = MAX_TOTAL_BYTES, cloud_max_total: int | None = None,
                 cloud_max_files: int | None = None):
        if connect is None:
            from backend.db.connect import connect as _connect

            connect = _connect
        self._connect = connect
        self.max_total = max_total
        self.cloud_max_total = cloud_max_total
        self.cloud_max_files = cloud_max_files

    _cloud_limits = MemStore._cloud_limits

    def _run(self, sql, args=(), fetch="none"):
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, args)
                out = cur.fetchall() if fetch == "all" else (cur.fetchone() if fetch == "one" else None)
                rowcount = cur.rowcount
            conn.commit()
            return out, rowcount
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def get(self, path):
        row, _ = self._run("SELECT body FROM public.loop_files WHERE path = %s", (path,), "one")
        return bytes(row[0]) if row else None

    def exists(self, path) -> bool:
        row, _ = self._run("SELECT 1 FROM public.loop_files WHERE path = %s", (path,), "one")
        return row is not None

    def list(self, prefix=""):
        like = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        rows, _ = self._run("SELECT path, sha256, size FROM public.loop_files WHERE path LIKE %s ORDER BY path",
                            (like,), "all")
        return [Entry(r[0], r[1], r[2]) for r in rows]

    def total_bytes(self) -> int:
        row, _ = self._run("SELECT COALESCE(SUM(size), 0) FROM public.loop_files", (), "one")
        return int(row[0])

    def put(self, path, data, writer="railway") -> bool:
        return self._write(path, data, writer, create_only=False, count_pending=False)

    def submit(self, path, data) -> bool:
        """See ``MemStore.submit``: one transaction, serialized by a transaction-scoped advisory lock."""
        return self._write(path, data, "cloud", create_only=path.startswith(WRITE_ONCE_ROOTS),
                           count_pending=path.startswith("requests/"))

    def _write(self, path, data, writer, *, create_only, count_pending) -> bool:
        check_put(path, data)
        data = bytes(data)
        digest = sha(data)
        cloud_max_total, cloud_max_files = self._cloud_limits()
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                # Every write takes the same lock, so the size totals and counts below cannot move under it.
                cur.execute("SELECT pg_advisory_xact_lock(%s)", (_WRITE_LOCK_KEY,))
                cutoff = datetime.now(timezone.utc) - timedelta(days=cloud_quota_window_days())
                cur.execute(
                    "SELECT f.sha256, f.size, f.writer, (" + _COUNTED_SQL + ") FROM public.loop_files f "
                    "WHERE f.path = %s", (cutoff, path))
                row = cur.fetchone()
                if row and create_only:
                    raise StoreError(ERR_EXISTS)
                if row and row[0] == digest:
                    conn.commit()
                    return False
                if count_pending and row is None:
                    cur.execute(_PENDING_REQUESTS_SQL)
                    if int(cur.fetchone()[0]) >= req.MAX_UNPROCESSED:
                        raise StoreError(ERR_TOO_MANY_REQUESTS)
                root = root_of(path)
                cur.execute(
                    "SELECT COALESCE(SUM(f.size), 0), COALESCE(SUM(f.size) FILTER (WHERE " + _COUNTED_SQL + "), 0), "
                    "COUNT(*) FILTER (WHERE (" + _COUNTED_SQL + ") AND starts_with(f.path, %s)) "
                    "FROM public.loop_files f", (cutoff, cutoff, root))
                total, cloud_total, cloud_root_files = cur.fetchone()
                _check_quota(
                    total=int(total), cloud_total=int(cloud_total), cloud_root_files=int(cloud_root_files),
                    old_size=int(row[1]) if row else 0, old_counted=bool(row and row[3]),
                    new_size=len(data), writer=writer, is_new=row is None, max_total=self.max_total,
                    cloud_max_total=cloud_max_total, cloud_max_files=cloud_max_files)
                if create_only:
                    cur.execute(
                        "INSERT INTO public.loop_files (path, body, sha256, size, writer) VALUES (%s, %s, %s, %s, %s) "
                        "ON CONFLICT (path) DO NOTHING RETURNING path", (path, data, digest, len(data), writer))
                    if cur.fetchone() is None:
                        raise StoreError(ERR_EXISTS)
                else:
                    cur.execute(
                        "INSERT INTO public.loop_files (path, body, sha256, size, writer) VALUES (%s, %s, %s, %s, %s) "
                        "ON CONFLICT (path) DO UPDATE SET body = EXCLUDED.body, sha256 = EXCLUDED.sha256, "
                        "size = EXCLUDED.size, writer = EXCLUDED.writer, updated_at = now()",
                        (path, data, digest, len(data), writer))
            conn.commit()
            return True
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def delete_prefix(self, prefix) -> int:
        if not prefix_ok(prefix):
            raise StoreError("prefix not allowed")
        like = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        _, count = self._run("DELETE FROM public.loop_files WHERE path LIKE %s", (like,))
        return count


def prune_runs(store, keep: int = RETAIN_FLEET_RUNS) -> int:
    """Delete the oldest ``runs/fleet_*`` folders beyond ``keep``; returns how many were removed."""
    names = sorted({e.path.split("/")[1] for e in store.list("runs/fleet_") if e.path.count("/") >= 2})
    removed = 0
    for name in names[:-keep] if len(names) > keep else []:
        removed += store.delete_prefix("runs/" + name + "/")
    return removed


def export_tar(store, prefixes) -> bytes:
    """A gzip tar of every file under the given prefixes, at most ``MAX_EXPORT_BYTES`` of content."""
    buffer = io.BytesIO()
    total = 0
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for prefix in prefixes:
            for entry in store.list(prefix):
                data = store.get(entry.path)
                if data is None:
                    continue
                total += len(data)
                if total > MAX_EXPORT_BYTES:
                    raise StoreError("export too large; ask for a narrower prefix")
                info = tarfile.TarInfo(entry.path)
                info.size = len(data)
                info.mtime = 0
                tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()
