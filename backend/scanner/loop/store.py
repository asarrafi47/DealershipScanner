"""The scan loop's file store: a virtual file tree in the Railway database (table ``loop_files``, V032).

Railway publishes dealer logs, run bundles, the recipe mirror, statuses and ``fix_cycles/`` into it. Cloud sessions
read it and submit requests, proposals and their own dealer notes through ``/api/loop`` (``backend/routes/loop_api.py``).
Nothing in git, nothing on a public host.

Two implementations share one interface: ``MemStore`` (tests, offline tools) and ``PgStore`` (Postgres).

Rules enforced here, not in the callers:
  * ``path_ok``: only the roots in ``ROOTS``, safe components, no ``..``, at most 200 characters.
  * ``MAX_FILE_BYTES`` per file by root, ``MAX_TOTAL_BYTES`` for the whole table (a put that would pass it is refused).
  * ``writer`` is ``railway`` or ``cloud``; ``cloud`` writes go through ``submit_check`` first.
  * ``cloud`` writes also have a quota of their own (``CLOUD_MAX_TOTAL_BYTES`` in all and ``CLOUD_MAX_FILES_PER_ROOT``
    files per root, counted from the ``writer`` column), so session files can never use up the room Railway's own
    publisher needs. ``delete_cloud`` frees it (``ops_publish.py prune-cloud``).
  * ``config/roster.json`` (published by the Railway tick) lists the dealer ids; when it exists a session can only
    file proposals and dealer notes for those ids.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import tarfile
import time
from dataclasses import dataclass

from backend.scanner.loop import requests as req

ROOTS = ("workspace/dealer_logs/", "runs/", "mirror/", "requests/", "proposals/", "fix_cycles/", "config/",
         "findings/", "evidence/")
MAX_PATH = 200
ROSTER_PATH = "config/roster.json"
MAX_FILE_BYTES = {"runs/": 2 * 1024 * 1024, "mirror/": 1024 * 1024, "evidence/": 1024 * 1024,
                  "workspace/dealer_logs/": 512 * 1024, "findings/": 64 * 1024, "proposals/": req.MAX_PROPOSAL_BYTES,
                  "requests/": 16 * 1024, "fix_cycles/": 64 * 1024,
                  ROSTER_PATH: 256 * 1024,  # before "config/": file_limit takes the first prefix that matches
                  "config/": 4 * 1024}
MAX_TOTAL_BYTES = 256 * 1024 * 1024
MAX_EXPORT_BYTES = 48 * 1024 * 1024
# What cloud sessions may hold in all (kept below MAX_EXPORT_BYTES, so their files alone can never make an export too
# large) and how many files per root; Railway's own writes only count against MAX_TOTAL_BYTES.
CLOUD_MAX_TOTAL_BYTES = 32 * 1024 * 1024
CLOUD_MAX_FILES_PER_ROOT = 4000
QUOTA_FULL = "session quota is full"
STORE_FULL = "store is full"
RETAIN_FLEET_RUNS = 30
RETAIN_REQUESTED_RUNS = 60
SESSION_LOG_FILES = ("summary.md", "location.md")
LEARNING_DIR = "_learning"  # workspace/dealer_logs/_learning/: the rolled-up lessons, written by Railway only
_COMPONENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
_PARTIAL_COMPONENT_RE = re.compile(r"^[A-Za-z0-9._-]{0,100}$")  # the last part of a prefix: empty or cut short


class StoreError(Exception):
    """A refused or failed store operation; the message never carries file content."""


class QuotaError(StoreError):
    """A size quota (the whole store, or the part cloud sessions may use) is used up."""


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
    parts = path.split("/")
    return all(_COMPONENT_RE.fullmatch(part) is not None or _is_learning_dir(parts, i) for i, part in enumerate(parts))


def _is_learning_dir(parts, index) -> bool:
    """The one component that may start with an underscore: ``workspace/dealer_logs/_learning/<file>``."""
    return index == 2 and len(parts) == 4 and parts[:2] == ["workspace", "dealer_logs"] and parts[2] == LEARNING_DIR


def file_limit(path: str) -> int:
    for root, limit in MAX_FILE_BYTES.items():
        if path.startswith(root):
            return limit
    return 0


def prefix_ok(prefix) -> bool:
    """A root plus whole path components, optionally ending in a partial one (``runs/fleet_``); same characters as
    ``path_ok``, so no NUL, ``%``, space or backslash can reach a query."""
    if not (isinstance(prefix, str) and len(prefix) <= MAX_PATH and any(prefix.startswith(r) for r in ROOTS)
            and ".." not in prefix and "//" not in prefix and "\\" not in prefix):
        return False
    parts = prefix.split("/")
    whole = all(_COMPONENT_RE.fullmatch(part) is not None or _is_learning_dir(parts, i)
                for i, part in enumerate(parts[:-1]))
    return whole and _PARTIAL_COMPONENT_RE.fullmatch(parts[-1]) is not None


def check_put(path, data) -> None:
    if not path_ok(path):
        raise StoreError("path not allowed")
    if not isinstance(data, (bytes, bytearray)):
        raise StoreError("body must be bytes")
    if len(data) > file_limit(path):
        raise StoreError("file too large for its folder")


def roster_bytes(dealer_ids) -> bytes:
    """The bytes of ``config/roster.json``: the sorted dealer ids the Railway tick knows."""
    return (json.dumps({"schema": 1, "dealers": sorted(set(dealer_ids))}, separators=(",", ":")) + "\n").encode("utf-8")


def load_roster(store):
    """The set of dealer ids in ``config/roster.json``, or ``None`` when none is published or it cannot be read (no
    roster, no restriction)."""
    raw = store.get(ROSTER_PATH)
    if raw is None:
        return None
    try:
        doc = json.loads(bytes(raw).decode("utf-8"))
        ids = doc["dealers"]
    except (ValueError, KeyError, TypeError, UnicodeDecodeError, RecursionError):
        return None
    if not isinstance(ids, list) or not all(isinstance(i, str) for i in ids):
        return None
    return frozenset(ids)


def submit_check(path: str, data: bytes, exists: bool, roster=None) -> None:
    """What a cloud session may write: new request and proposal files (strictly parsed, never overwritten), its own
    summary and location notes, and findings. Everything else is Railway's. Raises ``StoreError``.

    ``roster`` (from ``load_roster``): when given, proposals and dealer notes must name a dealer in it."""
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
            if roster is not None and parts[1] not in roster:
                raise StoreError("unknown dealer")
        elif path.startswith("workspace/dealer_logs/"):
            if len(parts) != 4 or parts[2] == LEARNING_DIR or parts[3] not in SESSION_LOG_FILES:
                raise StoreError("only summary.md and location.md are writable")
            if roster is not None and parts[2] not in roster:
                raise StoreError("unknown dealer")
        elif path.startswith("findings/"):
            if len(parts) != 2 or not parts[1].endswith(".md"):
                raise StoreError("findings are .md files")
        else:
            raise StoreError("folder is not writable by a session")
    except req.ParseError as exc:
        raise StoreError("schema: " + str(exc)) from None


def root_of(path: str) -> str:
    for root in ROOTS:
        if path.startswith(root):
            return root
    return ""


def check_cloud_quota(*, cloud_bytes: int, root_files: int, replacing_size: int, replacing_cloud: bool, new_size: int,
                      max_bytes: int, max_files: int) -> None:
    """Raise ``QuotaError`` when one more cloud write would pass the session quota.

    ``cloud_bytes`` and ``root_files`` are what cloud sessions already hold (in all, and under the file's root);
    ``replacing_*`` describe the row the write replaces (a file a session rewrites does not count twice)."""
    if cloud_bytes - (replacing_size if replacing_cloud else 0) + new_size > max_bytes:
        raise QuotaError(QUOTA_FULL)
    if not replacing_cloud and root_files >= max_files:
        raise QuotaError(QUOTA_FULL)


def _like(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


class MemStore:
    """In-memory store with the same rules as ``PgStore``."""

    def __init__(self, max_total: int = MAX_TOTAL_BYTES, cloud_max_total: int = CLOUD_MAX_TOTAL_BYTES,
                 cloud_max_files: int = CLOUD_MAX_FILES_PER_ROOT, clock=time.time):
        self.files: dict = {}
        self.written_at: dict = {}  # path -> epoch seconds of the last write
        self.max_total = max_total
        self.cloud_max_total = cloud_max_total
        self.cloud_max_files = cloud_max_files
        self.clock = clock

    def get(self, path):
        row = self.files.get(path)
        return row[0] if row else None

    def exists(self, path) -> bool:
        return path in self.files

    def list(self, prefix=""):
        return [Entry(p, sha(b), len(b)) for p, (b, _w) in sorted(self.files.items()) if p.startswith(prefix)]

    def read_prefix(self, prefix) -> list:
        """``[(path, bytes)]`` of everything under ``prefix``, in path order."""
        return [(p, b) for p, (b, _w) in sorted(self.files.items()) if p.startswith(prefix)]

    def total_bytes(self) -> int:
        return sum(len(b) for b, _w in self.files.values())

    def pending_request_count(self) -> int:
        """Request files that have no ``.status.json`` beside them yet."""
        return sum(1 for p in self.files if _is_request_file(p) and (p[:-5] + ".status.json") not in self.files)

    def _check_write(self, path, data, writer, old) -> None:
        if self.total_bytes() - (len(old[0]) if old else 0) + len(data) > self.max_total:
            raise QuotaError(STORE_FULL)
        if writer == "cloud":
            root = root_of(path)
            cloud = [(p, len(b)) for p, (b, w) in self.files.items() if w == "cloud"]
            check_cloud_quota(
                cloud_bytes=sum(n for _p, n in cloud), root_files=sum(1 for p, _n in cloud if p.startswith(root)),
                replacing_size=len(old[0]) if old else 0, replacing_cloud=bool(old and old[1] == "cloud"),
                new_size=len(data), max_bytes=self.cloud_max_total, max_files=self.cloud_max_files)

    def put(self, path, data, writer="railway") -> bool:
        """Store ``data``; ``False`` when identical content is already there."""
        check_put(path, data)
        data = bytes(data)
        old = self.files.get(path)
        if old and old[0] == data:
            return False
        self._check_write(path, data, writer, old)
        self.files[path] = (data, writer)
        self.written_at[path] = self.clock()
        return True

    def put_new(self, path, data, writer="cloud") -> bool:
        """``put`` for a file that must not exist yet (requests, proposals): ``StoreError("exists")`` otherwise."""
        check_put(path, data)
        if path in self.files:
            raise StoreError("exists")
        return self.put(path, data, writer)

    def delete_prefix(self, prefix) -> int:
        if not prefix_ok(prefix):
            raise StoreError("prefix not allowed")
        gone = [p for p in self.files if p.startswith(prefix)]
        for p in gone:
            del self.files[p]
            self.written_at.pop(p, None)
        return len(gone)

    def cloud_entries(self, prefix, older_than_days=None) -> list:
        """The files under ``prefix`` that a cloud session wrote (and, with ``older_than_days``, not within that many days)."""
        cutoff = None if not older_than_days else self.clock() - older_than_days * 86400
        return [Entry(p, sha(b), len(b)) for p, (b, w) in sorted(self.files.items())
                if p.startswith(prefix) and w == "cloud" and (cutoff is None or self.written_at.get(p, 0) < cutoff)]

    def delete_cloud(self, prefix, older_than_days=None) -> int:
        """Delete what ``cloud_entries`` lists; Railway's own files are never touched."""
        if not prefix_ok(prefix):
            raise StoreError("prefix not allowed")
        gone = [e.path for e in self.cloud_entries(prefix, older_than_days)]
        for p in gone:
            del self.files[p]
            self.written_at.pop(p, None)
        return len(gone)


def _is_request_file(path: str) -> bool:
    """``requests/<name>.json``, not a ``.status.json``."""
    return path.startswith("requests/") and path.endswith(".json") and not path.endswith(".status.json")


class PgStore:
    """Postgres store over ``loop_files``. ``connect`` returns a new psycopg connection (autocommit not required)."""

    def __init__(self, connect=None, max_total: int = MAX_TOTAL_BYTES, cloud_max_total: int = CLOUD_MAX_TOTAL_BYTES,
                 cloud_max_files: int = CLOUD_MAX_FILES_PER_ROOT):
        if connect is None:
            from backend.db.connect import connect as _connect

            connect = _connect
        self._connect = connect
        self.max_total = max_total
        self.cloud_max_total = cloud_max_total
        self.cloud_max_files = cloud_max_files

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
        rows, _ = self._run("SELECT path, sha256, size FROM public.loop_files WHERE path LIKE %s ORDER BY path",
                            (_like(prefix),), "all")
        return [Entry(r[0], r[1], r[2]) for r in rows]

    def read_prefix(self, prefix) -> list:
        """``[(path, bytes)]`` of everything under ``prefix``: one query, not one per file."""
        rows, _ = self._run("SELECT path, body FROM public.loop_files WHERE path LIKE %s ORDER BY path",
                            (_like(prefix),), "all")
        return [(r[0], bytes(r[1])) for r in rows]

    def total_bytes(self) -> int:
        row, _ = self._run("SELECT COALESCE(SUM(size), 0) FROM public.loop_files", (), "one")
        return int(row[0])

    def pending_request_count(self) -> int:
        """Request files that have no ``.status.json`` beside them yet, counted in one query."""
        row, _ = self._run(
            "SELECT COUNT(*) FROM public.loop_files r WHERE left(r.path, 9) = 'requests/' "
            "AND right(r.path, 5) = '.json' AND right(r.path, 12) <> '.status.json' "
            "AND NOT EXISTS (SELECT 1 FROM public.loop_files s WHERE s.path = left(r.path, -5) || '.status.json')",
            (), "one")
        return int(row[0])

    def _check_write(self, path, size, writer, old) -> None:
        """``old``: ``(size, writer)`` of the row being replaced, or ``None``."""
        if self.total_bytes() - (old[0] if old else 0) + size > self.max_total:
            raise QuotaError(STORE_FULL)
        if writer == "cloud":
            used, _ = self._run("SELECT COALESCE(SUM(size), 0) FROM public.loop_files WHERE writer = 'cloud'", (), "one")
            files, _ = self._run("SELECT COUNT(*) FROM public.loop_files WHERE writer = 'cloud' AND path LIKE %s",
                                 (_like(root_of(path)),), "one")
            check_cloud_quota(
                cloud_bytes=int(used[0]), root_files=int(files[0]), replacing_size=old[0] if old else 0,
                replacing_cloud=bool(old and old[1] == "cloud"), new_size=size,
                max_bytes=self.cloud_max_total, max_files=self.cloud_max_files)

    def put(self, path, data, writer="railway") -> bool:
        check_put(path, data)
        data = bytes(data)
        digest = sha(data)
        row, _ = self._run("SELECT sha256, size, writer FROM public.loop_files WHERE path = %s", (path,), "one")
        if row and row[0] == digest:
            return False
        self._check_write(path, len(data), writer, (row[1], row[2]) if row else None)
        self._run(
            "INSERT INTO public.loop_files (path, body, sha256, size, writer) VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (path) DO UPDATE SET body = EXCLUDED.body, sha256 = EXCLUDED.sha256, size = EXCLUDED.size, "
            "writer = EXCLUDED.writer, updated_at = now()", (path, data, digest, len(data), writer))
        return True

    def put_new(self, path, data, writer="cloud") -> bool:
        """Insert a file that must not exist yet; the database decides a race: ``StoreError("exists")`` when it lost."""
        check_put(path, data)
        data = bytes(data)
        self._check_write(path, len(data), writer, None)
        _, count = self._run(
            "INSERT INTO public.loop_files (path, body, sha256, size, writer) VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (path) DO NOTHING", (path, data, sha(data), len(data), writer))
        if count != 1:
            raise StoreError("exists")
        return True

    def delete_prefix(self, prefix) -> int:
        if not prefix_ok(prefix):
            raise StoreError("prefix not allowed")
        _, count = self._run("DELETE FROM public.loop_files WHERE path LIKE %s", (_like(prefix),))
        return count

    def cloud_entries(self, prefix, older_than_days=None) -> list:
        """The files under ``prefix`` that a cloud session wrote (and, with ``older_than_days``, not within that many days)."""
        sql = "SELECT path, sha256, size FROM public.loop_files WHERE path LIKE %s AND writer = 'cloud'"
        args = [_like(prefix)]
        if older_than_days:
            sql += " AND updated_at < now() - make_interval(days => %s)"
            args.append(int(older_than_days))
        rows, _ = self._run(sql + " ORDER BY path", tuple(args), "all")
        return [Entry(r[0], r[1], r[2]) for r in rows]

    def delete_cloud(self, prefix, older_than_days=None) -> int:
        """Delete what ``cloud_entries`` lists; Railway's own files are never touched."""
        if not prefix_ok(prefix):
            raise StoreError("prefix not allowed")
        sql = "DELETE FROM public.loop_files WHERE path LIKE %s AND writer = 'cloud'"
        args = [_like(prefix)]
        if older_than_days:
            sql += " AND updated_at < now() - make_interval(days => %s)"
            args.append(int(older_than_days))
        _, count = self._run(sql, tuple(args))
        return count


def _run_kind(store, name: str) -> str:
    """``requested`` for a run whose manifest says so; every other or unreadable run counts as a fleet run."""
    raw = store.get("runs/" + name + "/MANIFEST.json")
    try:
        kind = json.loads(bytes(raw).decode("utf-8")).get("kind") if raw is not None else None
    except (ValueError, AttributeError, UnicodeDecodeError, RecursionError):
        kind = None
    return "requested" if kind == "requested" else "fleet"


def prune_runs(store, keep: int = RETAIN_FLEET_RUNS, keep_requested: int = RETAIN_REQUESTED_RUNS) -> int:
    """Delete the oldest ``runs/fleet_*`` folders beyond ``keep`` fleet runs and beyond ``keep_requested`` requested
    runs (counted apart, so ad-hoc rescans never push a nightly bundle out); returns how many were removed."""
    names = sorted({e.path.split("/")[1] for e in store.list("runs/fleet_") if e.path.count("/") >= 2})
    if len(names) <= min(keep, keep_requested):
        return 0
    by_kind: dict = {"fleet": [], "requested": []}
    for name in names:
        by_kind[_run_kind(store, name)].append(name)
    removed = 0
    for kind, limit in (("fleet", keep), ("requested", keep_requested)):
        kept = by_kind[kind]
        for name in kept[:-limit] if len(kept) > limit else []:
            removed += store.delete_prefix("runs/" + name + "/")
    return removed


def export_tar(store, prefixes) -> bytes:
    """A gzip tar of every file under the given prefixes, at most ``MAX_EXPORT_BYTES`` of content.

    Two store calls per prefix, however many files it holds: the listing (sizes only, so an export that is too large
    is refused before any body is read) and one read of the bodies. A path under two prefixes is added once."""
    buffer = io.BytesIO()
    total = 0
    seen = set()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for prefix in dict.fromkeys(prefixes):
            entries = [e for e in store.list(prefix) if e.path not in seen]
            if total + sum(e.size for e in entries) > MAX_EXPORT_BYTES:
                raise StoreError("export too large; ask for a narrower prefix")
            for path, data in store.read_prefix(prefix):
                if path in seen:
                    continue
                total += len(data)
                if total > MAX_EXPORT_BYTES:
                    raise StoreError("export too large; ask for a narrower prefix")
                seen.add(path)
                info = tarfile.TarInfo(path)
                info.size = len(data)
                info.mtime = 0
                tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()
