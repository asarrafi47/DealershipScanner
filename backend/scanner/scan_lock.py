"""
Simple PID-file lock so two full scanner runs never overlap on one host.

A stale lock (holder PID no longer alive, or an unreadable/empty file older
than a few seconds) is reclaimed automatically rather than wedging every future
run.
"""
from __future__ import annotations

import logging
import os
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from backend.scanner.constants import ROOT

logger = logging.getLogger("scanner")

def default_lock_path() -> Path:
    """One lock per *shard*: ``SCANNER_LOCK_PATH`` names this process's lock file.

    Unset, it is ``workspace/scanner.lock`` — one scanner per machine, the
    historical rule. Since 2026-09-28 the fleet runs several pipeline shards on
    one host (the scanner is CPU-bound in one interpreter, batch size past ~8
    buys nothing); each shard scans a disjoint roster under its own lock file.
    """
    raw = (os.environ.get("SCANNER_LOCK_PATH") or "").strip()
    if raw:
        p = Path(raw)
        return p if p.is_absolute() else ROOT / p
    return ROOT / "workspace" / "scanner.lock"


LOCK_PATH = default_lock_path()


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # Exists, just owned by someone else — still alive.
        return True
    except OSError:
        return False
    return True


def current_lock_holder(path: Path | None = None) -> int | None:
    """PID recorded in the lock file, or None if absent/unreadable."""
    lock_path = Path(path) if path else LOCK_PATH
    try:
        return int(lock_path.read_text().strip())
    except (ValueError, OSError):
        return None


# An empty or unreadable lock file younger than this is a lock being written, not a
# stale one: it counts as held. Older, it is the remnant of a crash and is reclaimed.
_UNREADABLE_GRACE_S = 5.0

# Depth of the reclaim guard held by this process (POSIX record locks are per process:
# taking it again and closing the inner descriptor would drop the outer lock).
_guard_depth = 0


def _tmp_name(lock_path: Path) -> Path:
    return lock_path.with_name(f".{lock_path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")


def _create_lock_exclusive(lock_path: Path) -> bool:
    """Atomically create the lock file, already holding this PID, iff it doesn't exist.

    The PID is written to a private temp file first and then hard-linked into
    place: ``link(2)`` fails when the target exists, so the existence check and
    the creation are one OS-level step, and the lock file is never visible empty
    (an empty file reads as "no holder" and would be reclaimed by a second
    process). Filesystems without hard links fall back to O_CREAT|O_EXCL plus a
    write, done under the reclaim guard (see ``_create_lock_exclusive_no_link``).
    """
    tmp = _tmp_name(lock_path)
    try:
        fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        try:
            os.write(fd, str(os.getpid()).encode())
        finally:
            os.close(fd)
        try:
            os.link(tmp, lock_path)
        except FileExistsError:
            return False
        except OSError:
            return _create_lock_exclusive_no_link(lock_path)
        return True
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


def _create_lock_exclusive_no_link(lock_path: Path) -> bool:
    """Create + write under the reclaim guard, so a reclaimer (which judges under the
    same guard) never sees the file between the two steps; a reader outside the
    guard treats a young empty file as held (``_UNREADABLE_GRACE_S``)."""
    with _reclaim_guard(lock_path):
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            return False
        try:
            os.write(fd, str(os.getpid()).encode())
        finally:
            os.close(fd)
        return True


@contextmanager
def _reclaim_guard(lock_path: Path):
    """Serialize stale reclaims, releases and no-link creates for one lock file.

    An exclusive ``lockf`` on ``<lock>.guard`` (opened read-write, which record locks
    need, also over NFS). The kernel drops it when the process dies, so a crash
    cannot wedge later runs. Never raises: where the guard cannot be taken (no
    ``fcntl``, a filesystem without locks) the section runs unguarded, as the lock
    did before the guard existed, with one warning.
    """
    global _guard_depth
    if _guard_depth:
        _guard_depth += 1
        try:
            yield
        finally:
            _guard_depth -= 1
        return
    fd = None
    try:
        import fcntl

        fd = os.open(lock_path.with_name(lock_path.name + ".guard"), os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.lockf(fd, fcntl.LOCK_EX)
    except (ImportError, OSError) as exc:
        logger.warning("scan lock guard unavailable for %s (%s); continuing without it", lock_path, exc)
        if fd is not None:
            os.close(fd)
            fd = None
    _guard_depth += 1
    try:
        yield
    finally:
        _guard_depth -= 1
        if fd is not None:
            os.close(fd)  # closing the descriptor releases the lock


def _replace_stale(lock_path: Path) -> bool:
    """Swap this PID in for a stale lock file in one ``rename(2)``.

    The path is never missing or empty while it happens, so a process that
    creates a free lock (``link(2)``) cannot slip in between, and a lock another
    process has just taken is never deleted (the previous read, unlink, create
    sequence could remove it and leave two holders).
    """
    tmp = _tmp_name(lock_path)
    try:
        fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        try:
            os.write(fd, str(os.getpid()).encode())
        finally:
            os.close(fd)
        os.replace(tmp, lock_path)
        return True
    except OSError:
        try:
            tmp.unlink()
        except OSError:
            pass
        return False


def _remove_dead_temp_files(lock_path: Path) -> None:
    """Delete ``.<lock>.<pid>.<hex>.tmp`` files left by processes that died mid-create."""
    prefix = f".{lock_path.name}."
    try:
        candidates = list(lock_path.parent.glob(f"{prefix}*.tmp"))
    except OSError:
        return
    for tmp in candidates:
        pid_text = tmp.name[len(prefix):].split(".", 1)[0]
        if not pid_text.isdigit():
            continue
        pid = int(pid_text)
        if pid != os.getpid() and not _pid_alive(pid):
            try:
                tmp.unlink()
            except OSError:
                pass


def _is_held_by_another(lock_path: Path) -> bool:
    """A live other PID, or an empty/unreadable file young enough to be mid-write."""
    pid = current_lock_holder(lock_path)
    if pid:
        return pid != os.getpid() and _pid_alive(pid)
    try:
        age = time.time() - lock_path.stat().st_mtime
    except OSError:
        return False  # gone: free to race for
    return age < _UNREADABLE_GRACE_S


def acquire_scan_lock(path: Path | None = None) -> bool:
    """
    Claim the scanner run lock for this process.

    Returns True once acquired (including reclaiming a stale lock). Returns
    False when another *live* process already holds it — caller should refuse
    to start a second concurrent scan.
    """
    lock_path = Path(path) if path else LOCK_PATH
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    if _create_lock_exclusive(lock_path):
        return True

    # A lock file already exists. Only reclaim it if its recorded holder is
    # gone — otherwise another live process legitimately owns it.
    if _is_held_by_another(lock_path):
        return False

    with _reclaim_guard(lock_path):
        _remove_dead_temp_files(lock_path)
        # Judge again under the guard: another reclaimer may have finished first.
        if not lock_path.exists():
            return _create_lock_exclusive(lock_path)
        if _is_held_by_another(lock_path):
            return False
        return _replace_stale(lock_path)


def release_scan_lock(path: Path | None = None) -> None:
    """Release the lock, but only if this process is still the recorded holder.

    Under the reclaim guard, so a reclaim never sees the path vanish between
    judging the old file and replacing it.
    """
    lock_path = Path(path) if path else LOCK_PATH
    try:
        if not lock_path.is_file():
            return
        with _reclaim_guard(lock_path):
            if current_lock_holder(lock_path) == os.getpid():
                lock_path.unlink()
    except OSError:
        logger.warning("Failed to release scan lock at %s", lock_path)
