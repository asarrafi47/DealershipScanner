"""
Simple PID-file lock so two full scanner runs never overlap on one host.

A stale lock (holder PID no longer alive, or an unreadable/empty file) is
reclaimed automatically rather than wedging every future run.
"""
from __future__ import annotations

import logging
import os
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


def _create_lock_exclusive(lock_path: Path) -> bool:
    """Atomically create the lock file, already holding this PID, iff it doesn't exist.

    The PID is written to a private temp file first and then hard-linked into
    place: ``link(2)`` fails when the target exists, so the existence check and
    the creation are one OS-level step, and the lock file is never visible empty
    (an empty file reads as "no holder" and would be reclaimed by a second
    process). Filesystems without hard links fall back to O_CREAT|O_EXCL.
    """
    tmp = lock_path.with_name(f".{lock_path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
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
    """Serialize stale-lock reclaims for one directory (``flock`` on the directory).

    Only the slow path takes it; creating a free lock never does. The kernel drops
    it when the process dies, so a crash mid-reclaim cannot wedge later runs.
    """
    try:
        import fcntl
    except ImportError:  # pragma: no cover - not a POSIX host
        yield
        return
    fd = os.open(lock_path.parent, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)  # closing the descriptor releases the flock


def _replace_stale(lock_path: Path) -> bool:
    """Swap this PID in for a stale lock file in one ``rename(2)``.

    The path is never missing or empty while it happens, so a process that
    creates a free lock (``link(2)``) cannot slip in between, and a lock another
    process has just taken is never deleted (the previous read, unlink, create
    sequence could remove it and leave two holders).
    """
    tmp = lock_path.with_name(f".{lock_path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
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


def _holder_is_live_other(pid: int | None) -> bool:
    return bool(pid) and pid != os.getpid() and _pid_alive(pid)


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
    if _holder_is_live_other(current_lock_holder(lock_path)):
        return False

    with _reclaim_guard(lock_path):
        # Judge again under the guard: another reclaimer may have finished first.
        if not lock_path.exists():
            return _create_lock_exclusive(lock_path)
        if _holder_is_live_other(current_lock_holder(lock_path)):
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
