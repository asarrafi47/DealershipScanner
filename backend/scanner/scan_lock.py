"""
Simple PID-file lock so two full scanner runs never overlap on one host.

A stale lock (holder PID no longer alive, or an unreadable/empty file) is
reclaimed automatically rather than wedging every future run.

Two processes must never both believe they hold one lock file, so:

* the file is published already holding its PID (written to a private temp file
  and hard-linked into place, which fails if the lock exists), so another
  starter never sees it empty and mistakes a live lock for a stale one;
* an empty or unparsable file younger than a few seconds is treated as held
  (a writer that does not use the link publish, or a half-written file);
* reclaiming a stale lock happens under a short ``flock`` on ``<lock>.reclaim``
  and re-reads the holder inside it, so two reclaimers cannot both unlink and
  recreate, and one cannot delete the fresh lock the other just wrote.
"""
from __future__ import annotations

import logging
import os
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

try:  # POSIX only; without it the reclaim runs unguarded, as it did before.
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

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


# An empty/unparsable lock file this young is someone's lock being written, not a stale one.
_FRESH_UNREADABLE_LOCK_SEC = 5.0
# How long a starter waits for another starter's reclaim before refusing to start.
_RECLAIM_GUARD_WAIT_SEC = 5.0


def _create_lock_exclusive(lock_path: Path) -> bool:
    """Atomically create the lock file, already holding our PID, iff it doesn't exist.

    The PID goes into a private temp file in the same directory, which is then
    hard-linked to ``lock_path``: ``link`` fails with ``FileExistsError`` when
    the lock exists, and the lock is never visible empty. Filesystems without
    hard links fall back to ``O_CREAT|O_EXCL`` then write.
    """
    fd, tmp_name = tempfile.mkstemp(dir=lock_path.parent, prefix=f".{lock_path.name}.")
    try:
        try:
            os.write(fd, str(os.getpid()).encode())
            os.fchmod(fd, 0o644)
        finally:
            os.close(fd)
        try:
            os.link(tmp_name, lock_path)
        except FileExistsError:
            return False
        except OSError:
            return _create_lock_excl_then_write(lock_path)
        return True
    finally:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass


def _create_lock_excl_then_write(lock_path: Path) -> bool:
    try:
        fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except FileExistsError:
        return False
    try:
        os.write(fd, str(os.getpid()).encode())
    finally:
        os.close(fd)
    return True


def _lock_file_is_fresh(lock_path: Path) -> bool:
    try:
        age = time.time() - lock_path.stat().st_mtime
    except OSError:
        return False
    return 0 <= age < _FRESH_UNREADABLE_LOCK_SEC


@contextmanager
def _reclaim_guard(lock_path: Path) -> Iterator[bool]:
    """Serialize stale-lock reclaim between processes; yields False if the guard could not be taken.

    The kernel drops an ``flock`` when its holder dies, so a crashed reclaimer
    cannot leave the guard stuck. The guard file itself is never unlinked.
    """
    if fcntl is None:  # pragma: no cover
        yield True
        return
    fd = os.open(lock_path.with_name(lock_path.name + ".reclaim"), os.O_CREAT | os.O_RDWR, 0o644)
    got = False
    try:
        deadline = time.monotonic() + _RECLAIM_GUARD_WAIT_SEC
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                got = True
                break
            except OSError:
                if time.monotonic() >= deadline:
                    break
                time.sleep(0.02)
        yield got
    finally:
        os.close(fd)  # closing the descriptor releases the flock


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
    # gone — otherwise another live process legitimately owns it. The check,
    # the unlink and the re-create run under the reclaim guard, so the holder is
    # re-read inside it: a competing reclaimer's fresh lock is never unlinked.
    with _reclaim_guard(lock_path) as guarded:
        if not guarded:
            return False
        held_pid = current_lock_holder(lock_path)
        if held_pid and held_pid != os.getpid() and _pid_alive(held_pid):
            return False
        if held_pid is None and _lock_file_is_fresh(lock_path):
            return False  # empty/unparsable but brand new: its writer is mid-start

        try:
            lock_path.unlink()
        except OSError:
            pass

        # Re-attempt the atomic create. A starter that does not take the guard
        # (the first create above) can still win here; then it holds a
        # freshly-written, live-PID lock and we lose fairly.
        return _create_lock_exclusive(lock_path)


def release_scan_lock(path: Path | None = None) -> None:
    """Release the lock, but only if this process is still the recorded holder."""
    lock_path = Path(path) if path else LOCK_PATH
    try:
        if lock_path.is_file() and current_lock_holder(lock_path) == os.getpid():
            lock_path.unlink()
    except OSError:
        logger.warning("Failed to release scan lock at %s", lock_path)
