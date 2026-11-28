"""The scanner lock has at most one holder, also while it is being created or reclaimed."""
from __future__ import annotations

import multiprocessing as mp
import os
import subprocess
import sys
import time

import pytest

import backend.scanner.scan_lock as scan_lock

_fork = pytest.mark.skipif(sys.platform == "win32", reason="needs fork")


def _dead_pid() -> int:
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    return p.pid


@pytest.fixture()
def other_live_pid():
    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    yield p.pid
    p.kill()
    p.wait()


def _no_hard_links() -> None:
    def _link(src, dst, *a, **k):
        raise PermissionError(1, "Operation not permitted")

    scan_lock.os.link = _link


def _slow_writer(path: str, q, no_link: bool = False) -> None:
    if no_link:
        _no_hard_links()
    real_write = os.write
    calls = []

    def _write(fd, data):
        calls.append(fd)
        # A slow disk between creating the lock and recording the PID. Without hard
        # links the first write goes to the discarded temp file; the lock's is the next.
        if len(calls) >= (2 if no_link else 1):
            time.sleep(0.5)
        return real_write(fd, data)

    scan_lock.os.write = _write
    q.put(("slow", scan_lock.acquire_scan_lock(scan_lock.Path(path))))


def _prompt_taker(path: str, q, no_link: bool = False) -> None:
    if no_link:
        _no_hard_links()
    time.sleep(0.2)
    q.put(("prompt", scan_lock.acquire_scan_lock(scan_lock.Path(path))))


def _stale_reclaimer(path: str, barrier, q) -> None:
    barrier.wait()
    q.put(scan_lock.acquire_scan_lock(scan_lock.Path(path)))
    time.sleep(1.0)  # stay alive so the winner's PID is live while the others decide


@_fork
@pytest.mark.parametrize("no_link", [False, True], ids=["hard_links", "no_hard_links"])
def test_lock_being_created_is_never_seen_empty_by_a_second_process(tmp_path, no_link):
    lock = tmp_path / "scan.lock"
    ctx = mp.get_context("fork")
    q = ctx.Queue()
    procs = [ctx.Process(target=_slow_writer, args=(str(lock), q, no_link)),
             ctx.Process(target=_prompt_taker, args=(str(lock), q, no_link))]
    for p in procs:
        p.start()
    for p in procs:
        p.join(10)
    results = dict(q.get(timeout=5) for _ in procs)
    assert sum(results.values()) == 1, results


def test_reclaim_does_not_remove_a_lock_another_process_just_took(tmp_path, monkeypatch, other_live_pid):
    """Two processes find the same stale lock; the other one reclaims it first."""
    lock = tmp_path / "scan.lock"
    lock.write_text(str(_dead_pid()))
    real_alive = scan_lock._pid_alive
    calls = []

    def _alive(pid):
        if not calls:
            # This process has read the stale PID; meanwhile the other process
            # completes its own reclaim and now holds the lock with its live PID.
            lock.unlink()
            lock.write_text(str(other_live_pid))
        calls.append(pid)
        return real_alive(pid)

    monkeypatch.setattr(scan_lock, "_pid_alive", _alive)
    assert scan_lock.acquire_scan_lock(lock) is False
    assert scan_lock.current_lock_holder(lock) == other_live_pid


@_fork
def test_many_processes_reclaiming_one_stale_lock_elect_one_holder(tmp_path):
    for _ in range(5):
        lock = tmp_path / "scan.lock"
        lock.write_text(str(_dead_pid()))
        ctx = mp.get_context("fork")
        q = ctx.Queue()
        n = 6
        barrier = ctx.Barrier(n)
        procs = [ctx.Process(target=_stale_reclaimer, args=(str(lock), barrier, q)) for _ in range(n)]
        for p in procs:
            p.start()
        wins = [q.get(timeout=10) for _ in procs]
        for p in procs:
            p.join(10)
        assert sum(wins) == 1, wins
        lock.unlink()


def test_stale_and_empty_locks_are_still_reclaimed(tmp_path):
    lock = tmp_path / "scan.lock"
    lock.write_text(str(_dead_pid()))
    assert scan_lock.acquire_scan_lock(lock)
    assert scan_lock.current_lock_holder(lock) == os.getpid()
    scan_lock.release_scan_lock(lock)
    lock.write_text("")
    old = time.time() - 60
    os.utime(lock, (old, old))  # an empty file left by a crash a minute ago
    assert scan_lock.acquire_scan_lock(lock)
    scan_lock.release_scan_lock(lock)
    assert not lock.exists()


def test_live_holder_is_respected_and_no_temp_files_are_left(tmp_path, other_live_pid):
    lock = tmp_path / "scan.lock"
    lock.write_text(str(other_live_pid))
    assert scan_lock.acquire_scan_lock(lock) is False
    assert scan_lock.current_lock_holder(lock) == other_live_pid
    assert sorted(p.name for p in tmp_path.iterdir()) == ["scan.lock"]


def test_young_empty_lock_counts_as_held(tmp_path):
    lock = tmp_path / "scan.lock"
    lock.write_text("")
    assert scan_lock.acquire_scan_lock(lock) is False
    assert lock.read_text() == ""


@pytest.mark.parametrize("fails_at", ["open", "lockf"])
def test_unusable_guard_never_breaks_acquire_or_release(tmp_path, monkeypatch, caplog, fails_at):
    """A filesystem where the guard cannot be locked (e.g. EBADF over NFS) runs unguarded."""
    import errno
    import fcntl

    if fails_at == "lockf":
        def _lockf(*a, **k):
            raise OSError(errno.EBADF, "Bad file descriptor")

        monkeypatch.setattr(fcntl, "lockf", _lockf)
        monkeypatch.setattr(fcntl, "flock", _lockf)
    else:
        real_open = os.open

        def _open(path, *a, **k):
            if str(path).endswith(".guard"):
                raise OSError(errno.EACCES, "Permission denied")
            return real_open(path, *a, **k)

        monkeypatch.setattr(scan_lock.os, "open", _open)
    lock = tmp_path / "scan.lock"
    lock.write_text(str(_dead_pid()))
    assert scan_lock.acquire_scan_lock(lock) is True
    assert scan_lock.current_lock_holder(lock) == os.getpid()
    scan_lock.release_scan_lock(lock)
    assert not lock.exists()
    assert "guard unavailable" in caplog.text


def test_reclaim_removes_temp_files_of_dead_processes_only(tmp_path, other_live_pid):
    lock = tmp_path / "scan.lock"
    lock.write_text(str(_dead_pid()))
    dead_tmp = tmp_path / f".scan.lock.{_dead_pid()}.abc.tmp"
    live_tmp = tmp_path / f".scan.lock.{other_live_pid}.def.tmp"
    dead_tmp.write_text("1")
    live_tmp.write_text("2")
    assert scan_lock.acquire_scan_lock(lock)
    assert not dead_tmp.exists() and live_tmp.exists()
    scan_lock.release_scan_lock(lock)
