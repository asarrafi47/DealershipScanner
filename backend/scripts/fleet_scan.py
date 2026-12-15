#!/usr/bin/env python3
"""Sharded HTTP-only fleet scan + the nightly post steps, in one process tree.

This is the Railway scanner job (docs/RAILWAY_SCANNING.md), and it runs the same
way on any machine:

  1. roster   SCAN_DEALERS (comma list, never filtered) or, with SCAN_FLEET=1,
              dealers with ACTIVE inventory minus do_not_scan
              (workspace/pipeline/do_not_scan.txt + deploy/railway/do_not_scan.txt),
              plus recipe-only dealers listed in deploy/railway/revived_dealers.txt.
              Recipe-only dealers are otherwise excluded (2026-09-29 incident:
              they replayed group feeds and stole 6,961 siblings' VINs).
  2. shards   SCAN_SHARDS (default 8) `backend.scripts.dealer_pipeline` processes
              in parallel, disjoint rosters balanced by active row count, each
              with its own SCANNER_LOCK_PATH and `--batch SCAN_BATCH` (default 6).
              vPIC heal, assess, reconcile, lifecycle and per-dealer logs run
              inside each pipeline.
  3. post     rebuild_incomplete_index, compute_market_stats, then build_listings_grid_cards with
              FLASK_ENV=production (listings_include_incomplete_cars() is part of
              the card key, so cards must be built the way the web serves them)
  4. summary  one `FLEET SUMMARY {...}` JSON line on stdout (dealers, verdict
              counts, 403/429 tallies by host, duration, peak memory, CPU) and
              <run>/fleet_summary.json (with the build block, the applied schema
              version and the window); exit code below.

With neither SCAN_DEALERS nor SCAN_FLEET=1 it prints `idle` and exits 0, so a
deploy of the scanner service never starts a fleet scan by itself. With SCAN_FLEET=1
a restart or redeploy outside SCAN_FLEET_WINDOW_UTC also prints `idle` and exits 0,
and a Postgres advisory lock (the fleet lease) keeps two fleets off one database.
Explicit SCAN_DEALERS runs ignore both.

Exit codes: 0 clean, 1 infrastructure (a shard, a post step or the lease check
failed), 2 data-quality hold (reserved, set by the pre-flight card, not yet used),
3 fleet lease busy.

Env:
  SCAN_FLEET=1            scan the fleet roster (active inventory, see step 1)
  SCAN_DEALERS=a,b,c      scan only these (wins over SCAN_FLEET)
  SCAN_FLEET_WINDOW_UTC   HH:MM-HH:MM; with SCAN_FLEET=1 start only inside it (start
                          inclusive, end exclusive, may wrap midnight). Unset = no window.
  SCAN_SHARDS=8           parallel pipeline processes
  SCAN_BATCH=6            dealers per scanner process inside a shard
  SCAN_POST_STEPS=1       0 skips compute_market_stats + build_listings_grid_cards
  SCAN_PIPELINE_ARGS=...  extra dealer_pipeline flags (e.g. "--no-lifecycle")
  SCAN_OUT_ROOT           run directory parent (default workspace/pipeline)
  SCAN_KEEP_DAYS=14       prune run dirs / scan logs older than this
  SCAN_IDLE_HOLD_SECONDS  when idle, stay up this long so the /data volume can be read

Usage:
  SCAN_DEALERS=a,b SCAN_SHARDS=2 python -m backend.scripts.fleet_scan
  SCAN_FLEET=1 python -m backend.scripts.fleet_scan
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from backend.utils.project_env import load_project_dotenv

load_project_dotenv()

ROOT = Path(__file__).resolve().parents[2]

# "… HTTP 403", "(last status 403)", "→ HTTP 429", "status=403", "returned 403"
_STATUS_RE = re.compile(r"(?:HTTP|status[ =:]*|returned|→)\s*(403|429)\b", re.I)
_URL_HOST_RE = re.compile(r"https?://([^/\s\"')]+)")
_FOR_HOST_RE = re.compile(r"exhausted for ([^\s(]+)")
_LABEL_RE = re.compile(r"(\w+) \[([^\]]+)\]:")  # "scanner: ShopperExpress [Dealer Name]"
_CHALLENGE_RE = re.compile(r"cloudflare|cf-ray|cf_chl|just a moment|attention required", re.I)


def _env_int(name: str, default: int) -> int:
    try:
        return int((os.environ.get(name) or "").strip() or default)
    except ValueError:
        return default


# --------------------------------------------------------------------------
# safety: run window, fleet lease, exit codes, build identity
# --------------------------------------------------------------------------

EXIT_OK = 0
EXIT_INFRA = 1          # a shard, a post step or the lease check failed
EXIT_DATA_HOLD = 2      # reserved: data-quality hold (pre-flight card)
EXIT_LEASE_BUSY = 3     # another fleet holds the lease

# Session advisory lock key of the fleet lease (7306001 is the incomplete-index rebuild).
FLEET_LEASE_KEY = 7306002

_WINDOW_RE = re.compile(r"(\d{1,2}):(\d{2})-(\d{1,2}):(\d{2})")
_COMMIT_RE = re.compile(r"[0-9a-f]{7,64}")
_TAG_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,63}")


def fleet_mode() -> bool:
    """SCAN_FLEET=1 and no explicit SCAN_DEALERS (which wins and ignores window and lease)."""
    if (os.environ.get("SCAN_DEALERS") or "").strip():
        return False
    return (os.environ.get("SCAN_FLEET") or "").strip().lower() in ("1", "true", "yes")


def parse_window(spec: str | None) -> tuple[int, int] | None:
    """``HH:MM-HH:MM`` (UTC) as (start, end) minutes of the day; None for an empty spec.
    Raises ValueError for anything else, including a window of zero length."""
    text = (spec or "").strip()
    if not text:
        return None
    m = _WINDOW_RE.fullmatch(text)
    if not m:
        raise ValueError("expected HH:MM-HH:MM")
    h1, m1, h2, m2 = (int(g) for g in m.groups())
    if h1 > 23 or h2 > 23 or m1 > 59 or m2 > 59:
        raise ValueError("time out of range")
    start, end = h1 * 60 + m1, h2 * 60 + m2
    if start == end:
        raise ValueError("empty window")
    return start, end


def in_window(now: datetime, window: tuple[int, int] | None) -> bool:
    """Start inclusive, end exclusive, midnight wrap allowed; no window = always inside."""
    if window is None:
        return True
    start, end = window[0] * 60, window[1] * 60
    secs = now.hour * 3600 + now.minute * 60 + now.second
    return start <= secs < end if start < end else (secs >= start or secs < end)


def acquire_fleet_lease() -> Any | None:
    """Take the fleet lease on a dedicated connection and return it (closing it, or the
    process dying, releases the lock). Returns None when the lease is held elsewhere.
    Without a Postgres inventory (a SQLite dev checkout) there is nothing to lock: returns
    a ``False`` sentinel so the caller can tell "not needed" from "busy"."""
    from backend.db import inventory_pg

    if not inventory_pg.is_inventory_postgres():
        return False
    conn = inventory_pg.pg_connect()
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute("SELECT pg_try_advisory_lock(%s)", (FLEET_LEASE_KEY,))
        if cur.fetchone()[0]:
            return conn
    except Exception:
        conn.close()
        raise
    conn.close()
    return None


def release_fleet_lease(conn: Any) -> None:
    if not conn:
        return
    try:
        conn.close()  # ends the session, which drops the session-level lock
    except Exception:  # noqa: BLE001 - the process is ending
        pass


def _root_file(root: Path, name: str) -> str:
    try:
        return (root / name).read_text(encoding="utf-8").strip()
    except (OSError, ValueError):
        return ""


def read_build_info(root: Path | None = None) -> dict[str, str]:
    """{commit, tag, version} from the files the deploy stage writes next to VERSION
    (BUILD_COMMIT, BUILD_TAG); ``unknown`` for a missing or malformed file, as
    backend/routes/site_misc.py does for the commit."""
    base = root or ROOT
    commit = _root_file(base, "BUILD_COMMIT")
    tag = _root_file(base, "BUILD_TAG")
    version = _root_file(base, "VERSION")
    return {
        "commit": commit if _COMMIT_RE.fullmatch(commit) else "unknown",
        "tag": tag if _TAG_RE.fullmatch(tag) else "unknown",
        "version": version if _TAG_RE.fullmatch(version) else "unknown",
    }


def highest_applied_schema() -> int | None:
    """Highest version in schema_migrations, or None when it cannot be read."""
    try:
        from backend.db import inventory_pg
        from backend.db.schema_version import applied_schema_versions

        if not inventory_pg.is_inventory_postgres():
            return None
        conn = inventory_pg.pg_connect()
        try:
            applied = applied_schema_versions(conn.cursor())
        finally:
            conn.close()
        return max(applied) if applied else None
    except Exception:  # noqa: BLE001 - reporting only
        return None


# --------------------------------------------------------------------------
# roster + sharding
# --------------------------------------------------------------------------

ROSTER_REPORT: dict[str, Any] = {}


def load_roster() -> list[str]:
    """SCAN_DEALERS (explicit, never filtered) or, with SCAN_FLEET=1, dealers with
    active inventory minus do-not-scan, plus revived recipe-only dealers.

    The 2026-09-29 Railway run rostered active inventory ∪ stored recipes and
    reassigned 6,961 VINs to the wrong dealer: 136 recipe-only dealers (most
    emptied on purpose because their recipe replays a whole group feed) claimed
    siblings' cars. See manifest.apply_scannable_roster_rule. The rule is always
    on here; SCANNABLE_ROSTER_RULE=0 does not bypass it — name dealers in
    SCAN_DEALERS instead.
    """
    ROSTER_REPORT.clear()
    raw = (os.environ.get("SCAN_DEALERS") or "").strip()
    if raw:
        # A dealer named twice is scanned once (first position kept): two shards
        # must never share a dealer.
        return _without_user_ids(list(dict.fromkeys(d.strip() for d in raw.split(",") if d.strip())))
    if (os.environ.get("SCAN_FLEET") or "").strip().lower() in ("1", "true", "yes"):
        from backend.scanner.manifest import _load_scannable_dealers, apply_scannable_roster_rule

        skip = ("carmax.com", "carmax-com")
        dealers = [d for d in _load_scannable_dealers()
                   if d.get("dealer_id") and not any(s in d["dealer_id"] for s in skip)]
        kept, report = apply_scannable_roster_rule(dealers)
        ROSTER_REPORT.update(report)
        print(f"fleet   roster: {report['kept']} dealers kept; excluded "
              f"{len(report['excluded_do_not_scan'])} do-not-scan, "
              f"{len(report['excluded_recipe_only'])} recipe-only (no active cars, not in "
              f"deploy/railway/revived_dealers.txt); {len(report['revived_recipe_only'])} revived",
              flush=True)
        if report["excluded_do_not_scan"]:
            print("fleet   do-not-scan: " + ", ".join(report["excluded_do_not_scan"]), flush=True)
        if report["revived_recipe_only"]:
            print("fleet   revived: " + ", ".join(report["revived_recipe_only"]), flush=True)
        return _without_user_ids(sorted({d["dealer_id"] for d in kept}))
    return []


def _without_user_ids(dealer_ids: list[str]) -> list[str]:
    """Defence in depth (card S20): a ``dealer-portal-<id>`` is a user's posted cars, never
    a dealer site, so it is dropped even from an explicit SCAN_DEALERS list."""
    from backend.utils.user_listings import is_dealer_portal_dealer_id

    users = [d for d in dealer_ids if is_dealer_portal_dealer_id(d)]
    if users:
        print(f"fleet   roster: left out {len(users)} user listing id(s) (dealer-portal-*); "
              "the scanner never scans users' cars", flush=True)
    return [d for d in dealer_ids if not is_dealer_portal_dealer_id(d)]


def active_rows(dealer_ids: list[str]) -> dict[str, int]:
    from backend.db.inventory_db import get_conn

    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT dealer_id, COUNT(*) FROM cars WHERE COALESCE(listing_active,1)=1 AND dealer_id IN ("
            + ",".join("?" * len(dealer_ids)) + ") GROUP BY dealer_id",
            tuple(dealer_ids),
        )
        return {str(r[0]): int(r[1]) for r in cur.fetchall()}
    finally:
        conn.close()


def make_shards(dealer_ids: list[str], n: int, weights: dict[str, int]) -> list[list[str]]:
    """Longest-processing-time-first: biggest lots first, each onto the lightest shard.
    Scan time tracks row count (VDP prefetch per car), so shards finish together.
    A dealer id listed twice lands in one shard only."""
    dealer_ids = list(dict.fromkeys(dealer_ids))
    n = max(1, min(n, len(dealer_ids)))
    shards: list[list[str]] = [[] for _ in range(n)]
    load = [0] * n
    for did in sorted(dealer_ids, key=lambda d: (-weights.get(d, 50), d)):
        i = min(range(n), key=lambda k: load[k])
        shards[i].append(did)
        load[i] += max(20, weights.get(did, 50))
    return [s for s in shards if s]


# --------------------------------------------------------------------------
# resource sampler (cgroup v2 when present, else /proc)
# --------------------------------------------------------------------------

class ResourceSampler(threading.Thread):
    def __init__(self, interval: float = 10.0) -> None:
        super().__init__(daemon=True)
        self.interval = interval
        self.stop = threading.Event()
        self.peak_mem = 0
        self.samples: list[tuple[float, float, int]] = []  # (t, cpu_seconds, mem_bytes)

    @staticmethod
    def _cpu_seconds() -> float | None:
        try:
            for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines():
                if line.startswith("usage_usec"):
                    return int(line.split()[1]) / 1e6
        except OSError:
            pass
        try:  # whole-machine fallback (local runs)
            parts = Path("/proc/stat").read_text().splitlines()[0].split()[1:]
            vals = [int(x) for x in parts]
            busy = sum(vals) - vals[3] - (vals[4] if len(vals) > 4 else 0)
            return busy / os.sysconf("SC_CLK_TCK")
        except (OSError, ValueError, IndexError):
            return None

    @staticmethod
    def _mem_bytes() -> int | None:
        for p in ("/sys/fs/cgroup/memory.current",):
            try:
                return int(Path(p).read_text().strip())
            except (OSError, ValueError):
                pass
        try:
            info = dict(ln.split(":", 1) for ln in Path("/proc/meminfo").read_text().splitlines())
            return (int(info["MemTotal"].split()[0]) - int(info["MemAvailable"].split()[0])) * 1024
        except (OSError, KeyError, ValueError):
            return None

    def run(self) -> None:
        while not self.stop.is_set():
            cpu, mem = self._cpu_seconds(), self._mem_bytes()
            if cpu is not None and mem is not None:
                self.samples.append((time.time(), cpu, mem))
                self.peak_mem = max(self.peak_mem, mem)
            self.stop.wait(self.interval)

    def summary(self) -> dict[str, Any]:
        out: dict[str, Any] = {"samples": len(self.samples)}
        try:  # cgroup's own high-water mark beats our 10 s sampling
            out["peak_mem_mb"] = round(max(self.peak_mem, int(Path("/sys/fs/cgroup/memory.peak").read_text().strip())) / 2**20)
        except (OSError, ValueError):
            out["peak_mem_mb"] = round(self.peak_mem / 2**20)
        if len(self.samples) >= 2:
            (t0, c0, _), (t1, c1, _) = self.samples[0], self.samples[-1]
            out["avg_cores"] = round((c1 - c0) / max(1.0, t1 - t0), 2)
            out["cpu_core_hours"] = round((c1 - c0) / 3600, 3)
            peak = 0.0
            for (ta, ca, _), (tb, cb, _) in zip(self.samples, self.samples[1:]):
                if tb - ta >= 5:
                    peak = max(peak, (cb - ca) / (tb - ta))
            out["peak_cores"] = round(peak, 2)
            out["avg_mem_mb"] = round(sum(m for _, _, m in self.samples) / len(self.samples) / 2**20)
        return out


# --------------------------------------------------------------------------
# log tallies
# --------------------------------------------------------------------------

def tally_http(log_paths: list[Path]) -> dict[str, Any]:
    by_status: Counter[str] = Counter()
    by_host: Counter[str] = Counter()
    challenge = 0
    for p in log_paths:
        try:
            fh = p.open(errors="ignore")
        except OSError:
            continue
        with fh:
            for line in fh:
                m = _STATUS_RE.search(line)
                if not m:
                    continue
                status = m.group(1)
                host_m = _URL_HOST_RE.search(line) or _FOR_HOST_RE.search(line)
                if host_m:
                    host = host_m.group(1).lower()
                else:
                    lab = _LABEL_RE.search(line)
                    host = f"{lab.group(1)}:{lab.group(2)}" if lab else "?"
                by_status[status] += 1
                by_host[f"{status} {host}"] += 1
                if _CHALLENGE_RE.search(line):
                    challenge += 1
    carscommerce = sum(v for k, v in by_host.items() if "carscommerce" in k)
    return {"by_status": dict(by_status), "top_hosts": dict(by_host.most_common(25)),
            "carscommerce_api": carscommerce, "cloudflare_marked_lines": challenge}


def rooftop_candidate_report(since: datetime) -> dict[str, Any]:
    """Unrostered rooftops (N8.13): the whole open queue, and the ones this run saw."""
    try:
        from backend.attribution import candidates

        new = candidates.new_candidates()
        cutoff = since.replace(tzinfo=None).isoformat()
        fresh = [c for c in new if str(c.get("last_seen") or "") >= cutoff]
        keys = ("id", "name", "address", "store_id", "host", "car_count", "first_seen", "last_seen")
        return {"open": len(new), "seen_this_run": len(fresh),
                "new_this_run": [{k: c.get(k) for k in keys} for c in fresh[:50]]}
    except Exception as exc:  # noqa: BLE001 - reporting only
        return {"error": str(exc)[:120]}


def http_first_statuses(results: list[dict[str, Any]]) -> dict[str, int]:
    c: Counter[str] = Counter()
    for r in results:
        for k, v in ((r.get("http_first") or {}).get("statuses") or {}).items():
            c[str(k)] += int(v or 0)
    return dict(c)


# --------------------------------------------------------------------------
# run
# --------------------------------------------------------------------------

def _pump(proc: subprocess.Popen, tag: str, sink: Path) -> None:
    with sink.open("a", encoding="utf-8") as fh:
        for raw in iter(proc.stdout.readline, b""):  # type: ignore[union-attr]
            line = raw.decode("utf-8", "replace").rstrip()
            fh.write(line + "\n")
            print(f"[{tag}] {line}", flush=True)


def run_step(tag: str, cmd: list[str], env: dict[str, str], sink: Path) -> tuple[int, float]:
    t0 = time.time()
    proc = subprocess.Popen(cmd, cwd=str(ROOT), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    _pump(proc, tag, sink)
    rc = proc.wait()
    return rc, round(time.time() - t0, 1)


def prune(out_root: Path, keep_days: int) -> None:
    cutoff = time.time() - keep_days * 86400
    for parent, pattern in ((out_root, "fleet_*"), (ROOT / "workspace" / "scanlogs", "scan_*.jsonl")):
        if not parent.is_dir():
            continue
        for p in parent.glob(pattern):
            try:
                if p.stat().st_mtime < cutoff:
                    shutil.rmtree(p) if p.is_dir() else p.unlink()
            except OSError:
                pass


def _idle_hold() -> None:
    hold = _env_int("SCAN_IDLE_HOLD_SECONDS", 0)
    if hold > 0:
        # Keep the container (and its /data volume) up so `railway ssh` /
        # `railway volume files download` can read the logs; a stopped
        # Railway service exposes no volume.
        print(f"fleet   holding {hold}s for log retrieval (SCAN_IDLE_HOLD_SECONDS)", flush=True)
        time.sleep(hold)


def main(clock: Callable[[], datetime] | None = None) -> int:
    """``clock`` returns the current UTC time; tests inject it, the window is its only reader."""
    started = datetime.now(timezone.utc).replace(microsecond=0)
    t_start = time.time()
    window_spec = (os.environ.get("SCAN_FLEET_WINDOW_UTC") or "").strip()
    if fleet_mode() and window_spec:
        try:
            window = parse_window(window_spec)
        except ValueError as exc:
            # Fail closed: a misspelt window must not start a fleet.
            print(f"fleet   idle: SCAN_FLEET_WINDOW_UTC is not valid ({exc}); expected HH:MM-HH:MM", flush=True)
            _idle_hold()
            return EXIT_OK
        now = (clock or (lambda: datetime.now(timezone.utc)))()
        if not in_window(now, window):
            print(f"fleet   idle: {now.strftime('%H:%M:%S')} UTC is outside the run window "
                  f"{window_spec} (SCAN_FLEET_WINDOW_UTC)", flush=True)
            _idle_hold()
            return EXIT_OK
    roster = load_roster()
    if not roster:
        print("fleet   idle: set SCAN_FLEET=1 (whole roster) or SCAN_DEALERS=a,b,c to scan", flush=True)
        _idle_hold()
        return EXIT_OK

    lease: Any = False
    if fleet_mode():
        try:
            lease = acquire_fleet_lease()
        except Exception as exc:  # noqa: BLE001 - cannot prove we are alone: do not scan
            print(f"fleet   cannot take the fleet lease ({type(exc).__name__}); not scanning", flush=True)
            return EXIT_INFRA
        if lease is None:
            print("fleet   lease busy: another fleet scan holds the lock on this database; exiting", flush=True)
            return EXIT_LEASE_BUSY
    try:
        return _scan(roster, window_spec or None, started, t_start)
    finally:
        release_fleet_lease(lease)


def _loop_run_env() -> dict:
    """The environment of this run as the scan loop publisher reads it: a run over named dealers (``SCAN_DEALERS``) is
    not the whole fleet, so unless the caller says otherwise it is kind ``requested`` and never the fleet baseline."""
    env = dict(os.environ)
    if (env.get("SCAN_DEALERS") or "").strip() and not (env.get("LOOP_RUN_KIND") or "").strip():
        env["LOOP_RUN_KIND"] = "requested"
    return env


def record_run_kind(run_dir: Path) -> None:
    """Leave the run's kind next to its output, so a later catch-up publish from another run labels it the same.
    Never raises: the marker is a convenience for the publisher."""
    try:
        from backend.scripts import ops_publisher

        ops_publisher.write_run_kind(run_dir, _loop_run_env())
    except Exception:  # noqa: BLE001 - a missing marker only means the publisher falls back to the stored kind
        pass


def publish_run(run_dir: Path) -> None:
    """Hand the finished run to the scan loop store in the Railway database (card L18). Never changes the exit code.

    Skipped unless ``LOOP_STORE=db``; a failure or a timeout is logged and left in ``publisher.rc`` beside the
    summary, and the next run's catch-up publishes what is missing.
    """
    if (os.environ.get("LOOP_STORE") or "").strip().lower() != "db":
        return
    env = _loop_run_env()
    try:
        proc = subprocess.run([sys.executable, "-m", "backend.scripts.ops_publish", "publish", "--run-dir", str(run_dir)],
                              capture_output=True, text=True, timeout=_env_int("LOOP_PUBLISH_TIMEOUT", 900), env=env)
        tail = (proc.stdout or proc.stderr or "").strip().splitlines()[-1:] or [""]
        print(f"fleet   publish rc={proc.returncode}: {tail[0][:300]}", flush=True)
    except Exception as exc:  # noqa: BLE001 - publishing must never fail the scan
        print(f"fleet   publish skipped: {type(exc).__name__}", flush=True)


def _scan(roster: list[str], window_spec: str | None, started: datetime, t_start: float) -> int:
    out_root = Path(os.environ.get("SCAN_OUT_ROOT") or (ROOT / "workspace" / "pipeline"))
    keep_days = _env_int("SCAN_KEEP_DAYS", 14)
    prune(out_root, keep_days)
    run_dir = out_root / f"fleet_{started.strftime('%Y%m%dT%H%M%SZ')}"
    run_dir.mkdir(parents=True, exist_ok=True)
    record_run_kind(run_dir)
    if ROSTER_REPORT:
        (run_dir / "roster_rule.json").write_text(json.dumps(ROSTER_REPORT, indent=1))

    n_shards = _env_int("SCAN_SHARDS", 8)
    batch = _env_int("SCAN_BATCH", 6)
    weights = active_rows(roster)
    shards = make_shards(roster, n_shards, weights)
    extra = (os.environ.get("SCAN_PIPELINE_ARGS") or "").split()
    py = sys.executable
    print(f"fleet   {len(roster)} dealers in {len(shards)} shard(s), batch {batch}, run {run_dir}", flush=True)

    sampler = ResourceSampler()
    sampler.start()

    threads: list[threading.Thread] = []
    rcs: dict[str, int] = {}
    shard_secs: dict[str, float] = {}
    for i, ids in enumerate(shards):
        tag = f"s{i}"
        (run_dir / f"{tag}.txt").write_text("\n".join(ids) + "\n")
        env = dict(os.environ)
        env["SCANNER_LOCK_PATH"] = str(run_dir / f"{tag}.lock")
        env.setdefault("SCANNER_ROOFTOP_CANDIDATES", "1")  # N8.13: unrostered rooftops -> profiling queue
        cmd = [py, "-m", "backend.scripts.dealer_pipeline", "--dealers", ",".join(ids),
               "--out", str(run_dir / tag), "--batch", str(batch), *extra]

        def _run(tag: str = tag, cmd: list[str] = cmd, env: dict[str, str] = env) -> None:
            rc, secs = run_step(tag, cmd, env, run_dir / f"{tag}.out")
            rcs[tag], shard_secs[tag] = rc, secs
            print(f"fleet   shard {tag} rc={rc} in {secs:.0f}s", flush=True)

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        threads.append(th)
        time.sleep(2)  # stagger the first DB connections
    for th in threads:
        th.join()
    scan_secs = round(time.time() - t_start, 1)
    scan_resources = sampler.summary()

    post: dict[str, dict[str, Any]] = {}
    if (os.environ.get("SCAN_POST_STEPS") or "1").strip() != "0":
        env = dict(os.environ)
        # Before market stats and the grid cards: cards are keyed on each car's
        # public-incomplete flag, so the index must be final first.
        # Once per fleet, after every shard's vPIC heal and reconcile; per-car syncs run
        # before backfill and leave complete cars flagged (N6.1). Forced: shards changed data.
        env = dict(os.environ)
        rc, secs = run_step(
            "index",
            [py, "-c", "from backend.db.incomplete_listings_db import rebuild_index_chunked as r;"
                       "import json;res=r(force=True);print(json.dumps(res));"
                       "raise SystemExit(0 if res['status'] in ('rebuilt','locked') else 1)"],
            env, run_dir / "post.out")
        post["rebuild_incomplete_index"] = {"rc": rc, "seconds": secs}
        rc, secs = run_step("market", [py, "-m", "backend.scripts.compute_market_stats"], env, run_dir / "post.out")
        post["compute_market_stats"] = {"rc": rc, "seconds": secs}
        env = dict(os.environ)
        env["FLASK_ENV"] = "production"  # card key includes listings_include_incomplete_cars()
        rc, secs = run_step("cards", [py, "-m", "backend.scripts.build_listings_grid_cards"], env, run_dir / "post.out")
        post["build_listings_grid_cards"] = {"rc": rc, "seconds": secs}
    sampler.stop.set()

    results: list[dict[str, Any]] = []
    for i in range(len(shards)):
        tri = run_dir / f"s{i}" / "triage.json"
        try:
            results.extend(json.loads(tri.read_text()).get("dealers") or [])
        except (OSError, ValueError):
            print(f"fleet   shard s{i}: no triage.json", flush=True)
    verdicts = Counter(str(r.get("verdict")) for r in results)
    logs = sorted(run_dir.glob("s*/scanner.log")) + sorted(run_dir.glob("s*.out"))
    summary = {
        "started": started.isoformat(),
        "run_dir": str(run_dir),
        "dealers": len(roster),
        "roster_rule": {k: (len(v) if isinstance(v, list) else v) for k, v in ROSTER_REPORT.items()},
        "assessed": len(results),
        "shards": len(shards),
        "batch": batch,
        "verdicts": dict(verdicts),
        "rows": sum(int(r.get("rows") or 0) for r in results),
        "vin_owner_conflicts": sum(int(r.get("vin_owner_conflicts") or 0) for r in results),
        "rooftop_candidates": rooftop_candidate_report(started),
        "http_403_429": tally_http(logs),
        "http_first_statuses": http_first_statuses(results),
        "scan_seconds": scan_secs,
        "total_seconds": round(time.time() - t_start, 1),
        "build": read_build_info(),
        "schema_version": highest_applied_schema(),
        "window": {"utc": window_spec, "enforced": bool(window_spec) and fleet_mode()},
        "shard_rc": rcs,
        "shard_seconds": shard_secs,
        "post": post,
        "resources_scan": scan_resources,
        "resources_total": sampler.summary(),
    }
    ok = all(rc == 0 for rc in rcs.values()) and len(rcs) == len(shards) and all(p["rc"] == 0 for p in post.values())
    summary["exit"] = EXIT_OK if ok else EXIT_INFRA
    (run_dir / "fleet_summary.json").write_text(json.dumps(summary, indent=1, default=str))
    print("FLEET SUMMARY " + json.dumps(summary, default=str), flush=True)
    publish_run(run_dir)
    h = summary["http_403_429"]["by_status"]
    print(f"fleet   done: {len(roster)} dealers, verdicts {dict(verdicts)}, 403={h.get('403', 0)} 429={h.get('429', 0)}, "
          f"{summary['total_seconds'] / 60:.1f} min, peak {summary['resources_total'].get('peak_mem_mb')} MB, "
          f"avg {scan_resources.get('avg_cores')} cores, exit {summary['exit']}", flush=True)
    return summary["exit"]


def _load_vault_role_secrets() -> None:
    """Role-login vault load before anything reads a secret (ANTHROPIC_API_KEY in the post
    steps); the shard subprocesses inherit the resolved environment. No-op unless the role
    login is configured; the static-token path was never run here and still is not."""
    try:
        from backend.utils.kmac_vault import load_kmac_vault_secrets

        load_kmac_vault_secrets(static_token=False)
    except Exception:
        pass


if __name__ == "__main__":
    _load_vault_role_secrets()
    sys.exit(main())
