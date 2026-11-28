"""The hashed locks in requirements/ match their inputs (scripts/lock_requirements.sh).

The requirements*.txt files are the human-edited inputs (floors, caps); the images and CI install
the locks with ``pip install --require-hashes --no-deps``. So an input that names a package its lock
lacks, or a lock pin that no longer satisfies its input, would ship something nobody reviewed or
fail at install time. Static checks only: nothing is resolved or fetched here.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
REQ = ROOT / "requirements"
RELOCK = "run scripts/lock_requirements.sh and commit the updated requirements/*.lock"

# lock -> its inputs, exactly as scripts/lock_requirements.sh compiles them.
LOCKS: dict[str, tuple[str, ...]] = {
    "web.lock": ("requirements-web.txt", "requirements/torch-cpu.in"),
    "scanner.lock": ("requirements-scanner.txt",),
    "discovery.lock": ("requirements-scanner.txt", "requirements-browser.txt"),
    "ci.lock": ("requirements.txt", "requirements-test.txt", "requirements/torch-cpu.in"),
    "pip-audit.lock": ("requirements/pip-audit.in",),
}

# Which image or job installs which lock.
CONSUMERS = {
    "Dockerfile.web": "requirements/web.lock",
    "Dockerfile.scanner": "requirements/scanner.lock",
    "Dockerfile.discovery": "requirements/discovery.lock",
}

_NAME = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)(\[[^\]]*\])?\s*(.*)$")
_PIN = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==(\S+)")


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _inputs(path: Path, seen: set[Path] | None = None) -> dict[str, str]:
    """name -> specifier text for every requirement in ``path``, following ``-r``."""
    seen = seen if seen is not None else set()
    path = path.resolve()
    if path in seen:
        return {}
    seen.add(path)
    out: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split(" #", 1)[0].split("#", 1)[0].strip() if not raw.lstrip().startswith("#") else ""
        if not line:
            continue
        if line.startswith("-r "):
            out.update(_inputs(path.parent / line[3:].strip(), seen))
            continue
        m = _NAME.match(line)
        assert m, f"{path.name}: cannot parse {raw!r}"
        out[_norm(m.group(1))] = m.group(3).split(";", 1)[0].strip()
    return out


def _lock_pins(lock: str) -> dict[str, str]:
    lines = (REQ / lock).read_text(encoding="utf-8").splitlines()
    return {_norm(m.group(1)): m.group(2) for m in map(_PIN.match, lines) if m}


def _release(v: str) -> tuple[int, ...]:
    v = v.split("+", 1)[0]
    parts = re.match(r"\d+(?:\.\d+)*", v)
    assert parts, v
    return tuple(int(x) for x in parts.group(0).split("."))


def _satisfies(version: str, spec: str) -> bool:
    """Enough of PEP 440 for the specifiers the inputs use: >=, <, <=, >, ==, !=, comma-joined."""
    if not spec:
        return True
    have = _release(version)
    for clause in spec.split(","):
        clause = clause.strip()
        m = re.fullmatch(r"(>=|<=|==|!=|<|>)\s*([0-9][0-9A-Za-z.+]*)", clause)
        assert m, f"unsupported specifier {clause!r}"
        op, want = m.group(1), _release(m.group(2))
        n = max(len(have), len(want))
        a, b = have + (0,) * (n - len(have)), want + (0,) * (n - len(want))
        ok = {">=": a >= b, "<=": a <= b, "<": a < b, ">": a > b, "==": a == b, "!=": a != b}[op]
        if not ok:
            return False
    return True


def test_lock_script_compiles_exactly_these_locks():
    body = (ROOT / "scripts" / "lock_requirements.sh").read_text(encoding="utf-8")
    compiled = {
        Path(m.group(1)).name: tuple(m.group(2).split())
        for m in re.finditer(r"^compile (requirements/\S+\.lock) (.+)$", body, re.M)
    }
    assert compiled == LOCKS
    assert sorted(p.name for p in REQ.glob("*.lock")) == sorted(LOCKS)
    for flag in ("--generate-hashes", "--python-version 3.12", "--torch-backend cpu"):
        assert flag in body, flag


@pytest.mark.parametrize("lock", sorted(LOCKS))
def test_every_input_requirement_is_locked_and_satisfied(lock):
    pins = _lock_pins(lock)
    for source in LOCKS[lock]:
        for name, spec in _inputs(ROOT / source).items():
            assert name in pins, f"{source} names {name}, which requirements/{lock} lacks: {RELOCK}"
            assert _satisfies(pins[name], spec), (
                f"requirements/{lock} pins {name}=={pins[name]}, outside {source}'s {spec!r}: {RELOCK}"
            )


@pytest.mark.parametrize("lock", sorted(LOCKS))
def test_every_lock_entry_is_an_exact_pin_with_hashes(lock):
    text = (REQ / lock).read_text(encoding="utf-8")
    entries = re.split(r"\n(?=[A-Za-z0-9])", text.split("\n", 2)[2] if text.startswith("#") else text)
    count = 0
    for entry in entries:
        head = entry.split("\n", 1)[0]
        if not head or head.startswith("#"):
            continue
        count += 1
        assert _PIN.match(head) and head.rstrip().endswith("\\"), f"{lock}: not an exact pin: {head!r}"
        assert re.search(r"--hash=sha256:[0-9a-f]{64}", entry), f"{lock}: {head.split()[0]} has no --hash"
    assert count == len(_lock_pins(lock)) > 0


@pytest.mark.parametrize("lock", ["web.lock", "ci.lock"])
def test_torch_is_the_one_cpu_pin(lock):
    want = (REQ / "torch-cpu.in").read_text(encoding="utf-8")
    m = re.search(r"^torch==(\d+\.\d+\.\d+)$", want, re.M)
    assert m, "requirements/torch-cpu.in must pin torch==X.Y.Z"
    assert _lock_pins(lock)["torch"] == f"{m.group(1)}+cpu"
    # 2.12.x and older carry PYSEC-2025-194 (fixed in 2.13.0).
    assert _release(m.group(1)) >= (2, 13, 0)
    assert not any(n.startswith("nvidia-") or n == "triton" for n in _lock_pins(lock)), "CUDA stack in the lock"


def test_images_without_torch_lock_no_torch():
    for lock in ("scanner.lock", "discovery.lock"):
        pins = _lock_pins(lock)
        assert not {"torch", "sentence-transformers", "flask"} & set(pins), lock


@pytest.mark.parametrize("dockerfile,lock", sorted(CONSUMERS.items()))
def test_each_image_installs_its_lock_with_hashes(dockerfile, lock):
    body = (ROOT / dockerfile).read_text(encoding="utf-8")
    joined = re.sub(r"\\\n\s*", " ", body)
    installs = [l for l in joined.splitlines() if re.match(r"RUN pip install", l)]
    assert len(installs) == 1, installs
    line = installs[0]
    for flag in ("--require-hashes", "--no-deps", "--only-binary :all:", f"-r {lock}", "--no-cache-dir"):
        assert flag in line, (dockerfile, flag)
    assert f"COPY {lock} {lock}" in body
