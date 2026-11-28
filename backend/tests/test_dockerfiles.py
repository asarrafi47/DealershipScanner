"""Static checks on the web and discovery Dockerfiles (P15B.4, P15B.5). No Docker, no network."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _body(name: str) -> str:
    return (ROOT / name).read_text(encoding="utf-8")


def _instructions(name: str) -> str:
    # Comment-free text, so prose that mentions a forbidden word cannot trip or mask a check.
    return "\n".join(l for l in _body(name).splitlines() if not l.lstrip().startswith("#"))


def _install_line(name: str) -> str:
    joined = re.sub(r"\\\n\s*", " ", _instructions(name))
    lines = [l for l in joined.splitlines() if l.startswith("RUN pip install")]
    assert len(lines) == 1, lines
    return lines[0]


def test_web_installs_its_lock_with_cpu_torch_from_the_pytorch_index():
    line = _install_line("Dockerfile.web")
    assert "-r requirements/web.lock" in line
    assert "--extra-index-url https://download.pytorch.org/whl/cpu" in line
    for flag in ("--require-hashes", "--no-deps", "--only-binary :all:"):
        assert flag in line, flag
    # The torch version lives in requirements/torch-cpu.in only (one source of truth for web and CI).
    assert "TORCH_VERSION" not in _instructions("Dockerfile.web")
    assert re.search(r"^torch==\d+\.\d+\.\d+$", (ROOT / "requirements" / "torch-cpu.in").read_text("utf-8"), re.M)


def test_web_has_no_nvidia_no_browser_and_no_build_tools():
    body = _instructions("Dockerfile.web")
    assert "nvidia" not in body.lower()
    assert "cu12" not in body and "/whl/cu" not in body
    assert not re.search(r"playwright\s+install|patchright\s+install|chromium", body, re.I)
    # Every locked package installs from a wheel, so no compiler or fetch tool stays in the image.
    assert "apt-get" not in body
    for tool in ("gcc", "g++", "libffi-dev", "wget", "gnupg", "curl", " git "):
        assert tool not in body, tool


def test_discovery_installs_the_slim_scanner_plus_browser_lock():
    line = _install_line("Dockerfile.discovery")
    assert "-r requirements/discovery.lock" in line
    body = _instructions("Dockerfile.discovery")
    assert "torch" not in body and "sentence-transformers" not in body
    assert not re.search(r"\b(gcc|g\+\+|libffi-dev)\b", body)


def test_discovery_keeps_browser_install_and_worker_env():
    body = _instructions("Dockerfile.discovery")
    assert re.search(r"^RUN playwright install chromium", body, re.M)
    assert re.search(r"SCANNER_ALLOW_BROWSER=1", body)
    assert re.search(r"^ENV SCANNER_WORKER_JOB_TYPES=onboard$", body, re.M)
    # The browser install comes after the pip install that provides the playwright CLI, into a path
    # the app user can read (not root's HOME).
    assert body.index("playwright install chromium") > body.index("requirements/discovery.lock")
    assert re.search(r"^ENV [^\n]*PLAYWRIGHT_BROWSERS_PATH=/ms-playwright", body, re.M)


def test_web_model_bake_skips_the_bulk_weight_copies():
    # all-MiniLM-L6-v2 is 977 MB with its TF/Rust/ONNX/OpenVINO copies and 183 MB without.
    body = _instructions("Dockerfile.web")
    m = re.search(r"snapshot_download\([^\n]*\)", body)
    assert m, "model bake line missing"
    for pattern in ("*.h5", "*.ot", "*.msgpack", "*.onnx", "onnx/*", "openvino/*"):
        assert f"'{pattern}'" in m.group(0), pattern
    assert "ignore_patterns" in m.group(0) and "revision=m.model_revision()" in m.group(0)


# --- base image pin, runtime user ---------------------------------------------

DOCKERFILES = ("Dockerfile.web", "Dockerfile.scanner", "Dockerfile.discovery")
WRAPPER = "/app/scripts/docker-entrypoint-app-user.sh"


def _froms(name: str) -> list[str]:
    return re.findall(r"^FROM\s+(\S+)", _instructions(name), re.M)


@pytest.mark.parametrize("name", DOCKERFILES)
def test_base_image_is_pinned_by_digest_with_its_tag_named(name):
    froms = _froms(name)
    assert froms, name
    for ref in froms:
        m = re.fullmatch(r"python:(3\.12\.\d+-slim-[a-z]+)@sha256:([0-9a-f]{64})", ref)
        assert m, f"{name}: FROM {ref} is not python:<3.12.N-slim-debian>@sha256:<index digest>"
        assert f"Base image, pinned by digest: python:{m.group(1)}" in _body(name), name


def test_all_images_share_one_base_pin():
    assert len({ref for name in DOCKERFILES for ref in _froms(name)}) == 1


@pytest.mark.parametrize("name", DOCKERFILES)
def test_images_create_the_fixed_app_user_and_enter_through_the_wrapper(name):
    body = _instructions(name)
    assert re.search(r"groupadd --gid 10001 app", body), name
    assert re.search(r"useradd --uid 10001 --gid 10001 [^\n]*app", body), name
    entry = re.findall(r"^ENTRYPOINT (\[.*\])$", body, re.M)
    assert len(entry) == 1 and entry[0].startswith(f'["{WRAPPER}"'), (name, entry)
    # No USER line: Railway starts the container as root and the wrapper drops to app after
    # making the root-owned volume writable (a USER line would leave /data unwritable).
    assert not re.search(r"^USER\b", body, re.M), name
    assert re.search(r"install -d -o app -g app /data\b", body), name


def test_scanner_keeps_the_fleet_command_and_links_the_workspace_onto_the_volume():
    body = _instructions("Dockerfile.scanner")
    assert re.search(r'^CMD \["/app/scripts/railway_scan_fleet.sh"\]$', body, re.M)
    assert "ln -s /data/workspace /app/workspace" in body
    assert re.search(r"^ENV APP_LINK_WORKSPACE=1$", body, re.M)


def test_wrapper_drops_to_app_with_setpriv_and_only_when_root():
    text = (ROOT / "scripts" / "docker-entrypoint-app-user.sh").read_text(encoding="utf-8")
    assert 'if [ "$(id -u)" != 0 ]; then\n  exec "$@"\nfi' in text
    assert 'exec setpriv --reuid="$APP_UID" --regid="$APP_GID" --init-groups --inh-caps=-all --no-new-privs -- "$@"' in text
    assert "APP_UID=10001" in text and "APP_GID=10001" in text
    # Only what app does not own yet is chowned, and symlinks are never followed.
    code = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    assert "! -user" in code and "chown -h" in code and "chown -R" not in code
