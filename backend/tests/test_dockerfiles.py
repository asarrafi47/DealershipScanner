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
    # /data first in the image's APP_WRITABLE_DIRS (test_image_creates_its_writable_dirs_app_owned_from_one_list).
    assert re.search(r"install -d -o app -g app \$APP_WRITABLE_DIRS\b", body), name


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


# --- directories the app user writes -------------------------------------------
#
# Each Dockerfile names every directory app writes in ENV APP_WRITABLE_DIRS and creates them app-owned
# with one `install -d -o app -g app $APP_WRITABLE_DIRS`; scripts/ci/docker_smoke.sh writes a file in
# each as app. The table below is where the code writes by default (no env override), resolved inside
# the image (WORKDIR /app): each entry must sit at or under a listed directory of every image that runs
# that code, or the write fails on the read-only /app.

SMOKE = ROOT / "scripts" / "ci" / "docker_smoke.sh"


def _writable_dirs(name: str) -> list[str]:
    found = re.findall(r'^ENV APP_WRITABLE_DIRS="([^"\n]+)"$', _instructions(name), re.M)
    assert len(found) == 1, (name, found)
    return found[0].split()


def _in_image(path: Path) -> str:
    """Where a path under the repo lands in the image (the repo is copied to /app)."""
    return "/app/" + path.resolve().relative_to(ROOT).as_posix()


def _snippet_default(rel: str, source: str, snippet: str) -> Path:
    """A default spelled inline in a function: the snippet pins that the code still uses it."""
    assert snippet in (ROOT / source).read_text(encoding="utf-8"), (source, snippet)
    return ROOT / rel


def _code_write_paths() -> dict[str, list[tuple[str, Path]]]:
    from backend.attribution import candidates
    from backend.dealer.admin import incomplete_listings_api
    from backend.dev import pipeline_jobs
    from backend.enrichment import window_sticker_service
    from backend.scanner import constants as scanner_constants
    from backend.scanner import platform_registry, recipes
    from backend.utils import comment_images

    scan = [
        ("dealer logs", _snippet_default(
            "workspace/dealer_logs", "backend/scanner/pipeline/constants.py",
            'os.environ.get("DEALER_LOGS_ROOT") or (ROOT / "workspace" / "dealer_logs")')),
        ("recipe cache", recipes.resolve_recipes_dir(environ={})),
        ("scan lock", _snippet_default(
            "workspace/scanner.lock", "backend/scanner/scan_lock.py", 'return ROOT / "workspace" / "scanner.lock"')),
        ("pipeline run dirs", _snippet_default(
            "workspace/pipeline", "backend/scripts/fleet_scan.py",
            'os.environ.get("SCAN_OUT_ROOT") or (ROOT / "workspace" / "pipeline")')),
        ("workspace debug captures", scanner_constants.WORKSPACE_DEBUG_DIR),
        ("debug captures", scanner_constants.DEBUG_DIR),
        ("scan logs", scanner_constants.SCAN_LOG_DIR),
        ("unclassified platforms", platform_registry.UNCLASSIFIED_LOG),
        ("rooftop candidates", candidates.DEFAULT_PATH),
    ]
    web = [
        ("window stickers", window_sticker_service.CAR_WINDOW_STICKERS_DIR),
        ("incomplete-listing exports", incomplete_listings_api.INCOMPLETE_EXPORT_DIR),
        ("comment uploads", comment_images._REPO_ROOT / comment_images._DEFAULT_UPLOAD_DIRNAME),
        ("dealer photo uploads", _snippet_default(
            "uploads/dealer", "backend/dealer/routes.py",
            'os.environ.get("DEALER_UPLOAD_ROOT", str(PROJECT_ROOT / "uploads" / "dealer"))')),
        ("/dev pipeline runs", pipeline_jobs.DEV_PIPELINE_OUT_ROOT),
        # The /dev console runs the dealer pipeline inside the web container too.
        *scan,
    ]
    return {"Dockerfile.web": web, "Dockerfile.scanner": scan, "Dockerfile.discovery": scan}


@pytest.mark.parametrize("name", DOCKERFILES)
def test_image_creates_its_writable_dirs_app_owned_from_one_list(name):
    dirs = _writable_dirs(name)
    assert dirs[0] == "/data", dirs
    assert len(dirs) == len(set(dirs)), dirs
    for d in dirs:
        assert d == "/data" or d.startswith(("/data/", "/app/")), d
        assert not d.startswith(("/app/backend", "/app/scripts", "/app/frontend")), d
    joined = re.sub(r"\\\n\s*", " ", _instructions(name))
    assert re.search(r"^RUN install -d -o app -g app \$APP_WRITABLE_DIRS\b", joined, re.M), name
    # Set after the code is copied in and before the RUN that creates the directories.
    assert joined.index("COPY . .") < joined.index("ENV APP_WRITABLE_DIRS=") < joined.index("$APP_WRITABLE_DIRS")


@pytest.mark.parametrize("name", DOCKERFILES)
def test_every_default_write_path_is_under_an_app_owned_dir(name):
    dirs = _writable_dirs(name)
    if name == "Dockerfile.scanner":
        # /app/workspace is a symlink onto the volume there.
        assert "ln -s /data/workspace /app/workspace" in _instructions(name)
        assert "/data/workspace" in dirs

    def resolve(p: str) -> str:
        if name == "Dockerfile.scanner" and (p == "/app/workspace" or p.startswith("/app/workspace/")):
            return "/data/workspace" + p[len("/app/workspace"):]
        return p

    missing = []
    for label, path in _code_write_paths()[name]:
        where = resolve(_in_image(path))
        if not any(where == d or where.startswith(d + "/") for d in dirs):
            missing.append(f"{label}: {where}")
    assert not missing, f"{name}: written by the code but not under APP_WRITABLE_DIRS {dirs}: {missing}"


def test_smoke_writes_in_every_listed_dir_as_app_for_every_kind():
    text = SMOKE.read_text(encoding="utf-8")
    m = re.search(r"^probe_dirs='\n(.*?)\n'$", text, re.M | re.S)
    assert m, "probe_dirs missing from the smoke script"
    probe = m.group(1)
    assert "for d in $APP_WRITABLE_DIRS; do" in probe
    assert 'touch "$f" && rm "$f"' in probe and "stat -L -c %u" in probe
    assert "! touch /app/backend/" in probe
    # Every kind runs it on the root start (with the no_new_privs probe) and on the --user start.
    for kind in ("web", "scanner", "discovery"):
        block = re.search(rf"^  {kind}\)\n(.*?)^    ;;$", text, re.M | re.S)
        assert block, kind
        body = block.group(1)
        assert re.search(r"\$probe_nnp[^\n]*\$probe_dirs", body), f"{kind}: no root-start dirs probe"
        assert re.search(r'--user "\$APP_UID"[^\n]*(\n[^\n]*){0,2}\$probe_dirs', body), f"{kind}: no --user dirs probe"
