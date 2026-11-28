#!/usr/bin/env bash
# Regenerate the hashed lock files in requirements/ from the requirements*.txt inputs.
#
#   scripts/lock_requirements.sh            # re-resolve every lock (keeps current pins where they still fit)
#   scripts/lock_requirements.sh --upgrade  # re-resolve every lock to the newest allowed versions
#
# The requirements*.txt files stay the human-edited inputs (floors and caps). The locks are what
# the images and CI install, with `pip install --require-hashes --no-deps -r requirements/<x>.lock`:
#
#   requirements/web.lock        requirements-web.txt + requirements/torch-cpu.in      (Dockerfile.web)
#   requirements/scanner.lock    requirements-scanner.txt                              (Dockerfile.scanner)
#   requirements/discovery.lock  requirements-scanner.txt + requirements-browser.txt   (Dockerfile.discovery)
#   requirements/ci.lock         requirements.txt + requirements-test.txt + torch-cpu  (CI pytest jobs)
#   requirements/pip-audit.lock  requirements/pip-audit.in                             (CI audit venv)
#
# Resolved for CPython 3.12 on Linux (x86_64-manylinux_2_28, what Railway runs). Every file of each
# pinned version gets a hash, so the same lock also installs on aarch64 Linux. torch comes from the
# PyTorch CPU index (uv --torch-backend cpu routes only the PyTorch packages there); everything else
# comes from PyPI. backend/tests/test_requirements_locks.py fails when an input names a package its
# lock lacks, so an edited requirements*.txt needs a rerun of this script in the same commit.
#
# Needs uv (https://docs.astral.sh/uv/; `pip install uv==0.11.32` works). Network: pypi.org,
# files.pythonhosted.org and download.pytorch.org.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if ! command -v uv >/dev/null 2>&1; then
  echo "lock_requirements: uv not found; install it with: pip install uv==0.11.32" >&2
  exit 1
fi

extra=()
case "${1:-}" in
  "") ;;
  --upgrade) extra+=(--upgrade) ;;
  *) echo "usage: $0 [--upgrade]" >&2; exit 2 ;;
esac

compile() {  # compile <lock> <input>...
  local out="$1"; shift
  uv pip compile "$@" \
    --quiet \
    --generate-hashes \
    --python-version 3.12 \
    --python-platform x86_64-manylinux_2_28 \
    --torch-backend cpu \
    --custom-compile-command "scripts/lock_requirements.sh" \
    "${extra[@]}" \
    -o "$out"
  echo "lock_requirements: wrote $out ($(grep -c '^[A-Za-z0-9]' "$out") packages)"
}

compile requirements/web.lock requirements-web.txt requirements/torch-cpu.in
compile requirements/scanner.lock requirements-scanner.txt
compile requirements/discovery.lock requirements-scanner.txt requirements-browser.txt
compile requirements/ci.lock requirements.txt requirements-test.txt requirements/torch-cpu.in
compile requirements/pip-audit.lock requirements/pip-audit.in
