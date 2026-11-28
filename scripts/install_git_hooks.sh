#!/bin/sh
# Install the git hooks from a trusted ref into a directory outside the work tree.
#
#   git fetch origin && scripts/install_git_hooks.sh            # hooks from origin/main
#   scripts/install_git_hooks.sh <ref>                          # hooks from another ref
#
# With `git config core.hooksPath scripts/git-hooks` (the default setup) the pre-push hook is the
# work tree's file, so a checked-out review branch supplies the hook that judges its own push. The
# hook already runs the secret scan and the release guard from the remote's main (see the header
# of scripts/git-hooks/pre-push); this script closes the remaining gap by copying the hook files
# themselves from <ref> (default origin/main) into $(git rev-parse --git-common-dir)/trusted-hooks
# and pointing core.hooksPath there. Checking out a branch never changes that directory. Rerun the
# script after a release changes scripts/git-hooks/ (docs/RELEASING.md, "One-time setup").
set -eu

ref="${1:-origin/main}"
if ! git rev-parse --verify -q "$ref^{commit}" >/dev/null; then
  echo "install_git_hooks: $ref does not resolve; run git fetch origin first" >&2
  exit 1
fi
names="$(git ls-tree --name-only "$ref:scripts/git-hooks" 2>/dev/null)" || names=""
if [ -z "$names" ]; then
  echo "install_git_hooks: $ref has no scripts/git-hooks/" >&2
  exit 1
fi

common="$(cd "$(git rev-parse --git-common-dir)" && pwd)"
dir="$common/trusted-hooks"
tmp="$dir.tmp.$$"
rm -rf "$tmp"
mkdir -p "$tmp"
for name in $names; do
  git show "$ref:scripts/git-hooks/$name" >"$tmp/$name"
  chmod 755 "$tmp/$name"
done
rm -rf "$dir"
mv "$tmp" "$dir"
git config core.hooksPath "$dir"
echo "install_git_hooks: installed $(echo "$names" | tr '\n' ' ')from $ref ($(git rev-parse --short "$ref")) into $dir"
echo "install_git_hooks: core.hooksPath = $(git config --get core.hooksPath)"
