#!/usr/bin/env bash
# scripts/build-changed-images.sh, in a repository of its own with a `docker`
# that only writes down what it was asked to build.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/repo/scripts" "$work/repo/catalog/a/one/images/x" "$work/repo/catalog/b/two/images/y"
cp "$here/build-changed-images.sh" "$work/repo/scripts/"
printf '#!/bin/sh\nfor image; do :; done\necho "$image" >> "%s/built"\ncase "$image" in *"${BREAKS:-nothing}"*) exit 1 ;; esac\n' "$work" > "$work/bin/docker"
chmod +x "$work/bin/docker"
export PATH="$work/bin:$PATH"
cd "$work/repo"
echo "FROM a" > catalog/a/one/images/x/Dockerfile
echo "FROM b" > catalog/b/two/images/y/Dockerfile
git init -q . && git add -A && git -c user.name=t -c user.email=t@t commit -qm first

expect() { # what, the images built, arguments
  local what="$1" want="$2" got; shift 2
  : > "$work/built"
  scripts/build-changed-images.sh "$@" > "$work/said" 2>&1 || true
  got="$(paste -sd' ' "$work/built")"
  [ "$got" = "$want" ] || { echo "FAILED: $what: built '$got', expected '$want'"; cat "$work/said"; exit 1; }
}
x=catalog/a/one/images/x y=catalog/b/two/images/y
expect "nothing changed" "" HEAD
expect "all of them" "$x $y" --all
expect "a commit that is not here builds all" "$x $y" 0000000000000000000000000000000000000000
echo "FROM c" > "$y/Dockerfile"
expect "an uncommitted edit counts" "$y" HEAD
git checkout -q -- "$y/Dockerfile"; touch "$x/new"
expect "a new file counts" "$x" HEAD
BREAKS=images/x expect "one that fails does not hide the next" "$x $y" --all
if BREAKS=images/x scripts/build-changed-images.sh --all >/dev/null 2>&1; then echo "FAILED: a broken image passed"; exit 1; fi
echo ok
