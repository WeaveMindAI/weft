#!/usr/bin/env bash
# Whether a change needs CI's Rust checks: reads the changed paths on
# stdin, one per line, and prints `false` when no Rust check can tell the
# change happened, `true` in every other case. ci.yml's `changes` job
# asks it for each pull request.
#
# The list names what is provably NOT read by a Rust check, never what
# is: the Rust code and its tests read far more than `crates/` (the
# catalog, the packages, the templates, the examples, the workflows'
# pins), so anything not listed here counts as Rust.
#
#   docs/**   the book. No crate, build script or test opens a file in
#             it (the CLI prints some of its paths, as text).
#   /*.md     the markdown at the root of the repository.
#
# A change with no path at all prints `true`: nothing to prove it from.
#
# Usage: git diff --no-renames --name-only <base> <head> | scripts/ci-rust-checks-needed.sh
set -euo pipefail

seen=0
while IFS= read -r path || [ -n "$path" ]; do
  [ -n "$path" ] || continue
  seen=1
  case "$path" in
    docs/*) ;;
    */*) echo true; exit 0 ;;
    *.md) ;;
    *) echo true; exit 0 ;;
  esac
done
if [ "$seen" -eq 1 ]; then echo false; else echo true; fi
