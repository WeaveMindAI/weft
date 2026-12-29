#!/usr/bin/env bash
# Run built test binaries under names no later build can change.
#
# A run that hands the build slot back before its tests start would
# otherwise run them by path out of `target/`, where the next build in
# the same checkout (another script, an editor, a `cargo test` typed
# beside it) writes its own. A test binary started after that is the new
# code, so one result mixes two versions.
#
# `freeze_test_binaries` gives every test binary of a build a second
# name (a hard link) in a folder of this run's own, inside the same
# target folder, and the tests run from there (nextest's
# `--target-dir-remap`). A build that makes a binary again removes its
# path and writes a new file, so the name here keeps the file the run
# built. A link takes no time to make and no disk beside the original.
# Should a tool ever write into such a file in place instead,
# `frozen_binaries_changed` sees it and the caller fails the run.
#
# Only the test binaries are named: a test that runs another built
# program (`CARGO_BIN_EXE_*`) cannot be run this way.
#
# Source it; do not run it. Written for bash 3.2.

# The folder, inside a target folder, that holds one folder per run.
_FROZEN_BINARIES_DIR=test-binaries-of-a-run

# freeze_test_binaries <binaries.json>
# <binaries.json> is what `cargo nextest list --list-type binaries-only
# --message-format json` printed. Prints the folder to hand to
# `--target-dir-remap`, named after this process; the caller removes it
# when its run ends. Folders left by runs that were killed are removed
# here, so the files they name do not stay on disk for good.
freeze_test_binaries() {
  local listed="$1" target runs mine left binary path
  target="$(grep -o '"target-directory":"[^"]*"' "$listed" | head -n1 | sed 's/^"target-directory":"//; s/"$//')"
  if [ -z "$target" ] || [ ! -d "$target" ]; then
    echo "freeze_test_binaries: $listed names no target folder that exists" >&2
    return 1
  fi
  runs="$target/$_FROZEN_BINARIES_DIR"
  mine="$runs/$$"
  for left in "$runs"/*; do
    [ -d "$left" ] || continue
    kill -0 "${left##*/}" 2>/dev/null || rm -rf "$left"
  done
  rm -rf "$mine"
  mkdir -p "$mine" || return 1
  binary=0
  while IFS= read -r path; do
    case "$path" in
      "$target"/*) ;;
      *)
        echo "freeze_test_binaries: the test binary $path is outside the target folder $target" >&2
        return 1
        ;;
    esac
    mkdir -p "$mine/$(dirname "${path#"$target"/}")" || return 1
    ln "$path" "$mine/${path#"$target"/}" || return 1
    binary=$((binary + 1))
  done < <(grep -o '"binary-path":"[^"]*"' "$listed" | sed 's/^"binary-path":"//; s/"$//')
  if [ "$binary" -eq 0 ]; then
    echo "freeze_test_binaries: $listed names no test binary" >&2
    return 1
  fi
  # Written after the last link: a file here changed later than this one
  # was written into in place.
  : > "$mine/.frozen" || return 1
  printf '%s\n' "$mine"
}

# frozen_binaries_changed <folder>
# Prints the binaries in a folder `freeze_test_binaries` made that were
# written into since; 0 when there is one, 1 when the run's binaries are
# all what it built.
frozen_binaries_changed() {
  local changed
  changed="$(find "$1" -type f -newer "$1/.frozen")"
  [ -n "$changed" ] || return 1
  printf '%s\n' "$changed"
}
