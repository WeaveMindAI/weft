#!/usr/bin/env bash
# The test of scripts/lib/machine-lock.sh: how many builds go at once.
#
# Usage: scripts/lib/machine-lock.test.sh
set -euo pipefail
lib="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
failed=0
is() { if [ "$2" = "$3" ]; then echo "ok: $1"; else echo "FAILED: $1: expected '$2', got '$3'" >&2; failed=1; fi; }

# most_at_once <slots> <builds>: start them together and print how many
# were ever inside at the same time.
most_at_once() {
  local n
  rm -rf "$dir/in" "$dir/seen"; mkdir "$dir/in"; : > "$dir/seen"
  for n in $(seq 1 "$2"); do
    WEFT_BUILD_SLOTS="$1" bash -c '
      . "$1/machine-lock.sh"
      weft_build_slot_lock="$2/build-slot.lock"; _weft_build_slot_first="$weft_build_slot_lock"
      inside() { : > "$1/in/$2"; ls "$1/in" | wc -l >> "$1/seen"; sleep 0.4; rm "$1/in/$2"; return "$3"; }
      rc=0; with_build_slot inside "$2" "$3" 7 || rc=$?
      [ "$rc" = 7 ] || echo "lost status $rc" >> "$2/lost"
      # Nested, it runs under the slot it holds instead of waiting on itself.
      with_build_slot with_build_slot true || echo "nested failed" >> "$2/lost"
    ' _ "$lib" "$dir" "$n" 2>/dev/null &
  done
  wait
  sort -n "$dir/seen" | tail -1 | tr -d ' '
}

is "one build at a time by default" 1 "$(most_at_once 1 3)"
is "two when the machine says two" 2 "$(most_at_once 2 4)"
is "every build ran, with its own exit status, and a nested one too" "" "$(cat "$dir/lost" 2>/dev/null || true)"
refused="$(WEFT_BUILD_SLOTS=none bash -c '. "$1/machine-lock.sh"; with_build_slot true' _ "$lib" 2>&1 || true)"
is "a slot count that is not a number is refused" "WEFT_BUILD_SLOTS must be a number from 1 up, got 'none'" "$refused"
exit "$failed"
