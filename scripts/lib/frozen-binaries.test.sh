#!/usr/bin/env bash
# The test of scripts/lib/frozen-binaries.sh: a run's test binaries stay
# the ones it built while a later build replaces them, and a binary
# written into in place is seen. CI runs it beside the other script tests.
#
# Usage: scripts/lib/frozen-binaries.test.sh
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=frozen-binaries.sh
. "$here/frozen-binaries.sh"
failed=0
work="$(mktemp -d)" || exit 1
trap 'rm -rf "$work"' EXIT

ok() { echo "ok: $1"; }
bad() { echo "FAILED: $1" >&2; failed=1; }

target="$work/target"
one="$target/debug/build/weft-broker/0123456789abcdef/out/db-aaaa"
two="$target/debug/deps/weft_core-bbbb"
mkdir -p "$(dirname "$one")" "$(dirname "$two")"
echo "built first" > "$one"
echo "built first" > "$two"
listed="$work/binaries.json"
printf '{"rust-build-meta":{"target-directory":"%s"},"rust-binaries":{"a":{"binary-path":"%s","kind":"test"},"b":{"binary-path":"%s","kind":"test"}}}\n' "$target" "$one" "$two" > "$listed"

# A run that was killed left its folder; its process is gone.
gone="$(sh -c 'echo $$')"
mkdir -p "$target/$_FROZEN_BINARIES_DIR/$gone"
echo "left behind" > "$target/$_FROZEN_BINARIES_DIR/$gone/old"

frozen="$(freeze_test_binaries "$listed")" || bad "freezing a build's test binaries"
[ -d "$frozen" ] && [ "${frozen#"$target"/}" != "$frozen" ] && ok "the run's folder is inside the target folder" || bad "the run's folder is inside the target folder: $frozen"
[ ! -e "$target/$_FROZEN_BINARIES_DIR/$gone" ] && ok "a killed run's folder is removed" || bad "a killed run's folder is removed"
[ "$one" -ef "$frozen/debug/build/weft-broker/0123456789abcdef/out/db-aaaa" ] && [ "$two" -ef "$frozen/debug/deps/weft_core-bbbb" ] \
  && ok "each binary has a second name at the same place under the run's folder" || bad "each binary has a second name at the same place under the run's folder"
frozen_binaries_changed "$frozen" >/dev/null && bad "nothing was written into yet" || ok "nothing was written into yet"

# A later build makes a binary again the way cargo and the linker do:
# the path is removed and a new file written.
sleep 1
rm "$one"
echo "built again" > "$one"
[ "$(cat "$frozen/debug/build/weft-broker/0123456789abcdef/out/db-aaaa")" = "built first" ] \
  && ok "a binary built again leaves the run's own untouched" || bad "a binary built again leaves the run's own untouched"
frozen_binaries_changed "$frozen" >/dev/null && bad "a replaced binary is no change to the run's" || ok "a replaced binary is no change to the run's"

# A tool that writes into the file in place changes the run's binary too.
echo "written in place" > "$two"
changed="$(frozen_binaries_changed "$frozen")" && [ "$changed" = "$frozen/debug/deps/weft_core-bbbb" ] \
  && ok "a binary written into in place is named" || bad "a binary written into in place is named: $changed"

printf '{"rust-build-meta":{"target-directory":"%s"},"rust-binaries":{}}\n' "$target" > "$listed"
freeze_test_binaries "$listed" >/dev/null 2>&1 && bad "a build with no test binary is refused" || ok "a build with no test binary is refused"
printf '{"rust-build-meta":{"target-directory":"%s"},"rust-binaries":{"a":{"binary-path":"%s"}}}\n' "$target" "$work/elsewhere" > "$listed"
freeze_test_binaries "$listed" >/dev/null 2>&1 && bad "a binary outside the target folder is refused" || ok "a binary outside the target folder is refused"

exit "$failed"
