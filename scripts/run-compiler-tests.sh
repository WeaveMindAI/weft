#!/usr/bin/env bash
# Run weft-compiler's integration tests in one process, all but the node
# test sweep (which has a run of its own).
#
# Most of them read the whole standard library's catalog first, more than
# half a second of work. nextest starts a process per test, so each read it
# again: 390 reads, two fifths of all the time CI's tests took. As threads
# of one process they read it once (`rig::stdlib`). No other test binary is
# run this way: others set environment variables, which needs a process
# each.
#
# Usage:
#   scripts/run-compiler-tests.sh                   # build the tests, then run
#   scripts/run-compiler-tests.sh <binaries.json>   # on a build already made: what
#                                                   # `cargo nextest list --list-type binaries-only
#                                                   # --message-format json` printed
#
# NEXTEST_TEST_THREADS says how many run at once, as it does for nextest:
# a number, `num-cpus`, or how many cores to leave free (`-4`). One core
# each when unset.
#
# A test that hangs would hang them all, and nothing here can stop one
# alone, so the whole run is stopped after ten minutes.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# SYNC: the binary's name <-> scripts/check-change.sh, .github/workflows/ci.yml (the `test` job)
binary_id=weft-compiler::integration
# SYNC: the sweep's name <-> scripts/check-change.sh, .github/workflows/ci.yml, crates/weft-compiler/tests/integration/node_test_sweep.rs
sweep=node_test_sweep::every_stdlib_node_test_passes
longest=600

if [ "$#" -gt 0 ]; then
  listed="$(cat "$1")"
else
  listed="$(cargo nextest list --workspace --locked --list-type binaries-only --message-format json)"
fi
binary="$(grep -o "\"binary-id\":\"$binary_id\"[^}]*\"binary-path\":\"[^\"]*\"" <<< "$listed" | sed 's/.*"binary-path":"//; s/"$//' || true)"
if [ ! -x "$binary" ]; then
  echo "scripts/run-compiler-tests.sh: the build lists no test binary $binary_id that is there (found: '$binary')" >&2
  exit 1
fi

threads="${NEXTEST_TEST_THREADS:-num-cpus}"
cores="$(getconf _NPROCESSORS_ONLN)"
if [ "$threads" = num-cpus ]; then
  threads="$cores"
elif [[ "$threads" =~ ^-[0-9]+$ ]]; then
  threads=$((cores + threads))
  [ "$threads" -ge 1 ] || threads=1
elif [[ ! "$threads" =~ ^[1-9][0-9]*$ ]]; then
  echo "scripts/run-compiler-tests.sh: NEXTEST_TEST_THREADS=$threads is no number of threads (a number, num-cpus, or -<cores to leave free>)" >&2
  exit 1
fi

# From the crate's folder, as cargo and nextest run a test. perl sets the
# alarm, which outlives the exec: macOS has no `timeout`.
export CARGO_MANIFEST_DIR="$PWD/crates/weft-compiler"
cd crates/weft-compiler
rc=0
perl -e 'alarm shift @ARGV; exec @ARGV or die "run $ARGV[0]: $!\n"' "$longest" \
  "$binary" --skip "$sweep" --test-threads "$threads" || rc=$?
if [ "$rc" = 142 ]; then
  echo "error: stopped after $longest seconds: a test of $binary_id hangs. The last tests named above ended; run the others one a process with cargo nextest run --workspace -E 'binary_id($binary_id)'" >&2
fi
exit "$rc"
