#!/usr/bin/env bash
# Run the suites that need a real Postgres, against a throwaway one.
#
# These tests compile in every test build, and nextest's `db` profile is what
# picks them (`.config/nextest.toml`): each crate's `db` test binary, and any
# `db_tests` module inside a library. A plain `cargo nextest run` leaves them
# out. They read $DATABASE_URL and create their own randomly named database
# per test, dropping it afterwards. A test that only needs a schema to work
# on starts as a copy of a template database the run builds once per list
# of groups (`weft_task_store::db::testing::with_groups`).
#
# Why a container rather than the Postgres weft runs: these tests create and
# drop databases on whatever server they are pointed at, and the one your local
# weft uses is holding your projects and your run history.
#
# Usage:
#   scripts/run-db-tests.sh                 # every crate that has them
#   scripts/run-db-tests.sh weft-broker     # just this crate
#   scripts/run-db-tests.sh weft-dispatcher an_upgraded_database
#                                           # and just tests matching a name
#                                           # (a plain substring of the test's
#                                           # name, `<file>::<test>`; matching
#                                           # none fails loudly)
#   scripts/run-db-tests.sh weft-dispatcher test_name db_lifecycle
#                                           # and only the tests in this file
#
# Set DATABASE_URL yourself and the script uses that server instead of
# starting a container. The templates of a run stay on such a server until
# the next run there drops them (a throwaway container takes them with it).
#
# The build takes its turn in the machine's build slot, one heavy cargo
# build at a time shared with setup.sh and the e2e and node-test runners:
# a run that finds another build going says which, and waits. The slot is
# handed back before the tests start: they compile nothing, so the next
# build on the machine does not wait for them. They run from names of
# their own for the binaries this build made (lib/frozen-binaries.sh), so
# a build started in this checkout meanwhile changes nothing they run.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.." || exit 1
# shellcheck source=lib/machine-lock.sh
. "$SCRIPT_DIR/lib/machine-lock.sh"
# shellcheck source=lib/frozen-binaries.sh
. "$SCRIPT_DIR/lib/frozen-binaries.sh"
trap machine_lock_release_mine EXIT

# Every crate whose tests need a database. A new one goes here.
ALL_CRATES=(weft-dispatcher weft-broker weft-access-store weft-task-store weft-platform-local weft-runtime)
CRATES=("${ALL_CRATES[@]}")

only_crate="${1:-}"
filter="${2:-}"
test_target="${3:-}"
if [ "$#" -gt 3 ] || { [ -n "$test_target" ] && { [ -z "$only_crate" ] || [ -z "$filter" ]; }; }; then
  echo "usage: scripts/run-db-tests.sh [crate [test-name-filter [test-file]]]" >&2
  exit 1
fi
if [ -n "$only_crate" ]; then
  found=0
  for c in "${ALL_CRATES[@]}"; do [ "$c" = "$only_crate" ] && found=1; done
  if [ "$found" -eq 0 ]; then
    echo "no db tests in '$only_crate'; it is one of: ${ALL_CRATES[*]}" >&2
    exit 1
  fi
  CRATES=("$only_crate")
fi

command -v cargo-nextest >/dev/null 2>&1 || {
  echo "cargo-nextest is missing; install it with: cargo install cargo-nextest --locked" >&2
  exit 1
}

if [ -z "${DATABASE_URL:-}" ]; then
  # shellcheck source=lib/throwaway-postgres.sh
  . "$SCRIPT_DIR/lib/throwaway-postgres.sh"
  echo "waiting for postgres..."
  # Trap installed BEFORE the start: the helper exports the container
  # name before running it, so a Ctrl-C during the pull or the
  # readiness wait still removes it.
  trap 'docker rm -f -v "${THROWAWAY_PG_CONTAINER:-}" >/dev/null 2>&1 || true; rm -rf "${built:-}" "${frozen:-}"; machine_lock_release_mine' EXIT
  start_throwaway_postgres weft-db-tests || exit 1
  export DATABASE_URL="$THROWAWAY_DATABASE_URL"
  echo "postgres keeps its data in/on: $THROWAWAY_PG_STORAGE"
else
  trap 'rm -rf "${built:-}" "${frozen:-}"; machine_lock_release_mine' EXIT
fi

# The tests seal and open credential rows, and there is no key to fall
# back on: a throwaway one for this run, unless the shell names one.
# SYNC: CREDENTIAL_ENCRYPTION_KEY <-> crates/weft-access-store/src/crypt.rs (KEY_ENV)
if [ -z "${CREDENTIAL_ENCRYPTION_KEY:-}" ]; then
  CREDENTIAL_ENCRYPTION_KEY="$(head -c 32 /dev/urandom | base64)"
  export CREDENTIAL_ENCRYPTION_KEY
fi

echo "running against $DATABASE_URL"
# Every crate in ONE nextest run: cargo builds them all at once, and
# nextest runs every test of every test binary side by side (cargo test
# runs the binaries one after another). Each test makes its own database,
# so nothing they share needs them in order.
# The whole workspace is BUILT every time, and the crate, file and name
# narrow only what RUNS: a build of some crates alone turns on different
# features of the crates under them (a `test-helpers` one crate's tests
# ask for, `serve` on the task store), so cargo would compile a second
# copy of most of the workspace instead of reusing the one every other
# test run builds. The `db` profile adds the rest of the selection: only
# the database tests.
selection=""
for crate in "${CRATES[@]}"; do
  selection="${selection:+$selection | }package($crate)"
done
selection="($selection)"
# Each file is a module of its crate's `db` binary, so its tests are the
# ones whose name starts with `<file>::`.
[ -n "$test_target" ] && selection="$selection & test(/^${test_target}::/)"
# A filter is a plain substring of test names (`~`, nextest's contains
# matcher), not a regex; a name is `<file>::<test>`. nextest refuses a run in
# which no test matched, so a filter that selects nothing fails loudly
# instead of reporting green on a suite where nothing executed. It is spliced
# into the filter expression, so anything but a test name's own characters
# (`a|b` would select other crates' tests) is refused rather than run.
if [ -n "$filter" ] && [[ ! "$filter" =~ ^[A-Za-z0-9_:]+$ ]]; then
  echo "scripts/run-db-tests.sh: the test-name filter '$filter' holds characters a test name cannot; pass one plain name or name part, and run the script once per name" >&2
  exit 1
fi
[ -n "$filter" ] && selection="$selection & test(~$filter)"

# Build in the slot, run outside it. The build leaves what it made written
# down (which test binaries, where), and the run reads that instead of
# asking cargo again, so nothing compiles once the slot is handed back,
# whatever was edited meanwhile. Still inside the slot, each test binary
# gets a name in a folder of this run's own, and the tests run from
# there: a build made in this checkout while they run replaces the
# binaries under `target/`, never the ones this run started on.
built="$(mktemp -d)" || exit 1
frozen=""
build() {
  cargo nextest list --workspace --list-type binaries-only --message-format json > "$built/binaries.json" \
    && cargo metadata --format-version 1 > "$built/cargo-metadata.json" \
    && frozen="$(freeze_test_binaries "$built/binaries.json")"
}
with_build_slot build || exit 1
rc=0
cargo nextest run --no-fail-fast --profile db \
  --binaries-metadata "$built/binaries.json" --cargo-metadata "$built/cargo-metadata.json" \
  --target-dir-remap "$frozen" \
  -E "$selection" || rc=$?
if changed="$(frozen_binaries_changed "$frozen")"; then
  echo "scripts/run-db-tests.sh: these test binaries were written into while the tests ran, so this result cannot be trusted; run it again:" >&2
  echo "$changed" >&2
  rc=1
fi
if [ -n "${THROWAWAY_PG_CONTAINER:-}" ] && used="$(throwaway_postgres_used_mb)" && [ -n "$used" ]; then
  echo "postgres holds $used MB in memory as the tests end, of the $THROWAWAY_PG_MEMORY_MB MB it may take"
fi
if [ "$rc" -ne 0 ] && [ -n "${THROWAWAY_PG_CONTAINER:-}" ] && throwaway_postgres_out_of_space; then
  echo "scripts/run-db-tests.sh: the throwaway postgres filled the ${THROWAWAY_PG_MEMORY_MB} MB of memory its data is kept in, so tests failed on \"No space left on device\"; raise THROWAWAY_PG_MEMORY_MB in scripts/lib/throwaway-postgres.sh" >&2
fi
exit "$rc"
