#!/usr/bin/env bash
# The test of scripts/run-compiler-tests.sh, with a test binary that only
# says how it was started.
#
# Usage: scripts/run-compiler-tests.test.sh
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$(mktemp -d)" && pwd -P)"
trap 'rm -rf "$repo"' EXIT
mkdir -p "$repo/scripts" "$repo/crates/weft-compiler" "$repo/target"
cp "$here/run-compiler-tests.sh" "$repo/scripts/"
cd "$repo"
failed=0
is() { if [ "$2" = "$3" ]; then echo "ok: $1"; else echo "FAILED: $1: expected '$2', got '$3'" >&2; failed=1; fi; }
cat > target/integration-1 <<'BINARY'
#!/usr/bin/env bash
echo "in $(basename "$PWD"), $CARGO_MANIFEST_DIR: $*"
exit "${ENDS_WITH:-0}"
BINARY
chmod +x target/integration-1
# As nextest prints it: on one line, every binary of the workspace.
listing() { # binary id
  printf '{"rust-build-meta":{"target-directory":"%s"},"rust-binaries":{"weft-cli::x":{"binary-id":"weft-cli::x","binary-name":"x","package-id":"p","kind":"test","binary-path":"/nowhere","build-platform":"target"},"%s":{"binary-id":"%s","binary-name":"integration","package-id":"path+file:///w#weft-compiler@0.1.0","kind":"test","binary-path":"%s","build-platform":"target"}}}' \
    "$repo/target" "$1" "$1" "$repo/target/integration-1" > binaries.json
}
run() { rc=0; said="$("$@" scripts/run-compiler-tests.sh binaries.json 2>&1)" || rc=$?; }
threads() { sed 's/.*--test-threads //' <<< "$said"; }
cores="$(getconf _NPROCESSORS_ONLN)"

listing weft-compiler::integration
run env NEXTEST_TEST_THREADS=3
is "it runs every test but the sweep, from the crate's folder" \
  "0 in weft-compiler, $repo/crates/weft-compiler: --skip node_test_sweep::every_stdlib_node_test_passes --test-threads 3" "$rc $said"
run env -u NEXTEST_TEST_THREADS
is "with no width named, one test a core" "$cores" "$(threads)"
run env NEXTEST_TEST_THREADS=num-cpus
is "num-cpus is the same" "$cores" "$(threads)"
run env NEXTEST_TEST_THREADS=-100000
is "leaving more cores free than there are still runs one" 1 "$(threads)"
run env NEXTEST_TEST_THREADS=many
is "a width that is none is refused" "1 1" "$rc $(grep -c 'NEXTEST_TEST_THREADS=many' <<< "$said")"
run env ENDS_WITH=101
is "a test that fails fails the run" 101 "$rc"
listing weft-compiler::renamed
run env
is "a build without the binary is no pass" "1 1" "$rc $(grep -c 'lists no test binary' <<< "$said")"
exit "$failed"
