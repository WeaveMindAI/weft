#!/usr/bin/env bash
# The test of scripts/check-change.sh's own promises, in a small repository
# where the only checks are script tests: what fails is said to fail, one
# run at a time, an edit made meanwhile is no pass, and a stopped run
# leaves nothing going.
#
# Usage: scripts/check-change.test.sh
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(mktemp -d)"
trap 'rm -rf "$repo"' EXIT
cd "$repo"
git init -q . && git config user.email t@t && git config user.name t
mkdir -p scripts/lib crates
cp "$here/check-change.sh" "$here/run-db-tests.sh" scripts/
cp "$here"/lib/machine-lock.sh "$here"/lib/data-dir.sh "$here"/lib/check-plan.sh scripts/lib/
git add . && git commit -qm start
failed=0
is() { if [ "$2" = "$3" ]; then echo "ok: $1"; else echo "FAILED: $1: expected '$2', got '$3'" >&2; failed=1; fi; }
# a_test <name> <body>: a script test the run will pick up.
a_test() { printf '#!/usr/bin/env bash\n%s\n' "$2" > "scripts/$1.test.sh"; chmod +x "scripts/$1.test.sh"; }
run() { rc=0; scripts/check-change.sh > "$repo/.git/out" 2>&1 || rc=$?; }
wait_for() { local n=0; until [ -e "$1" ] || [ "$n" = 100 ]; do sleep 0.1; n=$((n + 1)); done; }

a_test good 'exit 0'; a_test bad 'echo "error: broken on purpose"; exit 1'
run
is "a check that fails fails the run" "1 FAILED" "$rc $(tail -1 .git/out | cut -d' ' -f1)"
is "and its error is shown" 1 "$(grep -c 'error: broken on purpose' .git/out)"
rm scripts/bad.test.sh
run
is "a run whose checks all pass passes" "0 all" "$rc $(tail -1 .git/out | cut -d' ' -f1)"

a_test good ': > .git/began; sleep 2'
( run; echo "$rc" > .git/first ) & wait_for .git/began
second=0; scripts/check-change.sh > .git/out2 2>&1 || second=$?
wait
is "a second run in the same checkout is refused" "1 1" "$second $(grep -c 'already running' .git/out2)"
is "and the first one is not disturbed" 0 "$(cat .git/first)"

rm .git/began
( run; echo "$rc" > .git/first ) & wait_for .git/began
echo changed > crates/late.txt; wait
is "an edit made meanwhile is no pass" "1 1" "$(cat .git/first) $(grep -c 'run it again' .git/out)"
rm crates/late.txt .git/began

# A command three processes down, told apart by its odd length.
# It does not listen to TERM, and its parents are gone before it.
a_test good ': > .git/began; bash -c "bash -c \"trap : TERM; while :; do sleep 98.7654; done\"; :"'
scripts/check-change.sh > .git/out 2>&1 & pid=$!
wait_for .git/began; sleep 0.3; kill -TERM "$pid"; rc=0; wait "$pid" || rc=$?
is "a stopped run says so" 143 "$rc"
is "and leaves nothing it started" 0 "$(ps -A -o args= | grep -c '^sleep 98.7654' || true)"
is "nor the shell above it" 0 "$(ps -A -o args= | grep -c '^bash -c trap : TERM; while' || true)"
rm .git/began; a_test good 'exit 0'; run
is "the next run starts normally after it" 0 "$rc"
exit "$failed"
