#!/usr/bin/env bash
# Check a change: works out what it can break, builds once, runs every
# check side by side and prints one line per check, then the errors of
# the ones that failed. Everything else goes to log files.
#
# Usage:
#   scripts/check-change.sh                     # the uncommitted change
#   scripts/check-change.sh --db weft-broker::a_claim_lasts --db weft-dispatcher::drains
#                                               # plus these database tests, each
#                                               # <crate>::<part of the test's name>
#   scripts/check-change.sh --quick             # does it compile (Rust and TypeScript)
#   scripts/check-change.sh --since origin/main # the commits since then too
#   scripts/check-change.sh --pr                # everything a pull request runs
#   scripts/check-change.sh --plan              # only say what would run
#
# Finish every edit of the round first: a run is one build and one pass.
# If a file a check reads changes while it runs, the run fails: what it
# checked is not what is on disk. One run at a time per checkout.
#
# The database tests are named by you, because only the change says which
# matter; the run lists the crates that have some when a change touches
# them and none was named. The end-to-end tests are never run here
# (scripts/run-e2e.sh).
#
# WEFT_CHECK_SERIAL=1 runs one check at a time, for a machine short of
# memory.
set -uo pipefail
# The braces make bash read the whole script before it runs any of it, so
# an edit made during a run cannot change what the rest of the run does.
{
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$here/.." || exit 1
# shellcheck source=scripts/lib/machine-lock.sh
. scripts/lib/machine-lock.sh

usage() { sed -n '2,/^set -uo/p' "$0" | sed '$d; s/^# \{0,1\}//'; }
since=HEAD pr=0 quick=0 plan_only=0 db=()
while [ $# -gt 0 ]; do
  case "$1" in
    --db) [ $# -ge 2 ] || { usage >&2; exit 2; }
      case "$2" in ?*::?*) db+=("$2") ;; *) echo "--db takes <crate>::<part of the test's name>, got '$2'" >&2; exit 2 ;; esac
      shift ;;
    --since) [ $# -ge 2 ] || { usage >&2; exit 2; }; since="$2"; shift ;;
    --pr) pr=1 ;;
    --quick) quick=1 ;;
    --plan) plan_only=1 ;;
    -h | --help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done
if [ "$pr" = 1 ] && { [ "$quick" = 1 ] || [ "${#db[@]}" -gt 0 ] || [ "$since" != HEAD ]; }; then
  echo "--pr runs everything against origin/main already: pass it alone" >&2; exit 2
fi
if [ "$pr" = 1 ]; then since=origin/main; fi

if [ "$quick" = 1 ] && [ "${#db[@]}" -gt 0 ]; then
  echo "--quick only compiles, so it runs no --db test: drop one of the two" >&2; exit 2
fi

base="$(git merge-base "$since" HEAD)" || exit 1
changed() { git diff --no-renames --name-only "$base" -- && git ls-files --others --exclude-standard; }
paths="$(changed)" || exit 1
if [ "$pr" = 1 ]; then
  plan="$(printf '%s\n' "rust all" examples parse-only "js graph" "js connect" "js syntax" "js vscode" "js browser" \
    bridge images tangle docs terraform workflows hack bump db-all \
    "python catalog/postgres/database/images/credential/test_bootstrap.py" \
    "python catalog/computer/computer/images/computer/test_computer.py"
    # SYNC: which files are script tests <-> .github/workflows/ci.yml (script tests)
    for test in scripts/*.test.sh scripts/lib/*.test.sh; do echo "script $test"; done)"
else
  plan="$(scripts/lib/check-plan.sh <<< "$paths")" || exit 1
fi
has() { grep -qx -- "$1" <<< "$plan"; }

# The Rust tests to run, as a nextest filter. The node test sweep is a
# build of a second workspace inside one test, so it runs beside the
# others instead of holding them up. The rest of the compiler's integration
# tests run in one process, which reads the standard library once for them
# all (scripts/run-compiler-tests.sh).
# SYNC: the sweep's name <-> .github/workflows/ci.yml, scripts/run-compiler-tests.sh, crates/weft-compiler/tests/integration/node_test_sweep.rs
sweep='test(=node_test_sweep::every_stdlib_node_test_passes)'
# SYNC: the binary's name <-> .github/workflows/ci.yml, scripts/run-compiler-tests.sh
one_process='binary_id(weft-compiler::integration)'
rust="$(sed -n 's/^rust //p' <<< "$plan")"
scope=""
if [ "$rust" = all ]; then
  scope='all()'
elif [ -n "$rust" ]; then
  scope="$(sed 's/.*/rdeps(&)/' <<< "$rust" | paste -sd'|' -)"
fi

echo "what changed since $since: $(grep -c . <<< "$paths") files"
if [ -n "$plan" ]; then grep -v '^nothing ' <<< "$plan" | sed 's/^/  /'; fi
unread="$(grep -c '^nothing ' <<< "$plan" || true)"
[ "$unread" = 0 ] || echo "  ($unread changed files no check reads)"
for one in ${db[@]+"${db[@]}"}; do echo "  db $one"; done
if [ "$pr" = 0 ] && [ "${#db[@]}" = 0 ]; then
  # The crates that have database tests, from the runner's own list.
  unnamed_db=""
  for crate in $(sed -n 's/^ALL_CRATES=(\(.*\))$/\1/p' scripts/run-db-tests.sh); do
    if grep -q "^crates/$crate/" <<< "$paths"; then
      unnamed_db="$unnamed_db $crate"
    fi
  done
fi
db_note() {
  [ -z "${unnamed_db:-}" ] || echo "NOT RUN: the database tests of$unnamed_db, which this change touches; name the ones it reaches with --db <crate>::<name>"
}
if [ "$plan_only" = 1 ]; then db_note; exit 0; fi

logs="$(git rev-parse --absolute-git-dir)/check-change"
# A second run here would delete this one's results while it reads them.
running="$logs.running"
if ! mkdir "$running" 2>/dev/null; then
  other="$(cat "$running/pid" 2>/dev/null)"
  if [ -z "$other" ] || kill -0 "$other" 2>/dev/null; then
    echo "a check of this checkout is already running (process ${other:-unknown}); wait for it, or stop it. If none is, remove $running" >&2
    exit 1
  fi
fi
echo "$$" > "$running/pid"
rm -rf "$logs"; mkdir -p "$logs"
echo "logs: $logs"
terraform_box="weft-check-terraform-$$" actionlint_box="weft-check-actionlint-$$"
trap 'rm -rf "$running"; machine_lock_release_mine' EXIT
# Everything this run started, however deep: a build left behind would go
# on without its slot, beside the next one.
below() { # pids
  # Listed into a file first: read through a pipe, the list would hold the
  # pipe's own processes, and they are never gone.
  ps -A -o pid= -o ppid= > "$running/processes"
  awk -v tops="$*" '
    BEGIN { n = split(tops, t, " "); for (i = 1; i <= n; i++) top[t[i]] = 1 }
    { parent[$1] = $2 }
    END { for (p in parent) { q = p; do q = parent[q]; while (q in parent && !(q in top)); if (q in top) print p } }' \
    "$running/processes" > "$running/below"
}
stop_all() { # exit code
  local left pid seen="" tries=0
  trap '' INT TERM HUP
  echo "stopping what this check started" >&2
  while :; do
    # Below every one seen so far, not only below this one: a process whose
    # parent went first is still running, and may still start others.
    below "$$" $seen
    seen="$(echo $seen $(cat "$running/below") | tr ' ' '\n' | sort -u | tr '\n' ' ')"
    left=""
    for pid in $seen; do if kill -0 "$pid" 2>/dev/null; then left="$left $pid"; fi; done
    [ -n "$left" ] && [ "$tries" -lt 30 ] || break
    # A test runner that heard TERM cleans up after itself (its Postgres);
    # what is still there after ten seconds is killed.
    if [ "$tries" = 0 ]; then kill -TERM $left 2>/dev/null; elif [ "$tries" -ge 20 ]; then kill -KILL $left 2>/dev/null; fi
    tries=$((tries + 1)); sleep 0.5
  done
  docker rm -f "$terraform_box" "$actionlint_box" >/dev/null 2>&1
  exit "$1"
}
trap 'stop_all 130' INT
trap 'stop_all 143' TERM
trap 'stop_all 129' HUP

# check <name> <command...>: run it into its log and note how it ended.
check() {
  local name="$1" began=$SECONDS rc=0
  shift
  # Until it ends, it has not passed: a check cut short stays FAILED.
  echo "FAILED" > "$logs/$name.result"
  "$@" > "$logs/$name.log" 2>&1 < /dev/null || rc=$?
  [ "$rc" = 0 ] && echo "ok" > "$logs/$name.result"
  printf '  %-6s %4ss  %s\n' "$(cat "$logs/$name.result")" "$((SECONDS - began))" "$name"
  return "$rc"
}
# lane <command...>: checks that may run beside the others.
lane() {
  ( close_machine_locks_here; "$@" ) &
  # Waited for, never run in the foreground: a stop is heard at once.
  [ -z "${WEFT_CHECK_SERIAL:-}" ] || wait "$!"
}

# What the checks read, so an edit made meanwhile is noticed. The prompts
# and the root's markdown are read by the dash check alone, which runs last.
fingerprint() {
  { git diff "$base" -- . ':!.claude' ':!.kilo' ':(exclude,glob)*.md'
    git ls-files --others --exclude-standard -z -- . ':!.claude' ':!.kilo' ':(exclude,glob)*.md' | xargs -0 cksum 2>/dev/null; } | cksum
}
before="$(fingerprint)"

# ----- the JS packages ------------------------------------------------
js_ready() {
  # The packages borrow the editor's install, as setup.sh does.
  # Installed every time (a second when nothing moved), so no check runs
  # on the packages of an older lockfile.
  pnpm -C extension-vscode install --frozen-lockfile --prefer-offline || return 1
  local package
  for package in packages/weft-graph packages/weft-syntax packages/weft-connect; do
    [ -e "$package/node_modules" ] || ln -s ../../extension-vscode/node_modules "$package/node_modules" || return 1
  done
  if has "js browser"; then pnpm -C extension-browser install --frozen-lockfile --prefer-offline || return 1; fi
}
js_lane() {
  grep -q '^js ' <<< "$plan" || return 0
  check js-install js_ready || return 0
  if [ "$quick" = 0 ]; then
    has "js graph" && lane check js-graph pnpm -C packages/weft-graph test
    has "js connect" && lane check js-connect pnpm -C packages/weft-connect test
    has "js syntax" && lane check js-syntax pnpm -C packages/weft-syntax test
    has "js vscode" && lane check js-vscode pnpm -C extension-vscode test
    has "js browser" && lane check js-browser pnpm -C extension-browser test
  fi
  has "js vscode" && lane check js-vscode-types pnpm -C extension-vscode run compile
  has "js browser" && lane check js-browser-types bash -c \
    'pnpm -C extension-browser exec tsc --noEmit && pnpm -C extension-browser check'
  # The webview bundle as a release packages it: a type check alone has let
  # one that cannot build through.
  if [ "$pr" = 1 ]; then lane check js-vscode-bundle pnpm -C extension-vscode run bundle:webview; fi
  wait
}

# ----- the small ones -------------------------------------------------
docs_build() { mdbook build docs -d "$logs/book" && rm -rf "$logs/book"; }
tangle_tests() {
  node --test tangle/kilo-code/tests/*.test.ts && node tangle/opencode/tests/specialist-commands.test.ts \
    && python3 tangle/claude-code/tests/test_specialist_commands.py && python3 tangle/codex/tests/test_specialist_commands.py
}
# Terraform in a container, on a copy: no Terraform needed here, nothing written to the checkout.
terraform_validate() {
  docker run --rm --init --name "$terraform_box" -v "$PWD/deploy/terraform/gcp:/w:ro" --entrypoint sh hashicorp/terraform:latest \
    -c 'cp -r /w /tmp/w && cd /tmp/w && terraform init -backend=false -input=false >/dev/null && terraform validate'
}
# The workflows' own syntax and the shell inside them. SC2016 flags text in
# single quotes that looks like a variable, which is how a script writes
# one for another program to read.
workflows_lint() { docker run --rm --init --name "$actionlint_box" -v "$PWD:/w:ro" -w /w rhysd/actionlint:1.7.12 -color=false -ignore 'SC2016:'; }
hack_check() { cargo hakari generate --diff && cargo hakari manage-deps --dry-run && cargo hakari verify; }
# Weft's texts hold no em dash or en dash; only the lines this change adds are read.
no_dashes() {
  local found
  found="$( { git diff -U0 "$base" -- . ':!*.lock' ':!pnpm-lock.yaml' | grep '^+' | grep -v '^+++'
      git ls-files --others --exclude-standard -z | xargs -0 grep -HnI '' 2>/dev/null; } | grep -E $'\xe2\x80\x94|\xe2\x80\x93' || true)"
  [ -z "$found" ] || { echo "these added lines hold an em dash or an en dash:"; cut -c1-200 <<< "$found"; return 1; }
}
small_lane() {
  local kind what
  while read -r kind what; do
    case "$kind" in
      docs) lane check docs docs_build ;;
      bridge) lane check bridge bash -c 'node --test catalog/bailey/bridge/images/bridge/src/*.test.js' ;;
      images) [ "$quick" = 1 ] || lane check images scripts/build-changed-images.sh "$base" ;;
      tangle) lane check tangle tangle_tests ;;
      terraform) lane check terraform terraform_validate ;;
      python) lane check "python-$(basename "$what" .py)" python3 "$what" ;;
      script) lane check "script-$(basename "$what" .test.sh)" "$what" ;;
      workflows) lane check workflows workflows_lint ;;
      bump) lane check bump scripts/check-extension-bump.sh origin/main ;;
      hack) lane check workspace-hack hack_check ;;
    esac
  done <<< "$plan"
  wait
}

# ----- Rust -----------------------------------------------------------
build_tests() {
  cargo nextest list --workspace --locked --list-type binaries-only --message-format json > "$logs/binaries.json" \
    && cargo metadata --format-version 1 --locked > "$logs/cargo-metadata.json"
}
# The binaries the build above made, run without asking cargo again. The
# two runs go one after the other, so NEXTEST_TEST_THREADS stays the most
# tests at once.
run_tests() {
  local rc=0
  if in_scope "$one_process"; then scripts/run-compiler-tests.sh "$logs/binaries.json" || rc=1; fi
  cargo nextest run --no-fail-fast --no-tests=pass --status-level slow --final-status-level slow \
    --binaries-metadata "$logs/binaries.json" --cargo-metadata "$logs/cargo-metadata.json" -E "($scope) - $one_process" || rc=1
  return "$rc"
}
run_sweep() { cargo nextest run --workspace --locked -E "$sweep"; }
# Whether the tests of a filter are among the ones to run. Asked of the
# build itself, which knows what depends on what.
in_scope() { # filter
  local found
  [ "$scope" != 'all()' ] || return 0
  # A list that could not be made is no reason to skip a test: it counts as in.
  found="$(cargo nextest list --binaries-metadata "$logs/binaries.json" --cargo-metadata "$logs/cargo-metadata.json" \
    --message-format oneline -E "($scope) & $1")" || return 0
  [ -n "$found" ]
}
clippy() { cargo clippy --workspace --all-targets --locked -- -D warnings; }
db_lane() {
  # On the build made above, all in one run.
  if has db-all; then check db env WEFT_BUILT_TESTS="$logs" scripts/run-db-tests.sh
  elif [ "${#db[@]}" -gt 0 ]; then check db env WEFT_BUILT_TESTS="$logs" scripts/run-db-tests.sh "${db[@]}"; fi
}
# These share cargo's one build folder, so side by side they would only
# wait on each other. Clippy first: its errors are the ones to act on.
cargo_lane() {
  check clippy with_build_slot clippy
  if in_scope "$sweep"; then check sweep with_build_slot run_sweep; fi
  if has parse-only; then check parse-only with_build_slot cargo check -p weft-compiler --no-default-features --locked; fi
  if has examples; then check examples with_build_slot scripts/validate-examples.sh; fi
  if [ "$pr" = 1 ]; then check doc-tests with_build_slot cargo test --workspace --locked --doc; fi
}
rust_lane() {
  [ -n "$scope" ] || [ "${#db[@]}" -gt 0 ] || return 0
  if [ "$quick" = 1 ]; then check compile with_build_slot cargo check --workspace --all-targets --locked; return 0; fi
  check compile with_build_slot build_tests || return 0
  if [ -n "$scope" ]; then lane check tests run_tests; fi
  lane db_lane
  if [ -n "$scope" ]; then lane cargo_lane; fi
  wait
}

began=$SECONDS
# Each says when it got to its end, so one that died is not taken for one
# that had nothing to do.
whole() { "$1" && : > "$logs/$1.done"; }
for part in js_lane small_lane rust_lane; do lane whole "$part"; done
wait
check dashes no_dashes

failed="$(grep -lx FAILED "$logs"/*.result 2>/dev/null | sed 's/.*\///; s/\.result$//')"
for part in js_lane small_lane rust_lane; do
  [ -e "$logs/$part.done" ] || { echo "$part ended before it ran all its checks"; failed="$failed $part"; }
done
for name in $failed; do
  [ -e "$logs/$name.log" ] || continue
  printf '\n===== %s (%s)\n' "$name" "$logs/$name.log"
  # The errors themselves, wherever they are in the log; its end when none looks like one.
  sed $'s/\x1b\\[[0-9;]*m//g' "$logs/$name.log" > "$logs/$name.txt"
  { grep -nE -A12 '^error(\[|:)|panicked at|^ +FAIL \[|^ +SIGABRT|^FAILED|✗|× |AssertionError|not ok ' "$logs/$name.txt" || tail -n 40 "$logs/$name.txt"; } | cut -c1-240 > "$logs/$name.shown"
  head -n 150 "$logs/$name.shown"
  lines="$(grep -c '' "$logs/$name.shown")"
  [ "$lines" -le 150 ] || echo "... $((lines - 150)) more lines like these in $logs/$name.shown: read them before fixing"
done
[ "$(fingerprint)" = "$before" ] || { echo "files changed while this ran, so what it checked is not what is on disk: run it again"; failed="$failed files-changed-meanwhile"; }
db_note
if [ -n "$failed" ]; then
  printf '\nFAILED in %ss: %s\n' "$((SECONDS - began))" "$(echo $failed)"
  exit 1
fi
printf '\nall passed in %ss: %s\n' "$((SECONDS - began))" "$(cd "$logs" && ls ./*.result 2>/dev/null | sed 's/^\.\///; s/\.result$//' | paste -sd' ' -)"
exit 0
}
