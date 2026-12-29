#!/usr/bin/env bash
# The test of scripts/release-gate.sh: when a commit on main may take its
# pull request's checks as its own, and that every other case, a failed
# lookup included, runs the suite. GitHub is a fake `gh` answering from
# files. CI runs it beside the moved-targets test.
#
# Usage: scripts/release-gate.test.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
gate="${here}/release-gate.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT
failed=0

# The fake GitHub: `gh api [--paginate] <path>` prints the file named
# after the path in ${hub}, and fails like a 404 when there is none.
hub="${scratch}/hub"
bin="${scratch}/bin"
mkdir -p "${bin}"
cat >"${bin}/gh" <<'FAKE'
#!/usr/bin/env bash
[ "$1" = api ] || { echo "the fake gh only knows 'api'" >&2; exit 2; }
shift
[ "$1" = --paginate ] && shift
file="${FAKE_HUB}/$(printf '%s' "$1" | tr -c 'A-Za-z0-9' '_')"
[ -e "${file}" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
cat "${file}"
FAKE
chmod +x "${bin}/gh"

repo=WeaveMindAI/weft
merge=1111111111111111111111111111111111111111
head=2222222222222222222222222222222222222222
main_before=3333333333333333333333333333333333333333
tree=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
required=("extension versions bumped" "cargo test + clippy" "cargo test --features db-tests" "graph + editor")

# serve <path> <json>
serve() { printf '%s\n' "$2" >"${hub}/$(printf '%s' "$1" | tr -c 'A-Za-z0-9' '_')"; }
unserve() { rm -f "${hub}/$(printf '%s' "$1" | tr -c 'A-Za-z0-9' '_')"; }

commit_path="repos/${repo}/git/commits/${merge}"
head_path="repos/${repo}/git/commits/${head}"
pulls_path="repos/${repo}/commits/${merge}/pulls"
compare_path="repos/${repo}/compare/${main_before}...${head}"
checks_path="repos/${repo}/commits/${head}/check-runs?filter=latest&per_page=100"

# pull <merge_commit_sha> <merged_at json> <base ref> <head sha>
pull() {
  printf '{"merged_at": %s, "merge_commit_sha": "%s", "base": {"ref": "%s", "repo": {"full_name": "%s"}}, "head": {"sha": "%s"}}' \
    "$2" "$1" "$3" "${repo}" "$4"
}
# check <name> [<status> [<conclusion json> [<app>]]]
check() {
  printf '{"name": "%s", "status": "%s", "conclusion": %s, "app": {"slug": "%s"}}' \
    "$1" "${2:-completed}" "${3:-\"success\"}" "${4:-github-actions}"
}
# checks <check json>...: one page of check runs.
checks() { local IFS=,; printf '{"total_count": %s, "check_runs": [%s]}' "$#" "$*"; }
all_green() {
  local runs=() name
  for name in "${required[@]}"; do runs+=("$(check "${name}")"); done
  checks "${runs[@]}" "$(check "weft-graph tests")"
}

# A pull request merged with a merge commit, its head up to date with
# main, every required check green: the one case that skips the suite.
proven() {
  rm -rf "${hub}"
  mkdir -p "${hub}"
  serve "${commit_path}" "{\"tree\": {\"sha\": \"${tree}\"}, \"parents\": [{\"sha\": \"${main_before}\"}, {\"sha\": \"${head}\"}]}"
  serve "${head_path}" "{\"tree\": {\"sha\": \"${tree}\"}, \"parents\": [{\"sha\": \"${main_before}\"}]}"
  serve "${pulls_path}" "[$(pull "${merge}" '"2026-12-01T10:00:00Z"' main "${head}")]"
  serve "${compare_path}" '{"status": "ahead", "ahead_by": 3, "behind_by": 0}'
  serve "${checks_path}" "$(all_green)"
}

# expect <rerun=true|rerun=false> <what>: the gate's answer for ${hub} as it stands.
expect() {
  local want="$1" what="$2" got rc=0
  got="$(FAKE_HUB="${hub}" PATH="${bin}:${PATH}" "${gate}" "${repo}" "${merge}" 2>"${scratch}/why")" || rc=$?
  if [ "${rc}" -eq 0 ] && [ "${got}" = "${want}" ]; then
    echo "ok: ${what}"
  else
    echo "FAILED: ${what}: expected ${want} and exit 0, got '${got}' and exit ${rc}; it said:" >&2
    sed 's/^/    /' "${scratch}/why" >&2
    failed=1
  fi
}

proven
expect rerun=false "same tree, head up to date, every required check green"

proven
serve "${commit_path}" "{\"tree\": {\"sha\": \"${tree}\"}, \"parents\": [{\"sha\": \"${main_before}\"}]}"
expect rerun=false "the same through a squash merge (one parent)"

proven
serve "${checks_path}" "$(all_green)
$(checks "$(check "browser extension")")"
expect rerun=false "the checks spread over two pages"

# ---- the code is not what the checks saw ----
proven
serve "${head_path}" '{"tree": {"sha": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}'
expect rerun=true "the merge's tree is not the head's"

proven
serve "${compare_path}" '{"status": "diverged", "ahead_by": 3, "behind_by": 1}'
expect rerun=true "the head was behind the main it merged into"

# ---- no pull request to take checks from ----
proven
serve "${pulls_path}" '[]'
expect rerun=true "a commit pushed with no pull request"

proven
serve "${pulls_path}" "[$(pull 4444444444444444444444444444444444444444 '"2026-12-01T10:00:00Z"' main "${head}")]"
expect rerun=true "a pull request whose merge commit is another commit (a rebase merge)"

proven
serve "${pulls_path}" "[$(pull "${merge}" null main "${head}")]"
expect rerun=true "a pull request that is not merged"

proven
serve "${pulls_path}" "[$(pull "${merge}" '"2026-12-01T10:00:00Z"' poc "${head}")]"
expect rerun=true "a pull request into another branch"

proven
serve "${pulls_path}" "[$(pull "${merge}" '"2026-12-01T10:00:00Z"' main "${head}"), $(pull "${merge}" '"2026-12-01T10:00:00Z"' main 5555555555555555555555555555555555555555)]"
expect rerun=true "two pull requests claiming the commit"

# ---- a required check that is not green ----
for name in "${required[@]}"; do
  proven
  runs=()
  for other in "${required[@]}"; do [ "${other}" = "${name}" ] || runs+=("$(check "${other}")"); done
  serve "${checks_path}" "$(checks "${runs[@]}")"
  expect rerun=true "no run of \"${name}\""
done

# with <check json>: every required check green, and one more run.
with() { serve "${checks_path}" "$(all_green)
$(checks "$1")"; }
# instead <check json>: "cargo test + clippy" replaced by this run.
instead() {
  local runs=() name
  for name in "${required[@]}"; do [ "${name}" = "cargo test + clippy" ] || runs+=("$(check "${name}")"); done
  serve "${checks_path}" "$(checks "${runs[@]}" "$1")"
}

proven
instead "$(check "cargo test + clippy" completed '"failure"')"
expect rerun=true "a required check that failed"

proven
instead "$(check "cargo test + clippy" completed '"skipped"')"
expect rerun=true "a required check that was skipped"

proven
instead "$(check "cargo test + clippy" completed '"cancelled"')"
expect rerun=true "a required check that was cancelled"

proven
instead "$(check "cargo test + clippy" in_progress null)"
expect rerun=true "a required check still running"

proven
instead "$(check "cargo test + clippy" completed '"success"' some-other-app)"
expect rerun=true "a required check's name reported by something other than GitHub Actions"

proven
with "$(check "cargo test --features db-tests" completed '"failure"')"
expect rerun=true "a second run of a required check that failed, on a later page"

# ---- GitHub does not answer, or not with what was asked ----
for path in "${commit_path}" "${pulls_path}" "${head_path}" "${compare_path}" "${checks_path}"; do
  proven
  unserve "${path}"
  expect rerun=true "no answer for ${path}"
  proven
  serve "${path}" '<html>502 Bad Gateway</html>'
  expect rerun=true "an answer that is not JSON for ${path}"
  proven
  serve "${path}" '{"message": "API rate limit exceeded"}'
  expect rerun=true "an answer with nothing asked for in it for ${path}"
  proven
  serve "${path}" ''
  expect rerun=true "an empty answer for ${path}"
done

proven
serve "${commit_path}" "{\"tree\": {\"sha\": \"${tree}\"}, \"parents\": []}"
expect rerun=true "a commit with no parent"

# Called with nothing, it still answers, and the answer is to run.
got="$(PATH="${bin}:${PATH}" "${gate}" 2>/dev/null)" && [ "${got}" = rerun=true ] \
  && echo "ok: called with no arguments" || { echo "FAILED: called with no arguments: got '${got:-}'" >&2; failed=1; }

exit "${failed}"
