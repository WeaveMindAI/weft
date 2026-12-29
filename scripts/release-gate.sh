#!/usr/bin/env bash
# Whether a commit pushed to main must run the test suite again before
# anything publishes from it, or the checks of the pull request it came
# from already passed on this very code. release.yml asks it once per
# push and runs the suite unless the answer is `rerun=false`.
#
# Prints `rerun=false` only when ALL of this is read back from GitHub:
#
#   1. exactly one merged pull request into main has this commit as its
#      merge commit;
#   2. the commit's tree is the tree of that pull request's head: the
#      merge added nothing to what the branch held;
#   3. the pull request's head already contained the main it merged into
#      (the commit's first parent). A pull request's checks run on its
#      head merged into main as main stood then, and main only moves
#      forward, so that merge held exactly the head's tree too: the tree
#      the checks ran on is this commit's tree;
#   4. every check the main ruleset requires is on that head, from GitHub
#      Actions, finished and green, in every run of it GitHub still
#      counts. A check that was skipped proves nothing and is not green
#      here.
#
# Anything else prints `rerun=true`: a commit pushed without a pull
# request, a rebase merge, a branch that was behind, a missing or red
# check, an answer that does not parse, a lookup that fails. The reason
# goes to stderr. It always exits 0: the answer is the line it prints.
#
# Needs `gh` (signed in through GH_TOKEN, allowed to read pull requests
# and checks) and `jq`.
#
# Usage: scripts/release-gate.sh <owner/repo> <commit sha>
set -uo pipefail

# SYNC: the required checks <-> .github/workflows/ci.yml (the `name:` of the bump, rust, db and editor jobs), the main ruleset on GitHub
REQUIRED=(
  "extension versions bumped"
  "cargo test + clippy"
  "cargo test --features db-tests"
  "graph + editor"
)

repo="${1:-}"
sha="${2:-}"

rerun() {
  echo "release-gate: running the suite: $1" >&2
  echo "rerun=true"
  exit 0
}

[ -n "$repo" ] && [ -n "$sha" ] || rerun "usage: scripts/release-gate.sh <owner/repo> <commit sha>"

# One GitHub answer.
ask() { gh api "$1" 2>/dev/null; }
# One value out of an answer; fails when the answer has no such value.
pick() { # json filter [jq args...]
  local json="$1" filter="$2"
  shift 2
  jq -er "$@" "$filter" <<< "$json" 2>/dev/null
}

commit="$(ask "repos/$repo/git/commits/$sha")" || rerun "could not read the commit from GitHub"
tree="$(pick "$commit" '.tree.sha | strings')" || rerun "GitHub's answer holds no tree for the commit"
main_before="$(pick "$commit" '.parents[0].sha | strings')" || rerun "GitHub's answer holds no parent for the commit"

pulls="$(ask "repos/$repo/commits/$sha/pulls")" || rerun "could not read the commit's pull requests from GitHub"
heads="$(pick "$pulls" \
  '[.[] | select(.merged_at != null and .merge_commit_sha == $sha and .base.ref == "main" and .base.repo.full_name == $repo) | .head.sha | strings] | join(" ")' \
  --arg sha "$sha" --arg repo "$repo")" || rerun "GitHub's list of the commit's pull requests does not parse"
case "$heads" in
  "") rerun "no merged pull request into main has $sha as its merge commit" ;;
  *" "*) rerun "more than one pull request claims $sha as its merge commit" ;;
esac
head="$heads"

head_commit="$(ask "repos/$repo/git/commits/$head")" || rerun "could not read the pull request's head $head from GitHub"
head_tree="$(pick "$head_commit" '.tree.sha | strings')" || rerun "GitHub's answer holds no tree for the pull request's head $head"
[ "$tree" = "$head_tree" ] || rerun "the merge's tree ($tree) is not the tree of the pull request's head $head ($head_tree)"

compared="$(ask "repos/$repo/compare/$main_before...$head")" || rerun "could not read from GitHub how the head $head stands to the main it merged into"
behind="$(pick "$compared" '.behind_by | numbers')" || rerun "GitHub's answer does not say how far behind main the head $head was"
[ "$behind" = 0 ] || rerun "the pull request's head $head was $behind commits behind the main it merged into, so its checks may have run on another tree"

checks="$(gh api --paginate "repos/$repo/commits/$head/check-runs?filter=latest&per_page=100" 2>/dev/null)" \
  || rerun "could not read the checks of $head from GitHub"
for name in "${REQUIRED[@]}"; do
  # Every run of this name GitHub still counts: `green` when there is at
  # least one and each is GitHub Actions', finished and successful.
  verdict="$(jq -rs --arg name "$name" '
      [.[].check_runs[] | select(.name == $name)]
      | if length == 0 then "missing"
        elif all(.[]; .app.slug == "github-actions" and .status == "completed" and .conclusion == "success") then "green"
        else map("\(.status)/\(.conclusion // "none") by \(.app.slug // "nobody")") | join(", ")
        end' <<< "$checks" 2>/dev/null)" || rerun "GitHub's answer about the checks of $head does not parse"
  [ "$verdict" = green ] || rerun "the check \"$name\" on the pull request's head $head is not green: $verdict"
done

echo "release-gate: $sha holds the tree $tree, the tree the checks of pull request head $head passed on: the suite does not run again" >&2
echo "rerun=false"
