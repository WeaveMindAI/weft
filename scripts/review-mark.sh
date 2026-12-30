#!/usr/bin/env bash
# What changed since the last review round, in a change nobody has
# committed yet: mark the working tree when a round's reviewers start,
# and the next round reads only what moved after it.
#
# Usage:
#   scripts/review-mark.sh          # remember the files as they are now
#   scripts/review-mark.sh diff     # what changed since (git diff options
#                                   # may follow, --stat for example)
#
# The files are written into git's object store through an index of the
# script's own: the staging area, the working tree and the branches are
# not touched, so what is staged and unstaged stays as it was.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
mark="$(git rev-parse --absolute-git-dir)/review-mark"

tree_now() {
  local index
  index="$(mktemp -d)" || return 1
  # Chained, because `set -e` does not reach into a substitution: a file
  # that cannot be read has to fail the call, not go missing from it.
  cp "$(git rev-parse --git-path index)" "$index/index" \
    && GIT_INDEX_FILE="$index/index" git add -A \
    && GIT_INDEX_FILE="$index/index" git write-tree \
    || { rm -rf "$index"; echo "scripts/review-mark.sh: could not read the working tree" >&2; return 1; }
  rm -rf "$index"
}

case "${1:-mark}" in
  mark) tree_now > "$mark.new"; mv "$mark.new" "$mark"; echo "marked: the next 'scripts/review-mark.sh diff' starts here" ;;
  diff)
    [ -f "$mark" ] || { echo "nothing is marked in this checkout: run scripts/review-mark.sh when a review round starts" >&2; exit 1; }
    shift
    now="$(tree_now)" || exit 1
    git diff "$@" "$(cat "$mark")" "$now" ;;
  *) echo "usage: scripts/review-mark.sh [diff [git diff options]]" >&2; exit 2 ;;
esac
