#!/usr/bin/env bash
# The test of scripts/review-mark.sh, in a repository of its own.
#
# Usage: scripts/review-mark.test.sh
set -euo pipefail
script="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/review-mark.sh"
repo="$(mktemp -d)"
trap 'rm -rf "$repo"' EXIT
cd "$repo"
git init -q . && git config user.email t@t && git config user.name t
echo one > kept; echo one > staged; git add . && git commit -qm start
failed=0
is() { if [ "$2" = "$3" ]; then echo "ok: $1"; else echo "FAILED: $1: expected '$2', got '$3'" >&2; failed=1; fi; }

if "$script" diff 2>/dev/null; then is "a diff with no mark is refused" refused accepted; else is "a diff with no mark is refused" ok ok; fi
echo two > staged; git add staged; echo new > untracked
before="$(git status --porcelain)"
"$script" > /dev/null
is "marking leaves staged and unstaged as they were" "$before" "$(git status --porcelain)"
is "nothing moved yet" "" "$("$script" diff --name-only)"
echo three > kept; echo more >> untracked; echo x > second
is "what moved since, new files included" "kept second untracked" "$("$script" diff --name-only | paste -sd' ' -)"
is "the diff leaves the status alone too" " M kept M  staged ?? second ?? untracked" "$(git status --porcelain | paste -sd' ' -)"
chmod 000 second
if [ -r second ]; then is "a file that cannot be read fails the diff" skipped skipped
elif "$script" diff > /dev/null 2>&1; then is "a file that cannot be read fails the diff" refused accepted
else is "a file that cannot be read fails the diff" ok ok; fi
chmod 644 second
exit "$failed"
