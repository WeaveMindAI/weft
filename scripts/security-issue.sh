#!/usr/bin/env bash
# Tells the owner what the weekly security checks found, through one
# GitHub issue. .github/workflows/security.yml runs it after the checks.
#
#   a check failed, no open issue    open it, assigned to the owner
#   a check failed, issue open       rewrite its text, which notifies nobody;
#                                    comment only when an advisory is new
#   every check passed               close it
#
# The issue is the open one with the title below that this workflow's own
# bot wrote: anybody can open an issue with that title.
#
# Usage: scripts/security-issue.sh <owner/repo> <assignee> <run url> <check>...
#   <check> is <result>:<file>:<name>: the job's result ("success" or
#   anything else), the file holding what it printed, what to call it.
# Needs gh, with a token that may write issues, and jq.
set -euo pipefail

title="The weekly security checks found something"
[ $# -ge 4 ] || { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//' >&2; exit 2; }
repo="$1" assignee="$2" run_url="$3"
shift 3

body="$(mktemp)"
trap 'rm -f "$body"' EXIT
failing=0
{
  echo "From the last [weekly security run]($run_url). This text follows the newest run, and the issue closes itself once every check passes."
  for check in "$@"; do
    IFS=: read -r result file name <<< "$check"
    [ "$result" != success ] || continue
    failing=1
    printf '\n### %s\n\n' "$name"
    if [ -s "$file" ]; then
      # GitHub refuses a body over 65536 characters.
      printf '~~~~text\n%s\n~~~~\n' "$(sed $'s/\x1b\\[[0-9;]*m//g' "$file" | head -c 25000)"
    else
      echo "It failed before printing anything: the run's log says why."
    fi
  done
} > "$body"

pages="$(gh api --paginate "repos/$repo/issues?state=open&creator=github-actions%5Bbot%5D&per_page=100")"
issue="$(jq -s --arg title "$title" \
  'map(.[]) | map(select(.title == $title and (has("pull_request") | not))) | first // empty | {number, body}' <<< "$pages")"
number="$(jq -r '.number // empty' <<< "$issue")"

advisories() { { grep -oE 'RUSTSEC-[0-9]{4}-[0-9]{4}' || true; } | sort -u; }

if [ "$failing" = 0 ]; then
  if [ -z "$number" ]; then echo "every check passed, and no issue is open"; exit 0; fi
  gh issue close "$number" --repo "$repo" --comment "Every check passed: $run_url"
elif [ -z "$number" ]; then
  gh issue create --repo "$repo" --title "$title" --assignee "$assignee" --body-file "$body"
else
  told="$(jq -r '.body // ""' <<< "$issue" | advisories)"
  new="$(comm -13 <(printf '%s' "$told" | advisories) <(advisories < "$body") | paste -sd' ' -)"
  # Every advisory told since the issue opened stays in its text, unseen,
  # so a week the audit could not run does not make the old ones new again.
  [ -z "$told" ] || printf '\n<!-- told already: %s -->\n' "$(paste -sd' ' - <<< "$told")" >> "$body"
  gh issue edit "$number" --repo "$repo" --body-file "$body"
  if [ -n "$new" ]; then
    gh issue comment "$number" --repo "$repo" --body "New since the last run: $new ($run_url)"
  fi
fi
