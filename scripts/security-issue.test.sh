#!/usr/bin/env bash
# The test of scripts/security-issue.sh: when the weekly security checks
# open, rewrite, comment on or close their issue. GitHub is a fake `gh`
# that lists the issues in a file and writes down what it was asked.
#
# Usage: scripts/security-issue.test.sh
set -euo pipefail
script="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/security-issue.sh"
dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
mkdir "$dir/bin"
cat > "$dir/bin/gh" <<'FAKE'
#!/usr/bin/env bash
if [ "$1" = api ]; then
  [ "$3" = "repos/o/r/issues?state=open&creator=github-actions%5Bbot%5D&per_page=100" ] || exit 2
  cat "$FAKE/issues"; exit
fi
said="$1 $2"; shift 2
while [ $# -gt 0 ]; do
  case "$1" in
    --body-file) cp "$2" "$FAKE/body"; shift ;;
    --repo) [ "$2" = o/r ] || exit 2; shift ;;
    --title) shift ;;
    *) said="$said $1" ;;
  esac
  shift
done
echo "$said" >> "$FAKE/said"
FAKE
chmod +x "$dir/bin/gh"
failed=0
is() { if [ "$2" = "$3" ]; then echo "ok: $1"; else echo "FAILED: $1: expected '$2', got '$3'" >&2; failed=1; fi; }

title="The weekly security checks found something"
printf '\033[31mID: RUSTSEC-2026-0001\033[0m\n' > "$dir/audit"
echo "1 pin(s) behind" > "$dir/pins"
# run <audit result> <pins result>: what gh was asked, one call a line.
run() {
  local rc=0
  rm -f "$dir/said" "$dir/body"; : > "$dir/said"
  FAKE="$dir" PATH="$dir/bin:$PATH" "$script" o/r owner http://run \
    "$1:$dir/audit:Rust advisories" "$2:$dir/pins:Version pins" > /dev/null || rc=$?
  cat "$dir/said"
  return "$rc"
}
open_issue() { jq -n --arg t "$title" --arg b "$1" '[{number: 7, title: $t, body: $b}]' > "$dir/issues"; }

echo '[]' > "$dir/issues"
is "all green with no issue does nothing" "" "$(run success success)"
is "the first failure opens one, assigned" "issue create --assignee owner" "$(run failure success)"
is "it holds what the failed check printed, without colors" 1 "$(grep -cx 'ID: RUSTSEC-2026-0001' "$dir/body")"
is "and nothing of the one that passed" 0 "$(grep -c 'Version pins' "$dir/body" || true)"

open_issue "ID: RUSTSEC-2026-0001"
is "the same advisory again only rewrites the text" "issue edit 7" "$(run failure failure)"
is "both checks are in it" 2 "$(grep -c '^### ' "$dir/body")"
is "green again closes it" "issue close 7 --comment Every check passed: http://run" "$(run success success)"

open_issue "ID: RUSTSEC-2025-0009"
is "a new advisory is worth a comment" \
  "issue edit 7|issue comment 7 --body New since the last run: RUSTSEC-2026-0001 (http://run)" "$(run failure success | paste -sd'|' -)"

echo "couldn't fetch advisory database" > "$dir/audit"
open_issue "ID: RUSTSEC-2026-0001"
run failure success > /dev/null
open_issue "$(cat "$dir/body")"
echo 'ID: RUSTSEC-2026-0001' > "$dir/audit"
is "a week the audit could not run makes no old advisory new" "issue edit 7" "$(run failure success)"

{ echo '[{"number": 1, "title": "Bump something", "body": null}]'; jq -n --arg t "$title" '[{number: 9, title: $t, body: null}]'; } > "$dir/issues"
is "the issue is found on a later page" "issue edit 9" "$(run success failure)"

echo '[]' > "$dir/issues"; : > "$dir/audit"
run cancelled success > /dev/null
is "a check that printed nothing still says so" 1 "$(grep -c 'failed before printing' "$dir/body")"

# A GitHub that does not answer fails the job instead of opening a second issue.
rm "$dir/issues"
if run failure success > "$dir/out" 2>/dev/null; then is "no answer fails" failed passed; else is "no answer opens nothing" "" "$(cat "$dir/out")"; fi
exit "$failed"
