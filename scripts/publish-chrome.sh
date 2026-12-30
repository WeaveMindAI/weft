#!/usr/bin/env bash
# Hand one packed version of the browser extension to the Chrome Web
# Store and submit it for review, through the store's API v2.
#
# The release calls it with a token Google gave this run for being
# weft's own release on main (release.yml, "publish to chrome"), so no
# store password is kept anywhere. `wxt submit` cannot be used for that:
# it only takes a service account's downloaded key.
#
# Usage: CHROME_ACCESS_TOKEN=... scripts/publish-chrome.sh <publisher id> <extension id> <zip> <version>
#
# Prints the store's own answer whenever it refuses. A version the store
# already holds ends in "already exists", the words
# .github/actions/publish-and-record reads as published.
set -euo pipefail

if [ $# -ne 4 ]; then
  echo "usage: CHROME_ACCESS_TOKEN=... $0 <publisher id> <extension id> <zip> <version>" >&2
  exit 1
fi
item="publishers/$1/items/$2"
zip="$3"
version="$4"
[ -n "${CHROME_ACCESS_TOKEN:-}" ] || { echo "CHROME_ACCESS_TOKEN is not set" >&2; exit 1; }
[ -f "${zip}" ] || { echo "no packed extension at ${zip}" >&2; exit 1; }

store=https://chromewebstore.googleapis.com
# How long the store may take to read an upload it answered IN_PROGRESS.
polls=30
pause="${PUBLISH_CHROME_PAUSE_SECS:-10}"

# One call to the store: prints its answer, and on a refusal says which
# call it was before failing. The token goes in on stdin, off the
# process list.
ask() {
  local what="$1" answer
  shift
  if ! answer="$(curl -sS --fail-with-body --max-time 300 \
    -H @- "$@" <<<"Authorization: Bearer ${CHROME_ACCESS_TOKEN}")"; then
    echo "the Chrome Web Store refused to ${what}:" >&2
    echo "${answer}" >&2
    return 1
  fi
  printf '%s' "${answer}"
}

status="$(ask "say what it holds" "${store}/v2/${item}:fetchStatus")"
# Only a version in review or published counts: one that was uploaded and
# never submitted, or rejected, still has to go through.
held="$(jq -r --arg v "${version}" '
  [.submittedItemRevisionStatus, .publishedItemRevisionStatus]
  | map(select(. != null)
        | select(.state | IN("PENDING_REVIEW", "STAGED", "PUBLISHED"))
        | select(any(.distributionChannels[]?; .crxVersion == $v)))
  | .[0].state // ""' <<<"${status}")"
if [ -n "${held}" ]; then
  echo "version ${version} already exists in the Chrome Web Store (${held})"
  exit 1
fi

echo "uploading version ${version}"
upload="$(ask "take the upload" -X POST -T "${zip}" "${store}/upload/v2/${item}:upload")"
state="$(jq -r '.uploadState // ""' <<<"${upload}")"
for ((i = 0; i < polls; i++)); do
  [ "${state}" = IN_PROGRESS ] || break
  sleep "${pause}"
  upload="$(ask "say how the upload went" "${store}/v2/${item}:fetchStatus")"
  state="$(jq -r '.lastAsyncUploadState // ""' <<<"${upload}")"
done
if [ "${state}" != SUCCEEDED ]; then
  echo "the Chrome Web Store did not take the upload (${state:-no state}):" >&2
  echo "${upload}" >&2
  exit 1
fi

echo "submitting version ${version} for review"
submitted="$(ask "submit it for review" -X POST -H 'Content-Type: application/json' -d '{}' "${store}/v2/${item}:publish")"
jq -r '"submitted: \(.state // "no state")", (.warningInfo.warnings[]? | "warning: \(.reason): \(.description)")' <<<"${submitted}"
