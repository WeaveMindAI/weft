#!/usr/bin/env bash
# The test of scripts/publish-chrome.sh: what it asks the Chrome Web
# Store, in what order, and what it makes of each answer, with the store
# played by a fake `curl`. CI runs it beside the other script tests.
#
# Usage: scripts/publish-chrome.test.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT
failed=0
mkdir -p "${scratch}/bin"
echo zip >"${scratch}/ext.zip"

# The fake store: a call to `<verb>` (fetchStatus, upload, publish) is
# answered by the next line of the file named after it, `!` in front for
# a refusal. The verbs asked are logged in order, with the header given.
cat >"${scratch}/bin/curl" <<'FAKE'
#!/usr/bin/env bash
cat >>"${FAKE}/headers"
for arg in "$@"; do case "${arg}" in https://*) url="${arg}" ;; esac; done
verb="${url##*:}"
echo "${verb}" >>"${FAKE}/asked"
line="$(head -n1 "${FAKE}/${verb}")"
sed -i 1d "${FAKE}/${verb}"
printf '%s' "${line#!}"
case "${line}" in '!'*) exit 22 ;; esac
FAKE
chmod +x "${scratch}/bin/curl"

# check <name> <expected exit> <expected verbs> <expected text>; the
# answers are the files the case wrote into ${FAKE}.
check() {
  local code=0 out asked
  out="$(PATH="${scratch}/bin:${PATH}" CHROME_ACCESS_TOKEN=tok PUBLISH_CHROME_PAUSE_SECS=0 \
    "${here}/publish-chrome.sh" pub ext "${scratch}/ext.zip" 1.2.3 2>&1)" || code=$?
  asked="$(paste -sd' ' "${FAKE}/asked")"
  if [ "${code}" != "$2" ] || [ "${asked}" != "$3" ] || ! grep -qF -- "$4" <<<"${out}"; then
    echo "FAIL: $1 (exit ${code}, asked: ${asked})"
    echo "${out}"
    failed=1
  else
    echo "ok: $1"
  fi
}
new_case() { FAKE="$(mktemp -d "${scratch}/case.XXXX")"; export FAKE; }

old='{"publishedItemRevisionStatus":{"state":"PUBLISHED","distributionChannels":[{"crxVersion":"1.2.2"}]}}'

new_case
echo "${old}" >"${FAKE}/fetchStatus"
echo '{"uploadState":"SUCCEEDED"}' >"${FAKE}/upload"
echo '{"state":"PENDING_REVIEW"}' >"${FAKE}/publish"
check "a new version is uploaded, then submitted" 0 "fetchStatus upload publish" "submitted: PENDING_REVIEW"
grep -q "Authorization: Bearer tok" "${FAKE}/headers" || { echo "FAIL: the token was not sent"; failed=1; }

new_case
printf '%s\n' "${old}" '{"lastAsyncUploadState":"IN_PROGRESS"}' '{"lastAsyncUploadState":"SUCCEEDED"}' >"${FAKE}/fetchStatus"
echo '{"uploadState":"IN_PROGRESS"}' >"${FAKE}/upload"
echo '{"state":"PENDING_REVIEW"}' >"${FAKE}/publish"
check "a slow upload is waited for" 0 "fetchStatus upload fetchStatus fetchStatus publish" "submitted: PENDING_REVIEW"

new_case
echo "${old}" >"${FAKE}/fetchStatus"
echo '{"uploadState":"FAILED"}' >"${FAKE}/upload"
check "a failed upload is never submitted" 1 "fetchStatus upload" "did not take the upload (FAILED)"

new_case
echo '{"submittedItemRevisionStatus":{"state":"PENDING_REVIEW","distributionChannels":[{"crxVersion":"1.2.3"}]}}' >"${FAKE}/fetchStatus"
check "a version in review is said to be there" 1 "fetchStatus" "already exists"

new_case
echo '{"submittedItemRevisionStatus":{"state":"REJECTED","distributionChannels":[{"crxVersion":"1.2.3"}]}}' >"${FAKE}/fetchStatus"
echo '{"uploadState":"SUCCEEDED"}' >"${FAKE}/upload"
echo '{"state":"PENDING_REVIEW"}' >"${FAKE}/publish"
check "a rejected version goes through again" 0 "fetchStatus upload publish" "submitted: PENDING_REVIEW"

new_case
echo "${old}" >"${FAKE}/fetchStatus"
echo '{"uploadState":"SUCCEEDED"}' >"${FAKE}/upload"
echo '!{"error":{"message":"privacy information is missing"}}' >"${FAKE}/publish"
check "a refusal shows the store's own words" 1 "fetchStatus upload publish" "privacy information is missing"

exit "${failed}"
