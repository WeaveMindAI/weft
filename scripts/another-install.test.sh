#!/usr/bin/env bash
# The test of scripts/another-install.sh: when a run of the install
# workflow is stopped because the Google project already holds a weft
# install, with Terraform and Google Cloud answered by fakes. CI runs it
# beside the other workflow script tests.
#
# Usage: scripts/another-install.test.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
script="${here}/another-install.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT
failed=0

# The fakes: `terraform state list` prints ${cloud}/state and exits with
# ${cloud}/state.exit; `gcloud iam service-accounts list` prints
# ${cloud}/accounts, exits with ${cloud}/accounts.exit, and logs its
# arguments to ${cloud}/asked.
cloud="${scratch}/cloud"
bin="${scratch}/bin"
mkdir -p "${cloud}" "${bin}"
cat >"${bin}/terraform" <<EOF
#!/usr/bin/env bash
[[ "\$*" == "state list" ]] || { echo "the fake terraform does not know: \$*" >&2; exit 9; }
cat "${cloud}/state"
exit "\$(cat "${cloud}/state.exit")"
EOF
cat >"${bin}/gcloud" <<EOF
#!/usr/bin/env bash
[[ "\$1 \$2 \$3" == "iam service-accounts list" ]] || { echo "the fake gcloud does not know: \$*" >&2; exit 9; }
echo "\$*" >>"${cloud}/asked"
cat "${cloud}/accounts"
exit "\$(cat "${cloud}/accounts.exit")"
EOF
chmod +x "${bin}/terraform" "${bin}/gcloud"

# check <name> <state> <state exit> <accounts> <accounts exit> <expected exit> <asked Google: yes|no> <expected stderr part>
check() {
  local name="$1" exit_wanted="$6" asked_wanted="$7" said_wanted="$8" code=0 said asked=no
  printf '%s' "$2" >"${cloud}/state"
  echo "$3" >"${cloud}/state.exit"
  printf '%s' "$4" >"${cloud}/accounts"
  echo "$5" >"${cloud}/accounts.exit"
  rm -f "${cloud}/asked"
  said="$(PATH="${bin}:${PATH}" "${script}" proj 2>&1 >/dev/null)" || code=$?
  [[ ! -f "${cloud}/asked" ]] || asked=yes
  if [[ "${code}" != "${exit_wanted}" || "${asked}" != "${asked_wanted}" || "${said}" != *"${said_wanted}"* ]]; then
    printf 'FAIL %s\n  exit %s (wanted %s)\n  asked Google: %s (wanted %s)\n  said: %s\n  wanted it to hold: %s\n' \
      "${name}" "${code}" "${exit_wanted}" "${asked}" "${asked_wanted}" "${said}" "${said_wanted}"
    failed=1
    return
  fi
  echo "ok   ${name}"
}

core=$'weft-core@proj.iam.gserviceaccount.com\n'

# An install being updated is never stopped, and Google is not asked.
check "a state that holds something goes on" $'google_service_account.core\n' 0 "${core}" 0 0 no ""

# A first install into a Google project with no weft in it goes on, with
# either answer a backend gives for a state that does not exist yet.
check "an empty state and no install goes on" "" 0 "" 0 0 yes ""
check "no state file and no install goes on" $'No state file was found!\n' 1 "" 0 0 yes ""

# A first install into a Google project that holds one stops, naming it
# and both ways out.
check "an empty state and an install stops" "" 0 "${core}" 0 1 yes "already holds a weft install"
check "it names the account it found" "" 0 "${core}" 0 1 yes "Its runtime account: weft-core@proj.iam.gserviceaccount.com."
check "it says what to do" "" 0 "${core}" 0 1 yes "another Google project (the repository variable GCP_PROJECT_ID), or remove the one that is there first"
check "no state file and an install stops" $'No state file was found!\n' 1 "${core}" 0 1 yes "two would delete each other's machines and disks"

# A state that cannot be read is its own error, and Google is not asked.
check "a state that cannot be read stops" $'Error: Failed to load state: 403\n' 1 "" 0 1 no "could not read this install's Terraform state: Error: Failed to load state: 403"

# A listing Google refuses stops the run with nothing decided.
check "a refused listing stops" "" 0 "" 1 1 yes ""

# The accounts are asked for by the display name Terraform gives the core.
if [[ "$(cat "${cloud}/asked")" != *'--project proj --filter displayName="weft runtime" --format value(email)'* ]]; then
  echo "FAIL the listing asked: $(cat "${cloud}/asked")"
  failed=1
else
  echo "ok   the listing asks by the core's display name"
fi

exit "${failed}"
