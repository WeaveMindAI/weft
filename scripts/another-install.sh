#!/usr/bin/env bash
# Stop a first install into a Google project that already holds a weft
# install.
#
# One Google project takes one weft install. Every cloud install puts the
# same labels on the workers, machines and disks it starts for projects,
# and each install's supervisor deletes the machines and disks carrying
# them that its own database does not know. Two installs in one Google
# project would delete each other's.
#
# The install workflow runs this in deploy/terraform/gcp, after `terraform
# init` and before anything is created. A run whose Terraform state
# already holds something is this install being updated: it is never
# stopped, and Google Cloud is not asked anything. A run with an empty
# state is a first install, so the Google project is asked for a weft
# runtime account (deploy/terraform/gcp/identity.tf makes one per
# install); finding one means another install is there, and the run stops
# naming it.
#
# Usage: scripts/another-install.sh <project>
# Its test: scripts/another-install.test.sh
# SYNC: the display name <-> deploy/terraform/gcp/identity.tf (google_service_account.core)
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: scripts/another-install.sh <project>" >&2
  exit 2
fi
project="$1"

# A backend with no state yet answers an empty list, or refuses saying no
# state file was found, depending on the backend. Anything else it
# refuses with is an error of its own.
if held="$(terraform state list 2>&1)"; then
  if [[ -n "${held}" ]]; then
    exit 0
  fi
elif [[ "${held}" != *"No state file was found"* ]]; then
  echo "::error::could not read this install's Terraform state: ${held}" >&2
  exit 1
fi

accounts="$(gcloud iam service-accounts list --project "${project}" --filter 'displayName="weft runtime"' --format 'value(email)')"
if [[ -z "${accounts}" ]]; then
  exit 0
fi
echo "::error::the Google project ${project} already holds a weft install that this run's Terraform state knows nothing of. Its runtime account: ${accounts//$'\n'/, }. One Google project takes one weft install: two would delete each other's machines and disks. Nothing was created. Install this one into another Google project (the repository variable GCP_PROJECT_ID), or remove the one that is there first. If this is that same install, the repository variable TF_STATE_BUCKET no longer names the bucket that holds its state: set it back." >&2
exit 1
