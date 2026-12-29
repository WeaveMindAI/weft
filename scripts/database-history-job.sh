#!/usr/bin/env bash
# Run `weft-runtime database-history` on the database the install's roles
# are about to boot on, as a Cloud Run job in the install's network (an
# install's own Cloud SQL has only a private address), and say what came
# of it. The install workflow runs this before it deploys any role.
#
# Without a reset the job only reads: it fails when the database is one
# this weft cannot use. With one (`true`), the job is about wiping a
# database an older weft built and building this weft's in its place. A
# wipe forgets every project, so the job first lists what weft started for
# them that the platform still holds (their workers, their infra nodes'
# machines and disks), and `<leftovers>` says what becomes of those:
#   list    show them (or say there are none) with the code of that list,
#           and stop: nothing is removed, nothing is wiped, ever
#   remove  delete them, the data on their disks included, then wipe
#   keep    leave them running, then wipe: the infra nodes' machines and
#           disks are marked as kept first, so weft never deletes them,
#           and the log ends with the command that deletes each by hand
# `remove` and `keep` count only with `<code>`, the code a `list` printed,
# and only while what is there is still that list: otherwise the job shows
# the list as it is now, with its code, and stops.
#
# The job is deleted whatever happens. Whatever it came to, the command
# that prints this run's log, oldest line first, is printed: the list, the
# code and the reason for a stop are there.
#
# Usage: scripts/database-history-job.sh <project> <region> <runtime image>
#          <database_check JSON> <reset: true|false> <leftovers: list|remove|keep>
#          <code, or ''> [<database_reset JSON>, with a reset]
# The two JSON values are the Terraform outputs of those names
# (deploy/terraform/gcp/outputs.tf).
# Its test: scripts/database-history-job.test.sh
# SYNC: the subcommand and its flags, list / remove / keep and the code <-> crates/weft-runtime/src/main.rs (Command::DatabaseHistory),
#       crates/weft-runtime/src/reset.rs (Leftovers, code_of, next), .github/workflows/install-gcp.yml (inputs.reset_leftovers,
#       inputs.reset_code), scripts/database-history-job.test.sh, docs/src/running/cloud.md
# SYNC: WEFT_CONFIG, WEFT_DATABASE_URL <-> crates/weft-runtime/src/main.rs
set -euo pipefail

if [[ $# -lt 7 ]]; then
  echo "usage: scripts/database-history-job.sh <project> <region> <runtime image> <database_check JSON> <reset: true|false> <leftovers: list|remove|keep> <code, or ''> [<database_reset JSON>]" >&2
  exit 2
fi
project="$1"
region="$2"
image="$3"
check="$4"
reset="$5"
leftovers="$6"
code="$7"
reset_at="${8:-}"

job="$(jq -r .job <<<"${check}")"
args=database-history
secrets="WEFT_DATABASE_URL=$(jq -r .database_secret <<<"${check}"):latest"
config=()
if [[ "${reset}" == true ]]; then
  case "${leftovers}" in
    list) args=database-history,--wipe-older ;;
    remove | keep)
      args="database-history,--wipe-older,--leftovers,${leftovers}"
      # With no code the job stops at the list and prints its code.
      if [[ -n "${code}" ]]; then
        if [[ ! "${code}" =~ ^[0-9a-f]{8}$ ]]; then
          echo "::error::reset_code is '${code}'; it is the 8 characters a run with reset_leftovers set to list printed" >&2
          exit 2
        fi
        args+=",--seen,${code}"
      fi
      ;;
    *)
      echo "::error::reset_leftovers is '${leftovers}'; it is list, remove or keep" >&2
      exit 2
      ;;
  esac
  if [[ -z "${reset_at}" ]]; then
    echo "a reset needs the database_reset Terraform output: where the job reads the install config from" >&2
    exit 2
  fi
  # The job finds the install's platform in the install config, as a
  # file. It starts no worker, so it takes no secret of the roles'.
  secrets+=",/etc/weft/config.json=$(jq -r .config_secret <<<"${reset_at}"):latest"
  config=(--set-env-vars WEFT_CONFIG=/etc/weft/config.json)
fi

# A job that could not be deleted must not hide what the run came to: the
# next run deploys over it.
delete_job() {
  gcloud run jobs delete "${job}" --project "${project}" --region "${region}" --quiet \
    || echo "::warning::the job ${job} could not be deleted; delete it with: gcloud run jobs delete ${job} --project ${project} --region ${region}"
}

deployed=0
gcloud run jobs deploy "${job}" --project "${project}" --region "${region}" --quiet \
  --image "${image}" \
  --service-account "$(jq -r .service_account <<<"${check}")" \
  --network "$(jq -r .network <<<"${check}")" --subnet "$(jq -r .subnet <<<"${check}")" \
  --vpc-egress private-ranges-only \
  --set-secrets "${secrets}" \
  ${config[@]+"${config[@]}"} \
  --args="${args}" \
  --max-retries 0 --task-timeout 3600s || deployed=$?
if [[ "${deployed}" -ne 0 ]]; then
  # A deploy can fail after it made the job.
  delete_job
  echo "::error::the job that looks at the install's database could not be deployed (gcloud's own error is above), so the database was not looked at, nothing was wiped or removed, and nothing was deployed"
  exit 1
fi
checked=0
gcloud run jobs execute "${job}" --project "${project}" --region "${region}" --wait || checked=$?
# This run's own execution, read before the job goes: the job's name is
# the same at every run, so the log is asked for by execution.
execution="$(gcloud run jobs executions list --job "${job}" --project "${project}" --region "${region}" \
  --sort-by '~metadata.creationTimestamp' --limit 1 --format 'value(metadata.name)')" || execution=""
delete_job
# Oldest first and the text alone: `gcloud logging read` answers newest
# first, as whole entries. A week back, so the command still works days
# after the run.
filter="resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"${job}\""
whose=""
if [[ -n "${execution}" ]]; then
  filter+=" AND labels.\"run.googleapis.com/execution_name\"=\"${execution}\""
else
  whose=" (this run's execution could not be named, so this prints every run of the last week, oldest first: read the end)"
fi
logs="gcloud logging read '${filter}' --project ${project} --freshness 7d --order asc --format 'value(textPayload)'${whose}"

if [[ "${checked}" -eq 0 ]]; then
  if [[ "${reset}" == true ]]; then
    echo "::notice::the install's database was reset. What weft had started for your projects, what was removed or kept of it, and the command that deletes each thing kept, are in the job's log: ${logs}"
  fi
  echo "the install's database is ready for this weft's roles"
  exit 0
fi
if [[ "${reset}" != true ]]; then
  echo "::error::the install's database cannot be used by this weft, so nothing was deployed. If its log says an older weft built it, run this workflow again with reset_database on: that run only lists what a reset would touch, and its log says how to go on. Otherwise the log says what went wrong: ${logs}"
elif [[ "${leftovers}" == list ]]; then
  echo "::error::this run only listed: nothing was wiped, removed or deployed. The job's log lists what weft started for your projects (or says there is nothing), marks what holds data, and ends with exactly what to set next: reset_leftovers and reset_code. If the log says instead that the database is not from an older weft, it needs no reset: run this again with reset_database off. Its log: ${logs}"
else
  echo "::error::the database was not reset, and nothing was deployed. The job's log says why and what to set next. Most often what is there is no longer the list your reset_code stands for (or no reset_code was given): the log then shows the list as it is now, with its code. It also names anything that was removed before it stopped. Its log: ${logs}"
fi
exit 1
