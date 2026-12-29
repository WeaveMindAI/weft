#!/usr/bin/env bash
# The test of scripts/database-history-job.sh: what it runs the job with
# for each reset_leftovers choice and code, that the job is deleted
# whatever happens, and what it says the run came to and where its log
# is, with Cloud Run answered by a fake `gcloud`. CI runs it beside the moved-targets test.
#
# Usage: scripts/database-history-job.test.sh
# SYNC: list / remove / keep and the code <-> scripts/database-history-job.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
script="${here}/database-history-job.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT
failed=0

# The fake Cloud Run: every call is logged to ${cloud}/calls as one line.
# The job's deploy, execution and deletion exit with the codes in
# ${cloud}/deploy, ${cloud}/execute and ${cloud}/delete, and the listing
# of its executions prints ${cloud}/execution (or fails when it is not
# there).
cloud="${scratch}/cloud"
bin="${scratch}/bin"
mkdir -p "${cloud}" "${bin}"
cat >"${bin}/gcloud" <<FAKE
#!/usr/bin/env bash
set -euo pipefail
cloud="${cloud}"
FAKE
cat >>"${bin}/gcloud" <<'FAKE'
echo "$*" >>"${cloud}/calls"
case "$1 $2 $3" in
  "run jobs deploy") exit "$(cat "${cloud}/deploy")" ;;
  "run jobs delete") exit "$(cat "${cloud}/delete")" ;;
  "run jobs execute") exit "$(cat "${cloud}/execute")" ;;
  "run jobs executions") cat "${cloud}/execution" ;;
  *) echo "the fake gcloud does not know: $*" >&2; exit 1 ;;
esac
FAKE
chmod +x "${bin}/gcloud"

check_at='{"job": "weft-database-history", "database_secret": "weft-database-check-url", "service_account": "core@p.iam", "network": "vpc", "subnet": "roles"}'
reset_at='{"config_secret": "weft-reset-config"}'

# What the fake answers, set by a case before it runs:
#   deploy_exit, delete_exit (0), execution (the execution's name; `-` for
#   a listing that fails)
stage() {
  rm -f "${cloud}/calls" "${cloud}/execution"
  echo "$1" >"${cloud}/execute"
  echo "${deploy_exit:-0}" >"${cloud}/deploy"
  echo "${delete_exit:-0}" >"${cloud}/delete"
  [[ "${execution:-weft-database-history-x7k2p}" == - ]] || echo "${execution:-weft-database-history-x7k2p}" >"${cloud}/execution"
}

# check <name> <job's exit> <expected exit> <expected part of the deploy call, or - for no call at all>
#       <expected part of what is said> <reset> <leftovers> <code> [<database_reset JSON>]
check() {
  local name="$1" job_exit="$2" exit_wanted="$3" deploy_wanted="$4" said_wanted="$5" code=0 said calls deploy
  shift 5
  stage "${job_exit}"
  said="$(PATH="${bin}:${PATH}" "${script}" proj reg image:1 "${check_at}" "$@" 2>&1)" || code=$?
  calls="$(cat "${cloud}/calls" 2>/dev/null || true)"
  deploy="$(grep '^run jobs deploy' <<<"${calls}" || true)"
  local problem=""
  [[ "${code}" == "${exit_wanted}" ]] || problem="exit ${code} (wanted ${exit_wanted})"
  [[ "${said}" == *"${said_wanted}"* ]] || problem="${problem} said: ${said}"
  if [[ "${deploy_wanted}" == - ]]; then
    [[ -z "${calls}" ]] || problem="${problem} it called gcloud: ${calls}"
  else
    [[ "${deploy}" == *"${deploy_wanted}"* ]] || problem="${problem} deployed with: ${deploy}"
    # The job never outlives the run.
    [[ "$(tail -n 1 <<<"${calls}")" == "run jobs delete weft-database-history"* ]] || problem="${problem} the job was not deleted last: ${calls}"
  fi
  if [[ -n "${problem}" ]]; then
    printf 'FAIL %s\n  %s\n  wanted the deploy to hold: %s\n  wanted it to say: %s\n' "${name}" "${problem}" "${deploy_wanted}" "${said_wanted}"
    failed=1
    return
  fi
  echo "ok   ${name}"
}

# absent <name> <what the deploy call must not hold> <reset> <leftovers> <code> [<database_reset JSON>]
absent() {
  local name="$1" unwanted="$2"
  shift 2
  stage 0
  PATH="${bin}:${PATH}" "${script}" proj reg image:1 "${check_at}" "$@" >/dev/null 2>&1 || true
  if grep '^run jobs deploy' "${cloud}/calls" | grep -q -- "${unwanted}"; then
    printf 'FAIL %s\n  the deploy holds %s: %s\n' "${name}" "${unwanted}" "$(cat "${cloud}/calls")"
    failed=1
    return
  fi
  echo "ok   ${name}"
}

# No reset: the job only reads, and is given the database and nothing of
# the platform, whatever reset_leftovers and reset_code say.
check "a check only reads" 0 0 "--args=database-history --max-retries" "ready for this weft's roles" false list ''
check "a check is given the database alone" 0 0 "--set-secrets WEFT_DATABASE_URL=weft-database-check-url:latest --args" "" false remove 0a1b2c3d
absent "a check never wipes" "wipe-older" false remove 0a1b2c3d
absent "a check takes no decision about what weft started" "leftovers" false remove 0a1b2c3d
check "a database this weft cannot use" 1 1 "--args=database-history --max-retries" "run this workflow again with reset_database on: that run only lists" false list ''

# A reset set to list: the job is given no decision and no code, so it
# only lists. It finds the platform in the install config, and takes no
# secret of the roles'.
check "list gives the job no decision" 1 1 "--args=database-history,--wipe-older --max-retries" "this run only listed: nothing was wiped, removed or deployed" true list '' "${reset_at}"
absent "list passes no --leftovers" "leftovers" true list '' "${reset_at}"
absent "list passes no code, even one given" "seen" true list 0a1b2c3d "${reset_at}"
check "a reset reaches the platform" 1 1 \
  "--set-secrets WEFT_DATABASE_URL=weft-database-check-url:latest,/etc/weft/config.json=weft-reset-config:latest --set-env-vars WEFT_CONFIG=/etc/weft/config.json" \
  "" true list '' "${reset_at}"
check "a list says where what to set next is" 1 1 "--args=database-history,--wipe-older --max-retries" \
  "ends with exactly what to set next: reset_leftovers and reset_code" true list '' "${reset_at}"

# A decision is passed on with the code of the list it was taken on.
check "remove is passed on with its code" 0 0 "--args=database-history,--wipe-older,--leftovers,remove,--seen,0a1b2c3d --max-retries" "" true remove 0a1b2c3d "${reset_at}"
check "keep is passed on with its code" 0 0 "--args=database-history,--wipe-older,--leftovers,keep,--seen,0a1b2c3d --max-retries" "" true keep 0a1b2c3d "${reset_at}"
# With no code the job is still run: it shows the list and its code.
check "a decision with no code is passed on bare" 1 1 "--args=database-history,--wipe-older,--leftovers,remove --max-retries" \
  "no reset_code was given" true remove '' "${reset_at}"
check "a reset that stopped after a decision" 1 1 "--leftovers,remove,--seen,0a1b2c3d" "names anything that was removed before it stopped" true remove 0a1b2c3d "${reset_at}"

# The command it gives for the log names this run's execution, looks a
# week back, and prints the oldest line first and the text alone, so the
# list reads top to bottom. It is given after a reset that passed too.
log="labels.\"run.googleapis.com/execution_name\"=\"weft-database-history-x7k2p\"' --project proj --freshness 7d --order asc --format 'value(textPayload)'"
check "a stopped reset names this run's log" 1 1 "--leftovers,remove" "${log}" true remove 0a1b2c3d "${reset_at}"
check "a list names this run's log" 1 1 "--wipe-older" "${log}" true list '' "${reset_at}"
check "a reset that passed names this run's log" 0 0 "--leftovers,keep" "what was removed or kept of it, and the command that deletes each thing kept, are in the job's log: gcloud logging read 'resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"weft-database-history\" AND ${log}" true keep 0a1b2c3d "${reset_at}"
execution=- check "an execution that cannot be named leaves the job's log, and says so" 1 1 "--wipe-older" \
  "resource.labels.job_name=\"weft-database-history\"' --project proj --freshness 7d --order asc --format 'value(textPayload)' (this run's execution could not be named" true list '' "${reset_at}"

# A job that cannot be deleted hides nothing: a stopped job still says
# where its log is, and a job that passed still passes.
delete_exit=1 check "a job that stopped and cannot be deleted still names its log" 1 1 "--args=database-history,--wipe-older --max-retries" \
  "this run only listed" true list '' "${reset_at}"
delete_exit=1 check "a job that passed and cannot be deleted says how to delete it" 0 0 "--args=database-history --max-retries" \
  "gcloud run jobs delete weft-database-history --project proj --region reg" false list ''

# A job that cannot be deployed: said, and whatever the deploy left is
# deleted. Nothing is executed.
deploy_exit=1 check "a job that cannot be deployed is said and cleaned up" 0 1 "--args=database-history --max-retries" \
  "could not be deployed (gcloud's own error is above), so the database was not looked at" false list ''
deploy_exit=1 stage 0
PATH="${bin}:${PATH}" "${script}" proj reg image:1 "${check_at}" false list '' >/dev/null 2>&1 || true
if grep -q '^run jobs execute' "${cloud}/calls"; then
  echo "FAIL a job that cannot be deployed is not executed: $(cat "${cloud}/calls")"
  failed=1
else
  echo "ok   a job that cannot be deployed is not executed"
fi

# What it refuses before it runs anything.
check "an unknown decision runs nothing" 0 2 - "it is list, remove or keep" true everything '' "${reset_at}"
check "a code that is no code runs nothing" 0 2 - "it is the 8 characters a run with reset_leftovers set to list printed" true remove 'x,--config,/y' "${reset_at}"
check "a reset with nowhere to read the config from runs nothing" 0 2 - "needs the database_reset Terraform output" true remove 0a1b2c3d

exit "${failed}"
