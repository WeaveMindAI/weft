#!/usr/bin/env bash
# The test of `throwaway_postgres_out_of_space` in
# scripts/lib/throwaway-postgres.sh, with a fake docker whose log is far
# longer than a pipe holds, so a reader that stops at the first match
# makes docker fail. CI runs it beside the other script tests.
#
# Usage: scripts/lib/throwaway-postgres.test.sh
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=throwaway-postgres.sh
. "$here/throwaway-postgres.sh"
failed=0
work="$(mktemp -d)" || exit 1
trap 'rm -rf "$work"' EXIT

# `docker logs <container>` prints $FAKE_LOG_FIRST, then 200000 more
# lines, and fails like the real one when its reader went away.
cat > "$work/docker" <<'FAKE'
#!/usr/bin/env bash
echo "$FAKE_LOG_FIRST" || exit 1
i=0
while [ "$i" -lt 200000 ]; do
  echo "LOG:  checkpoint complete" || exit 1
  i=$((i + 1))
done
FAKE
chmod +x "$work/docker"
PATH="$work:$PATH"
THROWAWAY_PG_CONTAINER=fake

# expect <yes|no> <what>
expect() {
  local got=no
  throwaway_postgres_out_of_space && got=yes
  if [ "$got" = "$1" ]; then echo "ok: $2"; else echo "FAILED: $2: expected $1, got $got" >&2; failed=1; fi
}

THROWAWAY_PG_STORAGE=memory
export FAKE_LOG_FIRST='ERROR:  could not extend file: No space left on device'
expect yes "a full server is seen when the line comes long before the log ends"
export FAKE_LOG_FIRST='LOG:  database system is ready to accept connections'
expect no "a server with room left is not called full"
THROWAWAY_PG_STORAGE=disk
export FAKE_LOG_FIRST='ERROR:  could not extend file: No space left on device'
expect no "data kept on disk is never this cap's doing"

exit "$failed"
