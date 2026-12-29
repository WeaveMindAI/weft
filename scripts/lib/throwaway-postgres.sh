# Start a throwaway Postgres container and wait until it accepts
# connections. Shared by run-db-tests.sh and setup.sh's --migration
# block, so there is one way to do this.
#
#   start_throwaway_postgres <name-prefix>
#
# The container is named <name-prefix>-<pid> and listens on a
# loopback-only port the kernel picks, so concurrent runs (worktrees,
# CI jobs) never fight over a name or a port, and nothing off the
# machine can reach it. Fails loudly (with the container's logs) if
# Postgres never comes up or the container dies, and leaves the
# connection URL in $THROWAWAY_DATABASE_URL and the container name in
# $THROWAWAY_PG_CONTAINER. The CALLER owns cleanup (its own EXIT trap
# running `docker rm -f -v "$THROWAWAY_PG_CONTAINER"`): scripts already
# carry traps of their own, and a trap set here would silently replace
# them. That caller-side removal is also why there is no `--rm` here:
# a container that crashes must stay around long enough for the
# failure branch below to read its logs. Every removal in here and in
# the callers takes `-v`: postgres:18 declares a VOLUME, so a plain
# `rm` strands the container's anonymous volume (an initdb cluster)
# forever; `-v` removes anonymous volumes with the container and never
# touches named ones.
#
# Nothing in the server outlives the container, so it never waits for a
# disk: no fsync, no synchronous commit, no full-page writes (a crash
# loses a database nobody keeps). And its data sits in memory when the
# machine has memory to spare (`_throwaway_postgres_storage`), which also
# replaces the image's anonymous volume. $THROWAWAY_PG_STORAGE says which
# it got, `memory` or `disk`.

# The most the server's data may take when it is kept in memory. What
# fills it during the database tests is mostly the write-ahead log, which
# Postgres lets grow to 1 GB before it reuses it (`max_wal_size`), plus
# the databases alive at one moment (scripts/run-db-tests.sh prints what
# is in use when the tests end). Past the cap Postgres fails the
# statement with "No space left on device", which
# `throwaway_postgres_out_of_space` turns into one plain line.
THROWAWAY_PG_MEMORY_MB=3072
# Memory is used only when the machine has this much free: the cap above,
# and as much again left for the build and the tests running beside it.
THROWAWAY_PG_FREE_MB_NEEDED=$((THROWAWAY_PG_MEMORY_MB * 2))

# Set THROWAWAY_PG_STORAGE to where the server's data goes: `memory` or
# `disk`. Memory needs a machine whose free memory this script can read
# (Linux, where docker runs on this same kernel) and enough of it;
# anywhere else, and on a machine short of memory, the data goes to the
# container's volume as before.
_throwaway_postgres_storage() {
  local free_kb=""
  THROWAWAY_PG_STORAGE=disk
  [ -r /proc/meminfo ] && free_kb="$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)"
  if [ -n "$free_kb" ] && [ "$((free_kb / 1024))" -ge "$THROWAWAY_PG_FREE_MB_NEEDED" ]; then
    THROWAWAY_PG_STORAGE=memory
  fi
}

# Whether the throwaway server ran out of the memory its data is kept in
# (0) or not (1). For a caller whose run failed, to say so in one line
# instead of leaving a page of "No space left on device".
throwaway_postgres_out_of_space() {
  [ "${THROWAWAY_PG_STORAGE:-}" = memory ] || return 1
  # The whole log is read (`grep -c`, never `-q`): a grep that stops at
  # the first match closes the pipe on docker, which then fails the
  # pipeline under `pipefail` and turns a yes into a no.
  [ "$(docker logs "${THROWAWAY_PG_CONTAINER:-}" 2>&1 | grep -c "No space left on device")" -gt 0 ]
}

# How much of its memory the server's data takes right now, in MB;
# nothing when the data is on disk.
throwaway_postgres_used_mb() {
  [ "${THROWAWAY_PG_STORAGE:-}" = memory ] || return 0
  docker exec "${THROWAWAY_PG_CONTAINER:-}" df -m --output=used /var/lib/postgresql 2>/dev/null | tail -n1 | tr -d ' '
}

start_throwaway_postgres() {
  local container="$1-$$"
  if ! command -v docker >/dev/null 2>&1; then
    echo "docker is not on PATH, so no throwaway postgres can be started" >&2
    return 1
  fi
  # Every container made here carries the uid of the user who made it,
  # and only this user's are ever removed: the docker daemon is the
  # machine's, and another user's run is none of ours.
  local owner
  owner="weft.throwaway-owner=$(id -u)"
  # A leftover same-name container from a run whose trap never fired
  # (SIGKILL, crashed caller): remove it WITH its anonymous volume (-v),
  # the same volume this would otherwise strand. Its pid is ours now, so
  # the run that made it is gone.
  if [ -n "$(docker ps -aq --filter "name=^$container\$" --filter "label=$owner")" ]; then
    docker rm -f -v "$container" >/dev/null 2>&1 || true
  fi
  # The same for every earlier run of this prefix whose process is gone
  # (killed before its trap ran): each is named after its runner's pid,
  # so a gone pid is a container nothing will ever remove. `ps -p` sees
  # every user's processes; `kill -0` fails on a live process of another
  # user too, which would read as gone.
  local leftover pid
  for leftover in $(docker ps -a --format '{{.Names}}' --filter "name=^$1-[0-9]+\$" --filter "label=$owner"); do
    pid="${leftover##*-}"
    if ! ps -p "$pid" >/dev/null 2>&1; then
      docker rm -f -v "$leftover" >/dev/null 2>&1 || true
    fi
  done
  # Exported BEFORE the container runs, so a Ctrl-C anywhere in the
  # readiness wait still leaves the caller's trap pointing at the right
  # container instead of an unset variable and an orphan.
  THROWAWAY_PG_CONTAINER="$container"
  # Host port 0 asks the kernel for a free loopback port; docker port
  # reports the one it got.
  # SYNC: postgres image tag <-> setup.sh (--purge --postgres, which
  #       reclaims exactly this image),
  #       crates/weft-cli/src/commands/daemon.rs (POSTGRES_IMAGE, 18-alpine)
  _throwaway_postgres_storage
  local in_memory=""
  # The image keeps its data under /var/lib/postgresql (its VOLUME).
  [ "$THROWAWAY_PG_STORAGE" = memory ] && in_memory="--tmpfs=/var/lib/postgresql:rw,size=${THROWAWAY_PG_MEMORY_MB}m"
  # ${in_memory:+...}: nothing at all when the data stays on disk.
  if ! docker run -d --name "$container" --label "$owner" -p 127.0.0.1:0:5432 \
       ${in_memory:+"$in_memory"} \
       -e POSTGRES_PASSWORD=postgres postgres:18 \
       -c fsync=off -c synchronous_commit=off -c full_page_writes=off >/dev/null; then
    echo "could not start the throwaway postgres container '$container'" >&2
    return 1
  fi
  local port
  port=$(docker port "$container" 5432/tcp | head -n1)
  port="${port##*:}"
  if [ -z "$port" ]; then
    echo "docker reported no host port for '$container'; its logs:" >&2
    docker logs "$container" >&2 2>&1 || true
    docker rm -f -v "$container" >/dev/null 2>&1 || true
    return 1
  fi
  local tries=0
  until docker exec "$container" pg_isready -U postgres >/dev/null 2>&1; do
    tries=$((tries + 1))
    if [ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" != "true" ] \
       || [ "$tries" -gt 60 ]; then
      echo "the throwaway postgres '$container' never became ready; its logs:" >&2
      docker logs "$container" >&2 2>&1 || true
      docker rm -f -v "$container" >/dev/null 2>&1 || true
      return 1
    fi
    sleep 1
  done
  THROWAWAY_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$port/postgres"
}
