# shellcheck shell=bash
# Shared helpers for the field-regression scripts: one throwaway PostgreSQL container per run,
# started from IMAGE (default pg_trickle_e2e:latest, see tests/build_e2e_image.sh).
# Each script prints one line "PASS|FAIL|INCONCLUSIVE|ERROR <case>: <details>" and exits 0, 1,
# 2 or 3 (ERROR: a command of the script itself failed). KEEP=1 keeps the container.
set -Eeuo pipefail

IMAGE="${IMAGE:-pg_trickle_e2e:latest}"
CASE="$(basename "$0" .sh)"
CONTAINER="pgt-field-${CASE}-$$"
EMPTY_INIT=""
PGT_VERSION="?"
exec 3>&1   # the result line goes here, also from inside redirected commands

cleanup() {
  # -v: the postgres image declares a data VOLUME; remove it with the container.
  [[ "${KEEP:-0}" == 1 ]] || docker rm -f -v "$CONTAINER" > /dev/null 2>&1 || true
  [[ -z "$EMPTY_INIT" ]] || rm -rf "$EMPTY_INIT"
}
trap cleanup EXIT
# Report only from the main shell; a failing $(...) would otherwise print twice.
trap '[[ $BASHPID != "$$" ]] || echo "ERROR $CASE (pg_trickle $PGT_VERSION, $IMAGE): command failed (line $LINENO of ${BASH_SOURCE[0]##*/})" >&3; exit 3' ERR

# start_pg [extra postgres -c settings ...]
start_pg() {
  # An empty init directory skips any init scripts an image may ship.
  EMPTY_INIT=$(mktemp -d); chmod 755 "$EMPTY_INIT"
  docker rm -f -v "$CONTAINER" > /dev/null 2>&1 || true
  docker run -d --name "$CONTAINER" -e POSTGRES_PASSWORD=repro \
    -v "$EMPTY_INIT":/docker-entrypoint-initdb.d:ro "$IMAGE" \
    postgres -c shared_preload_libraries=pg_trickle -c wal_level=logical \
    -c max_worker_processes=32 "$@" > /dev/null
  # TCP only answers once the final server runs (the init server listens on the socket only).
  for _ in $(seq 1 90); do
    docker exec "$CONTAINER" pg_isready -q -h 127.0.0.1 -U postgres 2> /dev/null && break
    if [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER")" != true ]]; then
      docker logs --tail 5 "$CONTAINER" >&2
      echo "ERROR $CASE (pg_trickle ?, $IMAGE): container exited during startup" >&3
      exit 3
    fi
    sleep 2
  done
  q "SELECT 1" > /dev/null
  q "CREATE EXTENSION pg_trickle"
  PGT_VERSION=$(q "SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
}

# NOTICEs are muted with client_min_messages; INFO always reaches the client, so filter it.
PSQL=(docker exec -i -e PGOPTIONS=-cclient_min_messages=warning "$CONTAINER" psql -U postgres -XAtq -v ON_ERROR_STOP=1)
no_info() { grep -v '^INFO: ' >&2 || true; }

# q SQL: run one statement, unaligned output without headers
q() { "${PSQL[@]}" -c "$1" 2> >(no_info); }

# qf [psql -v args ...] < script.sql
# shellcheck disable=SC2120  # the arguments are optional
qf() { "${PSQL[@]}" "$@" > /dev/null 2> >(no_info); }

# result PASS|FAIL|INCONCLUSIVE "details"
result() {
  trap - ERR
  echo "$1 $CASE (pg_trickle $PGT_VERSION, $IMAGE): $2" >&3
  case "$1" in PASS) exit 0 ;; FAIL) exit 1 ;; *) exit 2 ;; esac
}
