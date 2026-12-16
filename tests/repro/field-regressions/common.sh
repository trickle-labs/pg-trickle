# shellcheck shell=bash
# Shared helpers for the field-regression scripts: one throwaway PostgreSQL container per run,
# started from IMAGE (default pg_trickle_e2e:latest, see tests/build_e2e_image.sh).
#
# Result & exit-code convention:
#   PASS         -> exit 0
#   FAIL         -> exit 1
#   INCONCLUSIVE -> exit 2
#   ERROR        -> exit 3
#
# Each script prints one summary line on fd 3:
#   PASS|FAIL|INCONCLUSIVE|ERROR <case> (pg_trickle <version>, <image>): <details>
#
# Environment controls:
#   IMAGE                       Docker image to test (default: pg_trickle_e2e:latest)
#   KEEP=1                      Always retain container + volume after exit
#   KEEP_ON_FAILURE=1           Retain container + volume when exit code != 0
#   FIELD_ARTIFACTS_DIR         If set, capture diagnostics + meta.json into <dir>/<case_id>/
#   PG_START_TIMEOUT_SECS       PostgreSQL readiness timeout (default: 180)
#   SCHEDULER_START_TIMEOUT_SECS Scheduler BGW startup timeout (default: 90)
#   SKIP_SCHEDULER_WAIT=1       Skip waiting for pg_trickle scheduler BGW
#   DOCKER_RUN_EXTRA            Extra flags passed to `docker run`
set -Eeuo pipefail

IMAGE="${IMAGE:-pg_trickle_e2e:latest}"
CASE="$(basename "$0" .sh)"
CASE_LABEL="${CASE_LABEL:-$CASE}"
CASE_ID="${CASE_ID:-$CASE_LABEL}"
CONTAINER="pgt-field-${CASE}-$$-${RANDOM}"
EMPTY_INIT=""
CASE_TMPDIR=""
PGT_VERSION="?"
PG_SERVER_VERSION="?"
IMAGE_ID="?"
IMAGE_DIGEST="?"
IMAGE_ARCH="?"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
CASE_START_EPOCH="$(date +%s)"
FINAL_EXIT_CODE=3
FINAL_STATUS="ERROR"
FINAL_MSG=""
DIAG_COLLECTED=0
CONTAINER_STARTED=0
WORKLOAD_PARAMS="{}"
declare -a BG_PIDS=()
declare -a METRIC_PAIRS=()
SLEEP_PID=""

exec 3>&1   # the result line goes here, also from inside redirected commands

register_bg_pid() {
  BG_PIDS+=("$1")
}

stop_bg_pids() {
  if [[ -n "$SLEEP_PID" ]]; then
    kill "$SLEEP_PID" > /dev/null 2>&1 || true
    wait "$SLEEP_PID" > /dev/null 2>&1 || true
    SLEEP_PID=""
  fi
  local pid
  for pid in "${BG_PIDS[@]+"${BG_PIDS[@]}"}"; do
    [[ -z "$pid" ]] && continue
    kill "$pid" > /dev/null 2>&1 || true
    wait "$pid" > /dev/null 2>&1 || true
  done
  BG_PIDS=()
}

record_metric() {
  METRIC_PAIRS+=("$1=$2")
}

host_cpu_count() {
  if command -v nproc > /dev/null 2>&1; then
    nproc
  elif command -v sysctl > /dev/null 2>&1; then
    sysctl -n hw.ncpu 2> /dev/null || echo "0"
  else
    echo "0"
  fi
}

host_mem_bytes() {
  local dmem
  dmem=$(docker info --format '{{.MemTotal}}' 2> /dev/null || echo "")
  if [[ "$dmem" =~ ^[0-9]+$ && "$dmem" -gt 0 ]]; then
    echo "$dmem"
    return
  fi
  if [[ -r /proc/meminfo ]]; then
    awk '/^MemTotal:/ { print $2 * 1024; exit }' /proc/meminfo
  elif command -v sysctl > /dev/null 2>&1; then
    sysctl -n hw.memsize 2> /dev/null || echo "0"
  else
    echo "0"
  fi
}

collect_diagnostics() {
  local status="$1" exit_code="$2" msg="$3"
  [[ "$DIAG_COLLECTED" == 1 ]] && return 0
  DIAG_COLLECTED=1
  [[ -n "${FIELD_ARTIFACTS_DIR:-}" ]] || return 0

  local out_dir="${FIELD_ARTIFACTS_DIR%/}/${CASE_ID}"
  mkdir -p "$out_dir"

  if [[ "$CONTAINER_STARTED" == 1 ]] && docker inspect "$CONTAINER" > /dev/null 2>&1; then
    docker logs "$CONTAINER" > "$out_dir/postgres.log" 2>&1 || true
    if [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER" 2> /dev/null || echo false)" == "true" ]]; then
      "${PSQL[@]}" -c "SELECT name, setting, unit, source FROM pg_settings WHERE name LIKE 'pg_trickle.%' OR name IN ('shared_preload_libraries', 'wal_level', 'max_worker_processes', 'shared_buffers', 'work_mem', 'max_wal_size', 'track_commit_timestamp') ORDER BY name" > "$out_dir/pg_settings.txt" 2> /dev/null || true
      "${PSQL[@]}" --csv -c "SELECT pgt_id, pgt_schema, pgt_name, status, refresh_mode, is_populated, needs_reinit, consecutive_errors, last_refresh_at, frontier::text FROM pgtrickle.pgt_stream_tables ORDER BY pgt_id" > "$out_dir/stream_tables.csv" 2> /dev/null || true
      "${PSQL[@]}" --csv -c "SELECT h.refresh_id, s.pgt_name, h.start_time, h.end_time, h.duration_ms, h.action, h.status, h.initiated_by, h.was_full_fallback, h.merge_strategy_used, h.delta_row_count, h.rows_inserted, h.rows_updated, h.rows_deleted, h.refresh_reason, h.refresh_reason_detail, h.tick_watermark_lsn, h.error_code, h.error_message FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) ORDER BY h.refresh_id" > "$out_dir/refresh_history.csv" 2> /dev/null || true
      "${PSQL[@]}" --csv -c "SELECT * FROM pg_stat_activity ORDER BY pid" > "$out_dir/pg_stat_activity.csv" 2> /dev/null || true
      "${PSQL[@]}" --csv -c "SELECT locktype, relation::regclass::text AS rel, mode, granted, pid FROM pg_locks WHERE pid <> pg_backend_pid() ORDER BY pid, locktype" > "$out_dir/pg_locks.csv" 2> /dev/null || true
      if [[ "$( "${PSQL[@]}" -c "SELECT to_regclass('pgtrickle.pgt_scheduler_jobs') IS NOT NULL" 2> /dev/null || echo f )" == "t" ]]; then
        "${PSQL[@]}" --csv -c "SELECT job_id, dag_version, unit_key, unit_kind, member_pgt_ids, root_pgt_id, status, attempt_no, enqueued_at, started_at, finished_at, tick_watermark_lsn, outcome_code, outcome_detail FROM pgtrickle.pgt_scheduler_jobs ORDER BY job_id" > "$out_dir/scheduler_jobs.csv" 2> /dev/null || true
      fi
      if [[ "$( "${PSQL[@]}" -c "SELECT to_regprocedure('pgtrickle.worker_pool_status()') IS NOT NULL" 2> /dev/null || echo f )" == "t" ]]; then
        "${PSQL[@]}" --csv -c "SELECT * FROM pgtrickle.worker_pool_status()" > "$out_dir/worker_pool_status.csv" 2> /dev/null || true
      fi
      if [[ "$( "${PSQL[@]}" -c "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')" 2> /dev/null || echo f )" == "t" ]]; then
        "${PSQL[@]}" --csv -c "SELECT calls, round(total_exec_time::numeric, 2) AS total_ms, round(mean_exec_time::numeric, 2) AS mean_ms, rows, left(query, 240) AS query_prefix FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 40" > "$out_dir/pg_stat_statements.csv" 2> /dev/null || true
      fi
      if declare -F case_diagnostics > /dev/null 2>&1; then
        case_diagnostics "$out_dir" || true
      fi
    fi
  fi

  local duration_s git_sha cpus mem_bytes disk_kb host_arch
  duration_s=$(( $(date +%s) - CASE_START_EPOCH ))
  git_sha=$(git -C "$REPO_ROOT" rev-parse HEAD 2> /dev/null || echo "unknown")
  cpus=$(host_cpu_count)
  mem_bytes=$(host_mem_bytes)
  disk_kb=$(df -Pk "$REPO_ROOT" 2> /dev/null | awk 'NR==2 {print $4}' || echo "0")
  host_arch=$(uname -m)

  if command -v python3 > /dev/null 2>&1; then
    python3 - "$out_dir/meta.json" "$CASE" "$CASE_ID" "$CASE_LABEL" "$status" "$exit_code" "$msg" \
      "$duration_s" "$git_sha" "$PGT_VERSION" "$PG_SERVER_VERSION" "$IMAGE" "$IMAGE_ID" \
      "$IMAGE_DIGEST" "$IMAGE_ARCH" "$host_arch" "$cpus" "$mem_bytes" "$disk_kb" \
      "$WORKLOAD_PARAMS" "${METRIC_PAIRS[@]+"${METRIC_PAIRS[@]}"}" <<'PY'
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

(
    out_path, case_name, case_id, case_label, status, exit_code, message,
    duration_s, git_sha, pgt_version, pg_version, image, image_id,
    image_digest, image_arch, host_arch, cpus, mem_bytes, disk_kb,
    workload_json, *metric_pairs
) = sys.argv[1:]

metrics = {}
for pair in metric_pairs:
    k, _, v = pair.partition("=")
    if v.isdigit():
        metrics[k] = int(v)
    else:
        try:
            metrics[k] = float(v)
        except ValueError:
            metrics[k] = v

try:
    workload = json.loads(workload_json)
except json.JSONDecodeError:
    workload = {"raw": workload_json}

def to_int(val):
    try:
        return int(val)
    except ValueError:
        return 0

payload = {
    "case": case_name,
    "case_id": case_id,
    "case_label": case_label,
    "status": status,
    "exit_code": int(exit_code),
    "message": message,
    "duration_seconds": int(duration_s),
    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    "git_commit": git_sha,
    "pg_trickle_version": pgt_version,
    "postgresql_version": pg_version,
    "image": {
        "ref": image,
        "id": image_id,
        "digest": image_digest,
        "arch": image_arch,
    },
    "host": {
        "arch": host_arch,
        "cpus": to_int(cpus),
        "memory_bytes": to_int(mem_bytes),
        "disk_available_kb": to_int(disk_kb),
    },
    "workload": workload,
    "metrics": metrics,
}
Path(out_path).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
PY
  fi
}

cleanup() {
  stop_bg_pids
  local keep_container=0
  if [[ "${KEEP:-0}" == 1 ]]; then
    keep_container=1
  elif [[ "${KEEP_ON_FAILURE:-0}" == 1 && "$FINAL_EXIT_CODE" != 0 ]]; then
    keep_container=1
  fi
  if [[ "$CONTAINER_STARTED" == 1 ]] && docker inspect "$CONTAINER" > /dev/null 2>&1; then
    if [[ "$keep_container" == 1 ]]; then
      echo "Retained container $CONTAINER for investigation (docker logs $CONTAINER)" >&2
    else
      # -v: the postgres image declares a data VOLUME; remove it with the container.
      docker rm -f -v "$CONTAINER" > /dev/null 2>&1 || true
    fi
  fi
  [[ -z "$EMPTY_INIT" ]] || rm -rf "$EMPTY_INIT"
  [[ -z "$CASE_TMPDIR" ]] || rm -rf "$CASE_TMPDIR"
}
trap cleanup EXIT

on_err() {
  local lineno="$1" src="$2"
  [[ "${BASH_SUBSHELL:-0}" -gt 0 ]] && return 0
  trap - ERR
  FINAL_STATUS="ERROR"
  FINAL_EXIT_CODE=3
  FINAL_MSG="command failed (line $lineno of $src)"
  collect_diagnostics "$FINAL_STATUS" "$FINAL_EXIT_CODE" "$FINAL_MSG" || true
  echo "ERROR $CASE_LABEL (pg_trickle $PGT_VERSION, $IMAGE): $FINAL_MSG" >&3
  exit 3
}
trap 'on_err "$LINENO" "${BASH_SOURCE[0]##*/}"' ERR

on_signal() {
  local sig="$1" code="$2"
  trap - ERR INT TERM
  FINAL_STATUS="ERROR"
  FINAL_EXIT_CODE="$code"
  FINAL_MSG="interrupted by signal $sig"
  collect_diagnostics "$FINAL_STATUS" "$FINAL_EXIT_CODE" "$FINAL_MSG" || true
  echo "ERROR $CASE_LABEL (pg_trickle $PGT_VERSION, $IMAGE): $FINAL_MSG" >&3
  exit "$code"
}
trap 'on_signal INT 130' INT
trap 'on_signal TERM 143' TERM

# start_pg [extra postgres -c settings ...]
start_pg() {
  if ! command -v docker > /dev/null 2>&1; then
    FINAL_MSG="docker CLI not found"
    collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
    echo "ERROR $CASE_LABEL (pg_trickle ?, $IMAGE): $FINAL_MSG" >&3
    exit 3
  fi
  if ! docker info > /dev/null 2>&1; then
    FINAL_MSG="docker daemon is not reachable"
    collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
    echo "ERROR $CASE_LABEL (pg_trickle ?, $IMAGE): $FINAL_MSG" >&3
    exit 3
  fi
  if ! docker image inspect "$IMAGE" > /dev/null 2>&1; then
    FINAL_MSG="Docker image not found locally: $IMAGE"
    collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
    echo "ERROR $CASE_LABEL (pg_trickle ?, $IMAGE): $FINAL_MSG" >&3
    exit 3
  fi

  IMAGE_ID=$(docker image inspect --format '{{.Id}}' "$IMAGE" 2> /dev/null || echo "?")
  IMAGE_DIGEST=$(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$IMAGE" 2> /dev/null || echo "?")
  IMAGE_ARCH=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$IMAGE" 2> /dev/null || echo "?")

  # An empty init directory skips any init scripts an image may ship.
  EMPTY_INIT=$(mktemp -d); chmod 755 "$EMPTY_INIT"
  CASE_TMPDIR=$(mktemp -d)
  docker rm -f -v "$CONTAINER" > /dev/null 2>&1 || true

  local -a extra_docker=()
  if [[ -n "${DOCKER_RUN_EXTRA:-}" ]]; then
    read -r -a extra_docker <<< "${DOCKER_RUN_EXTRA}"
  fi

  docker run -d --name "$CONTAINER" -e POSTGRES_PASSWORD=repro \
    -v "$EMPTY_INIT":/docker-entrypoint-initdb.d:ro \
    "${extra_docker[@]+"${extra_docker[@]}"}" \
    "$IMAGE" \
    postgres -c shared_preload_libraries=pg_trickle -c wal_level=logical \
    -c max_worker_processes=32 "$@" > /dev/null
  CONTAINER_STARTED=1

  local pg_timeout="${PG_START_TIMEOUT_SECS:-180}"
  local ready=0
  local deadline=$(( $(date +%s) + pg_timeout ))
  # TCP only answers once the final server runs (the init server listens on the socket only).
  while (( $(date +%s) < deadline )); do
    if docker exec "$CONTAINER" pg_isready -q -h 127.0.0.1 -U postgres 2> /dev/null; then
      ready=1
      break
    fi
    if [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER" 2> /dev/null || echo false)" != true ]]; then
      docker logs --tail 20 "$CONTAINER" >&2 || true
      FINAL_MSG="container exited during startup"
      collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
      echo "ERROR $CASE_LABEL (pg_trickle ?, $IMAGE): $FINAL_MSG" >&3
      exit 3
    fi
    sleep 1
  done
  if [[ "$ready" != 1 ]]; then
    docker logs --tail 20 "$CONTAINER" >&2 || true
    FINAL_MSG="PostgreSQL did not become ready within ${pg_timeout}s"
    collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
    echo "ERROR $CASE_LABEL (pg_trickle ?, $IMAGE): $FINAL_MSG" >&3
    exit 3
  fi

  # Verify SQL readiness with bounded retry for brief initdb restart windows.
  local sql_ready=0
  local sql_deadline=$(( $(date +%s) + 30 ))
  while (( $(date +%s) < sql_deadline )); do
    if docker exec -i "$CONTAINER" psql -U postgres -XAtq -c "SELECT 1" > /dev/null 2>&1; then
      sql_ready=1
      break
    fi
    sleep 1
  done
  if [[ "$sql_ready" != 1 ]]; then
    docker logs --tail 20 "$CONTAINER" >&2 || true
    FINAL_MSG="PostgreSQL SQL endpoint did not answer within 30s"
    collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
    echo "ERROR $CASE_LABEL (pg_trickle ?, $IMAGE): $FINAL_MSG" >&3
    exit 3
  fi

  # Verify extension discovery when /docker-entrypoint-initdb.d was bypassed.
  q "CREATE EXTENSION IF NOT EXISTS pg_trickle"
  PGT_VERSION=$(q "SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")
  PG_SERVER_VERSION=$(q "SHOW server_version")
  if [[ -z "$PGT_VERSION" ]]; then
    FINAL_MSG="pg_trickle extension not found in pg_extension after CREATE EXTENSION"
    collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
    echo "ERROR $CASE_LABEL (pg_trickle ?, $IMAGE): $FINAL_MSG" >&3
    exit 3
  fi

  if [[ "${SKIP_SCHEDULER_WAIT:-0}" != 1 ]]; then
    local sched_timeout="${SCHEDULER_START_TIMEOUT_SECS:-90}"
    if ! wait_for_sql \
      "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler' AND datname = current_database())" \
      "$sched_timeout" 1 "pg_trickle scheduler startup"; then
      docker logs --tail 30 "$CONTAINER" >&2 || true
      FINAL_MSG="pg_trickle scheduler did not start within ${sched_timeout}s after bypassing init scripts"
      collect_diagnostics "ERROR" 3 "$FINAL_MSG" || true
      echo "ERROR $CASE_LABEL (pg_trickle $PGT_VERSION, $IMAGE): $FINAL_MSG" >&3
      exit 3
    fi
  fi

  if [[ -n "${PGT_RELEASE_ATTESTATION_PATH:-}" && -n "${PGT_EXTENSION_DIR:-}" ]]; then
    python3 "${REPO_ROOT}/scripts/release_install_attestation.py" \
      --container "$CONTAINER" \
      --candidate-root "${PGT_EXTENSION_DIR}" \
      --output "${PGT_RELEASE_ATTESTATION_PATH}"
  fi
}

# NOTICEs are muted with client_min_messages; INFO always reaches the client, so filter it.
PSQL=(docker exec -i -e PGOPTIONS=-cclient_min_messages=warning "$CONTAINER" psql -U postgres -XAtq -v ON_ERROR_STOP=1)
no_info() { grep -v '^INFO: ' >&2 || true; }

# q SQL: run one statement, unaligned output without headers
q() { "${PSQL[@]}" -c "$1" 2> >(no_info); }

# qf [psql -v args ...] < script.sql
# shellcheck disable=SC2120  # the arguments are optional
qf() { "${PSQL[@]}" "$@" > /dev/null 2> >(no_info); }

# wait_for_sql SQL TIMEOUT_SECS [POLL_SECS] [DESC]
# Returns 0 when SQL evaluates to t/true/1; returns 1 on timeout; fails via ERR on SQL error.
wait_for_sql() {
  local sql="$1" timeout_s="$2" poll_s="${3:-1}"
  local deadline=$(( $(date +%s) + timeout_s ))
  local val
  while true; do
    val=$(q "$sql")
    if [[ "$val" == "t" || "$val" == "1" ]]; then
      return 0
    fi
    if (( $(date +%s) >= deadline )); then
      return 1
    fi
    sleep "$poll_s"
  done
}

# bidir_except_all QUERY_A QUERY_B: returns total symmetric multiset row difference count.
bidir_except_all() {
  local qa="$1" qb="$2"
  q "SELECT (SELECT count(*) FROM (($qa) EXCEPT ALL ($qb)) x) + (SELECT count(*) FROM (($qb) EXCEPT ALL ($qa)) y)"
}

# sleep_interruptible SECONDS: allows INT/TERM traps to fire immediately during long sleeps.
sleep_interruptible() {
  sleep "$1" > /dev/null 2>&1 3>&- &
  SLEEP_PID=$!
  wait "$SLEEP_PID"
  SLEEP_PID=""
}

# result PASS|FAIL|INCONCLUSIVE "details"
result() {
  trap - ERR INT TERM
  FINAL_STATUS="$1"
  FINAL_MSG="$2"
  case "$FINAL_STATUS" in
    PASS) FINAL_EXIT_CODE=0 ;;
    FAIL) FINAL_EXIT_CODE=1 ;;
    INCONCLUSIVE) FINAL_EXIT_CODE=2 ;;
    *) FINAL_STATUS="ERROR"; FINAL_EXIT_CODE=3 ;;
  esac
  collect_diagnostics "$FINAL_STATUS" "$FINAL_EXIT_CODE" "$FINAL_MSG" || true
  echo "$FINAL_STATUS $CASE_LABEL (pg_trickle $PGT_VERSION, $IMAGE): $FINAL_MSG" >&3
  exit "$FINAL_EXIT_CODE"
}
