#!/usr/bin/env bash
# Paired, disposable installed-extension lookup-cost probe for change_buffer_sizes().
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT="${OUTPUT_DIR:-$ROOT/benchmarks/monitor-pending-rows/results/$(date -u +%Y-%m-%dT%H%M%SZ)}"
BASELINE_IMAGE="${BASELINE_IMAGE:-pg_trickle_e2e:prod-reliability-f437d76-pg18.7}"
CANDIDATE_IMAGE="${CANDIDATE_IMAGE:-pg_trickle_e2e:prod-reliability-monitor-20261229a}"
PORT="${PGS_MONITOR_BENCH_PORT:-15445}"
RUN_ID="$$-$(date +%s)"
CONTAINER=""

mkdir -p "$OUT"
trap 'if [[ -n "$CONTAINER" ]]; then docker rm -f "$CONTAINER" >/dev/null 2>&1 || true; fi' EXIT

run_image() {
    local label="$1" image="$2" dir="$OUT/$1"
    mkdir -p "$dir"
    printf '%s\n' "$image" > "$dir/image-reference.txt"
    docker image inspect --format='{{.Id}}' "$image" > "$dir/image-id.txt"
    CONTAINER="pgt-monitor-${RUN_ID}-${label}"
    docker run -d --name "$CONTAINER" -e POSTGRES_PASSWORD=postgres \
        -p "127.0.0.1:${PORT}:5432" "$image" > "$dir/container-id.txt"
    for _ in $(seq 1 120); do
        if docker exec "$CONTAINER" pg_isready -U postgres -d postgres >/dev/null 2>&1; then
            break
        fi
        sleep 1
    done
    docker exec "$CONTAINER" pg_isready -U postgres -d postgres >/dev/null
    PGPASSWORD=postgres psql -h 127.0.0.1 -p "$PORT" -U postgres -d postgres \
        -Atqc 'SHOW server_version' > "$dir/postgres-version.txt"
    PGPASSWORD=postgres psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$PORT" \
        -U postgres -d postgres -f "$ROOT/benchmarks/monitor-pending-rows/setup-small.sql" \
        > "$dir/setup-small.log"

    for trial in 1 2 3; do
        PGPASSWORD=postgres pgbench -n -h 127.0.0.1 -p "$PORT" -U postgres \
            -c 1 -j 1 -t 50 -f "$ROOT/benchmarks/monitor-pending-rows/query.sql" \
            postgres > "$dir/small-warmup-$trial.log"
        PGPASSWORD=postgres pgbench -n -h 127.0.0.1 -p "$PORT" -U postgres \
            -c 1 -j 1 -t 300 --log --log-prefix "$dir/small-$trial-raw" \
            -f "$ROOT/benchmarks/monitor-pending-rows/query.sql" postgres \
            > "$dir/small-$trial.log"
    done

    PGPASSWORD=postgres psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$PORT" \
        -U postgres -d postgres -f "$ROOT/benchmarks/monitor-pending-rows/setup-large.sql" \
        > "$dir/setup-large.log"
    PGPASSWORD=postgres psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$PORT" \
        -U postgres -d postgres -f "$ROOT/benchmarks/monitor-pending-rows/explain-large.sql" \
        > "$dir/explain-large.txt"
    for trial in 1 2 3; do
        PGPASSWORD=postgres pgbench -n -h 127.0.0.1 -p "$PORT" -U postgres \
            -c 1 -j 1 -t 50 -f "$ROOT/benchmarks/monitor-pending-rows/query.sql" \
            postgres > "$dir/large-warmup-$trial.log"
        PGPASSWORD=postgres pgbench -n -h 127.0.0.1 -p "$PORT" -U postgres \
            -c 1 -j 1 -t 300 --log --log-prefix "$dir/large-$trial-raw" \
            -f "$ROOT/benchmarks/monitor-pending-rows/query.sql" postgres \
            > "$dir/large-$trial.log"
    done
    docker rm -f "$CONTAINER" >/dev/null
    CONTAINER=""
}

run_image baseline "$BASELINE_IMAGE"
run_image candidate "$CANDIDATE_IMAGE"
python3 "$ROOT/benchmarks/monitor-pending-rows/summarize.py" "$OUT"
printf 'results: %s\n' "$OUT"
