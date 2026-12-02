#!/usr/bin/env bash
# scripts/run_integration_tests.sh — Run integration tests with one shared
# PostgreSQL 18.6-alpine container and deterministic cleanup.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
RUN_ID="int-$$-$(date +%s)"
LABEL_TEST="com.pgtrickle.test=true"
LABEL_SUITE="com.pgtrickle.suite=integration"

cleanup_integration_containers() {
    local status=$?
    trap - EXIT INT TERM
    set +e
    local ids
    ids="$(docker ps -aq \
        --filter "label=${LABEL_TEST}" \
        --filter "label=${LABEL_SUITE}" \
        --filter "label=com.pgtrickle.run-id=${RUN_ID}")"
    if [[ -n "$ids" ]]; then
        echo "Cleaning up integration containers for run ${RUN_ID}"
        docker rm -fv $ids >/dev/null 2>&1 || true
    fi
    exit "$status"
}

if (($# == 0)); then
    echo "Usage: scripts/run_integration_tests.sh <command...>" >&2
    exit 1
fi

trap cleanup_integration_containers EXIT INT TERM

echo "Starting shared integration PostgreSQL 18.6-alpine container (run=${RUN_ID})..."
cid="$(docker run -d \
    -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_DB=postgres \
    -p 5432 \
    --shm-size=256m \
    --label "${LABEL_TEST}" \
    --label "${LABEL_SUITE}" \
    --label "com.pgtrickle.run-id=${RUN_ID}" \
    postgres:18.6-alpine \
    -c max_connections=200)"

i=0
until docker exec "$cid" psql -U postgres -d postgres -Atqc 'SELECT 1' >/dev/null 2>&1; do
    i=$((i + 1))
    if [[ $i -gt 60 ]]; then
        echo "ERROR: shared integration container failed to become ready" >&2
        docker rm -fv "$cid" >/dev/null 2>&1 || true
        exit 1
    fi
    sleep 0.5
done

port="$(docker inspect --format='{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}' "$cid")"
export PGT_INTEGRATION_PORT="$port"
echo "Shared integration container ${cid:0:12} ready on port ${port}"

cd "$PROJECT_DIR"
"$@"
