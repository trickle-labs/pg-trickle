#!/usr/bin/env bash
# scripts/run_e2e_tests.sh — Run full E2E tests with deterministic container cleanup

set -euo pipefail

FULL_E2E_LABEL_TEST="com.pgtrickle.test=true"
FULL_E2E_LABEL_SUITE="com.pgtrickle.suite=full-e2e"

usage() {
    cat <<'EOF'
Usage: scripts/run_e2e_tests.sh [--shared-container] <cargo test-selection args...>

Options:
  --shared-container   Start one shared pg_trickle_e2e container with a
                       pre-seeded template DB for SharedDatabase E2E targets.

Examples:
  scripts/run_e2e_tests.sh --test 'e2e_*'
  scripts/run_e2e_tests.sh --shared-container --profile ci --test e2e_pgvector_tests
  scripts/run_e2e_tests.sh --test e2e_tpch_tests --run-ignored all --no-capture
EOF
}

make_full_e2e_run_id() {
    printf 'full-e2e-%s-%s' "$$" "$(date +%s)"
}

cleanup_full_e2e_containers() {
    local status=$?
    local ids

    trap - EXIT INT TERM
    set +e

    if [[ -z "${PGT_E2E_RUN_ID:-}" ]]; then
        exit "$status"
    fi

    ids="$(docker ps -aq \
        --filter "label=${FULL_E2E_LABEL_TEST}" \
        --filter "label=${FULL_E2E_LABEL_SUITE}" \
        --filter "label=com.pgtrickle.run-id=${PGT_E2E_RUN_ID}")"

    if [[ -n "$ids" ]]; then
        echo "Cleaning up full E2E containers for run ${PGT_E2E_RUN_ID}"
        docker rm -fv $ids >/dev/null 2>&1 || true
    fi

    exit "$status"
}

use_shared_container=false
cargo_passthrough_args=()
while (($# > 0)); do
    case "$1" in
        --shared-container)
            use_shared_container=true
            shift
            ;;
        *)
            cargo_passthrough_args+=("$1")
            shift
            ;;
    esac
done

if ((${#cargo_passthrough_args[@]} == 0)); then
    usage >&2
    exit 1
fi
set -- "${cargo_passthrough_args[@]}"

export PGT_E2E_RUN_ID="${PGT_E2E_RUN_ID:-$(make_full_e2e_run_id)}"
trap cleanup_full_e2e_containers EXIT INT TERM

echo "Full E2E run id: ${PGT_E2E_RUN_ID}"

start_shared_full_e2e_container() {
    local run_id="$PGT_E2E_RUN_ID"
    local image="${PGS_E2E_IMAGE:-pg_trickle_e2e:latest}"
    local docker_args=(
        create
        -e POSTGRES_PASSWORD=postgres
        -e POSTGRES_DB=postgres
        -p 5432
        --shm-size=1g
        --label "${FULL_E2E_LABEL_TEST}"
        --label "${FULL_E2E_LABEL_SUITE}"
        --label "com.pgtrickle.run-id=${run_id}"
        --label "com.pgtrickle.repo=pg-stream"
    )
    if [[ -n "${PGS_E2E_PLATFORM:-}" ]]; then
        docker_args+=(--platform "${PGS_E2E_PLATFORM}")
    fi
    if [[ -n "${PGS_E2E_COVERAGE_DIR:-}" ]]; then
        docker_args+=(-v "${PGS_E2E_COVERAGE_DIR}:/coverage")
    fi
    docker_args+=("${image}")
    if [[ "${PGT_OUTPUT_DELTA_QUALIFICATION:-}" == "on" ]]; then
        docker_args+=(postgres -c max_connections=200 -c pg_trickle.enable_output_delta_qualification=on)
    else
        docker_args+=(postgres -c max_connections=200)
    fi

    echo "Creating shared full-E2E PostgreSQL container (${image})..."
    local cid
    cid="$(docker "${docker_args[@]}")"
    docker start "$cid" >/dev/null
    local port
    port="$(docker inspect --format='{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}' "$cid")"

    local i=0
    until docker logs "$cid" 2>&1 | grep -F 'PostgreSQL init process complete; ready for start up.' >/dev/null \
        && docker exec "$cid" psql -U postgres -d postgres -Atqc 'SELECT 1' >/dev/null 2>&1 \
        && pg_isready -q -h 127.0.0.1 -p "$port" -U postgres -d postgres; do
        i=$((i + 1))
        if [[ $i -gt 120 ]]; then
            echo "ERROR: shared full-E2E container failed to become ready" >&2
            docker logs "$cid" 2>&1 | tail -n 30 >&2 || true
            docker rm -f "$cid" >/dev/null 2>&1 || true
            return 1
        fi
        sleep 1
    done

    local pg_version
    pg_version="$(docker exec "$cid" psql -U postgres -d postgres -Atc 'SHOW server_version')"
    echo "PGT_ACTUAL_POSTGRESQL_VERSION=${pg_version}"

    local template_db="pgt_ext_template_shared"
    docker exec "$cid" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
        -c "CREATE DATABASE \"${template_db}\"" >/dev/null
    docker exec "$cid" psql -U postgres -d "${template_db}" -v ON_ERROR_STOP=1 \
        -c "CREATE EXTENSION pg_trickle CASCADE" >/dev/null
    docker exec "$cid" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
        -c "ALTER DATABASE \"${template_db}\" SET pg_trickle.enabled = off" >/dev/null
    docker exec "$cid" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
        -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '${template_db}' AND pid <> pg_backend_pid()" >/dev/null
    docker exec "$cid" psql -U postgres -d "${template_db}" -v ON_ERROR_STOP=1 \
        -c "DELETE FROM pgtrickle.pgt_capture_instance" >/dev/null

    if [[ -n "${PGT_RELEASE_ATTESTATION_PATH:-}" && -n "${PGT_EXTENSION_DIR:-}" ]]; then
        python3 "${SCRIPT_DIR}/release_install_attestation.py" \
            --container "$cid" \
            --candidate-root "${PGT_EXTENSION_DIR}" \
            --output "${PGT_RELEASE_ATTESTATION_PATH}"
    fi

    export PGT_FULL_E2E_PORT="$port"
    export PGT_FULL_E2E_CONTAINER_ID="$cid"
    export PGT_FULL_E2E_TEMPLATE_DB="$template_db"
    echo "Shared full-E2E container ${cid:0:12} ready on port ${port} (template: ${template_db})"
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ "$use_shared_container" == true && -z "${PGT_FULL_E2E_PORT:-}" ]]; then
    start_shared_full_e2e_container
fi

if [[ "${PGT_RELEASE_MACHINE_FORMAT:-0}" == "1" ]]; then
    machine_args=(--message-format libtest-json-plus)
    nextest_args=()
    test_args=()
    has_retries=false
    has_no_fail_fast=false
    after_separator=false
    for arg in "$@"; do
        if [[ "$after_separator" == true ]]; then
            test_args+=("$arg")
            continue
        fi
        case "$arg" in
            --) after_separator=true; test_args+=("$arg"); continue ;;
            --retries|--retries=*) has_retries=true ;;
            --no-fail-fast|--nff) has_no_fail_fast=true ;;
            --fail-fast|--ff|--max-fail|--max-fail=*|--message-format|--message-format=*)
                echo "ERROR: $arg conflicts with machine-format execution" >&2
                exit 2 ;;
        esac
        nextest_args+=("$arg")
    done
    if [[ "$has_no_fail_fast" != true ]]; then
        machine_args+=(--no-fail-fast)
    fi
    if [[ "$has_retries" != true ]]; then
        machine_args+=(--retries "${PGT_RELEASE_NEXTEST_RETRIES:-2}")
    fi
    NEXTEST_EXPERIMENTAL_LIBTEST_JSON=1 cargo nextest run "${nextest_args[@]}" \
        "${machine_args[@]}" ${test_args[@]+"${test_args[@]}"}
elif [[ "${PGT_DISABLE_NEXTEST:-0}" == "1" ]]; then
    cargo_test_args=(--nocapture)
    if [[ -n "${PGT_RELEASE_ATTESTATION_PATH:-}" ]]; then
        cargo_test_args+=(--test-threads=1)
    fi
    if [[ -n "${PGT_TEST_REPORT_DIR:-}" && "${PGT_TEST_REPORT_EXCLUDE:-0}" != "1" ]]; then
        python3 "$SCRIPT_DIR/ci_test_reports.py" exec-cargo-test \
            --dir "$PGT_TEST_REPORT_DIR" \
            --label "${PGT_TEST_REPORT_LABEL:-e2e-full}" \
            --attempt "${PGT_TEST_REPORT_ATTEMPT:-1}" \
            -- cargo test --features pg18 "$@" -- "${cargo_test_args[@]}"
    else
        cargo test --features pg18 "$@" -- "${cargo_test_args[@]}"
    fi
else
    if [[ -n "${PGT_TEST_REPORT_DIR:-}" && "${PGT_TEST_REPORT_EXCLUDE:-0}" != "1" ]]; then
        python3 "$SCRIPT_DIR/ci_test_reports.py" exec-nextest \
            --dir "$PGT_TEST_REPORT_DIR" \
            --label "${PGT_TEST_REPORT_LABEL:-e2e-full}" \
            --attempt "${PGT_TEST_REPORT_ATTEMPT:-1}" \
            -- cargo nextest run "$@"
    else
        cargo nextest run "$@"
    fi
fi
