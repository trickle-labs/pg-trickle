#!/usr/bin/env bash
# scripts/run_light_e2e_tests.sh — Run curated light-E2E tests

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILDER_IMAGE="${BUILDER_IMAGE:-pg_trickle_builder:pg18}"
DOCKER_PLATFORM="${DOCKER_PLATFORM:-linux/$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')}"
LIGHT_E2E_PACKAGE_DIR="${PGT_EXTENSION_OUT_DIR:-${PROJECT_DIR}/target/light-e2e/pg_trickle-pg18}"
PACKAGE_FEATURES="${PGT_PACKAGE_FEATURES:-pg18}"
LIGHT_E2E_LABEL_TEST="com.pgtrickle.test=true"
LIGHT_E2E_LABEL_SUITE="com.pgtrickle.suite=light-e2e"

stage_package_sql() {
    # Instrumented test packages have extra SQL hooks outside the shipping policy.
    case ",${PACKAGE_FEATURES}," in
        *,phase0-test-hooks,*|*,e2e-unsafe-test-hooks,*) return ;;
    esac
    python3 "${PROJECT_DIR}/scripts/stage_package_sql.py" "$1"
}

is_valid_light_e2e_package_dir() {
    local dir="$1"

    [[ -n "$dir" ]] || return 1
    [[ -f "$dir/usr/share/postgresql/18/extension/pg_trickle.control" ]] || return 1
    [[ -f "$dir/usr/lib/postgresql/18/lib/pg_trickle.so" ]] || return 1
}

make_light_e2e_run_id() {
    printf 'light-e2e-%s-%s' "$$" "$(date +%s)"
}

cleanup_light_e2e_containers() {
    local status=$?
    local ids

    trap - EXIT INT TERM
    set +e

    if [[ -z "${PGT_LIGHT_E2E_RUN_ID:-}" ]]; then
        exit "$status"
    fi

    ids="$(docker ps -aq \
        --filter "label=${LIGHT_E2E_LABEL_TEST}" \
        --filter "label=${LIGHT_E2E_LABEL_SUITE}" \
        --filter "label=com.pgtrickle.run-id=${PGT_LIGHT_E2E_RUN_ID}")"

    if [[ -n "$ids" ]]; then
        echo "Cleaning up light-E2E containers for run ${PGT_LIGHT_E2E_RUN_ID}"
        docker rm -fv $ids >/dev/null 2>&1 || true
    fi

    exit "$status"
}

# Curated allowlist for tests that run against the light harness.
# ⚠ ORDER MATTERS — round-robin sharding (index % shard_count) assigns tests
# to CI shards.  This list is sorted by greedy bin-packing so that the three
# shards have roughly equal test counts (~230 each).  When adding new test
# files, append them at the END and re-balance with:
#   grep -c '#\[tokio::test\]' tests/e2e_*.rs | sort -t: -k2 -rn
LIGHT_E2E_TESTS=(
    e2e_cte_tests
    e2e_topk_tests
    e2e_expression_tests
    e2e_watermark_gating_tests
    e2e_create_tests
    e2e_error_tests
    e2e_window_tests
    e2e_refresh_tests
    e2e_ivm_tests
    e2e_aggregate_coverage_tests
    e2e_property_tests
    e2e_phase4_ergonomics_tests
    e2e_view_tests
    e2e_lateral_tests
    e2e_diamond_tests
    e2e_alter_tests
    e2e_create_or_replace_tests
    e2e_cdc_tests
    e2e_coverage_parser_tests
    e2e_pipeline_dag_tests
    e2e_lateral_subquery_tests
    e2e_all_subquery_tests
    e2e_smoke_tests
    e2e_coverage_error_tests
    e2e_getting_started_tests
    e2e_drop_tests
    e2e_lifecycle_tests
    e2e_dag_topology_tests
    e2e_stmt_cdc_tests
    e2e_dag_error_tests
    e2e_multi_window_tests
    e2e_having_transition_tests
    e2e_dag_operations_tests
    e2e_monitoring_tests
    e2e_set_operation_tests
    e2e_keyless_duplicate_tests
    e2e_full_join_tests
    e2e_multi_cycle_dag_tests
    e2e_concurrent_tests
    e2e_mixed_mode_dag_tests
    e2e_guard_trigger_tests
    e2e_rows_from_tests
    e2e_sublink_or_tests
    e2e_snapshot_consistency_tests
    e2e_dag_immediate_tests
    e2e_dag_concurrent_tests
    e2e_scalar_subquery_tests
    e2e_partition_tests
    e2e_mixed_pg_objects_tests
    e2e_tier_scheduling_tests
    e2e_unlogged_buffer_tests
    # ── TEST-5 v0.18.0 additions (light-eligible, 0 scheduler dependencies) ──
    e2e_null_group_by_tests
    e2e_cdc_edge_case_tests
    e2e_join_tests
    e2e_alter_query_tests
    e2e_append_only_tests
    e2e_diff_full_equivalence_tests
    e2e_multi_column_in_tests
    e2e_ddl_event_tests
    e2e_diagnostics_tests
    e2e_schema_evolution_tests
    e2e_differential_gaps_tests
    e2e_multi_cycle_tests
    e2e_guc_variation_tests
    e2e_immediate_concurrency_tests
    e2e_merge_template_tests
    e2e_rls_tests
    e2e_ownership_tests
    e2e_ec01_property_tests
    e2e_sensitivity_baseline_tests
    e2e_sqlancer_tests
    e2e_dvm_corpus_tests
    e2e_v0878_security_tests
    e2e_v08710_security_tests
    e2e_v08711_snapshot_security_tests
    e2e_v08712_publication_security_tests
    e2e_v096_tests
    e2e_row_id_v2_tests
    e2e_window_state_catalog_tests
    e2e_window_incremental_tests
    e2e_v098_stability_tests
    e2e_v100_graph_tests
    e2e_v104_conformance_tests
    e2e_dvm_composition_tests
    e2e_failure_recovery_tests
    e2e_pg_dump_tests
    e2e_v107_operator_route_tests
    e2e_dvm_negative_control_tests
    e2e_v078_tests
    e2e_lsn_contract_tests
    e2e_snapshot_refresh_consistency_tests
    e2e_partitioned_downstream_tests
    # CDC NOTIFY contention regressions run here; polling test needs full E2E.
    e2e_wake_tests
    e2e_hypertable_tests
)

usage() {
    cat <<'EOF'
Usage: scripts/run_light_e2e_tests.sh [options]

Options:
  --package                 Run cargo pgrx package before tests
  --package-in-builder      Package inside ${BUILDER_IMAGE} even on Linux
  --package-only            Run cargo pgrx package and exit
  --test <name>             Run only the named light-E2E test target
  --filter <name>           Run only one Rust test function in the selected target
  --ignored                 Run only ignored tests
  --no-capture              Show output and run selected tests serially
  --list                    Print selected test targets and exit
  --shard-index <n>         1-based shard index
  --shard-count <n>         Total shard count
EOF
}

resolve_pg_config() {
    if [[ -n "${PG_CONFIG:-}" ]]; then
        echo "$PG_CONFIG"
        return
    fi

    if command -v pg_config >/dev/null 2>&1; then
        command -v pg_config
        return
    fi

    if command -v cargo >/dev/null 2>&1; then
        local pgrx_pg_config
        pgrx_pg_config="$(cargo pgrx info pg-config pg18 2>/dev/null || true)"
        if [[ -n "$pgrx_pg_config" ]]; then
            echo "$pgrx_pg_config"
            return
        fi
    fi

    if [[ -f "${HOME}/.pgrx/config.toml" ]]; then
        local config_pg_path
        config_pg_path="$(awk -F'"' '/^pg18/ {print $2; exit}' "${HOME}/.pgrx/config.toml")"
        if [[ -n "$config_pg_path" ]]; then
            echo "$config_pg_path"
            return
        fi
    fi

    echo "ERROR: Could not determine pg_config path for cargo pgrx package" >&2
    exit 1
}

ensure_builder_image() {
    local builder_platform
    builder_platform="$(docker image inspect "${BUILDER_IMAGE}" --format='{{.Os}}/{{.Architecture}}' 2>/dev/null || echo "")"

    if [[ "$builder_platform" == "$DOCKER_PLATFORM" ]]; then
        echo "  Builder image present (${builder_platform}): ${BUILDER_IMAGE}"
        return
    fi

    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    if [[ -z "$builder_platform" ]]; then
        echo "  Builder image not found: ${BUILDER_IMAGE}"
    else
        echo "  Builder image platform mismatch: got ${builder_platform}, need ${DOCKER_PLATFORM}"
    fi
    echo "  Building it now for Light E2E packaging …"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    docker build \
        --platform "${DOCKER_PLATFORM}" \
        -t "${BUILDER_IMAGE}" \
        -f "${PROJECT_DIR}/tests/Dockerfile.builder" \
        "${PROJECT_DIR}"
}

package_extension_in_builder() {
    local package_parent host_uid host_gid pg_version_text builder_target_dir
    package_parent="$(dirname "${LIGHT_E2E_PACKAGE_DIR}")"
    host_uid="$(id -u)"
    host_gid="$(id -g)"
    builder_target_dir="${PGT_BUILDER_TARGET_DIR:-/tmp/pgt-light-target}"

    ensure_builder_image

    mkdir -p "$package_parent"
    rm -rf "$LIGHT_E2E_PACKAGE_DIR"

    echo "Packaging Linux extension artifacts in builder image: ${BUILDER_IMAGE}"
    docker run --rm \
        --platform "${DOCKER_PLATFORM}" \
        -e HOST_UID="${host_uid}" \
        -e HOST_GID="${host_gid}" \
        -e BUILDER_TARGET_DIR="${builder_target_dir}" \
        -e PGT_PACKAGE_FEATURES="${PACKAGE_FEATURES}" \
        -e CARGO_NET_GIT_FETCH_WITH_CLI="${CARGO_NET_GIT_FETCH_WITH_CLI:-true}" \
        -e CARGO_NET_RETRY="${CARGO_NET_RETRY:-5}" \
        -v "${PROJECT_DIR}:/build" \
        -w /build \
        "${BUILDER_IMAGE}" \
        bash -lc 'set -euo pipefail
            export CARGO_TARGET_DIR="${BUILDER_TARGET_DIR}"
            rm -rf "${CARGO_TARGET_DIR}/release/pg_trickle-pg18"
            package_ok=false
            for attempt in 1 2 3; do
                if cargo pgrx package --features "${PGT_PACKAGE_FEATURES:-pg18}" --pg-config /usr/bin/pg_config >/tmp/pgt-light-e2e-package.log 2> >(tee /tmp/pgt-light-e2e-package.err >&2); then
                    package_ok=true
                    break
                fi
                if (( attempt < 3 )) && grep -qE "couldn'\''t get cargo metadata|network failure|failed to clone|failed to load source" /tmp/pgt-light-e2e-package.err; then
                    echo "Retrying cargo pgrx package after transient fetch failure (attempt ${attempt}/3)..." >&2
                    rm -rf /root/.cargo/git/db
                    sleep $((attempt * 2))
                    continue
                fi
                exit 1
            done
            [[ "$package_ok" == true ]]
            if [[ -f /build/tests/generated/schema.rs ]]; then
                chown "${HOST_UID}:${HOST_GID}" /build/tests/generated/schema.rs
            fi
            pg_version_line="$(/usr/bin/pg_config --version)"
            printf "%s\n" "$pg_version_line" > "${CARGO_TARGET_DIR}/release/pg_trickle-pg18/.pg_config_version"
            rm -rf /build/target/light-e2e/pg_trickle-pg18
            mkdir -p /build/target/light-e2e
            cp -a "${CARGO_TARGET_DIR}/release/pg_trickle-pg18" /build/target/light-e2e/pg_trickle-pg18
            chown -R "${HOST_UID}:${HOST_GID}" /build/target/light-e2e/pg_trickle-pg18'

    if [[ "${PROJECT_DIR}/target/light-e2e/pg_trickle-pg18" != "${LIGHT_E2E_PACKAGE_DIR}" ]]; then
        cp -a "${PROJECT_DIR}/target/light-e2e/pg_trickle-pg18" "${LIGHT_E2E_PACKAGE_DIR}"
    fi
    pg_version_text="$(cat "${LIGHT_E2E_PACKAGE_DIR}/.pg_config_version")"
    rm -f "${LIGHT_E2E_PACKAGE_DIR}/.pg_config_version"
    stage_package_sql "${LIGHT_E2E_PACKAGE_DIR}"
    python3 "${PROJECT_DIR}/scripts/candidate_provenance.py" emit \
        --package-dir "${LIGHT_E2E_PACKAGE_DIR}" \
        --repo-root "${PROJECT_DIR}" \
        --features "${PACKAGE_FEATURES}" \
        --cargo-profile release \
        --instrumentation none \
        --pg-version-text "${pg_version_text}" \
        --build-host "${BUILDER_IMAGE}"

    export PGT_EXTENSION_DIR="$LIGHT_E2E_PACKAGE_DIR"
}

package_extension() {
    if [[ "$(uname -s)" != "Linux" ]] || [[ "${package_in_builder}" == true ]]; then
        package_extension_in_builder
        return
    fi

    local pg_config_path pg_version_text
    pg_config_path="$(resolve_pg_config)"
    pg_version_text="$("$pg_config_path" --version)"

    echo "Packaging extension with pg_config: $pg_config_path"
    rm -rf "${PROJECT_DIR}/target/release/pg_trickle-pg18"
    cargo pgrx package --features "${PACKAGE_FEATURES}" --pg-config "$pg_config_path"
    stage_package_sql "${PROJECT_DIR}/target/release/pg_trickle-pg18"
    python3 "${PROJECT_DIR}/scripts/candidate_provenance.py" emit \
        --package-dir "${PROJECT_DIR}/target/release/pg_trickle-pg18" \
        --repo-root "${PROJECT_DIR}" \
        --features "${PACKAGE_FEATURES}" \
        --cargo-profile release \
        --instrumentation none \
        --pg-version-text "${pg_version_text}" \
        --build-host "$(uname -s)-$(uname -m)"
    export PGT_EXTENSION_DIR="${PROJECT_DIR}/target/release/pg_trickle-pg18"
}

set_existing_extension_dir() {
    if is_valid_light_e2e_package_dir "${PGT_EXTENSION_DIR:-}"; then
        return
    fi

    if is_valid_light_e2e_package_dir "${LIGHT_E2E_PACKAGE_DIR}"; then
        export PGT_EXTENSION_DIR="${LIGHT_E2E_PACKAGE_DIR}"
        return
    fi

    if is_valid_light_e2e_package_dir "${PROJECT_DIR}/target/release/pg_trickle-pg18"; then
        export PGT_EXTENSION_DIR="${PROJECT_DIR}/target/release/pg_trickle-pg18"
    fi
}

validate_positive_integer() {
    local value="$1"
    local name="$2"

    if [[ ! "$value" =~ ^[0-9]+$ ]] || (( value < 1 )); then
        echo "ERROR: $name must be a positive integer" >&2
        exit 1
    fi
}

package_before_run=false
package_in_builder=false
package_only=false
list_only=false
ignored_only=false
no_capture=false
shard_index=1
shard_count=1
requested_tests=()
test_filter=""

while (($# > 0)); do
    case "$1" in
        --package)
            package_before_run=true
            ;;
        --package-in-builder)
            package_in_builder=true
            ;;
        --package-only)
            package_before_run=true
            package_only=true
            ;;
        --test)
            shift
            requested_tests+=("${1:-}")
            ;;
        --filter)
            shift
            test_filter="${1:-}"
            ;;
        --list)
            list_only=true
            ;;
        --ignored)
            ignored_only=true
            ;;
        --no-capture)
            no_capture=true
            ;;
        --shard-index)
            shift
            shard_index="${1:-}"
            ;;
        --shard-count)
            shift
            shard_count="${1:-}"
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "ERROR: Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
    shift
done

validate_positive_integer "$shard_index" "shard index"
validate_positive_integer "$shard_count" "shard count"

if (( shard_index > shard_count )); then
    echo "ERROR: shard index must be less than or equal to shard count" >&2
    exit 1
fi

selected_tests=()
selected_count=0

if (( ${#requested_tests[@]} > 0 )); then
    for test_name in "${requested_tests[@]}"; do
        if [[ -z "$test_name" ]]; then
            echo "ERROR: --test requires a test target name" >&2
            exit 1
        fi
        selected_tests+=("$test_name")
        selected_count=$((selected_count + 1))
    done
else
    # Distribute tests round-robin across shards so adjacent entries do not end
    # up in the same shard when new tests are appended to the allowlist.
    for index in "${!LIGHT_E2E_TESTS[@]}"; do
        if (( index % shard_count == shard_index - 1 )); then
            selected_tests+=("${LIGHT_E2E_TESTS[$index]}")
            selected_count=$((selected_count + 1))
        fi
    done
fi

if (( selected_count == 0 )); then
    echo "ERROR: No tests selected for shard ${shard_index}/${shard_count}" >&2
    exit 1
fi

cd "$PROJECT_DIR"

if [[ "$package_before_run" == true ]]; then
    package_extension
fi

set_existing_extension_dir

if [[ "$package_before_run" != true ]] && ! is_valid_light_e2e_package_dir "${PGT_EXTENSION_DIR:-}"; then
    echo "No valid Linux light-E2E package found; packaging extension artifacts now"
    package_extension
fi

if [[ "$package_only" == true ]]; then
    exit 0
fi

if [[ -f "${PGT_EXTENSION_DIR}/candidate-provenance.json" || "${PGT_REQUIRE_PROVENANCE:-0}" == "1" ]]; then
    verify_cmd=(
        python3 "${PROJECT_DIR}/scripts/candidate_provenance.py" verify
        --package-dir "${PGT_EXTENSION_DIR}"
        --expected-platform "${DOCKER_PLATFORM}"
        --expected-pg-major 18
        --expected-profile release
        --expected-instrumentation none
        --require-feature pg18
        --forbid-feature e2e-unsafe-test-hooks
    )
    if [[ -n "${PGT_RELEASE_CANDIDATE_COMMIT:-}" ]]; then
        verify_cmd+=(--expected-commit "${PGT_RELEASE_CANDIDATE_COMMIT}")
    fi
    if [[ -n "${PGT_EXPECTED_RUN_ID:-}" ]]; then
        verify_cmd+=(--expected-run-id "${PGT_EXPECTED_RUN_ID}")
    fi
    if [[ -n "${PGT_EXPECTED_RUN_ATTEMPT:-}" ]]; then
        verify_cmd+=(--expected-run-attempt "${PGT_EXPECTED_RUN_ATTEMPT}")
    fi
    "${verify_cmd[@]}"
fi

echo "Running light-E2E shard ${shard_index}/${shard_count} with ${selected_count} test targets"
printf '  %s\n' "${selected_tests[@]}"

if [[ "$list_only" == true ]]; then
    exit 0
fi

export PGT_LIGHT_E2E_RUN_ID="${PGT_LIGHT_E2E_RUN_ID:-$(make_light_e2e_run_id)}"
trap cleanup_light_e2e_containers EXIT INT TERM

echo "Light-E2E run id: ${PGT_LIGHT_E2E_RUN_ID}"

# Start ONE shared PostgreSQL container for all 48+ test binaries.
# Each binary connects to this container via PGT_LIGHT_E2E_PORT instead of
# spawning its own testcontainers instance.  This avoids 48 simultaneous
# Docker containers overwhelming the host and causing StartupTimeout failures.
start_shared_light_e2e_container() {
    local run_id="$PGT_LIGHT_E2E_RUN_ID"
    local ext_dir="${PGT_EXTENSION_DIR}"

    echo "Creating shared light-E2E PostgreSQL container..."
    local cid
    cid=$(docker create \
        --platform "${DOCKER_PLATFORM}" \
        -e POSTGRES_PASSWORD=postgres \
        -e POSTGRES_DB=postgres \
        -p 5432 \
        --shm-size=512m \
        --label com.pgtrickle.test=true \
        --label com.pgtrickle.suite=light-e2e \
        --label "com.pgtrickle.run-id=${run_id}" \
        postgres:18.6 \
        -c track_commit_timestamp=on)

    # Install the candidate before the postmaster is started. This makes the
    # first process that loads pg_trickle the process being attested.
    docker cp "$ext_dir/usr/share/postgresql/18/extension/." \
        "$cid:/usr/share/postgresql/18/extension/"
    docker cp "$ext_dir/usr/lib/postgresql/18/lib/." \
        "$cid:/usr/lib/postgresql/18/lib/"
    docker start "$cid" >/dev/null

    # The official image starts a temporary postmaster during initdb. Wait for
    # its init-complete marker before probing SQL so the probe cannot hit the
    # socket gap between the temporary and final postmaster.
    local i=0
    until docker logs "$cid" 2>&1 | grep -F 'PostgreSQL init process complete; ready for start up.' >/dev/null \
        && docker exec "$cid" psql -U postgres -d postgres -Atqc 'SELECT 1' >/dev/null 2>&1; do
        i=$((i + 1))
        if [[ $i -gt 120 ]]; then
            echo "ERROR: shared light-E2E container failed to become ready" >&2
            docker rm -f "$cid" >/dev/null 2>&1 || true
            return 1
        fi
        sleep 1
    done

    local pg_version
    pg_version=$(docker exec "$cid" psql -U postgres -d postgres -Atc 'SHOW server_version')
    echo "PGT_ACTUAL_POSTGRESQL_VERSION=${pg_version}"

    local template_db="pgt_ext_template_shared"
    docker exec "$cid" psql -U postgres -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"${template_db}\"" >/dev/null
    docker exec "$cid" psql -U postgres -d "${template_db}" -v ON_ERROR_STOP=1 -c "CREATE EXTENSION pg_trickle CASCADE" >/dev/null

    if [[ -n "${PGT_RELEASE_ATTESTATION_PATH:-}" ]]; then
        python3 scripts/release_install_attestation.py \
            --container "$cid" \
            --candidate-root "$PGT_EXTENSION_DIR" \
            --output "$PGT_RELEASE_ATTESTATION_PATH"
    fi

    local port
    port=$(docker inspect \
        --format='{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}' \
        "$cid")

    export PGT_LIGHT_E2E_PORT="$port"
    export PGT_LIGHT_E2E_CONTAINER_ID="$cid"
    export PGT_LIGHT_E2E_TEMPLATE_DB="$template_db"
    echo "Shared container ${cid:0:12} ready on port ${port} (template: ${template_db})"
}

start_shared_light_e2e_container

cargo_args=(--features light-e2e)
for test_name in "${selected_tests[@]}"; do
    cargo_args+=(--test "$test_name")
done
if [[ -n "$test_filter" ]]; then
    cargo_args+=("$test_filter")
fi


if [[ "${PGT_RELEASE_MACHINE_FORMAT:-0}" == "1" ]]; then
    if [[ "$ignored_only" == true ]]; then
        cargo_args+=(--run-ignored only)
    fi
    capture_args=()
    if [[ "$no_capture" == true ]]; then
        capture_args+=(--no-capture)
    fi
    NEXTEST_EXPERIMENTAL_LIBTEST_JSON=1 cargo nextest run "${cargo_args[@]}" "${capture_args[@]}" \
        --message-format libtest-json-plus \
        --no-fail-fast \
        --retries "${PGT_RELEASE_NEXTEST_RETRIES:-2}"
elif command -v cargo-nextest >/dev/null 2>&1 && [[ "${PGT_DISABLE_NEXTEST:-0}" != "1" ]]; then
    capture_args=()
    if [[ "$no_capture" == true ]]; then
        capture_args+=(--no-capture)
    fi
    nextest_args=("${cargo_args[@]}" "${capture_args[@]}")
    if [[ -z "${test_filter:-}" && "$ignored_only" != true && "${PGT_LIGHT_INCLUDE_SUBMODULE_TESTS:-0}" != "1" ]]; then
        nextest_args+=(-E 'not test(/^e2e::oracle::/) & not test(/^dvm_fuzz::/)')
    fi
    if [[ "$ignored_only" == true ]]; then
        nextest_args+=(--run-ignored only)
    fi
    if [[ -n "${PGT_TEST_REPORT_DIR:-}" && "${PGT_TEST_REPORT_EXCLUDE:-0}" != "1" ]]; then
        python3 "$SCRIPT_DIR/ci_test_reports.py" exec-nextest \
            --dir "$PGT_TEST_REPORT_DIR" \
            --label "${PGT_TEST_REPORT_LABEL:-light-e2e-shard-${shard_index}-of-${shard_count}}" \
            -- cargo nextest run "${nextest_args[@]}"
    else
        cargo nextest run "${nextest_args[@]}"
    fi
else
    capture_args=()
    if [[ "$no_capture" == true ]]; then
        capture_args+=(--nocapture)
    fi
    if [[ "$ignored_only" == true ]]; then
        cargo_test_cmd=(cargo test "${cargo_args[@]}" -- --ignored --test-threads=1 --nocapture)
    elif [[ "$no_capture" == true ]]; then
        cargo_test_cmd=(cargo test "${cargo_args[@]}" -- --test-threads=1 "${capture_args[@]}")
    else
        cargo_test_cmd=(cargo test "${cargo_args[@]}" -- --test-threads=1)
    fi
    if [[ -n "${PGT_TEST_REPORT_DIR:-}" && "${PGT_TEST_REPORT_EXCLUDE:-0}" != "1" ]]; then
        python3 "$SCRIPT_DIR/ci_test_reports.py" exec-cargo-test \
            --dir "$PGT_TEST_REPORT_DIR" \
            --label "${PGT_TEST_REPORT_LABEL:-light-e2e-shard-${shard_index}-of-${shard_count}}" \
            -- "${cargo_test_cmd[@]}"
    else
        "${cargo_test_cmd[@]}"
    fi
fi
