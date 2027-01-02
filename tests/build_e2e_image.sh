#!/usr/bin/env bash
# =============================================================================
# Build the Docker image for pg_trickle E2E integration tests.
#
# This script builds a multi-stage Docker image that:
#   1. Compiles the extension from source (Rust + cargo-pgrx)
#   2. Installs it into a clean postgres:18.7 image
#
# The resulting image can be used by testcontainers-rs in the E2E tests.
#
# Build speed:
#   On first call, the pre-built builder base image pg_trickle_builder:pg18
#   is built automatically (Rust + cargo-pgrx + pgrx init, ~7 min once).
#   Subsequent calls to this script (without --no-cache) skip the builder
#   image step and take ~2-3 min cold / ~30 s warm.
#
# Usage:
#   ./tests/build_e2e_image.sh              # default build (auto-builds builder)
#   ./tests/build_e2e_image.sh --no-cache   # force full rebuild of both images
#   ./tests/build_e2e_image.sh --from-package target/release/pg_trickle-pg18
#   PGS_E2E_IMAGE=pg_trickle_e2e:task ./tests/build_e2e_image.sh
#   PGS_E2E_FEATURES=e2e-unsafe-test-hooks ./tests/build_e2e_image.sh
# =============================================================================
set -euo pipefail

# Match the runner. Ignore a registry port when checking for an explicit tag.
IMAGE_REF="${PGS_E2E_IMAGE:-pg_trickle_e2e:latest}"
if [[ "${IMAGE_REF##*/}" != *:* ]]; then
    IMAGE_REF+=":latest"
fi

# Allow CI (or a developer) to override the builder image via the environment.
# In CI the "Pull builder image from GHCR" step pulls the pre-built image and
# tags it as pg_trickle_builder:pg18 so this default is found immediately.
# To point directly at GHCR without a retag step:
#   BUILDER_IMAGE=ghcr.io/trickle-labs/pg-trickle/builder:pg18 ./tests/build_e2e_image.sh
BUILDER_IMAGE="${BUILDER_IMAGE:-pg_trickle_builder:pg18}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
DOCKER_PLATFORM="${DOCKER_PLATFORM:-${DOCKER_DEFAULT_PLATFORM:-linux/$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')}}"
POSTGRES_BASE_IMAGE="${PGS_E2E_POSTGRES_BASE_IMAGE:-postgres:18.7-bookworm@sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f}"

FROM_PACKAGE_DIR=""
EXPECTED_COMMIT="${PGT_RELEASE_CANDIDATE_COMMIT:-}"
EXPECTED_RUN_ID="${PGT_EXPECTED_RUN_ID:-}"
EXPECTED_RUN_ATTEMPT="${PGT_EXPECTED_RUN_ATTEMPT:-}"
EXTRA_ARGS=()

while (($# > 0)); do
    case "$1" in
        --from-package)
            shift
            FROM_PACKAGE_DIR="${1:-}"
            if [[ -z "${FROM_PACKAGE_DIR}" ]]; then
                echo "ERROR: --from-package requires a package directory path" >&2
                exit 1
            fi
            ;;
        --expected-commit)
            shift
            EXPECTED_COMMIT="${1:-}"
            if [[ -z "${EXPECTED_COMMIT}" ]]; then
                echo "ERROR: --expected-commit requires a 40-char commit SHA" >&2
                exit 1
            fi
            ;;
        --expected-run-id)
            shift
            EXPECTED_RUN_ID="${1:-}"
            if [[ -z "${EXPECTED_RUN_ID}" ]]; then
                echo "ERROR: --expected-run-id requires a run ID" >&2
                exit 1
            fi
            ;;
        --expected-run-attempt)
            shift
            EXPECTED_RUN_ATTEMPT="${1:-}"
            if [[ -z "${EXPECTED_RUN_ATTEMPT}" ]]; then
                echo "ERROR: --expected-run-attempt requires a run attempt" >&2
                exit 1
            fi
            ;;
        *)
            EXTRA_ARGS+=("$1")
            ;;
    esac
    shift
done

if [[ -n "${FROM_PACKAGE_DIR}" ]]; then
    if [[ -n "${PGS_E2E_FEATURES:-}" ]]; then
        echo "ERROR: refusing --from-package when PGS_E2E_FEATURES=${PGS_E2E_FEATURES} is set; build custom feature images from source" >&2
        exit 1
    fi
    if [[ ! -d "${FROM_PACKAGE_DIR}" ]]; then
        echo "ERROR: candidate package directory not found: ${FROM_PACKAGE_DIR}" >&2
        exit 1
    fi

    if [[ -z "${EXPECTED_COMMIT}" ]] && git -C "${PROJECT_ROOT}" rev-parse HEAD >/dev/null 2>&1; then
        EXPECTED_COMMIT="$(git -C "${PROJECT_ROOT}" rev-parse HEAD)"
    fi

    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Verifying candidate provenance before image assembly"
    echo "  Package dir: ${FROM_PACKAGE_DIR}"
    echo "  Platform:    ${DOCKER_PLATFORM}"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    verify_cmd=(
        python3 "${PROJECT_ROOT}/scripts/candidate_provenance.py" verify
        --package-dir "${FROM_PACKAGE_DIR}"
        --expected-platform "${DOCKER_PLATFORM}"
        --expected-pg-major 18
        --max-glibc 2.36
        --expected-profile release
        --expected-instrumentation none
        --require-feature pg18
        --forbid-feature e2e-unsafe-test-hooks
    )
    if [[ -n "${EXPECTED_COMMIT}" ]]; then
        verify_cmd+=(--expected-commit "${EXPECTED_COMMIT}")
    fi
    if [[ -n "${EXPECTED_RUN_ID}" ]]; then
        verify_cmd+=(--expected-run-id "${EXPECTED_RUN_ID}")
    fi
    if [[ -n "${EXPECTED_RUN_ATTEMPT}" ]]; then
        verify_cmd+=(--expected-run-attempt "${EXPECTED_RUN_ATTEMPT}")
    fi
    "${verify_cmd[@]}"

    BASE_RUNTIME_IMAGE="pg_trickle_e2e:runtime-base"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Assembling E2E image from verified package: ${IMAGE_REF}"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    if [[ -n "${BUILDX_CACHE_SCOPE:-}" ]]; then
        docker buildx build \
            --platform "${DOCKER_PLATFORM}" \
            --target runtime-base \
            --load \
            --cache-from "type=gha,scope=${BUILDX_CACHE_SCOPE}-base" \
            --cache-to "type=gha,scope=${BUILDX_CACHE_SCOPE}-base,mode=max,ignore-error=true" \
            --build-arg "POSTGRES_BASE_IMAGE=${POSTGRES_BASE_IMAGE}" \
            -t "${BASE_RUNTIME_IMAGE}" \
            -f "${SCRIPT_DIR}/Dockerfile.e2e" \
            "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}" \
            "${PROJECT_ROOT}"
    else
        docker build \
            --platform "${DOCKER_PLATFORM}" \
            --target runtime-base \
            --build-arg "POSTGRES_BASE_IMAGE=${POSTGRES_BASE_IMAGE}" \
            -t "${BASE_RUNTIME_IMAGE}" \
            -f "${SCRIPT_DIR}/Dockerfile.e2e" \
            "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}" \
            "${PROJECT_ROOT}"
    fi

    docker build \
        --platform "${DOCKER_PLATFORM}" \
        -t "${IMAGE_REF}" \
        --build-arg "RUNTIME_BASE_IMAGE=${BASE_RUNTIME_IMAGE}" \
        -f "${SCRIPT_DIR}/Dockerfile.e2e-from-package" \
        "${FROM_PACKAGE_DIR}"

    echo "Verifying assembled E2E PostgreSQL runtime..."
    docker run --rm --platform "${DOCKER_PLATFORM}" \
        --entrypoint pg_config "${IMAGE_REF}" --version
else
# ── Ensure the builder base image is available ───────────────────────────────
# Keep the compiler and runtime architectures identical. This also catches a
# stale local builder when DOCKER_DEFAULT_PLATFORM selects another target.
BUILDER_EXISTS=$(docker image inspect "${BUILDER_IMAGE}" \
    --format='{{.Os}}/{{.Architecture}}' 2>/dev/null || echo "")
if [[ "${BUILDER_EXISTS}" != "${DOCKER_PLATFORM}" ]]; then
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    if [[ -z "${BUILDER_EXISTS}" ]]; then
        echo "  Builder image not found: ${BUILDER_IMAGE}"
    else
        echo "  Builder image platform mismatch: got ${BUILDER_EXISTS}, need ${DOCKER_PLATFORM}"
    fi
    echo "  Building it now for ${DOCKER_PLATFORM} …"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    docker build \
        --platform "${DOCKER_PLATFORM}" \
        --load \
        --provenance=false \
        -t "${BUILDER_IMAGE}" \
        -f "${SCRIPT_DIR}/Dockerfile.builder" \
        "${PROJECT_ROOT}"
else
    echo "  Builder image present (${BUILDER_EXISTS}): ${BUILDER_IMAGE}"
fi

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Building E2E test image: ${IMAGE_REF}"
echo "  Project root: ${PROJECT_ROOT}"
echo "  Dockerfile:   ${SCRIPT_DIR}/Dockerfile.e2e"
echo "  Builder image: ${BUILDER_IMAGE}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# The docker-container driver cannot see host-only image tags. Use the GHA
# cache path only when the builder image is registry-addressable; local-image
# fallbacks keep using the Docker daemon's native builder.
if [[ -n "${BUILDX_CACHE_SCOPE:-}" && "${BUILDER_IMAGE}" == */* ]]; then
    docker buildx build \
        --platform "${DOCKER_PLATFORM}" \
        --load \
        --cache-from "type=gha,scope=${BUILDX_CACHE_SCOPE}" \
        --cache-to "type=gha,scope=${BUILDX_CACHE_SCOPE},mode=max,ignore-error=true" \
        -t "${IMAGE_REF}" \
        -f "${SCRIPT_DIR}/Dockerfile.e2e" \
        --build-arg "BUILDER_IMAGE=${BUILDER_IMAGE}" \
        --build-arg "POSTGRES_BASE_IMAGE=${POSTGRES_BASE_IMAGE}" \
        --build-arg "E2E_FEATURES=${PGS_E2E_FEATURES:-}" \
        "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}" \
        "${PROJECT_ROOT}"
else
    docker build \
        --platform "${DOCKER_PLATFORM}" \
        -t "${IMAGE_REF}" \
        -f "${SCRIPT_DIR}/Dockerfile.e2e" \
        --build-arg "BUILDER_IMAGE=${BUILDER_IMAGE}" \
        --build-arg "POSTGRES_BASE_IMAGE=${POSTGRES_BASE_IMAGE}" \
        --build-arg "E2E_FEATURES=${PGS_E2E_FEATURES:-}" \
        "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}" \
        "${PROJECT_ROOT}"
fi
fi

# initdb loads shared_preload_libraries, catching corrupt or wrong-architecture libraries.
echo "Checking PostgreSQL startup with the packaged extension..."
docker run --rm --network none --platform "${DOCKER_PLATFORM}" \
    --entrypoint initdb "${IMAGE_REF}" \
    -D /tmp/pgtrickle-preload-check --no-sync --auth-local=trust --auth-host=reject >/dev/null

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  ✓ Image built: ${IMAGE_REF}"
IMAGE_SIZE=$(docker image inspect "${IMAGE_REF}" \
    --format='{{.Size}}' 2>/dev/null || echo "0")
if command -v numfmt &>/dev/null; then
    echo "  Image size: $(echo "${IMAGE_SIZE}" | numfmt --to=iec)"
elif command -v awk &>/dev/null; then
    echo "  Image size: $(echo "${IMAGE_SIZE}" | awk '{printf "%.0f MB", $1/1024/1024}')"
else
    echo "  Image size: ${IMAGE_SIZE} bytes"
fi
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "To test manually:"
echo "  docker run --rm -d --name pgs-e2e -e POSTGRES_PASSWORD=postgres -p 15432:5432 ${IMAGE_REF}"
echo "  sleep 3"
echo "  psql -h localhost -p 15432 -U postgres -c \"CREATE EXTENSION pg_trickle;\""
echo "  docker stop pgs-e2e"
