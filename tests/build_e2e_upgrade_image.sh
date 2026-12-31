#!/usr/bin/env bash
# =============================================================================
# Build the Docker image for pg_trickle upgrade E2E tests.
#
# This builds a lightweight image that layers old-version SQL files on top
# of the standard E2E image. The resulting image supports:
#   CREATE EXTENSION pg_trickle VERSION '<from>';
#   ALTER EXTENSION pg_trickle UPDATE TO '<to>';
#
# Multi-hop upgrade chains are supported automatically. For example, when
# upgrading 0.1.3 → 0.7.0, this script validates that the full chain exists,
# then the Dockerfile copies all upgrade scripts so PostgreSQL can chain them
# automatically via BFS path-finding.
#
# Prerequisites: the base E2E image must be built first.
#   ./tests/build_e2e_image.sh
#
# Usage:
#   ./tests/build_e2e_upgrade_image.sh                  # defaults: 0.106.1 → Cargo version
#   ./tests/build_e2e_upgrade_image.sh 0.110.0 0.111.0     # explicit versions
#   ./tests/build_e2e_upgrade_image.sh 0.110.0 0.111.0 --no-cache
# =============================================================================
set -euo pipefail

FROM_VERSION="${1:-0.106.1}"

# ── Native-platform note ──────────────────────────────────────────────────────
# Do NOT pass --platform to docker build.  On Docker Desktop 4.60+ with the
# containerd image store, --platform causes images to land in the containerd
# namespace rather than the Docker daemon's classic store.  The classic store
# is required by docker run and by testcontainers (via bollard).  Building
# without --platform defaults to the native OS/arch of the host, which is
# correct for local developer and CI builds alike.

IMAGE="${PGS_UPGRADE_IMAGE:-pg_trickle_upgrade_e2e:latest}"
BASE_IMAGE="${PGS_E2E_BASE_IMAGE:-pg_trickle_e2e:latest}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

TO_VERSION="${2:-$(sed -n 's/^version = "\([^"]*\)"/\1/p' "$PROJECT_ROOT/Cargo.toml" | head -1)}"
shift 2 2>/dev/null || true
EXTRA_ARGS="${*:-}"

# Verify prerequisites
if ! base_platform=$(docker image inspect "${BASE_IMAGE}" --format '{{.Os}}/{{.Architecture}}'); then
    echo "ERROR: Base image '${BASE_IMAGE}' not found."
    echo "       Run './tests/build_e2e_image.sh' first."
    exit 1
fi

ARCHIVE_SQL="${PROJECT_ROOT}/sql/archive/pg_trickle--${FROM_VERSION}.sql"

if [[ ! -f "$ARCHIVE_SQL" ]]; then
    echo "ERROR: Archive SQL not found: ${ARCHIVE_SQL}"
    exit 1
fi

# Validate the upgrade chain exists (supports multi-hop, e.g. 0.1.3→0.7.0).
# Walks the chain by following available pg_trickle--<V>--<NEXT>.sql files.
echo "Validating upgrade chain: ${FROM_VERSION} → ${TO_VERSION}"
current="$FROM_VERSION"
chain_steps=()
while [[ "$current" != "$TO_VERSION" ]]; do
    # Find the next step in the chain from the current version
    next_script=$(ls "${PROJECT_ROOT}/sql/pg_trickle--${current}--"*.sql 2>/dev/null | sort | head -1)
    if [[ -z "$next_script" ]]; then
        echo "ERROR: No upgrade script found for: pg_trickle--${current}--*.sql"
        echo "       Cannot reach ${TO_VERSION} from ${FROM_VERSION}."
        exit 1
    fi
    next_ver=$(basename "$next_script" .sql | sed "s/pg_trickle--${current}--//")
    chain_steps+=("${current} → ${next_ver}")
    echo "  Found: $(basename "$next_script")"
    current="$next_ver"
done
if [[ ${#chain_steps[@]} -gt 0 ]]; then
    echo "  Chain validated: ${#chain_steps[@]} step(s)"
fi

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Building upgrade E2E image: ${IMAGE}"
echo "  Upgrade path: ${FROM_VERSION} → ${TO_VERSION}"
echo "  Base image:   ${BASE_IMAGE}"
echo "  Dockerfile:   ${SCRIPT_DIR}/Dockerfile.e2e-upgrade"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

docker build \
    -t "${IMAGE}" \
    --build-arg "BASE_IMAGE=${BASE_IMAGE}" \
    --build-arg "FROM_VERSION=${FROM_VERSION}" \
    --build-arg "TO_VERSION=${TO_VERSION}" \
    -f "${SCRIPT_DIR}/Dockerfile.e2e-upgrade" \
    ${EXTRA_ARGS} \
    "${PROJECT_ROOT}" || {
    status=$?
    if [[ -n "${DOCKER_DEFAULT_PLATFORM:-}" && "$DOCKER_DEFAULT_PLATFORM" != "$base_platform" ]]; then
        echo "Base image ${BASE_IMAGE} is ${base_platform}, but DOCKER_DEFAULT_PLATFORM=${DOCKER_DEFAULT_PLATFORM}." >&2
        echo "To test the existing base, export DOCKER_DEFAULT_PLATFORM=${base_platform} for both build and test." >&2
    fi
    exit "$status"
}

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  ✓ Image built: ${IMAGE}"
echo "  Upgrade path: ${FROM_VERSION} → ${TO_VERSION}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "To test manually:"
echo "  docker run --rm -d --name pgs-upgrade -e POSTGRES_PASSWORD=postgres -p 15432:5432 ${IMAGE}"
echo "  sleep 3"
echo "  psql -h localhost -p 15432 -U postgres -c \"CREATE EXTENSION pg_trickle VERSION '${FROM_VERSION}';\""
echo "  psql -h localhost -p 15432 -U postgres -c \"ALTER EXTENSION pg_trickle UPDATE TO '${TO_VERSION}';\""
echo "  docker stop pgs-upgrade"
