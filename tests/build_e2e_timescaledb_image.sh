#!/usr/bin/env bash
# Build an approved TimescaleDB + pg_trickle E2E image from the compatibility matrix.
set -euo pipefail

selector="${1:-timescaledb-pg18.7-2.32.3}"
matrix_tool="$(cd "$(dirname "$0")/.." && pwd)/scripts/timescaledb_compatibility.py"
image="$(python3 "$matrix_tool" resolve "$selector" base_image)"
tag="$(python3 "$matrix_tool" resolve "$selector" e2e_image)"
version="$(python3 "$matrix_tool" resolve "$selector" timescaledb_version)"
if [[ -z "$version" ]]; then
    printf 'Configuration does not install TimescaleDB: %s\n' "$selector" >&2
    exit 2
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
platform="${DOCKER_PLATFORM:-${DOCKER_DEFAULT_PLATFORM:-linux/$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')}}"
python3 "$matrix_tool" platform "$selector" "$platform"
docker build --platform "$platform" \
    --build-arg "TIMESCALEDB_IMAGE=$image" \
    --build-arg "PGS_E2E_BASE_IMAGE=${PGS_E2E_BASE_IMAGE:-pg_trickle_e2e:latest}" \
    -t "$tag" \
    -f "$root/tests/Dockerfile.e2e-timescaledb" "$root"
docker tag "$tag" "pg_trickle_e2e_timescaledb:${version}"
