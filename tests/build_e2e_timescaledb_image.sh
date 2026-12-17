#!/usr/bin/env bash
# Build a pinned TimescaleDB + pg_trickle E2E image layered on top of
# PGS_E2E_BASE_IMAGE (defaults to pg_trickle_e2e:latest).
set -euo pipefail

version="${1:-2.32.3}"
case "$version" in
    2.32.3) image='timescale/timescaledb-ha:pg18.7-ts2.32.3@sha256:ebb821389902d579c8c9ed87d2b2e1b7c40e252acca45f4a3391a825ff81a0bd' ;;
    2.31.2) image='timescale/timescaledb-ha:pg18.7-ts2.31.2@sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e' ;;
    *) printf 'Unsupported TimescaleDB test version: %s\n' "$version" >&2; exit 2 ;;
esac

root="$(cd "$(dirname "$0")/.." && pwd)"
platform="${DOCKER_PLATFORM:-${DOCKER_DEFAULT_PLATFORM:-linux/$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')}}"
docker build --platform "$platform" \
    --build-arg "TIMESCALEDB_IMAGE=$image" \
    --build-arg "PGS_E2E_BASE_IMAGE=${PGS_E2E_BASE_IMAGE:-pg_trickle_e2e:latest}" \
    -t "pg_trickle_e2e_timescaledb:${version}" \
    -f "$root/tests/Dockerfile.e2e-timescaledb" "$root"
