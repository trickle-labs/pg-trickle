#!/usr/bin/env bash
# Exercise the published binary and catalog across an actual restart.
set -euo pipefail

history_dir="${1:-$(mktemp -d)}"
mkdir -p "$history_dir"
if [[ $# -eq 0 ]]; then trap 'rm -rf "$history_dir"' EXIT; fi
curl --fail --location --retry 3 \
    "https://github.com/trickle-labs/pg-trickle/releases/download/v0.108.3/pg_trickle-0.108.3-pg18-linux-amd64.tar.gz" \
    --output "$history_dir/history.tar.gz"
echo "e36202e84687953a0ad58e78a27f8a52c13983cc5512abcd1abc6020425e256f  $history_dir/history.tar.gz" | shasum -a 256 -c -
mkdir "$history_dir/package"
tar xzf "$history_dir/history.tar.gz" -C "$history_dir/package" --strip-components=1
if [[ $# -gt 0 ]]; then exit 0; fi
export PGS_UPGRADE_HISTORICAL_DIR="$history_dir/package"
export PGS_UPGRADE_IMAGE="pg_trickle_upgrade_e2e:pgvector-$$"

target=$(sed -n 's/^version = "\([^"]*\)"/\1/p' Cargo.toml | head -1)
test -n "$target"
PGS_E2E_BASE_IMAGE=pg_trickle_e2e_pgvector:0.8.7 \
    tests/build_e2e_upgrade_image.sh 0.108.3 "$target"
export PGS_E2E_IMAGE="$PGS_UPGRADE_IMAGE"
export PGS_UPGRADE_FROM=0.108.3 PGS_UPGRADE_TO="$target"
bash scripts/run_e2e_tests.sh --no-capture --no-fail-fast --retries 0 --run-ignored all --test e2e_upgrade_tests \
    -E 'test(test_upgrade_embedding_helpers_from_01083) | test(test_upgrade_preserves_existing_vector_expression_index) | test(test_upgrade_distance_subscriptions_preserves_legacy_rows) | test(test_upgrade_ann_epoch_handles_old_catalog_and_rollback)'
