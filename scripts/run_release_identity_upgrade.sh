#!/usr/bin/env bash
set -euo pipefail

history_dir="$(mktemp -d)"
trap 'rm -rf "$history_dir"' EXIT
for entry in \
    "0.108.1 edb0acd670437df40caf228bc04cb458b50b673e767330473fa0bbb0639d163a" \
    "0.108.2 b2d8c2a429a6cb6a61b18ea97712ab585e111108a80b6f6a9f3c1a13854090f8"; do
    read -r version digest <<< "$entry"
    archive="$history_dir/$version.tar.gz"
    curl --fail --location --retry 3 \
        "https://github.com/trickle-labs/pg-trickle/releases/download/v${version}/pg_trickle-${version}-pg18-linux-amd64.tar.gz" \
        --output "$archive"
    echo "$digest  $archive" | shasum -a 256 -c -
    mkdir "$history_dir/$version"
    tar xzf "$archive" -C "$history_dir/$version" --strip-components=1
done
export PGS_UPGRADE_HISTORICAL_DIR="$history_dir/0.108.1"
export PGS_UPGRADE_INTERMEDIATE_DIR="$history_dir/0.108.2"
export PGS_UPGRADE_IMAGE="pg_trickle_upgrade_e2e:identity-$$"
target=$(sed -n 's/^version = "\([^"]*\)"/\1/p' Cargo.toml | head -1)
test -n "$target"
export PGS_E2E_BASE_IMAGE="${PGS_E2E_BASE_IMAGE:-pg_trickle_release_candidate:local}"
# Preserve the pinned invocation checked by the historical release contract.
if [[ "$target" == "0.109.0" ]]; then
    tests/build_e2e_upgrade_image.sh 0.108.1 0.109.0
else
    tests/build_e2e_upgrade_image.sh 0.108.1 "$target"
fi
export PGS_E2E_IMAGE="$PGS_UPGRADE_IMAGE"
export PGS_UPGRADE_FROM=0.108.1 PGS_UPGRADE_TO="$target"
bash scripts/run_e2e_tests.sh --test e2e_upgrade_tests \
    test_upgrade_v1082_rebuilds_bpchar_identity_before_differential \
    --run-ignored all --no-capture --retries 0
