#!/usr/bin/env bash
set -euo pipefail

repo=$(git rev-parse --show-toplevel)
cd "$repo"
context=$(mktemp -d /tmp/pgtrickle-direct.XXXXXX)
revision=8d2e4a63f77b57159c742eb900e92b1d9a22105b
git archive "$revision" | tar -x -C "$context"
git show "$revision:Cargo.lock" > "$context/Cargo.lock"
mkdir "$context/tests"
for file in pg_tide.control pg_tide--{0.46.0,0.53.0,0.54.0}.sql; do
    git show "$revision:tests/$file" > "$context/tests/$file"
done
touch "$context/.direct-generation-context"
direct="$repo/benchmarks/generation-lifecycle/direct"
if [[ ${1:-} == wide ]]; then
    python3 "$direct/overlay.py" "$context" scheduled
    patch "$context/src/refresh/scheduled_generation.rs" < "$direct/scheduled_wide.patch"
else
    python3 "$direct/overlay.py" "$context" "$@"
fi
image=pg_trickle_e2e:generation-direct
if [[ ${1:-} == lifecycle ]]; then image=pg_trickle_e2e:generation-lifecycle; fi
if [[ ${1:-} == graph ]]; then image=pg_trickle_e2e:generation-graph; fi
if [[ ${1:-} == scheduled ]]; then image=pg_trickle_e2e:generation-scheduled; fi
if [[ ${1:-} == wide ]]; then image=pg_trickle_e2e:generation-scheduled-reader-1739; fi
printf 'Isolated build context %s\n' "$context"
docker build --platform linux/amd64 --tag "$image" \
    --build-arg BUILDER_IMAGE="${GENERATION_BUILDER_IMAGE:-pg_trickle_builder:pg18}" --file tests/Dockerfile.e2e "$context"
