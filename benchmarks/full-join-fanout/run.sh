#!/usr/bin/env bash
# Print all samples, including failed comparisons, before checking the verdict.
set -euo pipefail
image=${1:?supply a locally built pg_trickle E2E image}
fixture=${2:-replay.sql}
docker image inspect "$image" --format '{{.Id}} {{.Architecture}}'
cid=$(docker run --rm -d --network none --cpus 2 --memory 2g -e POSTGRES_PASSWORD=postgres "$image")
trap 'docker stop "$cid" >/dev/null' EXIT
for i in {1..90}; do
    if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then
        docker exec -i "$cid" psql -XqAt -v ON_ERROR_STOP=1 -U postgres < "$(dirname "$0")/$fixture"
        exit 0
    fi
    sleep 1
done
echo "PostgreSQL did not become ready for $image" >&2
exit 1
