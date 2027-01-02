#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
image=${PGS_E2E_IMAGE:-pg_trickle_upgrade_e2e:latest}
container="pgtrickle-boundary-$$"
target=$(sed -n 's/^version = "\([^"]*\)"/\1/p' "$root/Cargo.toml" | head -1)
[[ "$target" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
edge=pg_trickle--0.106.0--0.106.1.sql
dir=/usr/share/postgresql/18/extension
trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$container" -e POSTGRES_PASSWORD=postgres "$image" >/dev/null
for _ in {1..60}; do
    if docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then break; fi
    sleep 1
done
docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null
docker exec "$container" createdb -U postgres boundary_test
psql=(docker exec "$container" psql -X -U postgres -d boundary_test -v ON_ERROR_STOP=1)
"${psql[@]}" -c "CREATE EXTENSION pg_trickle VERSION '0.106.0'; CREATE TABLE public.keep_data(id int); INSERT INTO public.keep_data VALUES (42); CREATE ROLE boundary_reader; GRANT SELECT ON public.keep_data TO boundary_reader; CREATE VIEW public.keep_dependency AS SELECT * FROM pgtrickle.pgt_stream_tables;"
catalog_sql="SELECT md5(string_agg(p.oid::text || ':' || p.proowner::text || ':' || coalesce(p.proacl::text, ''), ',' ORDER BY p.oid)) FROM pg_proc p JOIN pg_depend d ON d.classid='pg_proc'::regclass AND d.objid=p.oid JOIN pg_extension e ON d.refclassid='pg_extension'::regclass AND d.refobjid=e.oid WHERE e.extname='pg_trickle' AND d.deptype='e'"
catalog_before=$("${psql[@]}" -Atc "$catalog_sql")
[[ -n "$catalog_before" ]] || { echo "extension routine catalog is empty" >&2; exit 1; }
check_rejection() {
    docker exec "$container" cat "$dir/$edge" | cmp "$root/sql/$edge" -
    output=$("${psql[@]}" -c "ALTER EXTENSION pg_trickle UPDATE TO '$target'" 2>&1) && {
        echo "unsupported upgrade unexpectedly succeeded" >&2; exit 1;
    }
    [[ "$output" == *"minimum supported source is 0.106.1"* ]] || { echo "$output" >&2; exit 1; }
    result=$("${psql[@]}" -Atc "SELECT extversion FROM pg_extension WHERE extname='pg_trickle'; SELECT id FROM public.keep_data; SELECT to_regclass('public.keep_dependency'); SELECT has_table_privilege('boundary_reader','public.keep_data','SELECT');")
    [[ "$result" == $'0.106.0\n42\nkeep_dependency\nt' ]] || { echo "$result" >&2; exit 1; }
    [[ $("${psql[@]}" -Atc "$catalog_sql") == "$catalog_before" ]] || { echo "extension routine catalog changed" >&2; exit 1; }
}

check_rejection
# Overlay the packaged guard on the historical migration and try again.
docker exec -u root "$container" cp "$dir/$edge" /tmp/packaged-guard.sql
docker cp "$root/sql/archive/migrations/$edge" "$container:$dir/$edge"
docker exec -u root "$container" cp /tmp/packaged-guard.sql "$dir/$edge"
check_rejection
path=$("${psql[@]}" -Atc "SELECT path FROM pg_extension_update_paths('pg_trickle') WHERE source='0.41.0' AND target='$target'")
[[ "$path" == *'0.106.0--0.106.1'* ]] || { echo "unexpected historical path: $path" >&2; exit 1; }
docker exec "$container" createdb -U postgres boundary_old
old=(docker exec "$container" psql -X -U postgres -d boundary_old -v ON_ERROR_STOP=1)
"${old[@]}" -c "CREATE EXTENSION pg_trickle VERSION '0.41.0'; CREATE TABLE public.keep_data(id int); INSERT INTO public.keep_data VALUES (42);"
output=$("${old[@]}" -c "ALTER EXTENSION pg_trickle UPDATE TO '$target'" 2>&1) && {
    echo "historical upgrade unexpectedly succeeded" >&2; exit 1;
}
echo "historical upgrade failed (possibly before boundary): $output"
result=$("${old[@]}" -Atc "SELECT extversion FROM pg_extension WHERE extname='pg_trickle'; SELECT id FROM public.keep_data;")
[[ "$result" == $'0.41.0\n42' ]] || { echo "$result" >&2; exit 1; }
check_catalog() {
    result=$(docker exec "$container" psql -X -U postgres -d "$1" -v ON_ERROR_STOP=1 -Atc "
        SELECT extversion = '$target' AND current_setting('pg_trickle.full_refresh_strategy') = 'locked'
            AND NOT EXISTS (SELECT FROM pg_proc WHERE pronamespace = 'pgtrickle'::regnamespace
                            AND proname = 'would_replace_stream_table_storage')
        FROM pg_extension WHERE extname = 'pg_trickle'")
    [[ "$result" == t ]] || { echo "unexpected catalog or FULL default in $1" >&2; exit 1; }
}
for version in 0.106.1 0.108.3 0.108.4 0.109.0; do
    db="positive_${version//./_}"
    docker exec "$container" createdb -U postgres "$db"
    docker exec "$container" psql -X -U postgres -d "$db" -v ON_ERROR_STOP=1 \
        -c "CREATE EXTENSION pg_trickle VERSION '$version'" \
        -c "ALTER EXTENSION pg_trickle UPDATE TO '$target'"
    check_catalog "$db"
done
docker exec "$container" createdb -U postgres fresh_install
docker exec "$container" psql -X -U postgres -d fresh_install -v ON_ERROR_STOP=1 \
    -c "CREATE EXTENSION pg_trickle"
check_catalog fresh_install
echo "fresh and supported upgrades to $target passed, locked default and deferred API boundary intact"
echo "unsupported plain and overlay upgrades rejected, version, data, dependency and grant preserved"
