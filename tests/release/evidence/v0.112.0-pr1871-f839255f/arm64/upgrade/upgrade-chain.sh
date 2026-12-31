#!/usr/bin/env bash
set -euo pipefail

platform=linux/arm64
container=pgtrickle-pr1871-upgrade-f839255f-r1
volume=pgtrickle-pr1871-upgrade-f839255f-r1

if docker container inspect "$container" >/dev/null 2>&1; then
    printf 'Refusing to replace existing container %s\n' "$container" >&2
    exit 2
fi
if docker volume inspect "$volume" >/dev/null 2>&1; then
    printf 'Refusing to replace existing volume %s\n' "$volume" >&2
    exit 2
fi

docker volume create "$volume"

start_database() {
    local image="$1"
    docker run -d --platform "$platform" --name "$container" \
        --mount "type=volume,src=$volume,dst=/var/lib/postgresql" \
        -e POSTGRES_PASSWORD=postgres "$image"
    local attempt=0
    until docker exec "$container" pg_isready -U postgres -d postgres >/dev/null 2>&1; do
        attempt=$((attempt + 1))
        if [[ "$attempt" -ge 120 ]]; then
            printf 'PostgreSQL did not start in image %s\n' "$image" >&2
            return 1
        fi
        sleep 1
    done
    printf 'Ready: image=%s platform=%s version=%s\n' "$image" "$platform" \
        "$(docker exec "$container" postgres --version)"
}

stop_database() {
    docker stop "$container"
    docker rm "$container"
}

psql() {
    docker exec "$container" psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -Atqc "$1"
}

buffer_relation() {
    psql "SELECT format('pgtrickle_changes.%I', 'changes_' || source_stable_name)
          FROM pgtrickle.pgt_change_tracking
          WHERE source_relid = 'upgrade_qual.h'::regclass"
}

buffer_rows() {
    psql "SELECT count(*) FROM $(buffer_relation)"
}

consumer_frontier() {
    psql "SELECT format('%s|%s|%s', status, needs_reinit, frontier::text)
          FROM pgtrickle.pgt_stream_tables
          WHERE pgt_schema = 'upgrade_qual' AND pgt_name = 'st'"
}

source_frontier() {
    psql "SELECT format('%s|%s|%s|%s', source_stable_name,
                 coalesce(last_consumed_lsn::text, 'NULL'),
                 coalesce(receipt_high_water_lsn::text, 'NULL'),
                 coalesce(acknowledged_high_water_lsn::text, 'NULL'))
          FROM pgtrickle.pgt_change_tracking
          WHERE source_relid = 'upgrade_qual.h'::regclass"
}

assert_exact() {
    local exact
    exact="$(psql "SELECT NOT EXISTS (
        (SELECT id, ts, v FROM upgrade_qual.h EXCEPT ALL
         SELECT id, ts, v FROM upgrade_qual.st)
        UNION ALL
        (SELECT id, ts, v FROM upgrade_qual.st EXCEPT ALL
         SELECT id, ts, v FROM upgrade_qual.h)
    )")"
    if [[ "$exact" != t ]]; then
        printf 'Native-query multiset mismatch: %s\n' "$exact" >&2
        return 1
    fi
    printf 'Exact native-query multiset: true\n'
}

refresh_and_verify() {
    psql "SELECT pgtrickle.refresh_stream_table('upgrade_qual.st')" >/dev/null
    local history needs_reinit
    history="$(psql "SELECT h.action || '|' || h.status || '|' ||
                    coalesce(h.merge_strategy_used, 'NULL')
             FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
             WHERE st.pgt_schema = 'upgrade_qual' AND st.pgt_name = 'st'
             ORDER BY h.refresh_id DESC LIMIT 1")"
    needs_reinit="$(psql "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables
                          WHERE pgt_schema = 'upgrade_qual' AND pgt_name = 'st'")"
    printf 'Refresh evidence: %s needs_reinit=%s\n' "$history" "$needs_reinit"
    case "$history" in
        DIFFERENTIAL\|COMPLETED\|*) ;;
        *) printf 'Expected a completed differential refresh\n' >&2; return 1 ;;
    esac
    if [[ "$needs_reinit" != f ]]; then
        printf 'Unexpected pending reinitialization after differential refresh\n' >&2
        return 1
    fi
    assert_exact
}

start_database pg_trickle_e2e_timescaledb:2.31.2
psql "CREATE EXTENSION IF NOT EXISTS timescaledb;
      CREATE EXTENSION IF NOT EXISTS pg_trickle;
      CREATE SCHEMA upgrade_qual;
      CREATE TABLE upgrade_qual.h (
          id bigint NOT NULL, ts timestamptz NOT NULL, v integer NOT NULL,
          PRIMARY KEY (id, ts));
      SELECT create_hypertable('upgrade_qual.h', by_range('ts', interval '30 days'));
      INSERT INTO upgrade_qual.h VALUES
          (1, '2026-01-05', 10), (2, '2026-02-10', 20);
      SELECT pgtrickle.create_stream_table(
          'upgrade_qual.st', \$pgt\$SELECT id, ts, v FROM upgrade_qual.h\$pgt\$,
          '1h', 'DIFFERENTIAL');"
printf 'Initial identity: postgres=%s timescaledb=%s\n' \
    "$(psql 'SHOW server_version')" \
    "$(psql "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")"
printf 'Initial snapshot: source_rows=%s stream_rows=%s buffer_rows=%s source_frontier=%s consumer_frontier=%s\n' \
    "$(psql 'SELECT count(*) FROM upgrade_qual.h')" \
    "$(psql 'SELECT count(*) FROM upgrade_qual.st')" \
    "$(buffer_rows)" "$(source_frontier)" "$(consumer_frontier)"
psql "INSERT INTO upgrade_qual.h VALUES (3, '2026-01-12', 30)"
printf 'Pending before first image switch: buffer_rows=%s source_frontier=%s consumer_frontier=%s\n' \
    "$(buffer_rows)" "$(source_frontier)" "$(consumer_frontier)"
stop_database

start_database pg_trickle_e2e_timescaledb:2.32.1
psql "ALTER EXTENSION timescaledb UPDATE TO '2.32.1'"
printf 'After first image switch: timescaledb=%s source_rows=%s stream_rows=%s buffer_rows=%s source_frontier=%s consumer_frontier=%s\n' \
    "$(psql "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")" \
    "$(psql 'SELECT count(*) FROM upgrade_qual.h')" \
    "$(psql 'SELECT count(*) FROM upgrade_qual.st')" \
    "$(buffer_rows)" "$(source_frontier)" "$(consumer_frontier)"
refresh_and_verify
psql "INSERT INTO upgrade_qual.h VALUES (4, '2026-03-06', 40)"
printf 'Pending before second image switch: buffer_rows=%s source_frontier=%s consumer_frontier=%s\n' \
    "$(buffer_rows)" "$(source_frontier)" "$(consumer_frontier)"
stop_database

start_database pg_trickle_e2e_timescaledb:timescaledb-pg18.7-2.32.3
psql "ALTER EXTENSION timescaledb UPDATE TO '2.32.3'"
printf 'After second image switch: timescaledb=%s source_rows=%s stream_rows=%s buffer_rows=%s source_frontier=%s consumer_frontier=%s\n' \
    "$(psql "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")" \
    "$(psql 'SELECT count(*) FROM upgrade_qual.h')" \
    "$(psql 'SELECT count(*) FROM upgrade_qual.st')" \
    "$(buffer_rows)" "$(source_frontier)" "$(consumer_frontier)"
refresh_and_verify
psql "UPDATE upgrade_qual.h SET v = 41 WHERE id = 4"
refresh_and_verify
stop_database
docker volume rm "$volume"
