#!/usr/bin/env bash
# Run on a fresh E2E image. Keep stdout as the raw record, including cold samples.
set -euo pipefail
image=${1:?supply a locally built pg_trickle E2E image}
docker image inspect "$image" --format '{{.Id}} {{.Architecture}}'
cid=$(docker run --rm -d --network none --cpus 2 --memory 2g -e POSTGRES_PASSWORD=postgres "$image")
trap 'docker stop "$cid" >/dev/null' EXIT
for i in {1..90}; do
    if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
    sleep 1
done
psql=(docker exec -i "$cid" psql -XqAt -v ON_ERROR_STOP=1 -U postgres)
"${psql[@]}" <<'SQL'
SELECT version(), extversion FROM pg_extension WHERE extname='pg_trickle';
CREATE TABLE events(id int PRIMARY KEY, g int, v int);
INSERT INTO events SELECT i, i%50, i FROM generate_series(1,10000) i;
ANALYZE events;
SET pg_trickle.refresh_strategy='differential';
SELECT pgtrickle.create_stream_table('fast','SELECT g, count(*) AS n, sum(v) AS s FROM events GROUP BY g','24h','DIFFERENTIAL');
SELECT pgtrickle.create_stream_table('slow','SELECT id,g,v FROM events','24h','DIFFERENTIAL');
CREATE TEMP TABLE samples(batch int, ingest_ms numeric, refresh_ms numeric, images bigint, bytes bigint);
DO $$
DECLARE
    started timestamptz;
    written timestamptz;
    refreshed timestamptz;
    buf regclass;
    captured bigint;
BEGIN
    SELECT ('pgtrickle_changes.changes_'||source_stable_name)::regclass INTO STRICT buf
    FROM pgtrickle.pgt_change_tracking WHERE source_relid='events'::regclass;
    FOR b IN 1..30 LOOP
        started := clock_timestamp();
        INSERT INTO events SELECT i,i%50,i FROM generate_series(9901+b*100,10000+b*100) i;
        COMMIT;
        written := clock_timestamp();
        PERFORM pgtrickle.refresh_stream_table('fast');
        COMMIT;
        refreshed := clock_timestamp();
        EXECUTE format('SELECT count(*) FROM %s WHERE action IN (''I'',''D'')',buf) INTO captured;
        INSERT INTO samples VALUES (b,extract(epoch FROM written-started)*1000,
            extract(epoch FROM refreshed-written)*1000,captured,pg_total_relation_size(buf));
        IF b%5=0 THEN
            PERFORM pgtrickle.refresh_stream_table('slow');
        END IF;
        COMMIT;
    END LOOP;
    IF (SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE initiated_by='MANUAL'
        AND status='COMPLETED' AND action='DIFFERENTIAL' AND NOT was_full_fallback) <> 36
        OR EXISTS (SELECT FROM fast WHERE n<>260) OR (SELECT count(*) FROM fast)<>50
        OR (SELECT count(*) FROM slow)<>13000 THEN
        RAISE EXCEPTION 'unexpected refresh path or final population';
    END IF;
END $$;
COPY samples TO STDOUT WITH (FORMAT csv, HEADER);
SELECT 'p50,p95', percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY ingest_ms),
       percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY refresh_ms) FROM samples;
SQL
# Read the same scheduler's user + system CPU ticks across a quiet interval.
pid=$("${psql[@]}" -c "SELECT pid FROM pg_stat_activity WHERE backend_type='pg_trickle scheduler' AND datname=current_database()")
[[ "$pid" =~ ^[0-9]+$ ]]
docker exec "$cid" sh -ec '
    getconf CLK_TCK
    for i in 0 1 2 3 4 5; do
        [ "$i" = 0 ] || sleep 2
        read -r line < "/proc/$1/stat"
        (set -- ${line#*) }; echo "$(date +%s%N) ${20} ${12} ${13}")
    done
' sh "$pid"
