#!/usr/bin/env bash
# Run on a fresh E2E image. Keep stdout as the raw record, including cold samples.
set -euo pipefail
image=${1:?supply a locally built pg_trickle E2E image}
batches=${2-30}
per_call=${3-$batches}
if [[ $# -gt 3 || ! $batches =~ ^[1-9][0-9]{0,4}$ || ! $per_call =~ ^[1-9][0-9]{0,4}$ ]] ||
   (( batches > 12000 || batches % 5 || batches % per_call )); then
    echo "Use 5 to 12000 batches in multiples of five and a positive call size dividing the batch count." >&2
    exit 2
fi
docker image inspect "$image" --format '{{.Id}} {{.Architecture}}'
cid=$(docker run --rm -d --network none --cpus 2 --memory 2g -e POSTGRES_PASSWORD=postgres "$image")
trap 'docker stop "$cid" >/dev/null' EXIT
for i in {1..90}; do
    if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
    if (( i == 90 )); then
        echo "PostgreSQL did not become ready for $image" >&2
        exit 1
    fi
    sleep 1
done
psql=(docker exec -i "$cid" psql -XqAt -v ON_ERROR_STOP=1 -U postgres)
"${psql[@]}" -v batches="$batches" -v per_call="$per_call" <<'SQL'
SELECT version(), extversion FROM pg_extension WHERE extname='pg_trickle';
CREATE TABLE events(id int PRIMARY KEY, g int, v int);
INSERT INTO events SELECT i, i%50, i FROM generate_series(1,10000) i;
ANALYZE events;
SET pg_trickle.refresh_strategy='differential';
SELECT pgtrickle.create_stream_table('fast','SELECT g, count(*) AS n, sum(v) AS s FROM events GROUP BY g','24h','DIFFERENTIAL');
SELECT pgtrickle.create_stream_table('slow','SELECT id,g,v FROM events','24h','DIFFERENTIAL');
CREATE TEMP TABLE samples(batch int, ingest_ms numeric, refresh_ms numeric, images bigint,
    bytes bigint, dead_estimate bigint, autovacuums bigint, autoanalyzes bigint);
CREATE PROCEDURE pg_temp.run_batches(lo int, hi int, last_batch int)
LANGUAGE plpgsql AS $$
DECLARE
    started timestamptz;
    written timestamptz;
    refreshed timestamptz;
    buf regclass;
    captured bigint;
BEGIN
    SELECT ('pgtrickle_changes.changes_'||source_stable_name)::regclass INTO STRICT buf
    FROM pgtrickle.pgt_change_tracking WHERE source_relid='events'::regclass;
    FOR b IN lo..hi LOOP
        started := clock_timestamp();
        INSERT INTO events SELECT i,i%50,i FROM generate_series(9901+b*100,10000+b*100) i;
        COMMIT;
        written := clock_timestamp();
        PERFORM pgtrickle.refresh_stream_table('fast');
        COMMIT;
        refreshed := clock_timestamp();
        EXECUTE format('SELECT count(*) FROM %s WHERE action IN (''I'',''D'')',buf) INTO captured;
        IF captured <> 100 * (1 + (b-1)%5) THEN
            RAISE EXCEPTION 'unexpected pending image count % before catch-up at batch %',captured,b;
        END IF;
        INSERT INTO samples VALUES (b,extract(epoch FROM written-started)*1000,
            extract(epoch FROM refreshed-written)*1000,captured,pg_total_relation_size(buf),
            pg_stat_get_dead_tuples(buf),pg_stat_get_autovacuum_count(buf),pg_stat_get_autoanalyze_count(buf));
        IF b%5=0 THEN
            PERFORM pgtrickle.refresh_stream_table('slow');
        END IF;
        COMMIT;
    END LOOP;
    IF hi <> last_batch THEN RETURN; END IF;
    IF NOT (SELECT count(*) = last_batch + last_batch/5
            AND count(*) FILTER (WHERE pgt_name='fast') = last_batch
            AND count(*) FILTER (WHERE pgt_name='slow') = last_batch/5
            AND count(*) FILTER (WHERE h.status='COMPLETED' AND h.action='DIFFERENTIAL'
                AND NOT h.was_full_fallback AND h.merge_strategy_used IS DISTINCT FROM 'FULL'
                AND h.rows_inserted+h.rows_updated+h.rows_deleted>0) = count(*)
        FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables USING (pgt_id)
        WHERE h.initiated_by='MANUAL') THEN
        RAISE EXCEPTION 'unexpected refresh history at batch %',hi;
    END IF;
    IF (SELECT count(*) FROM events) <> 10000 + 100*last_batch
        OR EXISTS ((SELECT id,g,v FROM slow EXCEPT ALL TABLE events) UNION ALL
                   (TABLE events EXCEPT ALL SELECT id,g,v FROM slow))
        OR EXISTS ((SELECT g,n,s FROM fast EXCEPT ALL SELECT g,count(*),sum(v) FROM events GROUP BY g)
            UNION ALL (SELECT g,count(*),sum(v) FROM events GROUP BY g EXCEPT ALL SELECT g,n,s FROM fast)) THEN
        RAISE EXCEPTION 'incorrect final population at batch %',hi;
    END IF;
END $$;
-- Keep transaction boundaries fixed while varying how often control returns to the client.
SELECT format('CALL pg_temp.run_batches(%s,%s,%s)', i-:per_call+1, i, :batches)
FROM generate_series(:per_call,:batches,:per_call) AS i ORDER BY i \gexec
COPY (SELECT * FROM samples ORDER BY batch) TO STDOUT WITH (FORMAT csv, HEADER);
SELECT 'p50,p95', percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY ingest_ms),
       percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY refresh_ms) FROM samples;
SQL
# Read the same scheduler's user + system CPU ticks across a quiet interval.
pid=$("${psql[@]}" -c "SELECT pid FROM pg_stat_activity WHERE backend_type='pg_trickle scheduler' AND datname=current_database()")
[[ "$pid" =~ ^[0-9]+$ ]]
docker exec "$cid" sh -ec '
    getconf CLK_TCK
    pid=$1
    for i in 0 1 2 3 4 5; do
        [ "$i" = 0 ] || sleep 2
        read -r line < "/proc/$pid/stat"
        set -- ${line#*) }
        if [ "$i" = 0 ]; then initial=${20}; fi
        [ "${20}" = "$initial" ] || { echo "Scheduler changed during sampling" >&2; exit 1; }
        echo "$(date +%s%N) ${20} ${12} ${13}"
    done
' sh "$pid"
