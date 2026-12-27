#!/usr/bin/env bash
set -euo pipefail
# Keep a single backend and return control to psql every 100 refreshes.
image=${1:?supply a locally built E2E image}
fast=${2:?on or off}
calls=${3:?number of calls of 100 refreshes}
if [[ $# != 3 || ($fast != on && $fast != off) || ! $calls =~ ^[1-9][0-9]{0,3}$ ]] || (( calls > 1000 )); then
    echo "Run bash sustained.sh IMAGE on|off CALLS with 1 to 1000 calls." >&2
    exit 2
fi
cid=$(docker run --rm -d --network none --cpus 2 --memory 2g -e POSTGRES_PASSWORD=postgres "$image" postgres -c pg_trickle.enabled=off)
trap 'docker stop "$cid" >/dev/null' EXIT
docker inspect "$cid" --format '{{.Image}}' >&2
for i in {1..90}; do
    if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
    if (( i == 90 )); then
        echo "PostgreSQL did not become ready for $image" >&2
        exit 1
    fi
    sleep 1
done
docker exec -i "$cid" psql -XqAt -v ON_ERROR_STOP=1 -v fast="$fast" -v calls="$calls" -U postgres <<'SQL'
SET pg_trickle.aggregate_fast_path = :'fast';
SET pg_trickle.refresh_strategy='differential';
SET client_min_messages=warning;
CREATE TABLE facts (id int PRIMARY KEY, g int, v int);
INSERT INTO facts SELECT i,i%10,0 FROM generate_series(1,200) i;
ANALYZE facts;
SELECT pgtrickle.create_stream_table('fast','SELECT g,sum(v) AS total,count(*) AS n FROM facts GROUP BY g','24h','DIFFERENTIAL') \g /dev/null
SELECT pg_current_wal_insert_lsn() AS wal0,clock_timestamp() AS start_time,pg_backend_pid() AS pid \gset
CREATE TEMP TABLE samples(batch int,pid int,strategy text,ms bigint,p50 numeric,p95 numeric,rss_kib int,
 anon_kib int,shared_kib int,cache_used bigint,cache_total bigint,contexts_used bigint,wal_bytes bigint,
 statistic_bytes bigint,buffer_bytes bigint,buffer_vacuums bigint,catalog_vacuums bigint);
CREATE PROCEDURE pg_temp.measure_refreshes(call_id int, pid0 int, t0 timestamptz, wal0 pg_lsn)
LANGUAGE plpgsql AS $$
DECLARE
    i int;
    start_time timestamptz;
    timing numeric[] := '{}';
    strategy_id text := CASE WHEN current_setting('pg_trickle.aggregate_fast_path')::boolean THEN 'vector_agg' ELSE 'merge' END;
    cut bigint;
    status_text text;
    p numeric[];
    buf regclass;
BEGIN
    SELECT coalesce(max(refresh_id),0) INTO cut FROM pgtrickle.pgt_refresh_history;
    SELECT ('pgtrickle_changes.changes_'||source_stable_name)::regclass INTO STRICT buf
    FROM pgtrickle.pgt_change_tracking WHERE source_relid='facts'::regclass;
    FOR i IN 1..100 LOOP
        UPDATE facts SET v=v+1 WHERE id BETWEEN 1+50*(i%4) AND 50+50*(i%4);
        COMMIT;
        start_time:=clock_timestamp();
        PERFORM pgtrickle.refresh_stream_table('fast');
        COMMIT;
        timing:=array_append(timing,extract(epoch FROM clock_timestamp()-start_time)*1000);
    END LOOP;
    IF pid0<>pg_backend_pid() OR (SELECT count(*) FROM facts WHERE v=call_id*25)<>200
      OR (SELECT count(*) FROM pgtrickle.pgt_refresh_history WHERE refresh_id>cut AND initiated_by='MANUAL'
           AND status='COMPLETED' AND action='DIFFERENTIAL' AND NOT was_full_fallback
           AND merge_strategy_used=strategy_id AND rows_inserted+rows_updated+rows_deleted>0)<>100
      OR EXISTS ((SELECT g,total,n FROM fast EXCEPT ALL SELECT g,sum(v),count(*) FROM facts GROUP BY g)
           UNION ALL (SELECT g,sum(v),count(*) FROM facts GROUP BY g EXCEPT ALL SELECT g,total,n FROM fast)) THEN
        RAISE EXCEPTION 'backend, history, source or multiset failed at call %',call_id;
    END IF;
    SELECT percentile_disc(ARRAY[0.5,0.95]) WITHIN GROUP (ORDER BY t) INTO p FROM unnest(timing) t;
    status_text:=pg_read_file('/proc/self/status');
    INSERT INTO samples SELECT call_id*100,pid0,strategy_id,extract(epoch FROM clock_timestamp()-t0)*1000,p[1],p[2],
        substring(status_text FROM 'VmRSS:\s+([0-9]+)')::int,
        substring(status_text FROM 'RssAnon:\s+([0-9]+)')::int,
        substring(status_text FROM 'RssShmem:\s+([0-9]+)')::int,
        sum(used_bytes) FILTER(WHERE name='CacheMemoryContext'),
        sum(total_bytes) FILTER(WHERE name='CacheMemoryContext'),sum(used_bytes),
        pg_wal_lsn_diff(pg_current_wal_insert_lsn(),wal0),pg_total_relation_size('pg_catalog.pg_statistic'),
        pg_total_relation_size(buf),pg_stat_get_autovacuum_count(buf),pg_stat_get_autovacuum_count('pg_class'::regclass)
    FROM pg_backend_memory_contexts;
    IF call_id%10=0 OR call_id=1 THEN RAISE INFO 'sample %',(SELECT s FROM samples s WHERE batch=call_id*100); END IF;
END $$;
SELECT format('CALL pg_temp.measure_refreshes(%s,%s,%L,%L)',i,:pid,:'start_time',:'wal0')
FROM generate_series(1,:calls) i ORDER BY i \gexec
COPY (SELECT * FROM samples ORDER BY batch) TO STDOUT WITH (FORMAT csv, HEADER);
SQL
