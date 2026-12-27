#!/usr/bin/env bash
# Compare bounded refreshes with PostgreSQL temporary-table controls.
set -euo pipefail
mode=${1:?choose native, create, select, analyze, drop, reuse, projection or aggregate}
case "$mode" in
    projection|aggregate) image=${PGS_E2E_IMAGE:-pg_trickle_e2e:latest} ;;
    native|create|select|analyze|drop|reuse)
        image=postgres@sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f ;;
    *) echo "Unknown workload: $mode" >&2; exit 2 ;;
esac
cid=$(docker run --rm -d --network none --cpus 2 --memory 2g -e POSTGRES_PASSWORD=postgres \
      "$image" postgres -c pg_trickle.enabled=off)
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
docker exec -i "$cid" psql -XqAt -v ON_ERROR_STOP=1 -v mode="$mode" -U postgres <<'SQL'
SET probe.mode = :'mode';
SET client_min_messages = warning;
CREATE TABLE facts (id int PRIMARY KEY, g int, v int);
INSERT INTO facts SELECT i,i%10,0 FROM generate_series(1,200) i;
ANALYZE facts;
CREATE TEMP TABLE samples(workload text, batch int, ms bigint, rss_kib int, anon_kib int,
    shared_kib int, cache_used_bytes bigint, cache_total_bytes bigint, contexts_used_bytes bigint);
DO $$
DECLARE
    mode text := current_setting('probe.mode');
    stream boolean := mode IN ('aggregate','projection');
    cycles int := CASE WHEN stream THEN 4000 ELSE 50000 END;
    query text := CASE mode WHEN 'projection' THEN 'SELECT id,g,v FROM facts'
        ELSE 'SELECT g,sum(v) AS total,count(*) AS n FROM facts GROUP BY g' END;
    columns_sql text := CASE mode WHEN 'projection' THEN 'id,g,v' ELSE 'g,total,n' END;
    started timestamptz;
    reading text;
    ok boolean;
BEGIN
    RAISE INFO '%, PID %, %', version(), pg_backend_pid(), mode;
    IF stream THEN
        SET pg_trickle.refresh_strategy='differential';
        PERFORM pgtrickle.create_stream_table('fast',query,'24h','DIFFERENTIAL');
    ELSIF current_setting('shared_preload_libraries')<>'' OR
          EXISTS (SELECT FROM pg_extension WHERE extname='pg_trickle') THEN
        RAISE EXCEPTION 'expected stock PostgreSQL for %',mode;
    ELSIF mode='reuse' THEN
        CREATE TEMP TABLE scratch AS SELECT * FROM facts WHERE false;
    END IF;
    COMMIT;
    started := clock_timestamp();
    FOR b IN 1..cycles LOOP
        UPDATE facts SET v=v+1 WHERE id BETWEEN 1+50*(b%4) AND 50+50*(b%4);
        COMMIT;
        IF stream THEN
            PERFORM pgtrickle.refresh_stream_table('fast');
        ELSE
            IF mode='reuse' THEN
                TRUNCATE scratch;
                INSERT INTO scratch SELECT * FROM facts WHERE id<=50;
            ELSIF mode<>'native' THEN
                CREATE TEMP TABLE scratch ON COMMIT DROP AS SELECT * FROM facts WHERE id<=50;
            END IF;
            IF mode='analyze' THEN ANALYZE scratch; END IF;
            IF mode NOT IN ('native','create') THEN PERFORM sum(v) FROM scratch; END IF;
            IF mode='drop' THEN DROP TABLE scratch; END IF;
            PERFORM g,sum(v),count(*) FROM facts GROUP BY g;
        END IF;
        COMMIT;
        IF b=15 OR b%(cycles/100)=0 THEN
            reading := pg_read_file('/proc/self/status');
            INSERT INTO samples SELECT mode,b,extract(epoch FROM clock_timestamp()-started)*1000,
                substring(reading FROM 'VmRSS:\s+([0-9]+)')::int,
                substring(reading FROM 'RssAnon:\s+([0-9]+)')::int,
                substring(reading FROM 'RssShmem:\s+([0-9]+)')::int,
                sum(used_bytes) FILTER(WHERE name='CacheMemoryContext'),
                sum(total_bytes) FILTER(WHERE name='CacheMemoryContext'),sum(used_bytes)
            FROM pg_backend_memory_contexts;
            COMMIT;
        END IF;
    END LOOP;
    IF EXISTS (SELECT FROM facts WHERE v<>cycles/4) OR (SELECT count(*) FROM facts)<>200 THEN
        RAISE EXCEPTION 'unexpected source population';
    END IF;
    IF stream THEN
        EXECUTE format('SELECT NOT EXISTS ((SELECT %1$s FROM fast EXCEPT ALL %2$s)
            UNION ALL (%2$s EXCEPT ALL SELECT %1$s FROM fast))',columns_sql,query) INTO ok;
        IF NOT ok OR (SELECT count(*) FROM pgtrickle.pgt_refresh_history
            WHERE initiated_by='MANUAL' AND status='COMPLETED' AND action='DIFFERENTIAL'
              AND NOT was_full_fallback AND merge_strategy_used IS DISTINCT FROM 'FULL'
              AND rows_inserted+rows_updated+rows_deleted>0)<>cycles THEN
            RAISE EXCEPTION 'unexpected refresh path or result for %',mode;
        END IF;
    END IF;
END $$;
COPY samples TO STDOUT WITH (FORMAT csv, HEADER);
SQL
