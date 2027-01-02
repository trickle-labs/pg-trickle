#!/usr/bin/env bash
# Restart the same disposable PG18 cluster with a new extension library.
set -euo pipefail
base=${1:?supply the baseline E2E image}
candidate=${2:?supply the candidate E2E image}
docker image inspect "$base" "$candidate" --format '{{.Id}} {{.Architecture}}'
src=$(docker run -d --network none -e POSTGRES_PASSWORD=postgres "$base")
target=''
log=''
cleanup_swap() {
  if [ -n "$log" ]; then rm -f "$log"; fi
  if [ -n "$target" ]; then docker stop "$target" >/dev/null; fi
  docker stop "$src" >/dev/null
  docker rm -v "$src" >/dev/null
}
trap cleanup_swap EXIT
wait_pg() {
    for i in {1..90}; do
        if docker exec "$1" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then return; fi
        sleep 1
    done
    echo "PostgreSQL did not start in container $1" >&2
    exit 1
}
wait_pg "$src"
docker exec -i "$src" psql -X -U postgres -v ON_ERROR_STOP=1 <<'SQL'
SET pg_trickle.refresh_strategy='differential';
CREATE TABLE a(id int primary key,k int);
CREATE TABLE b(id int primary key,k int);
INSERT INTO a VALUES(1,7);
SELECT pgtrickle.create_stream_table('pairs','SELECT coalesce(a.k,b.k) AS k, count(*) AS copies FROM a FULL JOIN b ON a.k=b.k GROUP BY coalesce(a.k,b.k)','24h','DIFFERENTIAL');
SELECT pgtrickle.create_stream_table('direct','SELECT a.k AS ak, count(*) AS k FROM a GROUP BY a.k','24h','DIFFERENTIAL');
SELECT pgtrickle.create_stream_table('rev','SELECT s.ak, s.k FROM (SELECT count(*) AS k, k AS ak FROM a GROUP BY k) s','24h','DIFFERENTIAL');
SELECT pgtrickle.create_stream_table('nested','SELECT s.ak,s.k FROM (SELECT a.k AS ak, count(*) AS k FROM a GROUP BY a.k) s','24h','DIFFERENTIAL');
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM rev WHERE ak=7 AND k=1
                   AND __pgt_row_id=pgtrickle.encode_row_id_v3('GROUP_KEY',ROW(k)))
    THEN RAISE EXCEPTION 'baseline did not reproduce the old physical key'; END IF;
END $$;
INSERT INTO a VALUES(2,7);
INSERT INTO b VALUES(1,7);
SQL
docker stop "$src" >/dev/null
target=$(docker run -d --rm --network none --volumes-from "$src" -e POSTGRES_PASSWORD=postgres "$candidate")
wait_pg "$target"
log=$(mktemp)
docker exec -i "$target" psql -X -U postgres -v ON_ERROR_STOP=1 2>&1 <<'SQL' | tee "$log"
SET pg_trickle.refresh_strategy='differential';
BEGIN;
SELECT pgtrickle.set_orchestration_mode('rev'::regclass,'EXTERNAL');
DO $$
DECLARE roots regclass[] := ARRAY['rev'::regclass];
BEGIN
    PERFORM pgtrickle.refresh_graph_strict(roots,(SELECT graph_digest FROM pgtrickle.graph_contract(roots)),'ERROR');
    RAISE EXCEPTION 'strict graph allowed an identity rebuild';
EXCEPTION WHEN OTHERS THEN
    IF SQLERRM NOT LIKE '%PGT_EXT_FULL_POLICY%stored row identity%' THEN RAISE; END IF;
END $$;
ROLLBACK;
SELECT pgtrickle.refresh_stream_table('pairs');
SELECT pgtrickle.refresh_stream_table('direct');
SELECT pgtrickle.refresh_stream_table('nested');
SELECT pgtrickle.refresh_stream_table('rev');
DO $$
BEGIN
    IF EXISTS (
        WITH expected AS (SELECT k, count(*) FROM a GROUP BY k),
        results AS (
            SELECT 'pairs' AS name,k,copies FROM pairs
            UNION ALL SELECT 'direct',ak,k FROM direct
            UNION ALL SELECT 'rev',ak,k FROM rev
            UNION ALL SELECT 'nested',ak,k FROM nested
        ), wanted AS (
            SELECT * FROM (VALUES ('pairs'),('direct'),('rev'),('nested')) names CROSS JOIN expected
        )
        (TABLE results EXCEPT ALL TABLE wanted) UNION ALL (TABLE wanted EXCEPT ALL TABLE results)
    ) THEN RAISE EXCEPTION 'wrong results after restart'; END IF;
    IF (SELECT count(*) FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
        WHERE h.initiated_by='MANUAL' AND h.status='COMPLETED'
          AND CASE WHEN s.pgt_name='rev' THEN h.action='FULL' AND h.was_full_fallback
                   ELSE h.action='DIFFERENTIAL' AND NOT h.was_full_fallback
                        AND h.merge_strategy_used IN ('merge','agg_fast_path','merge_prepared') END) <> 4
    THEN RAISE EXCEPTION 'expected only the stale identity to need a rebuild'; END IF;
END $$;
INSERT INTO a VALUES (3,7);
SELECT pgtrickle.refresh_stream_table('rev');
DO $$
BEGIN
    IF (SELECT count(*) FROM rev)<>1 OR NOT EXISTS (
        SELECT FROM rev WHERE ak=7 AND k=3 AND __pgt_row_id=pgtrickle.encode_row_id_v3('GROUP_KEY',ROW(ak))
    ) OR NOT EXISTS (
        SELECT FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
        WHERE s.pgt_name='rev' AND h.initiated_by='MANUAL' AND h.action='DIFFERENTIAL'
          AND NOT h.was_full_fallback AND h.merge_strategy_used='agg_fast_path'
    ) THEN RAISE EXCEPTION 'failed to resume differential refresh'; END IF;
END $$;
SQL
grep -Fq 'Stream table public.rev refreshed (FULL fallback:' "$log"
grep -Fq 'Stream table public.rev refreshed (DIFFERENTIAL:' "$log"
