-- #1875. Run on a disposable PostgreSQL candidate database with pg_trickle.
-- Replay with indexed=on/off and full_every=0 (no FULL) or 100 (mixed).
-- psql -X -v indexed=on -v full_every=0 -f full_history.sql
-- This isolates history writes and the inner lookup. Use sustained.sh for
-- end-to-end latency. The logged clone and its indexes roll back at the end.
\set ON_ERROR_STOP on
BEGIN;
CREATE SCHEMA pgt_full_history_bench;
SET LOCAL search_path = pgt_full_history_bench, pg_catalog;
CREATE TABLE history (LIKE pgtrickle.pgt_refresh_history INCLUDING DEFAULTS INCLUDING INDEXES);

-- LIKE generates new names. Require exactly one matching partial index on
-- the clone before changing the baseline. Never drop an extension index.
SELECT i.indexrelid::regclass AS sample_index
FROM pg_index i
JOIN pg_index original ON original.indexrelid =
    'pgtrickle.idx_hist_pgt_completed_full'::regclass
WHERE i.indrelid = 'history'::regclass
  AND pg_get_expr(i.indpred, i.indrelid) =
      pg_get_expr(original.indpred, original.indrelid)
\gset
\if :indexed
    \echo Keeping :sample_index
\else
    DROP INDEX :sample_index;
\endif

-- Set refresh_id explicitly so the original BIGSERIAL sequence is untouched.
EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF)
INSERT INTO history (refresh_id, pgt_id, data_timestamp, start_time, action, status)
SELECT n, 1, ts, ts,
       CASE WHEN n % NULLIF(:full_every, 0) = 0 THEN 'FULL' ELSE 'DIFFERENTIAL' END,
       'RUNNING'
FROM generate_series(1, 30500) n
CROSS JOIN LATERAL (SELECT now() - (30501 - n) * interval '1 second' AS ts) t;

EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF)
UPDATE history
SET status = 'COMPLETED', end_time = start_time + interval '10 ms',
    rows_inserted = 1, delta_row_count = 1,
    merge_strategy_used = CASE WHEN action = 'FULL' THEN 'FULL' ELSE 'delete_insert' END;
ANALYZE history;
SELECT pg_relation_size('history') AS heap_bytes, pg_indexes_size('history') AS index_bytes;
\if :indexed
    SELECT pg_relation_size(:'sample_index'::regclass) AS full_index_bytes;
\endif

EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT avg(full_ms)
FROM (
    SELECT extract(epoch FROM (h.end_time - h.start_time)) * 1000.0 AS full_ms
    FROM history h
    WHERE h.pgt_id = 1
      AND h.status = 'COMPLETED'
      AND h.end_time IS NOT NULL
      AND h.start_time >= now() - interval '1 day'
      AND (h.action = 'FULL' OR h.merge_strategy_used = 'FULL')
      AND h.rows_inserted > 0
    ORDER BY h.refresh_id DESC
    LIMIT 5
) recent_full;
ROLLBACK;
