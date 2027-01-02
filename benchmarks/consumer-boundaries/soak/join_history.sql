-- #1959. Repeat with indexed=off/on, rows=10000/1000000.
-- psql -X -v indexed=on -v rows=10000 -f join_history.sql
-- Use a disposable database with the candidate extension installed.
-- Always supply explicit IDs to avoid advancing extension sequences.
\set ON_ERROR_STOP on
BEGIN;
CREATE SCHEMA pgt_lookup_bench;
SET LOCAL search_path = pgt_lookup_bench, pg_catalog;
CREATE TABLE history (LIKE pgtrickle.pgt_refresh_history INCLUDING DEFAULTS INCLUDING INDEXES);
SELECT indexrelid::regclass AS candidate FROM pg_index
WHERE indrelid = 'history'::regclass
  AND pg_get_expr(indpred, indrelid) = (
      SELECT pg_get_expr(indpred, indrelid) FROM pg_index
      WHERE indexrelid = 'pgtrickle.idx_hist_pgt_latest_change'::regclass)
\gset
\if :indexed
    \echo Keeping :candidate
\else
    DROP INDEX :candidate;
\endif
CREATE TABLE streams (pgt_id bigint PRIMARY KEY, defining_query_hash bigint);
INSERT INTO streams SELECT n, 42 FROM generate_series(1, 65) n;
ANALYZE streams;
-- Stream 1 has a recent proof, 2 has a long failed/idle tail, 65 has no history.
EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF)
INSERT INTO history (refresh_id, pgt_id, data_timestamp, start_time, action,
                     status, contract_generation, plan_identity)
SELECT n, CASE WHEN n = :rows THEN 1 WHEN n % 4 = 0 THEN 2 ELSE 3 + n % 62 END,
       now(), now(), CASE WHEN n % 8 = 0 AND n > 4 THEN 'NO_DATA' ELSE 'FULL' END,
       'RUNNING', 1, 42
FROM generate_series(1, :rows) n;
EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF)
UPDATE history SET status = CASE WHEN pgt_id = 2 AND refresh_id > 4
    AND action <> 'NO_DATA' THEN 'FAILED' ELSE 'COMPLETED' END;
ANALYZE history;
SELECT pg_indexes_size('history');
PREPARE exact_lookup(bigint) AS
SELECT h.action, h.merge_strategy_used, h.contract_generation,
       h.plan_identity = st.defining_query_hash
FROM history h JOIN streams st USING (pgt_id)
WHERE h.pgt_id = $1 AND h.status = 'COMPLETED' AND h.action <> 'NO_DATA'
ORDER BY refresh_id DESC LIMIT 1;
PREPARE reconciled_lookup(bigint, bigint) AS
SELECT COALESCE((SELECT contract_generation = $2 AND
    plan_identity = (SELECT defining_query_hash FROM streams WHERE pgt_id = $1) AND
    (action = 'REINITIALIZE' OR merge_strategy_used IN
     ('explicit_dml_reconciled', 'explicit_dml_exact_join', 'reconciliation_delta'))
    FROM history WHERE pgt_id = $1 AND status = 'COMPLETED' AND action <> 'NO_DATA'
    ORDER BY refresh_id DESC LIMIT 1), false);
SELECT format('EXPLAIN (ANALYZE, BUFFERS) EXECUTE exact_lookup(%s)', id),
       format('EXPLAIN (ANALYZE, BUFFERS) EXECUTE reconciled_lookup(%s, 1)', id)
FROM (VALUES (1), (2), (65)) cases(id)
\gexec
DEALLOCATE exact_lookup;
DEALLOCATE reconciled_lookup;
EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF)
DELETE FROM history WHERE refresh_id <= :rows / 10;
ROLLBACK;
