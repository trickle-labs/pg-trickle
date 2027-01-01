-- Run with psql -X -f in an empty disposable PostgreSQL 18 database.
-- Override the defaults individually with -v key=value. Times measure SQL only.
\set ON_ERROR_STOP on
\if :{?rows}
\else
  \set rows 10000
\endif
BEGIN;
CREATE SCHEMA pgtrickle;
SET LOCAL search_path = pgtrickle, pg_catalog;
-- Repeat at 1000000 rows. Stream 1 is recent, 2 rare, 3 has no eligible row.
CREATE TABLE pgt_stream_tables (pgt_id bigint PRIMARY KEY, defining_query_hash bigint);
INSERT INTO pgt_stream_tables SELECT i, 42 FROM generate_series(1, 103) i;
CREATE TABLE IF NOT EXISTS pgtrickle.pgt_refresh_history (
    refresh_id      BIGSERIAL PRIMARY KEY,
    pgt_id           BIGINT NOT NULL
                     REFERENCES pgtrickle.pgt_stream_tables(pgt_id) ON DELETE CASCADE,
    data_timestamp  TIMESTAMPTZ NOT NULL,
    start_time      TIMESTAMPTZ NOT NULL,
    end_time        TIMESTAMPTZ,
    action          TEXT NOT NULL
                     CHECK (action IN ('NO_DATA', 'FULL', 'DIFFERENTIAL', 'REINITIALIZE', 'SKIP')),
    rows_inserted   BIGINT DEFAULT 0,
    rows_updated    BIGINT NOT NULL DEFAULT 0,
    rows_deleted    BIGINT DEFAULT 0,
    delta_row_count BIGINT DEFAULT 0,
    merge_strategy_used TEXT,
    was_full_fallback BOOLEAN NOT NULL DEFAULT FALSE,
    refresh_reason TEXT,
    refresh_reason_detail TEXT,
    error_message   TEXT,
    status          TEXT NOT NULL
                     CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED', 'SKIPPED')),
    initiated_by    TEXT
                     CHECK (initiated_by IN ('SCHEDULER', 'MANUAL', 'INITIAL', 'SELF_MONITOR', 'SCHEDULER_FUSED', 'EXTERNAL_GRAPH')),
    freshness_deadline TIMESTAMPTZ,
    tick_watermark_lsn PG_LSN,
    fixpoint_iteration INT
    ,
    error_code      TEXT CHECK (error_code IS NULL OR error_code IN
                     ('LOCK_TIMEOUT', 'STATEMENT_TIMEOUT', 'DEADLOCK',
                      'SERIALIZATION', 'OUT_OF_MEMORY', 'CANCELLED',
                      'PERMANENT', 'UNKNOWN_RETRYABLE')),
    error_sqlstate  TEXT,
    retryable       BOOLEAN,
    -- v0.90.0: exact provenance and visibility settlement. Nullable values
    -- are deliberately not backfilled: old rows cannot prove freshness.
    duration_ms     DOUBLE PRECISION,
    source_commit_at TIMESTAMPTZ,
    visibility_xid  XID,
    visible_at      TIMESTAMPTZ,
    commit_to_visible_ms DOUBLE PRECISION,
    plan_identity   BIGINT,
    contract_generation BIGINT
);

CREATE INDEX IF NOT EXISTS idx_hist_pgt_ts ON pgtrickle.pgt_refresh_history (pgt_id, data_timestamp);
-- PERF-1: Fast lookup by (pgt_id, start_time) for self-monitoring and scheduler_overhead queries.
CREATE INDEX IF NOT EXISTS idx_hist_pgt_start ON pgtrickle.pgt_refresh_history (pgt_id, start_time);
CREATE INDEX IF NOT EXISTS idx_hist_start_time
    ON pgtrickle.pgt_refresh_history (start_time, refresh_id);
CREATE INDEX IF NOT EXISTS idx_hist_pgt_stats_window
    ON pgtrickle.pgt_refresh_history (pgt_id, start_time, status, action);
INSERT INTO pgt_refresh_history
    (pgt_id, data_timestamp, start_time, status, action, contract_generation, plan_identity)
SELECT CASE WHEN i <= 2 THEN 2 WHEN i = :rows THEN 1
            WHEN i > :rows * 0.9 THEN 2 + i % 2 ELSE 4 + i % 100 END,
       now(), now(),
       CASE WHEN i > :rows * 0.9 AND i < :rows AND i % 4 < 2 THEN 'FAILED' ELSE 'COMPLETED' END,
       CASE WHEN i > :rows * 0.9 AND i < :rows THEN 'NO_DATA' ELSE 'FULL' END,
       1, CASE WHEN i = 2 THEN 99 ELSE 42 END
FROM generate_series(1, :rows) i ORDER BY i;
ANALYZE pgt_stream_tables;

-- Repeat each prepared statement with the same parameters as EXPLAIN.
CREATE FUNCTION sample_p95(stmt text) RETURNS double precision
LANGUAGE plpgsql AS $$
DECLARE
    started timestamptz;
    samples double precision[] := '{}';
BEGIN
    FOR i IN 1..30 LOOP
        started := clock_timestamp();
        EXECUTE stmt;
        samples := array_append(samples, 1000 * extract(epoch FROM clock_timestamp() - started)::float8);
    END LOOP;
    RETURN (SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) FROM unnest(samples) t(ms));
END
$$;

\echo Baseline
ANALYZE pgt_refresh_history;
PREPARE reconciled AS
SELECT COALESCE((SELECT contract_generation = $2 AND
plan_identity = (SELECT defining_query_hash FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1) AND
(action = 'REINITIALIZE' OR merge_strategy_used IN
('explicit_dml_reconciled', 'explicit_dml_exact_join', 'reconciliation_delta'))
FROM pgtrickle.pgt_refresh_history
WHERE pgt_id = $1 AND status = 'COMPLETED' AND action <> 'NO_DATA'
ORDER BY refresh_id DESC LIMIT 1), false);
EXPLAIN (ANALYZE, BUFFERS) EXECUTE reconciled(1, 1);
SELECT sample_p95('EXECUTE reconciled(1, 1)') AS reconciled_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE reconciled(2, 1);
SELECT sample_p95('EXECUTE reconciled(2, 1)') AS reconciled_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE reconciled(3, 1);
SELECT sample_p95('EXECUTE reconciled(3, 1)') AS reconciled_p95_ms;
DEALLOCATE reconciled;
PREPARE exact_join AS
SELECT h.action, h.merge_strategy_used, h.contract_generation,
h.plan_identity = st.defining_query_hash AS identity_matches
FROM pgtrickle.pgt_refresh_history h
JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
WHERE h.pgt_id = $1 AND h.status = 'COMPLETED' AND h.action <> 'NO_DATA'
ORDER BY refresh_id DESC LIMIT 1;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE exact_join(1);
SELECT sample_p95('EXECUTE exact_join(1)') AS exact_join_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE exact_join(2);
SELECT sample_p95('EXECUTE exact_join(2)') AS exact_join_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE exact_join(3);
SELECT sample_p95('EXECUTE exact_join(3)') AS exact_join_p95_ms;
DEALLOCATE exact_join;
SAVEPOINT measure;
EXPLAIN (ANALYZE, BUFFERS, WAL)
INSERT INTO pgt_refresh_history (pgt_id, data_timestamp, start_time, status, action)
SELECT 1, now(), now(), 'RUNNING', 'DIFFERENTIAL' FROM generate_series(1, 1000);
EXPLAIN (ANALYZE, BUFFERS, WAL)
UPDATE pgt_refresh_history SET status = 'COMPLETED' WHERE status = 'RUNNING';
EXPLAIN (ANALYZE, BUFFERS, WAL)
DELETE FROM pgt_refresh_history WHERE refresh_id <= 1000;
ROLLBACK TO measure;

\echo Candidate
\ir ../../../sql/deferred/join_baseline.sql
ANALYZE pgt_refresh_history;
PREPARE reconciled AS
SELECT COALESCE((SELECT contract_generation = $2 AND
plan_identity = (SELECT defining_query_hash FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1) AND
(action = 'REINITIALIZE' OR merge_strategy_used IN
('explicit_dml_reconciled', 'explicit_dml_exact_join', 'reconciliation_delta'))
FROM pgtrickle.pgt_refresh_history
WHERE pgt_id = $1 AND status = 'COMPLETED' AND action <> 'NO_DATA'
ORDER BY refresh_id DESC LIMIT 1), false);
EXPLAIN (ANALYZE, BUFFERS) EXECUTE reconciled(1, 1);
SELECT sample_p95('EXECUTE reconciled(1, 1)') AS reconciled_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE reconciled(2, 1);
SELECT sample_p95('EXECUTE reconciled(2, 1)') AS reconciled_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE reconciled(3, 1);
SELECT sample_p95('EXECUTE reconciled(3, 1)') AS reconciled_p95_ms;
DEALLOCATE reconciled;
PREPARE exact_join AS
SELECT h.action, h.merge_strategy_used, h.contract_generation,
h.plan_identity = st.defining_query_hash AS identity_matches
FROM pgtrickle.pgt_refresh_history h
JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
WHERE h.pgt_id = $1 AND h.status = 'COMPLETED' AND h.action <> 'NO_DATA'
ORDER BY refresh_id DESC LIMIT 1;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE exact_join(1);
SELECT sample_p95('EXECUTE exact_join(1)') AS exact_join_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE exact_join(2);
SELECT sample_p95('EXECUTE exact_join(2)') AS exact_join_p95_ms;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE exact_join(3);
SELECT sample_p95('EXECUTE exact_join(3)') AS exact_join_p95_ms;
-- All timestamps tie. The newer mismatched FULL must invalidate the old proof.
CREATE TEMP TABLE rare AS EXECUTE exact_join(2);
CREATE TEMP TABLE absent AS EXECUTE exact_join(3);
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM rare WHERE action = 'FULL' AND NOT identity_matches) THEN
        RAISE EXCEPTION 'obsolete proof selected';
    END IF;
    IF EXISTS (SELECT FROM absent) THEN
        RAISE EXCEPTION 'ineligible history admitted';
    END IF;
END
$$;
DEALLOCATE exact_join;
SAVEPOINT measure;
EXPLAIN (ANALYZE, BUFFERS, WAL)
INSERT INTO pgt_refresh_history (pgt_id, data_timestamp, start_time, status, action)
SELECT 1, now(), now(), 'RUNNING', 'DIFFERENTIAL' FROM generate_series(1, 1000);
EXPLAIN (ANALYZE, BUFFERS, WAL)
UPDATE pgt_refresh_history SET status = 'COMPLETED' WHERE status = 'RUNNING';
EXPLAIN (ANALYZE, BUFFERS, WAL)
DELETE FROM pgt_refresh_history WHERE refresh_id <= 1000;
ROLLBACK TO measure;
ROLLBACK;
