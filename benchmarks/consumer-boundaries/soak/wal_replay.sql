-- #1931. Vary sources (1..64), acknowledged rows per source, pending depth,
-- transaction length (>= 2), poll limit and indexed=off/on independently.
-- psql -X -v sources=8 -v ack=1000 -v depth=10000 -v txn=32 -v poll=10 -v indexed=on -f wal_replay.sql
-- Use a disposable database with the candidate extension installed.
-- Always supply explicit IDs to avoid advancing extension sequences.
\set ON_ERROR_STOP on
BEGIN;
CREATE SCHEMA pgt_lookup_bench;
SET LOCAL search_path = pgt_lookup_bench, pg_catalog;
CREATE TABLE receipts (LIKE pgtrickle.pgt_wal_receipts INCLUDING DEFAULTS INCLUDING INDEXES);
SELECT indexrelid::regclass AS candidate FROM pg_index
WHERE indrelid = 'receipts'::regclass
  AND pg_get_indexdef(indexrelid) LIKE '%(source_relid, status, receipt_id)'
\gset
\if :indexed
    \echo Keeping :candidate
\else
    DROP INDEX :candidate;
    CREATE INDEX old_pending ON receipts (source_relid, status, lsn, receipt_id);
\endif
EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF)
INSERT INTO receipts (receipt_id, source_relid, slot_name, lsn, data, status)
SELECT (n + :ack - 1)::bigint * :sources + s, s::oid, 'slot_' || s,
       '0/0'::pg_lsn + (:ack + :depth + 1 - n)::numeric,
       CASE WHEN n % :txn = 0 THEN 'COMMIT ' || n ELSE 'change ' || n END,
       CASE WHEN n <= 0 THEN 'ACKNOWLEDGED' ELSE 'RECEIVED' END
FROM generate_series(1 - :ack, :depth) n CROSS JOIN generate_series(1, :sources) s
ORDER BY n, s;
ANALYZE receipts;
SELECT pg_indexes_size('receipts');
EXPLAIN (ANALYZE, BUFFERS)
SELECT CASE WHEN data LIKE 'COMMIT %' THEN 0 ELSE (
    SELECT count(*) FROM receipts
    WHERE source_relid = 1 AND slot_name = 'slot_1' AND status = 'RECEIVED'
) END FROM receipts
WHERE source_relid = 1 AND slot_name = 'slot_1' AND status = 'RECEIVED'
ORDER BY receipt_id DESC LIMIT 1;
EXPLAIN (ANALYZE, BUFFERS)
WITH cutoff AS (
    SELECT receipt_id FROM receipts WHERE source_relid = 1 AND status = 'RECEIVED'
    AND receipt_id >= 0 ORDER BY receipt_id LIMIT :poll
), boundary AS (
    SELECT receipt_id FROM receipts WHERE source_relid = 1 AND status = 'RECEIVED'
    AND receipt_id >= (SELECT max(receipt_id) FROM cutoff) AND data LIKE 'COMMIT %'
    ORDER BY receipt_id LIMIT 1
)
SELECT receipt_id, slot_name, lsn::text, source_xid::text, data, source_change
FROM receipts WHERE source_relid = 1 AND status = 'RECEIVED' AND receipt_id >= 0
AND receipt_id <= (SELECT receipt_id FROM boundary) ORDER BY receipt_id;
EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF)
UPDATE receipts SET status = 'APPLIED' WHERE source_relid = 1 AND status = 'RECEIVED'
AND receipt_id <= (:ack + (:poll + :txn - 1) / :txn * :txn)::bigint * :sources;
ROLLBACK;
