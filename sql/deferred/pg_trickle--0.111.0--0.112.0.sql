-- pg_trickle 0.111.0 -> 0.112.0 (deferred)
-- Receipt order can differ from LSN order. Preserve the unique identity key.
DROP INDEX pgtrickle.pgt_wal_receipts_pending_idx;
CREATE INDEX pgt_wal_receipts_pending_idx
    ON pgtrickle.pgt_wal_receipts (source_relid, status, receipt_id);
