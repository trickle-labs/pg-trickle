-- pg_trickle 0.110.0 -> 0.111.0 upgrade migration
-- Replay follows receipt order even when a later commit carries an older LSN.
-- Keep the separate unique (source_relid, lsn, data) rewind lookup intact.
DROP INDEX pgtrickle.pgt_wal_receipts_pending_idx;
CREATE INDEX pgt_wal_receipts_pending_idx
    ON pgtrickle.pgt_wal_receipts (source_relid, status, receipt_id);
