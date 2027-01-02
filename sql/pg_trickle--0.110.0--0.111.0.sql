-- pg_trickle 0.110.0 -> 0.111.0 upgrade migration
-- Replay follows receipt order even when a later commit carries an older LSN.
-- Keep the separate unique (source_relid, lsn, data) rewind lookup intact.
DROP INDEX pgtrickle.pgt_wal_receipts_pending_idx;
CREATE INDEX pgt_wal_receipts_pending_idx
    ON pgtrickle.pgt_wal_receipts (source_relid, status, receipt_id);

-- Match the effective FULL history lookup used by update_cost_model_summary.
CREATE INDEX IF NOT EXISTS idx_hist_pgt_completed_full
    ON pgtrickle.pgt_refresh_history (pgt_id, refresh_id DESC)
    WHERE status = 'COMPLETED'
      AND end_time IS NOT NULL
      AND (action = 'FULL' OR merge_strategy_used = 'FULL')
      AND rows_inserted > 0;
