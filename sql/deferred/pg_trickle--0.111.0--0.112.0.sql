-- pg_trickle 0.111.0 -> 0.112.0 (deferred)
CREATE INDEX IF NOT EXISTS idx_hist_pgt_latest_change
    ON pgtrickle.pgt_refresh_history (pgt_id, refresh_id DESC)
    WHERE status = 'COMPLETED' AND action <> 'NO_DATA';
