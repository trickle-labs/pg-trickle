-- Fold into the 0.111.0 -> 0.112.0 migration before packaging.
-- Choose the latest eligible row before evaluating its proof.
CREATE INDEX IF NOT EXISTS idx_hist_latest_baseline
    ON pgtrickle.pgt_refresh_history (pgt_id, refresh_id DESC)
    WHERE status = 'COMPLETED' AND action <> 'NO_DATA';
