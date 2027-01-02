-- pg_trickle 0.111.0 -> 0.112.0 (deferred)
CREATE INDEX IF NOT EXISTS idx_hist_pgt_latest_change
    ON pgtrickle.pgt_refresh_history (pgt_id, refresh_id DESC)
    WHERE status = 'COMPLETED' AND action <> 'NO_DATA';

-- Match the effective FULL sample filter in update_cost_model_summary.
CREATE INDEX IF NOT EXISTS idx_hist_pgt_completed_full
    ON pgtrickle.pgt_refresh_history (pgt_id, refresh_id DESC)
    WHERE status = 'COMPLETED'
      AND end_time IS NOT NULL
      AND (action = 'FULL' OR merge_strategy_used = 'FULL')
      AND rows_inserted > 0;
