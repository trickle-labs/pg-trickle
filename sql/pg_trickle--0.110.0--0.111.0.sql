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

-- Indexes depend automatically on their table columns. Check extension
-- membership on the table and require both original column dependencies.
-- Serialize the catalog check and DROP with concurrent table/index DDL.
DO $drop_duplicate$
BEGIN
    IF pg_catalog.to_regclass('pgtrickle.pgt_output_delta_batches_pgt_token_idx') IS NULL THEN
        RETURN;
    END IF;

    LOCK TABLE ONLY pgtrickle.pgt_output_delta_batches IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
        JOIN pg_catalog.pg_class tbl ON tbl.oid = i.indrelid
        JOIN pg_catalog.pg_constraint pk ON pk.conrelid = tbl.oid AND pk.contype = 'p'
        JOIN pg_catalog.pg_index p ON p.indexrelid = pk.conindid
        JOIN pg_catalog.pg_class pk_idx ON pk_idx.oid = p.indexrelid
        JOIN pg_catalog.pg_depend member ON member.classid = 'pg_catalog.pg_class'::regclass
            AND member.objid = tbl.oid AND member.objsubid = 0 AND member.deptype = 'e'
            AND member.refclassid = 'pg_catalog.pg_extension'::regclass
        JOIN pg_catalog.pg_extension ext ON ext.oid = member.refobjid
        WHERE ext.extname = 'pg_trickle'
          AND tbl.oid = 'pgtrickle.pgt_output_delta_batches'::regclass
          AND idx.oid = pg_catalog.to_regclass('pgtrickle.pgt_output_delta_batches_pgt_token_idx')
          AND idx.relkind = 'i' AND idx.reloptions IS NULL
          AND idx.reltablespace = pk_idx.reltablespace
          AND pg_catalog.obj_description(idx.oid, 'pg_class') IS NULL
          AND p.indisprimary AND p.indisvalid AND p.indisready AND p.indislive
          AND i.indisvalid AND i.indisready AND i.indislive
          AND NOT i.indisunique AND NOT i.indisclustered AND NOT i.indisreplident
          AND i.indkey = p.indkey AND i.indclass = p.indclass
          AND i.indcollation = p.indcollation AND i.indoption = p.indoption
          AND idx.relam = pk_idx.relam AND idx.relam = (
              SELECT oid FROM pg_catalog.pg_am WHERE amname = 'btree'
          )
          AND i.indnatts = 2 AND i.indnkeyatts = 2 AND i.indpred IS NULL AND i.indexprs IS NULL
          AND i.indoption[0] = 0 AND i.indoption[1] = 0
          AND EXISTS (
              SELECT 1 FROM pg_catalog.pg_attribute a
              WHERE a.attrelid = tbl.oid AND a.attnum = i.indkey[0] AND a.attname = 'pgt_id'
          )
          AND EXISTS (
              SELECT 1 FROM pg_catalog.pg_attribute a
              WHERE a.attrelid = tbl.oid AND a.attnum = i.indkey[1] AND a.attname = 'batch_token'
          )
          AND (SELECT count(DISTINCT d.refobjsubid) FROM pg_catalog.pg_depend d
               WHERE d.classid = 'pg_catalog.pg_class'::regclass AND d.objid = idx.oid
                 AND d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = tbl.oid
                 AND d.deptype = 'a' AND d.refobjsubid IN (i.indkey[0], i.indkey[1])) = 2
          AND NOT EXISTS (
              SELECT 1 FROM pg_catalog.pg_depend d
              WHERE d.classid = 'pg_catalog.pg_class'::regclass AND d.objid = idx.oid
                AND d.deptype <> 'a'
          )
          AND NOT EXISTS (
              SELECT 1 FROM pg_catalog.pg_depend d
              WHERE d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = idx.oid
          )
    ) THEN
        DROP INDEX pgtrickle.pgt_output_delta_batches_pgt_token_idx RESTRICT;
    END IF;
END
$drop_duplicate$;
