# Backup and Restore

pg_trickle supports physical PostgreSQL backups directly and validates durable
stream-table state after restore, promotion, and cloning. Logical dumps retain
the durable configuration, but restored database identity, relation OIDs,
frontiers, and CDC infrastructure are not trusted until the v0.92 recovery
checks pass.

This page walks through the recommended workflows, the gotchas, and
how the [Snapshots](SNAPSHOTS.md) API fits in.

> **TL;DR.** Check the restored capture owner, slots and frontiers before
> accepting writes. `pg_basebackup` omits replication slots. Logical restores start
> quarantined when their database identity changes; explicitly adopt the
> database and protected-rebuild affected stream tables. Snapshots are
> provenance-checked derived data, not a backup replacement.

---

## Choosing the right tool

| Tool | Best for | Notes |
|---|---|---|
| **pgBackRest / WAL-G / pg_basebackup** | Production backup & PITR | Validate capture state and any required WAL slots before resuming |
| **`pg_dump` / `pg_restore`** | Source-data copies and schema migration | Stream-table refresh remains disabled after restore; recreate stream tables |
| **Stream-table [snapshots](SNAPSHOTS.md)** | Replica bootstrap, archival of derived state, fast rollback of one stream table | Not a substitute for a real backup |

---

## Physical backups (pgBackRest, pg_basebackup, WAL-G)

Physical backups preserve logged source data, stream-table storage, the
`pgtrickle.*` catalog and logged change buffers. Check which files your
backup tool includes. The [PostgreSQL 18 base backup protocol](https://www.postgresql.org/docs/18/protocol-replication.html)
copies `pg_replslot` as an empty directory. Even a `pg_basebackup` copy
that passes `pg_verifybackup` will need recovery for streams using WAL CDC.

**Restore procedure:**

1. Restore the data directory exactly as you would for any
   PostgreSQL database.
2. Keep application traffic stopped. Start PostgreSQL with
   [`pg_trickle.enabled = off`](CONFIGURATION.md#pg_trickleenabled) effective
   for each database scheduler. Check for database overrides. A session-local
   `SET` in the validation client does not pause automatic refreshes.
3. In each restored database using pg_trickle, check capture ownership,
   required slots and source frontiers.

   ```sql
   SELECT pgtrickle.capture_instance_status();
   SELECT pgtrickle.validate_recovery();
   ```

4. Read the top-level `status` in the JSON report. Resume the scheduler
   and application writes only after the report is `SAFE`. A promoted or
   point-in-time-restored cluster may require protected reinitialization when
   the recoverable WAL position is behind a persisted frontier.

**Point-in-time recovery (PITR).** Choose a target after the base backup
finished. Keep a [continuous WAL archive](https://www.postgresql.org/docs/18/continuous-archiving.html)
through that target. PostgreSQL can recycle segments in the source
cluster's `pg_wal` even when the backup itself passes `pg_verifybackup`.
Rehearse the restore on an isolated copy before relying on it.

The recovery validator compares each
persisted frontier with the restored WAL position. If the frontier is ahead,
the affected stream table is suspended with `RECOVERY_FRONTIER_UNPROVEN` and
must be protected-rebuilt; it is never replayed from an unproven position.

**WAL CDC slots after restore.** If a WAL slot is missing or has lost required
history, `validate_recovery()` reports `CDC_SLOT_MISSING` or
`CDC_WAL_UNAVAILABLE` and suspends the affected stream tables. Recreate the
capture state and protected-rebuild before resuming; the scheduler does not
silently switch to a new frontier.

---

## Logical backups (`pg_dump` / `pg_restore`)

`pg_dump` produces a portable SQL script (or directory archive) from one
consistent database snapshot. Changes committed after that snapshot are not in
the archive. Durable pg_trickle configuration and registered dependency/CDC
catalog rows are included according to the extension's
`pg_extension_config_dump` policy. Those rows retain source-cluster identities
and are not trusted after restore. The private window-state registry is
excluded, and restore does not certify the remaining state automatically.
Filtered or source-only dumps do not preserve an existing stream table's CDC
and consumer state as a supported resume contract.

For a PostgreSQL target without TimescaleDB, restore pre-data, data, then
post-data. With PostgreSQL 18.7, custom archives do not expose foreign-key
ordering dependencies between extension configuration table data items to
parallel `pg_restore`. Restore the data section with one job; pre-data and
post-data can remain parallel. For TimescaleDB targets, use the separate
single-worker procedure below: TimescaleDB documents that `pg_restore -j` does
not correctly restore its catalogs.

### Recommended workflow

Use a dedicated destination PostgreSQL instance for logical restore. Before
restoring, remove `pg_trickle` from that instance's effective
`shared_preload_libraries` setting, preserving any other required libraries,
and restart PostgreSQL. The restart stops existing workers; without preload,
the launcher is not registered. Changing the setting requires a restart, and
terminating a scheduler alone is insufficient because the launcher can start a
replacement. `pg_trickle.enabled = off` prevents scheduled refreshes but does
not prevent scheduler startup recovery and maintenance.

After the restart, check the effective setting and confirm there are no
pg_trickle workers before restoring:

```sql
SHOW shared_preload_libraries;
SELECT pg_postmaster_start_time();
SELECT backend_type, count(*)
FROM pg_stat_activity
WHERE backend_type LIKE 'pg_trickle%'
GROUP BY backend_type;
```

The setting must omit `pg_trickle` and the worker query must return no rows.
Keep the instance isolated from application writes, external refresh jobs, and
unrelated manual stream-table operations until recovery and validation are complete.
Use the destination's normal configuration-management and restart procedure;
configuration precedence can override a change, so verify the effective
setting after restarting.

Before the dump, save the stream-table definitions and dependency order as
described in the recreation workflow below. In this example, set
`SOURCE_HOST`, `SOURCE_PORT`, `DEST_HOST`, and `DEST_PORT` for the two servers;
use suitable PostgreSQL credentials for each connection.

```bash
# Dump the source and restore into a fresh database on the quiescent destination
pg_dump --host="$SOURCE_HOST" --port="$SOURCE_PORT" --format=custom --file=mydb.dump mydb && \
createdb --host="$DEST_HOST" --port="$DEST_PORT" mydb_restored && \
pg_restore --host="$DEST_HOST" --port="$DEST_PORT" --exit-on-error --dbname=mydb_restored --jobs=4 --section=pre-data mydb.dump && \
pg_restore --host="$DEST_HOST" --port="$DEST_PORT" --exit-on-error --dbname=mydb_restored --jobs=1 --section=data mydb.dump && \
pg_restore --host="$DEST_HOST" --port="$DEST_PORT" --exit-on-error --dbname=mydb_restored --jobs=4 --section=post-data mydb.dump
```

### TimescaleDB hypertable restore

Follow TimescaleDB's
[logical backup and restore procedure](https://www.tigerdata.com/docs/deploy/self-hosted/backup-and-restore/logical-backup).
Install the same TimescaleDB version used by the source before restoring; the
dump does not select the extension version for the target. Create the target
database first, install TimescaleDB there, call `timescaledb_pre_restore()`,
run one `pg_restore` process without `-j`, then call `timescaledb_post_restore()`.
Before `pg_restore`, remove `pg_trickle` from the destination's effective
`shared_preload_libraries`, restart PostgreSQL, and verify both that the setting
omits pg_trickle and that no pg_trickle worker is running. A database-level
`pg_trickle.enabled = off` setting only disables scheduled refreshes; it does
not suppress startup recovery or maintenance and is not a restore safety fence.
Keep the worker disabled through `timescaledb_post_restore()`. Then restore the
destination's intended preload list, including pg_trickle, restart PostgreSQL,
and perform identity validation and explicit recovery while application writes
remain stopped. The repository's compressed-hypertable witness uses this
sequence and a full custom archive.

```bash
pg_dump --format=custom --file=timescaledb.dump "$SOURCE_DB"
createdb mydb_restored
# Before this step, remove pg_trickle from the destination's effective
# shared_preload_libraries, restart PostgreSQL, and verify no pg_trickle worker.
psql -X -v ON_ERROR_STOP=1 -d postgres \
  -c "ALTER DATABASE mydb_restored SET pg_trickle.enabled = off"
psql -X -v ON_ERROR_STOP=1 -d mydb_restored \
  -c "CREATE EXTENSION IF NOT EXISTS timescaledb" \
  -c "SELECT timescaledb_pre_restore()"
pg_restore --exit-on-error --dbname=mydb_restored timescaledb.dump
psql -X -v ON_ERROR_STOP=1 -d mydb_restored \
  -c "SELECT timescaledb_post_restore()"
# Restore the destination's intended shared_preload_libraries, including
# pg_trickle, and restart PostgreSQL before running capture recovery below.
```

Do not use `pg_restore --create` for this procedure: TimescaleDB must already
be installed in the target database before the restore hook runs. If restore
fails, keep application traffic and pg_trickle scheduling stopped and rebuild
the target from a clean database; do not accept a partially restored target.
After `timescaledb_post_restore()`, inspect `pgtrickle.pgt_status()` and
`pgtrickle.validate_recovery()`. A logical clone is quarantined until an
operator adopts it with `pgtrickle.recover_capture_instance()`. Restored
frontiers and change-buffer rows may be present in the archive, but they do
not prove capture continuity. If relation OIDs changed, recreate the stream
table DAG from its exported definitions, rebuild capture triggers, perform
protected baseline refreshes, and compare exact results before enabling
pg_trickle or returning writes. Changes made on the source after the dump
snapshot require a separate, verified catch-up procedure before cutover.

Stop and investigate if the dump, database creation, or any restore section
fails; do not continue recovery against a partially restored database.

After all restore sections complete, check the capture owner against the
current database identity:

```sql
-- Inspect durable configuration and reconciliation state
SELECT * FROM pgtrickle.pgt_status();
SELECT pgtrickle.capture_instance_status();
SELECT pgtrickle.validate_recovery();
```

If the database identity changed, run the explicit superuser adoption command:

```sql
SELECT pgtrickle.recover_capture_instance();
```

Adoption does not remap source relation OIDs. If a logical restore changed those
OIDs, recreate the stream-table DAG from saved definitions. Neither
`repair_stream_table()` nor `reinitialize_stream_table()` repairs that mapping.
Reinitialization is suitable only when the registered relations still identify
the intended source tables.

### Supported logical-restore recreation workflow

**Check for sealed history before dropping anything.** On the source,
inspect `sealed_ranges` from
[`pgtrickle.get_stream_table_partition_retention(name)`](SQL_REFERENCE.md#pgtrickleget_stream_table_partition_retention)
for each stream with a `RETAIN` policy. If any ranges are sealed, stop here.
Dropping and recreating the stream discards aggregates for removed partitions.
The surviving source rows cannot reconstruct them. Use a tested physical
backup or recover the complete raw history first. See
[partition retention](tutorials/PARTITIONED_TABLES.md).

Run this with application writes and scheduling stopped. Export each definition
before the dump; `export_definition()` includes the configured create and alter
options:

```sql
SELECT pgt_id,
       pgt_schema || '.' || pgt_name AS stream_table,
       pgtrickle.export_definition(pgt_schema || '.' || pgt_name) AS ddl
FROM pgtrickle.pgt_stream_tables
ORDER BY pgt_id;
```

Recreate a multi-level DAG in dependency order. The following query produces
that order for an acyclic graph; it must return every stream table. A missing
row means the graph contains a cycle and needs a manual, cycle-specific plan.

```sql
WITH RECURSIVE edges AS (
    SELECT d.pgt_id AS downstream_id, upstream.pgt_id AS upstream_id
    FROM pgtrickle.pgt_dependencies d
    JOIN pgtrickle.pgt_stream_tables upstream
      ON upstream.pgt_relid = d.source_relid
    WHERE d.source_type = 'STREAM_TABLE'
), walk(pgt_id, depth) AS (
    SELECT st.pgt_id, 0
    FROM pgtrickle.pgt_stream_tables st
    WHERE NOT EXISTS (
        SELECT 1 FROM edges e WHERE e.downstream_id = st.pgt_id
    )
  UNION ALL
    SELECT e.downstream_id, w.depth + 1
    FROM walk w
    JOIN edges e ON e.upstream_id = w.pgt_id
), order_by_dependency AS (
    SELECT pgt_id, max(depth) AS depth
    FROM walk
    GROUP BY pgt_id
)
SELECT st.pgt_schema || '.' || st.pgt_name AS stream_table,
       o.depth
FROM order_by_dependency o
JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
ORDER BY o.depth, st.pgt_id;
```

After `pg_restore` and explicit adoption, drop all restored stream tables in
the reverse order returned above (use `bulk_drop_stream_tables()` or
`exec_stream_ddl()`; `DROP STREAM TABLE` is pg_trickle syntax, not PostgreSQL
syntax). Then execute each saved `export_definition()` SQL script verbatim in
PostgreSQL in the forward dependency order (each exported script already drops
any existing target via `pgtrickle.drop_stream_table()` if present before
running `pgtrickle.create_stream_table()` and any `pgtrickle.alter_stream_table()`
calls). Rebuild capture, refresh recreated tables in dependency order when
needed (for example, when a saved definition uses `initialize => false`), and
validate:

```sql
SELECT pgtrickle.rebuild_cdc_triggers();
SELECT pgtrickle.validate_recovery();
SELECT pgtrickle.pgt_status();
```

Only resume application writes and scheduling after recovery reports `SAFE` and
each recreated stream table matches its defining query. This deliberately
rebuilds frontiers and CDC state instead of guessing how old OIDs map to new
relations.

After those checks, remove the temporary database-level worker override and
restore the destination's intended `shared_preload_libraries` configuration:

```sql
ALTER DATABASE mydb_restored RESET pg_trickle.enabled;
```

Reconnect to `mydb_restored`, restart PostgreSQL after restoring
`shared_preload_libraries`, and verify the effective `pg_trickle.enabled`
setting and worker health before returning application traffic. If the
destination intentionally uses a database-level `pg_trickle.enabled` value,
set that value instead of resetting it. A `SAFE` recovery report alone does
not prove that an uninitialized recreated table already contains the query
result.

Do not guess from similarly named relations or reuse the source database's
capture slots and frontiers.

### What `pg_dump` does and does not capture

| Object | Captured by `pg_dump`? |
|---|---|
| Source tables (your data) | ✅ |
| Stream-table storage (your derived data) | ✅ |
| Durable `pgtrickle.*` configuration | ✅ |
| Dependency and CDC registries | ✅ — validated before resume |
| CDC trigger definitions | Not a supported resume contract; do not trust after restore |
| `pgtrickle_changes.*` change buffers | Not a supported resume contract; do not trust after restore |
| `pgt_stream_tables.window_strategy` | ✅ |
| `pgt_window_states` rows and private window state | ✕ — derived and excluded; v0.89 production plans create none |
| WAL replication slots (WAL CDC mode) | ✕ — missing slots require protected recovery |
| Refresh history and runtime summaries | ✕ — operational history is excluded |

`pgt_window_states` uses an always-false `pg_extension_config_dump` filter.
Logical restore therefore cannot reuse relation OIDs from the source cluster.
The durable `window_strategy` plan remains available for diagnostics. Every
v0.89 window plan is runtime-disabled, and restored stream-table refresh stays
blocked until identity, CDC infrastructure, and frontier validation succeed.

---

## Stream-table snapshots vs. backups

[Snapshots](SNAPSHOTS.md) are an **application-level**
mechanism for capturing the contents of *one* stream table at a
*chosen* point. They are great for:

- Bootstrapping a replica without re-running a slow full refresh.
- Archiving a slowly-changing dimension daily.
- Rolling one stream table back after a defining-query mistake.

They are **not** a backup of your database. Use them in addition to,
not instead of, pgBackRest / `pg_dump`.

A reasonable production posture:

- Daily pgBackRest backup.
- Snapshots of your most important stream tables on the cadence
  that matches your business RPO.
- WAL retention sized to PITR window.

---

## Backup and restore on Kubernetes (CNPG)

CloudNativePG handles backup orchestration via Barman / object
storage. pg_trickle is fully compatible:

- Use `Cluster.spec.backup` exactly as you would for any other
  PG cluster.
- After a `Cluster.spec.bootstrap.recovery` operation, the pg_trickle launcher
  starts normally, but run `capture_instance_status()` and
  `validate_recovery()` before resuming application writes.
- For very large stream tables, consider taking pre-backup
  snapshots and restoring them on the new cluster to skip an
  initial full refresh.

See [CloudNativePG integration](integrations/cloudnativepg.md).

---

## Disaster-recovery checklist

- [ ] Backup tool of choice configured (pgBackRest / WAL-G / CNPG /
      managed service).
- [ ] WAL retention window ≥ your PITR target.
- [ ] If using WAL CDC: alerting on
      `pg_trickle.slot_lag_critical_threshold_mb`.
- [ ] Periodic snapshot of business-critical stream tables.
- [ ] Documented logical-restore procedure tested with changed relation OIDs,
      explicit ownership adoption, protected reinitialization, and post-restore
      DML.
- [ ] Off-site copy of backups (managed service, S3 with
      cross-region replication, etc.).
- [ ] Monitoring on `pgtrickle.pgt_refresh_history` for restore
      drift.

---

**See also:**
[Snapshots](SNAPSHOTS.md) ·
[High Availability and Replication](HA_AND_REPLICATION.md) ·
[CloudNativePG integration](integrations/cloudnativepg.md) ·
[Capacity Planning](CAPACITY_PLANNING.md)
