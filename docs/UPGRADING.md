# Upgrading pg_trickle

This guide covers upgrading pg_trickle from one version to another.

The v0.111.0 qualification confirms the minimum supported direct in-place
upgrade source remains **v0.106.1**, including the v0.106.1 pg-mdm integration
path. The `0.110.0` → `0.111.0` migration has no catalog changes. Fresh-install
and upgrade behavior is supported only for published releases and qualified
configurations. The v0.108.4 archived catalog is a test fixture, not a claim
that a package was published.

Direct in-place upgrades from versions earlier than v0.106.1 are unsupported.
Historical SQL and released artifacts remain available for reference; their
presence does not establish a supported upgrade route. Use an intermediate
published-version upgrade only where its complete procedure has been verified
for your installation; no such historical chain is assumed here.

### Migrating from earlier releases

Plan a maintenance window and test the migration and rollback on a separate
restored copy first. Take and verify a restorable database backup, including
source data, stream definitions, configuration, ownership, grants, dependent
objects and consumer state. Record stream queries, schedules, refresh modes,
dependency order and integration settings before any changes. Preserve the
old binaries and extension files for rollback.

If no verified intermediate procedure applies, export source data and the
recorded definitions and configuration, then install v0.110.0 in a separate
clean database or cluster. Restore source data and recreate stream tables and
their dependent objects in dependency order. Reinitialize from the restored
sources, reapply ownership and privileges, and compare stream results and
consumer state with the originals. Keep writes and delivery paused until the
cutover is verified, or arrange an independently verified method of capturing
and applying every intervening source change. Reinitialization does not carry
forward pending CDC, old change buffers, consumer cursors or missed history;
consumers may require a new baseline or resnapshot. Verify capture, refresh,
data and downstream delivery before resuming traffic.

Keep the original installation and verified backup until cutover is accepted.
A rollback after new writes requires reconciliation or restoration from a
suitable backup; simply restoring an old library does not undo new data. Do
not drop the extension in the original database as a migration shortcut:
removing it can remove its objects and dependent objects and cannot recover
lost CDC or stream state. See the [rollback runbook](ROLLBACK_RUNBOOK.md).
The older version-specific sections below describe historical releases and do
not override the v0.110.0 support boundary. The v0.110.x notes below describe
published v0.110.0 behavior and separate deferred migration drafts that are not
included in that package.

## Trigger CDC notification removal (issue #1454)

Starting with a release containing this change, newly generated trigger-based
CDC functions no longer emit `pgtrickle_wake` notifications. PostgreSQL
serializes commits that queue notifications, while pg_trickle's scheduler
already polls the change buffers independently.

Existing trigger functions are stored as PL/pgSQL bodies in the database;
installing a new shared library alone does not update those bodies. After
installing the fixed version and applying its extension upgrade, run as the
extension administrator:

```sql
SELECT pgtrickle.rebuild_cdc_triggers();
```

This rebuilds the row- or statement-level DML and TRUNCATE capture functions
without clearing queued CDC rows or recreating stream tables. Confirm that no
managed capture function still emits a notification:

```sql
SELECT n.nspname, p.proname
FROM pg_proc p
JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname = 'pgtrickle_changes'
  AND p.proname ~ '^pg_trickle_cdc_(fn|ins_fn|upd_fn|del_fn|truncate_fn)_'
  AND p.prosrc ~* 'notify';
```

An empty result means the old notifying function bodies are gone.

## Pending FULL history index (unreleased)

The next migration adds `idx_hist_pgt_completed_full` to find the latest
five completed FULL samples per stream. It includes differential refreshes
that used the FULL strategy. Statistics resets, history retention and the
fallback estimate are unchanged.

Allow time for a scan of `pgtrickle.pgt_refresh_history` during the upgrade.
The regular index build blocks writes to that table until commit. Quiesce
refreshes before upgrading and budget disk space and WAL for the index.
The migration stays in `sql/deferred/` while the package targets 0.111.0.

## 0.110.0 to 0.111.0 (qualified upgrade path)

The v0.111.0 qualification confirms that its active migration file
`sql/pg_trickle--0.110.0--0.111.0.sql` is empty: the catalog surface, grants,
and function signatures match v0.110.0.

- **Supported upgrade sources:** the minimum supported direct in-place upgrade
  source remains **v0.106.1**. Published v0.110.0, v0.109.0, v0.108.3, and
  v0.106.1 paths (plus the v0.108.4 archived-catalog control) are required in
  the v0.111.0 qualification contract. Direct upgrades from v0.106.0 and
  unsupported-source overlays remain rejected.
- **Restart requirement:** installations with `pg_trickle` in
  `shared_preload_libraries` must restart PostgreSQL after installing the
  v0.111.0 shared library to activate the scheduler, refresh, frontier, and
  snapshot-cache fixes.
- **Defaults and containment:** `pg_trickle.full_refresh_strategy` remains
  `'locked'`, Shadow FULL execution remains contained, and no deferred SQL APIs
  are exposed.
- **Existing repairs:** when upgrading from v0.108.3 or v0.109.0, follow the
  [v0.110.0 legacy covering-index migration notes](#01090-to-01100-published-upgrade)
  below. No additional catalog repair is introduced in v0.111.0.

## Existing stale grouped-window results from v0.111.0 (issue #1881)

The published v0.111.0 package can leave incorrect rows in an already-refreshed
differential stream table when its query groups on a nullable key, renames a
grouping output used by a window expression, and a source update moves a row
between groups. The fix in [PR #1873](https://github.com/trickle-labs/pg-trickle/pull/1873)
corrects later maintenance; installing a library with that fix does not rewrite
rows already stored. In the verified upgrade reproduction, a no-change
differential refresh returned `NO_DATA` and left both the affected stream and
its downstream consumer incorrect. The published v0.111.0 artifact is
confirmed affected; the scope of earlier published versions has not been
established.

Use the catalog query below to find grouped queries with window expressions.
It is a candidate list only: inspect each definition for renamed grouping
outputs, nullable grouping keys, and rank or other window calculations, then
include its downstream consumers in the comparison.

```sql
SELECT pgt_id, format('%I.%I', pgt_schema, pgt_name) AS stream_table,
       defining_query
FROM pgtrickle.pgt_stream_tables
WHERE defining_query ILIKE '%GROUP BY%'
  AND defining_query ILIKE '%OVER%'
ORDER BY pgt_id;
```

During a maintenance window, take a restorable backup and coordinate writes and
refreshes for each candidate pipeline. Compare each stream table with its
original defining query over the source tables. Run both directions in one SQL
statement so PostgreSQL uses one visible input snapshot:

```sql
WITH expected AS MATERIALIZED (
    -- Paste the stream table's original defining query here.
    SELECT ...
), differences AS (
    (SELECT * FROM public.my_stream_table
     EXCEPT ALL
     SELECT * FROM expected)
    UNION ALL
    (SELECT * FROM expected
     EXCEPT ALL
     SELECT * FROM public.my_stream_table)
)
SELECT count(*) AS mismatching_rows FROM differences;
```

A zero count confirms this comparison only; it does not check other pipeline
tables. Compare every downstream consumer separately. A `NO_DATA` refresh or a
zero pending-change count is not proof that previously stored rows are correct.

If the current source tables still contain everything needed to reconstruct
the intended result, install a version containing the fix and explicitly
reinitialize the affected stream tables as their owner or a superuser. Repair
upstream tables before downstream consumers, and refresh each after
reinitializing it:

```sql
SELECT pgtrickle.reinitialize_stream_table('public.my_stream_table');
SELECT pgtrickle.refresh_stream_table('public.my_stream_table');
```

Repeat the bidirectional comparison for each table, then make a later source
change and compare again before returning the pipeline to normal operation.
Reinitialization rebuilds from current source data; it cannot recover source
history that has already been removed. If a correct rebuild depends on missing
history or retained output rows, stop and plan a restore or another
history-aware repair instead of reinitializing.

## 0.109.0 to 0.110.0 (published upgrade)

The v0.110.0 catalog retains the v0.109.0 SQL surface, grants and function
signatures, and adds `pgtrickle.rebuild_row_id_indexes()` to repair legacy
unbounded covering indexes. The minimum supported source remains v0.106.1,
including when a package overlays an older installation. FULL continues to use
the locked strategy and Shadow FULL remains contained. v0.110.0 is published;
its qualification and distribution evidence is recorded in [release tracker
#1755](https://github.com/trickle-labs/pg-trickle/issues/1755#issuecomment-7929699025).
Follow this procedure when upgrading to an installed v0.110.0 package.

### Legacy covering row-identity index migration (issue #1763)

Installations originally created on v0.108.3 or earlier — including
installations that already upgraded to v0.109.0 — can carry extension-managed
`__pgt_row_id` covering indexes (`INCLUDE (...)`) whose included columns are
unbounded or exceed the conservative B-tree item budget. Fresh v0.109.0+ stream
tables omit `INCLUDE` for unbounded columns, while legacy upgraded indexes can
still fail on wide payloads (such as 32 KiB `text` values) with B-tree tuple
size errors.

During `ALTER EXTENSION pg_trickle UPDATE TO '0.110.0'`, the migration
automatically runs `SELECT pgtrickle.rebuild_row_id_indexes();` inside the
extension update transaction:

- **Detection:** Inspects registered stream tables in
  `pgtrickle.pgt_stream_tables` and PostgreSQL catalog metadata (`pg_index`,
  `pg_attribute`, `pg_am`, `pg_constraint`), identifying single-key B-tree
  covering indexes on `__pgt_row_id` or `pgtrickle.row_probe_v1(__pgt_row_id)`
  without matching solely by index name.
- **Boundedness reuse:** Evaluates each covering index's included columns with
  the same conservative boundedness rules used when creating new stream tables.
  Safe covering indexes (for example small fixed-width schemas), manually
  repaired non-covering indexes, unrelated user indexes, and non-stream tables
  are left untouched.
- **Preservation:** Replaces each unsafe index in place by building the
  non-covering replacement index first, rebinding `REPLICA IDENTITY USING INDEX`
  when applicable, dropping the unsafe index, and renaming the replacement to
  the original index name. Key expressions (`__pgt_row_id` or
  `pgtrickle.row_probe_v1(__pgt_row_id)`), uniqueness, `REPLICA IDENTITY`,
  tablespace, storage options, stream-table contents, frontiers, CDC buffers,
  and downstream replication contracts are preserved.
- **Atomicity and idempotency:** All index replacements run inside the upgrade
  transaction. Any failure rolls back the migration without leaving partially
  migrated indexes. Re-running `pgtrickle.rebuild_row_id_indexes()` is a safe
  no-op once all unsafe indexes are replaced.

**Locking implications and recommended maintenance procedure:**

- Stream tables with **no** unsafe covering indexes are not exclusively locked.
- For each stream table that has an unsafe covering index, the migration
  acquires `pg_advisory_xact_lock(pgt_id)` and `LOCK TABLE ... IN ACCESS
  EXCLUSIVE MODE` while building and swapping the non-covering replacement
  index. On partitioned stream tables, PostgreSQL rebuilds the partitioned
  parent index and its child partition indexes together under the parent lock.
- Before upgrading on busy production databases, pause writes/external
  maintenance and run `SELECT pgtrickle.quiesce(60);` on preloaded
  installations so background refreshes do not contend on `ACCESS EXCLUSIVE`
  locks during `ALTER EXTENSION pg_trickle UPDATE`. After the upgrade commits,
  run `SELECT pgtrickle.resume_all();` and confirm zero unsafe extension-managed
  covering indexes remain:

```sql
SELECT n.nspname, c.relname, idx.relname AS index_name,
       pg_catalog.pg_get_indexdef(i.indexrelid) AS index_def
FROM pgtrickle.pgt_stream_tables st
JOIN pg_catalog.pg_class c ON c.oid = st.pgt_relid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_index i ON i.indrelid = c.oid
JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
JOIN pg_catalog.pg_am am ON am.oid = idx.relam
WHERE am.amname = 'btree'
  AND i.indnkeyatts = 1
  AND i.indnatts > i.indnkeyatts
  AND i.indpred IS NULL
  AND pg_catalog.pg_get_indexdef(i.indexrelid, 1, true)
      IN ('__pgt_row_id', 'pgtrickle.row_probe_v1(__pgt_row_id)', 'row_probe_v1(__pgt_row_id)');
```

You can also invoke `SELECT pgtrickle.rebuild_row_id_indexes();` manually as an
extension administrator during a maintenance window to inspect or repair
legacy covering indexes on demand.

### Native error diagnostics and library restart (issue #1761)

v0.110.0 restores native PostgreSQL structured error metadata (SQLSTATE,
message, detail, hint, schema, table, column, constraint, datatype, and context)
across preloaded executor hooks and pgrx FFI boundaries via a pinned
`pgrx-pg-sys` 0.18.0 backport. No SQL migration or catalog change is required
for this fix, but when `pg_trickle` is configured in
`shared_preload_libraries`, restart PostgreSQL after installing the v0.110.0
shared library so backends load the updated library — including databases where
the extension is not installed.

### Nested joins inside `UNION ALL` (issue #1762)

v0.110.0 restores incremental `IMMEDIATE` and `DIFFERENTIAL` maintenance for
stream tables combining `UNION ALL`, nested equality joins, and computed
projections (including UUID equality keys and JSON-derived expressions) that
could reject source writes in v0.109.0. Existing stream-table definitions
require no recreation or catalog change. When `pg_trickle` is configured in
`shared_preload_libraries`, restart PostgreSQL after installing the v0.110.0
shared library; otherwise newly opened sessions load the replacement library
and existing backends that already loaded the old library should reconnect (or
restart PostgreSQL). Existing operator and function eligibility boundaries
remain enforced.

<details>
<summary>Deferred migration drafts outside the v0.110.0 package</summary>

The following notes describe unpublished work in `sql/deferred/`. These
versions are unavailable for installation or upgrade in the current package.

## Join baseline history index (deferred for 0.112.0)

Pause refreshes while upgrading. Building `idx_hist_pgt_latest_change`
scans refresh history and blocks writes to that table until commit.
Budget disk and WAL for one index entry per completed refresh other than
`NO_DATA`. Pruned history still requires a new baseline.

## 0.110.1 to 0.110.2

Install the v0.110.2 library and extension migration files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.110.2';
```

This adds durable per-stream recovery generations and per-job enqueue-time
member snapshots. A successful `resume_stream_table()` fences off late error
updates from jobs dispatched before that resume. Pre-upgrade scheduler jobs
with unknown generation snapshots cannot overwrite newer operator recovery;
normal subsequent scheduler jobs capture the new generation automatically.

The migration also ensures the partition-retention API and its DDL hook are
present. Retention stays disabled for existing stream tables until explicitly
configured. See [Partitioned Tables](tutorials/PARTITIONED_TABLES.md) for
eligibility, configuration, and the safeguards for retained history.

## 0.110.0 to 0.110.1

Install the v0.110.1 library and extension SQL files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.110.1';
```

The upgrade backfills each tracked partitioned source's child and nested
partition OIDs in the existing dependency snapshot. The data and original
schema fingerprints are preserved; existing stream tables are not
unconditionally rebuilt. This enables the `sql_drop` hook to find a live
partitioned parent after PostgreSQL removes a child and its catalog ancestry.

Regular `ATTACH` and `DETACH` now mark the parent stream table for
automatic reinitialization. `DETACH ... CONCURRENTLY` is two-phase and
continues to require an explicit resume after the command finishes.

**Important:** An already-stale stream table from a partition deleted *before*
this upgrade cannot be repaired retroactively by the new tracker. Reinitialize
affected stream tables once and compare their results against their source
queries:

```sql
SELECT pgtrickle.reinitialize_stream_table('public.my_stream_table');
SELECT pgtrickle.refresh_stream_table('public.my_stream_table');
```

The CDC health view now explains why an explicit WAL request stays in
trigger mode. The current WAL decoder requires a regular table with a
primary key and `REPLICA IDENTITY FULL`.

</details>

## 0.108.3 to 0.109.0

Back up the database and identify potentially affected streams and their
downstream consumers before upgrading. Pause source writes, external refresh
jobs and delivery. Stop application calls to pg_trickle, including calls
through pooled connections, until the migration succeeds. On preloaded
installations, run
`SELECT pgtrickle.quiesce(60);` in each database using pg_trickle and
confirm it returns true before proceeding.

If quiescence times out, stop the upgrade. In a v0.108.3 rollback fixture,
the scheduler and quiesce call contended on the capture-instance row; pausing
dispatch globally and confirming the scheduler had reloaded its configuration
allowed quiescence to complete. Coordinate any global configuration change
across all databases and restore the previous setting after the migration.

Install the v0.109.0 library and extension files, restart PostgreSQL to load
the new library, and apply the upgrade in each affected database.

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.109.0';
```

After a successful update, run `SELECT pgtrickle.resume_all();` in each
quiesced database and verify capture is active. Keep application writes and
delivery paused while checking capture rules and planning repairs.

If the migration is rolled back, the historical SQL catalog remains installed.
Restore the historical library and extension files, restart PostgreSQL, and
verify the installed and loaded versions before resuming historical
operations. Keep application calls and external maintenance paused while
the library and catalog versions differ.

**Production advisory.** The upgrade fixes future maintenance. Previously
missed changes, stale rows and wrong duplicate counts can survive an upgrade
and a successful differential refresh. Keep affected results out of use until
you have verified them against their sources.

Review streams where triggers wrote to a source again in the same statement,
where a refresh could run before capture finished, or where keyless rows
changed representation or schema. Also check `UNION ALL` queries with casts,
views, subqueries or constrained numeric columns. Include downstream streams
that may have consumed incorrect results.

In a reproduced v0.108.1 to v0.108.2 upgrade involving a `char(8)`
primary key, a protected identity rebuild succeeded, but a later
differential refresh left both v2 and v3 identities for one key. Review
streams that underwent that upgrade and may have refreshed afterward.
Compare their results and downstream consumers with the source before use.
Rebuilding capture triggers alone did not repair the reproduced discrepancy.

For TimescaleDB sources, PostgreSQL 18.7 with TimescaleDB 2.32.3 is the only
version pair demonstrated for v0.109.0; other pairs are unqualified. TimescaleDB
is optional and applies only to source hypertables, not stream-table output
storage. Follow the normal upgrade sequence above, including the PostgreSQL
restart after installing the new pg_trickle files. No separate TimescaleDB
restart is required for chunk checks: manual refreshes and scheduler cycles
reconcile hypertable topology. A restart or trigger rebuild cannot reconstruct
missed chunk history or missing CDC images.

Before resuming affected streams, review whether chunks were dropped or
detached before the upgrade and whether a source was using WAL CDC. Read the
[chunk removal recovery procedure](tutorials/PARTITIONED_TABLES.md). If old
materialized results may be stale, or capture continuity cannot be proved,
reinitialize the affected stream tables and downstream consumers in dependency
order:

```sql
SELECT pgtrickle.reinitialize_stream_table('public.my_stream_table');
SELECT pgtrickle.refresh_stream_table('public.my_stream_table');
```

The protected reinitialization rebuilds from rows that remain in the source; it
can remove previously materialized rows for dropped chunks. Restore source
data from an archive or backup first if those historical rows must remain.
When a heap is converted to a hypertable while using WAL, pg_trickle returns
capture to row triggers and records protected `REINITIALIZE` if continuity is
uncertain; `check_cdc_health()` and `wal_source_status()` show the effective
trigger mode and WAL blocker. Existing `IMMEDIATE` streams fail closed and are
suspended on conversion. Switch them to a supported mode before resuming; the
mode change runs a full refresh and activates the stream:

```sql
SELECT pgtrickle.alter_stream_table(
    'public.my_stream_table',
    refresh_mode => 'DIFFERENTIAL', schedule => '1m', status => 'ACTIVE');
```

For trigger CDC, rebuild the capture functions after upgrading and before
repairing results. This updates capture rules for future writes, including
numeric scale-only updates. It cannot recreate missing historical images.

```sql
SELECT pgtrickle.rebuild_cdc_triggers();
```

The upgrade adds the metric-aware embedding helper, durable ANN maintenance,
and opt-in `TRIM` and `RETAIN` policies for eligible partitioned sources.
Existing stream tables are unchanged until a retention policy is configured.
The DDL hook protects partition cuts and concurrent detach while preserving
retained history. Existing L2 helper calls and index definitions are retained.
Legacy distance subscriptions remain inactive because their saved thresholds
may be incorrect; inspect and re-register them. Experimental centroid state
remains disabled by default.

The migration adds an internal durable reservation table for local WAL-slot
retirement. It preserves rollback and restart recovery while a slot is being
removed; existing stream tables and consumer payloads are retained.

This release also fixes refresh paths that could require a non-superuser stream
owner to read private pg_trickle catalogs or change buffers. If a stream table
entered `ERROR` or `SUSPENDED` after such a permission failure, resume it after
upgrading; the scheduler will rebuild it before continuing refreshes:

```sql
SELECT pgtrickle.resume_stream_table('public.my_stream_table');
```

The owner still needs access to the defining query's sources and functions, but
does not need direct grants on pg_trickle's internal tables or change buffers.
Review any temporary workaround grants separately before removing them.

Existing DIFFERENTIAL stream tables containing `SUM` or `AVG` (including plain
`SUM(amount) GROUP BY key`) are marked for a protected FULL
reinitialization. The first scheduled or manual refresh restores any missing
private aggregate-state columns and recomputes their values from source data
before differential maintenance resumes. This preserves the stream table's
relation identity, downstream dependencies, and external bindings. An
explicit `reinitialize_stream_table()` followed by a refresh uses the same
repair path. If a FULL refresh is prohibited by an operator's refresh policy,
allow the protected rebuild before resuming differential refreshes.

This release also corrects several differential-refresh and CDC cases. Review
existing stream tables that use casted or complex aggregates, count composite
values containing NULL fields, or use filtered `AVG`, statistical, or
covariance aggregates.

Repair affected ordinary streams in dependency order, working from sources
to consumers. If source history is unavailable, preserve the existing data
and establish a trusted recovery source before rebuilding. For each stream,
substitute its qualified name below.

```sql
SELECT pgtrickle.reinitialize_stream_table('public.my_stream_table');
SELECT pgtrickle.refresh_stream_table('public.my_stream_table');
```

Allow the protected FULL rebuild to finish. At a stable write boundary,
compare the public columns with the defining query using `EXCEPT ALL` in
both directions. Check representation separately where equality hides
differences such as numeric scale. Verify the next differential refresh
after a known change. Reconcile external consumers against the repaired
results before resuming delivery.

The release notes describe the affected query shapes and any narrower recovery
conditions. Other stream tables do not require a full rebuild solely because
of this upgrade.

## 0.108.1 to 0.108.2

Install the v0.108.2 library and extension files, then apply the upgrade:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.108.2';
```

The migration changes row identity to V3, which preserves PostgreSQL `bpchar`
equality while leaving V2 bytes unchanged. Existing stream tables are marked
for reinitialization. Run a protected FULL refresh for each stale stream table;
differential maintenance stays blocked until that succeeds. A failed FULL
rebuild leaves the stream marked stale. The migration retains queued CDC rows
and replaces only each buffer's synthetic sentinel.

## 0.108.0 to 0.108.1

Install the v0.108.1 library and extension files, then apply the upgrade:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.108.1';
```

The migration updates `pgtrickle.quick_health` so missing or disabled
IMMEDIATE maintenance triggers report a broken cascade and `CRITICAL` status.
It does not repair stream-table rows or recreate triggers left broken by an
older installation. Inspect the affected streams with `quick_health`,
`health_check()`, and `explain_refresh_mode()`.

Repair each affected IMMEDIATE cascade in dependency order, starting with the
stream nearest the base table and continuing downstream:

```sql
SELECT pgtrickle.repair_stream_table('public.orders_immediate');
SELECT pgtrickle.repair_stream_table('public.order_totals_immediate');
SELECT pgtrickle.repair_stream_table('public.order_summary_immediate');
```

Use the names from your own cascade. Repairing only the last descendant can
leave it rebuilt from a stale upstream table. After the repairs, compare each
stream table with its defining query and confirm `broken_immediate_tables = 0`.

If the extension already reports v0.108.1, do not rerun that version's
migration. Install the corrected library if needed, recycle PostgreSQL
backends so they load it, then run the same dependency-ordered repair procedure
for any remaining stale streams.

## 0.107.0 to 0.108.0

Install the v0.108.0 library and extension files, then apply the upgrade:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.108.0';
```

The migration preserves output-delta consumers, cursors, batches, and typed
payload. It extends outstanding resnapshot records with fences for the
database instance ID, the output contract digest, and the row identity
version. Graph V1 advances to 1.2, and Delta V1 advances to 1.1.

Installations pinned to 0.106.1 can update directly to 0.108.0. PostgreSQL
applies the packaged 0.106.1-to-0.107.0 and 0.107.0-to-0.108.0 scripts in
sequence; the release qualification runs that exact package path with pending
consumer batches and typed payload.

After the upgrade, validate each consumer before resuming delivery:

```sql
SELECT * FROM pgtrickle.output_delta_consumer_status();
SELECT * FROM pgtrickle.validate_output_delta_consumer('<consumer-id>'::uuid);
```

If validation reports `INVALIDATED` or `RESNAPSHOT_REQUIRED`, build and
acknowledge a new baseline with the public resnapshot APIs. Existing log and
payload data remain available until the baseline succeeds.

## 0.106.1 to 0.107.0

Install the v0.107.0 library and extension files, then apply the metadata-only
migration:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.107.0';
```

This release changes qualification tests and documentation, not SQL objects or
catalog layouts. Trigger capture remains the default. Existing `cdc_mode =
'auto'` overrides remain opt-in and may transition eligible sources to WAL.

## 0.106.0 to 0.106.1

Install the v0.106.1 library and extension files, then apply the metadata-only
upgrade:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.106.1';
```

This patch fixes same-pass differential graph maintenance and raises
`external_graph_refresh` to Graph V1 minor 1. It adds no SQL objects or catalog
changes.

## 0.105.3 to 0.106.0

Install the v0.106.0 library and extension files, then apply the metadata-only
upgrade:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.106.0';
```

This release adds no SQL objects or catalog changes. The migration records
version 0.106.0. Release qualification and workload measurements do not change
database behavior.

## 0.105.2 to 0.105.3

Install the v0.105.3 library and extension files, then apply the metadata-only
upgrade:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.105.3';
```

This patch includes the DVM corrections from PR #1011; it does not change
catalog shape or automatically repair rows materialized by an older release.
The following query shapes may have produced incorrect results:

- Aggregate plans with an outer filter above a projected subquery that also
  contains a `WHERE`: potentially affected from v0.87.14 through v0.105.2.
- `EXISTS` / `NOT EXISTS` plans when a left row is deleted in the same refresh
  as a right-side change: potentially affected from v0.87.16 through v0.105.2.

These ranges identify where the relevant implementations were present, not
that every query in the range is wrong. Review the defining queries of
differential stream tables with those shapes. At a stable committed boundary,
compare each candidate with its defining query using bag semantics; run the
comparison in one repeatable-read snapshot and substitute the actual output
columns and defining query:

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

WITH expected AS MATERIALIZED (
    <defining query>
),
actual AS MATERIALIZED (
    TABLE public.my_stream_table
)
SELECT 'extra in stream table' AS difference, diff.*
FROM (
    SELECT * FROM actual
    EXCEPT ALL
    SELECT * FROM expected
) AS diff
UNION ALL
SELECT 'missing from stream table' AS difference, diff.*
FROM (
    SELECT * FROM expected
    EXCEPT ALL
    SELECT * FROM actual
) AS diff;

COMMIT;
```

An empty result means the stream table matches at that snapshot. For each
mismatch, reinitialize only that stream table and let its protected full
refresh rebuild the materialization from committed source data:

```sql
SELECT pgtrickle.reinitialize_stream_table('public.my_stream_table');
SELECT pgtrickle.refresh_stream_table('public.my_stream_table');
```

This does not discard committed source changes or require rebuilding unrelated
stream tables. Recheck downstream stream tables if they consume the repaired
table. Delta V1 consumers must honor `INVALIDATED` / `RESNAPSHOT_REQUIRED`
state; capture a new snapshot with `begin_output_delta_resnapshot`, read the
stream table at that boundary, and complete it with
`ack_output_delta_resnapshot` before applying further deltas.

## 0.103.0 to 0.104.0

Install the v0.104.0 shared library and extension files, then run the upgrade
inside the normal quiesced boundary:

```sql
SELECT pgtrickle.preflight_upgrade();
SELECT pgtrickle.quiesce(60);
ALTER EXTENSION pg_trickle UPDATE TO '0.104.0';
SELECT pgtrickle.resume_all();
```

The migration adds the `EXTERNAL_GRAPH` refresh-history provenance value.
Existing stream tables, graph contracts, and output-delta consumers remain in
place. Graph V1 and Delta V1 are stable in v0.104.0; verify their status with
`pgtrickle.integration_capabilities()`. The deprecated
`pg_trickle.experimental_graph_v1` setting remains accepted but has no effect.

## 0.92.0 to 0.93.0

Install the v0.93.0 shared library and extension files, then run the upgrade
inside the normal quiesced boundary:

```sql
SELECT pgtrickle.preflight_upgrade();
SELECT pgtrickle.quiesce(60);
ALTER EXTENSION pg_trickle UPDATE TO '0.93.0';
SELECT pgtrickle.resume_all();
```

The migration adds `MANAGED` orchestration ownership and contract generations
to existing stream tables. Existing tables remain scheduler-owned. New
integrations can opt a table into `EXTERNAL` ownership with
`pgtrickle.set_orchestration_mode()`. Verify the contract surface with
`pgtrickle.integration_capabilities()`, `stream_table_contract()`, and
`graph_contract()` after the upgrade.

## 0.91.0 to 0.92.0

Install the 0.92.0 shared library and extension files, restart PostgreSQL, and
run the read-only preflight before starting the upgrade:

```sql
SELECT pgtrickle.preflight_upgrade();
SELECT pgtrickle.validate_recovery();
```

Do not continue when either report contains `BLOCKER`,
`REINITIALIZATION_REQUIRED`, or `OPERATOR_INTERVENTION_REQUIRED`. Quiesce the
capture boundary, apply the extension migration, and resume it only after the
new library and SQL objects are installed:

```sql
SELECT pgtrickle.quiesce(60);
ALTER EXTENSION pg_trickle UPDATE TO '0.92.0';
SELECT pgtrickle.resume_all();
```

`quiesce()` drains scheduler work without changing stream-table results.
`resume_all()` reopens capture after the upgrade; it does not repair suspended
tables or invent a missing frontier.

v0.92 records the database OID and PostgreSQL system identifier that own CDC.
After a dump/restore, clone, or promotion, inspect:

```sql
SELECT pgtrickle.capture_instance_status();
SELECT pgtrickle.validate_recovery();
```

If ownership changed, capture remains quarantined. A superuser must explicitly
adopt the restored database, after which every stream table requires a
protected rebuild:

```sql
SELECT pgtrickle.recover_capture_instance();
SELECT pgtrickle.reinitialize_stream_table('public.my_stream_table');
```

Recovery never advances a frontier when a source, trigger, slot, buffer, or
required WAL history is missing. Stable reason codes (`CDC_TRIGGER_MISSING`,
`CDC_SLOT_MISSING`, `CDC_WAL_UNAVAILABLE`, `CDC_BUFFER_MISSING`,
`CDC_BUFFER_CORRUPT`, `CDC_CLONE_DETECTED`, and
`RECOVERY_FRONTIER_UNPROVEN`) identify the required action in the catalog and
health reports. See the [upgrade support manifest](upgrade-support-manifest.json)
for the bounded PostgreSQL 18 source-version matrix.

## 0.90.0 to 0.91.0

Install the 0.91.0 shared library and extension files, restart PostgreSQL, then
run:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.91.0';
```

v0.91 adds protected defining-query replacement and deterministic source-schema
evolution handling. Use `pgtrickle.explain_alter()` before changing a query;
only a fully proven no-op reuses the existing materialization. Other valid
changes build a shadow result and publish it with an atomic cutover.

Destructive or ambiguous source DDL suspends affected stream tables with a
stable `SOURCE_*` reason visible in `pgtrickle.health_check()`. Repair the
source, update the defining query when its dependency OID changed, and then
run:

```sql
SELECT pgtrickle.reinitialize_stream_table('public.my_stream_table');
```

The migration is additive and does not rewrite existing stream-table results.

## 0.89.0 to 0.90.0

Install the 0.90.0 shared library and extension files, restart PostgreSQL, then
run:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.90.0';
```

The migration adds exact freshness evidence columns, a bounded controller
summary, provenance columns to registered change buffers, and the
`pgtrickle.freshness()` API. Existing rows remain nullable and are not treated
as exact measurements. Existing interval targets continue safely and report
`EVIDENCE_UNAVAILABLE` when PostgreSQL commit timestamps are disabled.

New interval targets require `track_commit_timestamp = on` and a base-table
source path with managed provenance. Enable it in `postgresql.conf` and restart
PostgreSQL before declaring a target:

```conf
track_commit_timestamp = on
```

Verify the upgrade and exact evidence:

```sql
SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle';
SELECT * FROM pgtrickle.freshness();
SELECT table_name, p95_freshness_ms, sla_status
  FROM pgtrickle.pg_stat_pgtrickle;
```

`commit_to_visible_ms` is populated only after a committed refresh is settled
by a later scheduler maintenance transaction. It is never inferred from
refresh duration. The controller is advisory and remains bounded by the
existing `max_dynamic_refresh_workers` limit.

## 0.88.0 to 0.89.0

Install the 0.89.0 shared library and extension files, restart PostgreSQL, then
run:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.89.0';
```

While the 0.89.0 library and 0.88.0 SQL catalog coexist, the per-database
scheduler detects the version mismatch and exits without starting a refresh.
The launcher starts it again after the extension upgrade completes. Manual
refresh calls can fail during this short interval, so run the `ALTER EXTENSION`
command before resuming application maintenance.

The migration adds nullable `pgt_stream_tables.window_strategy` metadata and
the private `pgt_window_states` registry. It does not rewrite stream-table
storage, source data, change buffers, or existing window results.

v0.89 records a versioned plan for each window query. Every function has
`runtime_enabled = false` and uses partition recomputation. Existing catalog
rows retain their data, and the upgrade creates no active private window state.
Unknown strategy versions fail closed with an actionable reason.

After the upgrade, check the extension version and window-state health rows:

```sql
SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle';
SELECT * FROM pgtrickle.health_check()
WHERE check_name LIKE 'window_state_%';
```

The second query normally returns no rows because production plans create no
window state.

## 0.87.16 → 0.87.17

This is the breaking V1-to-V2 storage transition. The migration is
non-destructive: it adds a read-only preflight and private consumer inventory,
but never rewrites stream-table rows, buffers, source tables, grants, or
external objects in place.

1. Record every consumer that reads `__pgt_row_id`, depends on the current
   storage layout, or republishes stream-table rows. Include logical
   replication/publications, outbox, DuckLake, dbt, and user SQL consumers.

   ```sql
   SELECT pgtrickle.row_identity_v2_record_inventory(
       'Inventory ticket, owners, and approved recreation window'
   );
   -- Repeat once per consumer. Names must be schema-qualified existing STs.
   SELECT pgtrickle.row_identity_v2_register_consumer(
       'consumer-name', 'owner-name',
       ARRAY['public.stream_table'],
       true, true,
       'Change the downstream identity column to BYTEA and resnapshot'
   );
   SELECT pgtrickle.row_identity_v2_acknowledge_consumer(1, 'PENDING');
   SELECT pgtrickle.row_identity_v2_acknowledge_inventory();
   ```

   Acknowledgment means the owner accepts the required schema change and
   resnapshot. `PENDING` is valid before teardown; mark it `COMPLETE` only
   after the fresh V2 stream table has been resnapshotted downstream.

2. Pause scheduling, drain in-flight refreshes, and verify the read-only
   preflight. The global setting is used because the scheduler is a separate
   backend; do not rely on a session-local `SET`.

   ```sql
   ALTER SYSTEM SET pg_trickle.enabled = 'off';
   SELECT pg_reload_conf();
   SELECT pgtrickle.row_identity_v2_recreation_preflight();
   ```

   Do not continue while `ok` is false. Export definitions and metadata with
   `pg_dump --schema-only` and the dependency/definition APIs before teardown.

3. Drop V1 stream tables in reverse dependency order and clean only unused V1
   change buffers. This is the only destructive step, and it affects stream
   state—not source data. If it fails, remove the incomplete graph and restart
   from the export; never partially convert a relation or replay old IDs.

4. Install the 0.87.17 shared library and extension files, restart PostgreSQL,
   then run:

   ```sql
   ALTER EXTENSION pg_trickle UPDATE;
   ```

5. Recreate stream tables in dependency order and perform fresh initial
   refreshes. Update external consumers to `BYTEA`; old numeric IDs cannot be
   cast to V2 identities. Resnapshot after each affected stream table is
   fresh, then record `COMPLETE` (or `SKIPPED` when the consumer was removed).

6. Resume writes only after all required resnapshots. Writes made during the
   recreation window are not replayed by V2. Re-enable the scheduler and rerun
   the preflight or inspect the consumer inventory before closing the change.

The preflight is read-only and does not disclose complete identity bytes.
Diagnostics should use lengths and short fingerprints only. Pass-through and
keyless identities may still contain reversible source values, so apply the
same permissions and dump/log handling as for those source columns.

## 0.87.15 → 0.87.16

Install the 0.87.16 shared library and extension files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

This is a breaking pre-1.0 storage release. New and rebuilt stream tables and
change buffers carry the complete V2 identity as `__pgt_row_id BYTEA NOT NULL`
and record `row_identity_version = 2` plus `row_probe_version = 1`.

The migration deliberately marks existing identity metadata unknown and does
not rewrite V1 relations in place. The V2 runtime rejects those relations
before consuming or mutating state. Recreate affected stream tables and their
buffers using the v0.87.17 recreation workflow after it is available; keep a
backup before upgrading.

Bounded identities use a direct full-ID index. Unbounded and keyless identities
use a non-unique `row_probe_v1(__pgt_row_id)` index and exact full-ID equality.
Only bounded unique identities are used for replica identity; other tables use
`REPLICA IDENTITY FULL`. The expression probe is never published as a column.

## 0.87.14 → 0.87.15

Install the 0.87.15 shared library and extension files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

The migration installs the V2 row-identity encoder and immutable probe helper.
It does not change V1 stream-table storage, CDC buffers, or DVM refresh paths.
Do not mix V1 and V2 identity state. Later V2 storage releases will require
dropping and recreating stream tables from unchanged source tables.

Read the [V2 wire-format contract](ROW_IDENTITY_V2.md) before building
integration code around the encoder. The canonical bytes are opaque and may
contain reversible source values.

## 0.87.13 → 0.87.14

Install the 0.87.14 shared library and extension files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

v0.87.14 has no catalog or SQL API changes. The migration is intentionally
empty; the release completes the DVM correctness gate with exact schema and
multiset checks, live metamorphic histories, observed-path coverage, an
authoritative snapshot plan, deeper shrinking, and the #953 admission fix.

## 0.87.12 → 0.87.13

Install the 0.87.13 shared library and extension files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

Outbox lifecycle calls now resolve and authorize the stream table under the
original caller, invoke pg_tide under that same caller, and keep private
bookkeeping in the pg_trickle owner phase. The extension never lends its owner
identity to pg_tide.

The supported pg_tide range is 0.47.0 through 0.53.0. The integration reports
these states separately: pg_tide absent, unsupported older or newer version,
supported version during an incomplete upgrade, denied operation, and
authorized operation. The compatibility probes use extension catalogs and
registered API identities; they do not parse error text.

`pgt_outbox_config` now stores the pg_tide extension OID, extension version,
and outbox `created_at`. Existing mappings are backfilled only when the live
pg_tide outbox matches exactly. If provenance cannot be proven, the upgrade
aborts; install the supported pg_tide version or detach and reattach the
affected outbox before retrying.

Stale, renamed, dropped, or recreated pg_tide outboxes fail closed during
refresh and detach. This prevents a same-named replacement from receiving
events intended for the original outbox.

## 0.87.11 → 0.87.12

Install the 0.87.12 shared library and extension files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

Publication management now follows the caller's PostgreSQL privileges. The
caller must own the stream table and hold `CREATE` on the current database.
The resulting publication is owned by that caller. Publication creation and
drop do not use the extension owner's authority for public DDL.

Publication bindings use the live publication OID, owner, stream relation, and
relation set. Rename, replacement, ownership transfer, and relation-set drift
fail closed before private catalog mutation. Public DDL and private binding
updates remain atomic.

Existing publication bindings are checked during the upgrade. Repair or remove
any binding that no longer identifies its live publication before retrying the
upgrade. No grant on `pgtrickle` or `pgtrickle_changes` is required for a
stream owner.

Publication bindings contain database-local OIDs and are not portable through
`pg_dump`/`pg_restore`. Detach downstream publications before a dump and
recreate them through `stream_table_to_publication()` after restore.

## 0.87.10 → 0.87.11

Install the 0.87.11 shared library and extension files, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

Snapshot functions now use a pinned `SECURITY DEFINER` boundary only for
private pg_trickle infrastructure. Default snapshots are transferred to their
creator; caller-selected schemas require caller `USAGE` and `CREATE`.
Restores require destination stream ownership and snapshot `SELECT`; drops
require snapshot ownership or superuser. Existing snapshots keep their stored
owners, and legacy rows that cannot prove provenance remain read-only.

## 0.87.9 → 0.87.10

Install the 0.87.10 shared library and extension files, restart PostgreSQL,
then run the read-only privilege check as a superuser:

```sql
SELECT pgtrickle.lifecycle_preflight();
```

If the result lists missing `SELECT` or schema `USAGE` privileges, apply the
exact statements in each `remediation` value and rerun the check. The upgrade
migration performs the same check before changing any function attributes, so
a failed preflight leaves the catalog unchanged.

After the result is clear, run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

This release applies the owner-checked, pinned `SECURITY DEFINER` boundary to
manual refresh, pause/resume, repair, fuse/statistics reset, refresh/storage
policy, SLA, and bulk alter/drop APIs. Existing ACLs are preserved; the new
`lifecycle_preflight()` function is admin-only. No legacy extension-owner query
execution mode is introduced.

## 0.87.5 → 0.87.6

v0.87.6 makes no catalog or SQL API changes. Install the new extension files
and run ALTER EXTENSION pg_trickle UPDATE; the migration is intentionally empty
because this release adds DVM scenario shrinking, strategy and failpoint
replay, an active negative-control corpus, and a machine-enforced release
gate.

## 0.87.4 → 0.87.5

v0.87.5 makes no catalog or SQL API changes. Install the new extension files
and run ALTER EXTENSION pg_trickle UPDATE; the migration is intentionally empty
because this release adds DVM schema contracts, structured snapshot planning,
decision tracing, and semantic coverage checks.

## 0.87.3 → 0.87.4

v0.87.4 makes no catalog or SQL API changes. Install the new extension files
and run ALTER EXTENSION pg_trickle UPDATE; the migration is intentionally empty
because this release adds state-directed and metamorphic DVM correctness tests.

## 0.87.2 → 0.87.3

v0.87.3 makes no catalog or SQL API changes. Install the new extension files
and run ALTER EXTENSION pg_trickle UPDATE; the migration is intentionally empty
because this release adds composition-aware differential correctness coverage.

## 0.87.1 → 0.87.2

v0.87.2 makes no catalog or SQL API changes. Install the new extension files
and run ALTER EXTENSION pg_trickle UPDATE; the migration is intentionally empty
because this release adds deterministic DVM replay and regression testing
infrastructure.

## 0.86.0 → 0.87.0

v0.87.0 keeps the existing stream-table and change-buffer schema. Large
ordinary differential MERGE deltas use the bounded portal pipeline; small
proven non-amplifying deltas remain direct. `pg_trickle.pipeline_batch_size`
defaults to 4096. `pg_trickle.merge_batch_size` is a deprecated alias for the
same setting, now meaning apply-batch size rather than a materialization
threshold, and is scheduled for removal in v0.88.

Pipeline batches use internal savepoints inside one outer refresh transaction.
They do not become visible to other sessions until the outer transaction
commits, and they do not release row locks early. Logged change-buffer
durability remains the default. `pg_trickle.memory_budget_mb` defaults to 256
MiB and bounds pg_trickle-owned accumulations; it is not a PostgreSQL-wide RSS
limit, and the lossless change-buffer guard never drops committed rows.

## 0.87.17 to 0.88.0

v0.88.0 removes the deprecated `pg_trickle.merge_batch_size` name. Set
`pg_trickle.pipeline_batch_size` instead. Existing stream tables need no
rebuild.

The upgrade invalidates cached delta templates because v0.88.0 adds planner
evidence to their validity contract. Running `ANALYZE` can change a shadow
candidate or an enabled validated rewrite, but it cannot change query results.

---

## Quick Upgrade (Recommended)

```sql
-- 1. Check current version
SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle';

-- 2. Replace the binary files (.so/.dylib, .control, .sql)
--    See the installation method below for your platform.

-- 3. Restart PostgreSQL (required for shared library changes)
--    sudo systemctl restart postgresql

-- 4. Run the upgrade in each database that has pg_trickle installed
ALTER EXTENSION pg_trickle UPDATE;

-- 5. Verify the upgrade
SELECT pgtrickle.version();
SELECT * FROM pgtrickle.health_check();
```

---

## Step-by-Step Instructions

### 1. Check Current Version

```sql
SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle';
-- Returns your current installed version, e.g. '0.9.0'
```

### 2. Install New Binary Files

Replace the extension files in your PostgreSQL installation directory.
The method depends on how you originally installed pg_trickle.

**From release tarball:**

```bash
# Replace <new-version> with the target release, for example 0.2.3
curl -LO https://github.com/getretake/pg_trickle/releases/download/v<new-version>/pg_trickle-<new-version>-pg18-linux-amd64.tar.gz
tar xzf pg_trickle-<new-version>-pg18-linux-amd64.tar.gz

# Copy files to PostgreSQL directories
sudo cp pg_trickle-<new-version>-pg18-linux-amd64/lib/* $(pg_config --pkglibdir)/
sudo cp pg_trickle-<new-version>-pg18-linux-amd64/extension/* $(pg_config --sharedir)/extension/
```

**From source (cargo-pgrx):**

```bash
cargo pgrx install --release
```

### 3. Restart PostgreSQL

The shared library (`.so` / `.dylib`) is loaded at server start via
`shared_preload_libraries`. A restart is required for the new binary to
take effect.

```bash
sudo systemctl restart postgresql
# or on macOS with Homebrew:
brew services restart postgresql@18
```

### 4. Run ALTER EXTENSION UPDATE

Connect to **each database** where pg_trickle is installed and run:

```sql
ALTER EXTENSION pg_trickle UPDATE;
```

This executes the upgrade migration scripts in order (for example,
`pg_trickle--0.5.0--0.6.0.sql` → `pg_trickle--0.6.0--0.7.0.sql`).
PostgreSQL automatically determines the full upgrade chain from your current
version to the new `default_version`.

### 0.82.0 → 0.83.0 row-identity rebuild

The migration adds `row_identity_version` to `pgt_stream_tables` and
`pgt_change_buffers`, creates the durable private set-operation registry, and
locks tracked source/storage relations in OID order. Pending CDC rows are
discarded except for each buffer's sentinel, then the buffers are marked
version `2`; the migration rolls back if a registered buffer is missing.
Existing stream tables are marked `needs_reinit` with legacy version `1`.

The next protected FULL refresh rebuilds each table from source data and marks
its row identity version `2`. Incremental refresh remains blocked until that
reinitialization succeeds. Ordinary top-level `INTERSECT` can use DIFFERENTIAL
for the bounded direct-scan shape; `INTERSECT ALL`, `EXCEPT`, and other
set-operation shapes continue to use FULL/AUTO.

### 0.83.0 → 0.84.0 catalog and privilege integrity

This hop repairs migration-era catalogs and installs a deny-first function ACL
policy. Before upgrading, inspect roles that rely on PostgreSQL's default
`PUBLIC EXECUTE` privilege and generate exact grants from
`scripts/sql_api_policy.json`; do not replace them with
`GRANT EXECUTE ON ALL FUNCTIONS`.

Run the preflight checks in every database:

```sql
SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle';
SELECT pgtrickle.migrate(); -- read-only diagnostic
SELECT snapshot_id, snapshot_schema, snapshot_table
FROM pgtrickle.pgt_snapshots
WHERE snapshot_relid IS NULL OR snapshot_provenance_token IS NULL;
```

Unresolved legacy snapshots remain cataloged but cannot be restored or dropped
until their relation identity and provenance are repaired. Invalid numeric
configuration (including NaN/infinity) and ambiguous ownership are rejected;
the migration never clamps or guesses values.

Install the released 0.83.0 shared library and SQL together, restart
PostgreSQL, then run `ALTER EXTENSION pg_trickle UPDATE` before switching to
the 0.84.0 package. Verify that `pgtrickle.version()`,
`pg_extension.extversion`, and the latest migration audit row all report
`0.84.0`. Automatic logical restore reconciliation remains disabled; use a
physical backup for resumable stream tables or recreate them from their
definitions after restoring source data.

### 0.84.0 → 0.85.0 scheduler and resource resilience

Install the 0.85.0 shared library and SQL together, restart PostgreSQL to
initialize the new shared-memory layout, then run:

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.85.0';
```

The migration adds typed refresh outcomes, worker-generation tracking, and
self-healing state to the scheduler catalogs. Drain requests now remain active
after completion or timeout; resume dispatch explicitly with:

```sql
SELECT pgtrickle.resume_after_drain();
```

Before upgrading, review parser, bulk-control, and metrics settings against the
new finite limits. `is_drained()` returns `NULL` before the first drain
request, and metrics remain loopback-bound unless
`pg_trickle.metrics_bind_address` is configured explicitly.

### 5. Verify the Upgrade

```sql
-- Check version
SELECT pgtrickle.version();

-- Run health check
SELECT * FROM pgtrickle.health_check();

-- Verify stream tables are intact
SELECT * FROM pgtrickle.stream_tables_info;

-- Test a refresh
SELECT pgtrickle.refresh_stream_table('your_stream_table');
```

---

## Version-Specific Notes

### 0.1.3 → 0.2.0

**New functions added:**
- `pgtrickle.list_sources(name)` — list source tables for a stream table
- `pgtrickle.change_buffer_sizes()` — inspect CDC change buffer sizes
- `pgtrickle.health_check()` — diagnostic health checks
- `pgtrickle.dependency_tree()` — visualize the dependency DAG
- `pgtrickle.trigger_inventory()` — audit CDC triggers
- `pgtrickle.refresh_timeline(max_rows)` — refresh history
- `pgtrickle.diamond_groups()` — diamond dependency group info
- `pgtrickle.version()` — extension version string
- `pgtrickle.pgt_ivm_apply_delta(...)` — internal IVM delta application
- `pgtrickle.pgt_ivm_handle_truncate(...)` — internal TRUNCATE handler
- `pgtrickle._signal_launcher_rescan()` — internal launcher signal

**No schema changes** to `pgtrickle.pgt_stream_tables` or
`pgtrickle.pgt_dependencies` catalog tables.

**No breaking changes.** All v0.1.3 functions and views continue to work
as before.

### 0.2.0 → 0.2.1

**Three new catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|--------|
| `topk_offset` | `INT` | `NULL` | Pre-provisioned for paged TopK OFFSET (activated in v0.2.2) |
| `has_keyless_source` | `BOOLEAN NOT NULL` | `FALSE` | EC-06: keyless source flag; switches apply strategy from MERGE to counted DELETE |
| `function_hashes` | `TEXT` | `NULL` | EC-16: stores MD5 hashes of referenced function bodies for change detection |

The migration script (`pg_trickle--0.2.0--0.2.1.sql`) adds these columns
via `ALTER TABLE … ADD COLUMN IF NOT EXISTS`.

**No breaking changes.** All v0.2.0 functions, views, and event triggers
continue to work as before.

**What's also new:**
- Upgrade migration safety infrastructure (scripts, CI, E2E tests)
- GitHub Pages book expansion (6 new documentation pages)
- User-facing upgrade guide (this document)

### 0.2.1 → 0.2.2

**No catalog table DDL changes.** The `topk_offset` column needed for paged
TopK was already added in v0.2.1.

**Two SQL function updates** are applied by
`pg_trickle--0.2.1--0.2.2.sql`:

- `pgtrickle.create_stream_table(...)`
  - default `schedule` changes from `'1m'` to `'calculated'`
  - default `refresh_mode` changes from `'DIFFERENTIAL'` to `'AUTO'`
- `pgtrickle.alter_stream_table(...)`
  - adds the optional `query` parameter used by ALTER QUERY support

Because PostgreSQL stores argument defaults and function signatures in
`pg_proc`, the migration script must `DROP FUNCTION` and recreate both
signatures during `ALTER EXTENSION ... UPDATE`.

**Behavioral notes:**

- Existing stream tables keep their current catalog values. The migration only
  changes the defaults used by future `create_stream_table(...)` calls.
- Existing applications can opt a table into the new defaults explicitly via
  `pgtrickle.alter_stream_table(...)` after the upgrade.
- After installing the new binary and restarting PostgreSQL, the scheduler now
  warns if the shared library version and SQL-installed extension version do
  not match. This helps detect stale `.so`/`.dylib` files after partial
  upgrades.

### 0.2.2 → 0.2.3

**One new catalog column** is added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|--------|
| `requested_cdc_mode` | `TEXT` | `NULL` | Optional per-stream-table CDC override (`'auto'`, `'trigger'`, `'wal'`) |

**The upgrade script also recreates two SQL functions**:

- `pgtrickle.create_stream_table(...)`
  - adds the optional `cdc_mode` parameter
- `pgtrickle.alter_stream_table(...)`
  - adds the optional `cdc_mode` parameter

**Monitoring view updates:**

- `pgtrickle.pg_stat_stream_tables` gains the `cdc_modes` column
- `pgtrickle.pgt_cdc_status` is added for per-source CDC visibility

Because PostgreSQL stores function signatures and defaults in `pg_proc`, the
upgrade script drops and recreates both lifecycle functions during
`ALTER EXTENSION ... UPDATE`.

### 0.6.0 → 0.7.0

**One new catalog column** is added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|--------|
| `last_fixpoint_iterations` | `INT` | `NULL` | Records how many rounds the last circular-dependency fixpoint run required |

**Two new catalog tables** are added:

| Table | Purpose |
|------|---------|
| `pgtrickle.pgt_watermarks` | Stores per-source watermark progress reported by external loaders |
| `pgtrickle.pgt_watermark_groups` | Stores groups of sources that must stay temporally aligned before refresh |

**The upgrade script also updates and adds SQL functions**:

- Recreates `pgtrickle.pgt_status()` so the result includes `scc_id`
- Adds `pgtrickle.pgt_scc_status()` for circular-dependency monitoring
- Adds `pgtrickle.advance_watermark(source, watermark)`
- Adds `pgtrickle.create_watermark_group(name, sources[], tolerance_secs)`
- Adds `pgtrickle.drop_watermark_group(name)`
- Adds `pgtrickle.watermarks()`
- Adds `pgtrickle.watermark_groups()`
- Adds `pgtrickle.watermark_status()`

**Behavioral notes:**

- Circular stream table dependencies can now run to convergence when
  `pg_trickle.allow_circular = true` and every member of the cycle is safe for
  monotone DIFFERENTIAL refresh.
- The scheduler can now hold back refreshes until related source tables are
  aligned within a configured watermark tolerance.
- Existing non-circular stream tables continue to work as before. The new
  catalog objects are additive.

### 0.7.0 → 0.8.0

**No catalog schema changes.** The upgrade migration script contains no DDL.

**New operational features:**

- `pg_dump` / `pg_restore` support: stream tables are now safely exported and
  re-connected after restore without manual intervention.
- Connection pooler opt-in was introduced at the per-stream level (superseded
  by the more comprehensive `pooler_compatibility_mode` added in v0.10.0).

**No breaking changes.** All v0.7.0 functions, views, and event triggers
continue to work as before.

### 0.8.0 → 0.9.0

**No catalog schema DDL changes** to `pgtrickle.pgt_stream_tables` or the
dependency catalog.

**New API function added:**

- `pgtrickle.restore_stream_tables()` — reserved for logical reconciliation.
  The current implementation fails closed because it cannot yet prove restored
  relation, ownership, CDC, and frontier identity.

**Hidden auxiliary columns for AVG / STDDEV / VAR aggregates.** Stream tables
using these aggregates will automatically receive hidden `__pgt_aux_*`
columns on the next refresh after upgrading. No manual action is needed —
pg_trickle detects missing auxiliary columns and performs a single full
reinitialise to add them.

**Behavioral notes:**

- COUNT, SUM, and AVG now update in constant time (O(changed rows)) instead
  of rescanning the whole group.
- STDDEV and VAR variants likewise update in O(changed rows) via hidden
  sum-of-squares auxiliary columns.
- MIN/MAX still requires a group rescan only when the deleted value is the
  current extreme.
- Refresh groups (`create_refresh_group`, `drop_refresh_group`,
  `refresh_groups()`) are available starting from this version.

### 0.9.0 → 0.10.0

**Two new catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|--------|
| `pooler_compatibility_mode` | `BOOLEAN NOT NULL` | `FALSE` | Disables prepared statements and NOTIFY for this stream table — required when accessed through PgBouncer in transaction-pool mode |
| `refresh_tier` | `TEXT NOT NULL` | `'hot'` | Tiered scheduling tier: `hot`, `warm`, `cold`, or `frozen` |

**One new catalog table** is added:

| Table | Purpose |
|------|---------|
| `pgtrickle.pgt_refresh_groups` | Stores refresh groups for snapshot-consistent multi-table refresh |

**The upgrade script also updates and adds SQL functions**:

- `pgtrickle.create_stream_table(...)` gains the `pooler_compatibility_mode` parameter
- `pgtrickle.create_stream_table_if_not_exists(...)` likewise
- `pgtrickle.create_or_replace_stream_table(...)` likewise
- `pgtrickle.alter_stream_table(...)` likewise
- Adds `pgtrickle.create_refresh_group(name, members, isolation)`
- Adds `pgtrickle.drop_refresh_group(name)`
- Adds `pgtrickle.refresh_groups()` — lists all declared groups

**Behavioral notes:**

- `pooler_compatibility_mode` defaults to `false`. Existing stream tables are
  unaffected. Enable it only for stream tables accessed through PgBouncer
  transaction-mode pooling.
- `pg_trickle.auto_backoff` now defaults to `on` (was `off`). The backoff
  threshold is raised from 80 % → 95 % and the maximum slowdown is capped at
  8× (was 64×). If you relied on the old opt-in behaviour, set
  `pg_trickle.auto_backoff = off` explicitly.
- `diamond_consistency` now defaults to `'atomic'` for new stream tables
  (was `'none'`). Existing stream tables keep their current setting.
- The scheduler now uses row-level locking for concurrency control instead of
  session-level advisory locks, making pg_trickle compatible with PgBouncer
  transaction-pool and similar connection poolers.
- Statistical aggregates (`CORR`, `COVAR_*`, `REGR_*`) now update
  incrementally using Welford-style accumulation, no longer requiring a
  group rescan.
- Materialized view sources can now be used in DIFFERENTIAL mode when
  `pg_trickle.matview_polling = on` is set.
- Recursive CTE stream tables with DELETE/UPDATE now use the Delete-and-Rederive
  algorithm (O(delta) instead of O(n)).

### 0.10.0 → 0.11.0

**New catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|--------|
| `effective_refresh_mode` | `TEXT` | `NULL` | Actual refresh mode used in the last cycle (FULL / DIFFERENTIAL / APPEND_ONLY / TOP_K / NO_DATA); populated by the scheduler after each completed refresh |
| `fuse_mode` | `TEXT NOT NULL` | `'off'` | Circuit-breaker mode: `off`, `on`, or `auto` |
| `fuse_state` | `TEXT NOT NULL` | `'armed'` | Circuit-breaker state: `armed`, `blown`, or `disabled` |
| `fuse_ceiling` | `BIGINT` | `NULL` | Maximum change-row count that can pass through in one refresh before the fuse blows; `NULL` = unlimited |
| `fuse_sensitivity` | `INT` | `NULL` | Sensitivity multiplier for auto-fuse detection |
| `blown_at` | `TIMESTAMPTZ` | `NULL` | Timestamp when the fuse last triggered |
| `blow_reason` | `TEXT` | `NULL` | Human-readable reason the fuse blew |
| `st_partition_key` | `TEXT` | `NULL` | Partition key column for declaratively partitioned stream tables; `NULL` = not partitioned |

**Updated function signatures** — existing calls continue to work because new parameters all have defaults:

- `pgtrickle.create_stream_table(...)` gains `partition_by TEXT DEFAULT NULL`
- `pgtrickle.create_stream_table_if_not_exists(...)` likewise
- `pgtrickle.create_or_replace_stream_table(...)` likewise
- `pgtrickle.alter_stream_table(...)` gains `fuse TEXT DEFAULT NULL`, `fuse_ceiling BIGINT DEFAULT NULL`, `fuse_sensitivity INT DEFAULT NULL`

**New functions**:

- `pgtrickle.reset_fuse(name TEXT, action TEXT DEFAULT 'apply')` — clear a blown fuse and resume scheduling
- `pgtrickle.fuse_status()` — returns circuit-breaker state for every stream table
- `pgtrickle.explain_refresh_mode(name TEXT)` — shows configured mode, effective mode, and the reason for any downgrade

**Behavioral notes:**

- Stream-table-to-stream-table chains now refresh **incrementally** — downstream tables receive a small insert/delete delta rather than cascading full refreshes.
- `pg_trickle.tiered_scheduling` now defaults to `on`.
- Declaratively partitioned stream tables are supported via `partition_by` — the refresh MERGE is automatically restricted to only the changed partitions.

### 0.11.0 → 0.12.0

**No schema changes.** This release adds four new diagnostic SQL functions only:

| Function | Returns | Purpose |
|----------|---------|--------|
| `pgtrickle.explain_query_rewrite(query TEXT)` | `TABLE(pass_name TEXT, changed BOOL, sql_after TEXT)` | Walk a query through every DVM rewrite pass to see how pg_trickle transforms it |
| `pgtrickle.diagnose_errors(name TEXT)` | `TABLE(event_time TIMESTAMPTZ, error_type TEXT, error_message TEXT, remediation TEXT)` | Last 5 FAILED refresh events with error classification and suggested fixes |
| `pgtrickle.list_auxiliary_columns(name TEXT)` | `TABLE(column_name TEXT, data_type TEXT, purpose TEXT)` | List all hidden `__pgt_*` auxiliary columns on a stream table's storage relation |
| `pgtrickle.validate_query(query TEXT)` | `TABLE(valid BOOL, mode TEXT, reason TEXT)` | Parse and validate a query for stream-table compatibility without creating one |

**Behavioral notes:**

- The incremental engine now handles multi-table join deletes correctly — phantom rows after simultaneous deletes from multiple join sides no longer occur.
- Stream-table-to-stream-table row identity is now computed consistently between the change buffer and the downstream table, eliminating stale duplicate rows after upstream UPDATEs.
- `pg_trickle.tiered_scheduling` defaults to `on` (same as 0.11.0 runtime behaviour; this release makes it the explicit default).

### 0.12.0 → 0.13.0

**Ten new catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|--------|
| `effective_refresh_mode` | `TEXT` | `NULL` | Computed refresh mode after AUTO resolution |
| `fuse_mode` | `TEXT NOT NULL` | `'off'` | Fuse configuration: off, auto, or manual |
| `fuse_state` | `TEXT NOT NULL` | `'armed'` | Current fuse state: armed or blown |
| `fuse_ceiling` | `BIGINT` | `NULL` | Maximum change count before fuse blows |
| `fuse_sensitivity` | `INT` | `NULL` | Consecutive cycles above ceiling before triggering |
| `blown_at` | `TIMESTAMPTZ` | `NULL` | Timestamp when the fuse last blew |
| `blow_reason` | `TEXT` | `NULL` | Reason the fuse blew |
| `st_partition_key` | `TEXT` | `NULL` | Partition key specification (RANGE, LIST, or HASH) |
| `max_differential_joins` | `INT` | `NULL` | Maximum join count for differential mode (auto-fallback to FULL when exceeded) |
| `max_delta_fraction` | `DOUBLE PRECISION` | `NULL` | Maximum delta-to-table ratio for differential mode (auto-fallback to FULL when exceeded) |

All columns use `ADD COLUMN IF NOT EXISTS` for idempotent upgrades.

**Nine new SQL functions** (plus one replacement with new signature):

| Function | Purpose |
|----------|---------|
| `pgtrickle.explain_delta(name, format)` | Delta SQL query plan inspection |
| `pgtrickle.dedup_stats()` | MERGE deduplication frequency counters |
| `pgtrickle.shared_buffer_stats()` | Per-source-buffer observability |
| `pgtrickle.explain_refresh_mode(name)` | Refresh mode decision explanation |
| `pgtrickle.reset_fuse(name)` | Reset a blown fuse |
| `pgtrickle.fuse_status()` | Fuse state across all stream tables |
| `pgtrickle.explain_query_rewrite(query)` | DVM rewrite pass inspection |
| `pgtrickle.diagnose_errors(name)` | Error classification and remediation |
| `pgtrickle.list_auxiliary_columns(name)` | Hidden `__pgt_*` column listing |
| `pgtrickle.validate_query(query)` | Query compatibility validation |
| `pgtrickle.alter_stream_table(...)` | *(replaced)* — new `partition_by` parameter |

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.per_database_worker_quota` | `0` (auto) | Per-database parallel worker limit |

**Behavioral notes:**

- **Shared change buffers:** Multiple stream tables reading from the same source now automatically share a single change buffer. No migration action required — existing per-source buffers continue to work.
- **Columnar change tracking:** Wide-table UPDATEs that touch only value columns (not GROUP BY / JOIN / WHERE columns) now generate significantly less delta volume. This is fully automatic.
- **Auto buffer partitioning:** Set `pg_trickle.buffer_partitioning = 'auto'` to let high-throughput buffers self-promote to partitioned mode for O(1) cleanup.
- **dbt macros:** If you use dbt-pgtrickle, update your macros to the matching v0.13.0 version. New config options: `partition_by`, `fuse`, `fuse_ceiling`, `fuse_sensitivity`.

**No breaking changes.** All v0.12.0 functions, views, and event triggers continue to work as before.

### 0.13.0 → 0.14.0

**Two new catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|--------|
| `last_error_message` | `TEXT` | `NULL` | Error message from the last permanent refresh failure |
| `last_error_at` | `TIMESTAMPTZ` | `NULL` | Timestamp of the last permanent refresh failure |

**Updated function signature** (return type gained new columns):

- `pgtrickle.st_refresh_stats()` — gains `consecutive_errors`, `schedule`,
  `refresh_tier`, and `last_error_message` columns. The upgrade script
  drops and recreates the function. No behavior change for existing callers
  that ignore unknown columns.

**New SQL functions** (available immediately after `ALTER EXTENSION ... UPDATE`):

| Function | Purpose |
|----------|---------|
| `pgtrickle.recommend_refresh_mode(name)` | Workload-based refresh mode recommendation with confidence level |
| `pgtrickle.refresh_efficiency(name)` | Per-table FULL vs. DIFFERENTIAL performance metrics |
| `pgtrickle.export_definition(name)` | Export stream table as reproducible DROP+CREATE+ALTER DDL |
| `pgtrickle.convert_buffers_to_unlogged()` | Convert logged change buffers to UNLOGGED |

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.planner_aggressive` | `true` | Consolidated switch replacing `merge_planner_hints` + `merge_work_mem_mb` |
| `pg_trickle.unlogged_buffers` | `false` | Create new change buffers as UNLOGGED (reduces WAL by ~30%) |
| `pg_trickle.agg_diff_cardinality_threshold` | `1000` | Warn at creation time when GROUP BY cardinality is below this |

**Deprecated GUCs** (still accepted but ignored at runtime):

- `pg_trickle.merge_planner_hints` → use `pg_trickle.planner_aggressive`
- `pg_trickle.merge_work_mem_mb` → use `pg_trickle.planner_aggressive`

**Behavioral notes:**

- **Error-state circuit breaker:** A single permanent refresh failure (e.g.
  a function that doesn't exist for the column type) now immediately sets the
  stream table status to `ERROR` with a message stored in `last_error_message`.
  The scheduler skips `ERROR` tables. Use `pgtrickle.resume_stream_table(name)`
  followed by `pgtrickle.alter_stream_table(name, query => ...)` to recover.
- **Tiered scheduling NOTICE:** Demoting a stream table from `hot` to `cold`
  or `frozen` now emits a NOTICE so operators are aware the effective refresh
  interval has changed (10× for cold, suspended for frozen).
- **SECURITY DEFINER triggers:** All CDC trigger functions now run with
  `SECURITY DEFINER` and an explicit `SET search_path`, hardening against
  privilege-escalation attacks. This is applied automatically on upgrade —
  no manual action needed.

**No breaking changes.** All v0.13.0 functions, views, and event triggers
continue to work as before.

---

### 0.14.0 → 0.15.0

**No schema changes.** New features: interactive dashboard,
bulk `create_stream_tables_from_schema()`, and per-table runaway-refresh
protection (`max_refresh_duration_ms`).

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.ivm_cache_max_entries` | `0` (unbounded) | Bound per-backend IVM delta cache |

---

### 0.15.0 → 0.16.0

**No schema changes.** Performance improvements to the delta pipeline and
refresh path. L2 catalog-backed template cache (`pgtrickle.pgt_template_cache`)
introduced.

---

### 0.16.0 → 0.17.0

**No schema changes.** Query intelligence improvements: window function
differentiation, correlated-sublink rewriting.

---

### 0.17.0 → 0.18.0

**No schema changes.** Hardening pass: tightened unsafe blocks, improved error
propagation, delta performance improvements (prepared-statement MERGE path).

---

### 0.18.0 → 0.19.0

**No schema changes.** Security enhancements: SECURITY DEFINER on all
public-facing functions, improved RLS awareness in delta generation.

---

### 0.19.0 → 0.20.0

**New catalog table:** `pgtrickle.pgt_self_monitoring` for extension health
metrics. New function: `pgtrickle.metrics_summary()`.

---

### 0.20.0 → 0.21.0

**No schema changes.** Reliability improvements: advisory-lock hardening,
WAL-receiver retry, graceful SIGTERM in background workers.

---

### 0.21.0 → 0.22.0

**No schema changes.** New features: downstream CDC pipeline, parallel refresh
scheduling, predictive cost model for FULL vs DIFFERENTIAL selection.

---

### 0.22.0 → 0.23.0

**No schema changes.** Performance tuning and diagnostics: delta amplification
detection, EXPLAIN capture (`PGS_PROFILE_DELTA`), adaptive threshold
auto-tuning.

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.delta_amplification_threshold` | `10.0` | Warn when output/input delta ratio exceeds this |
| `pg_trickle.log_delta_sql` | `false` | Log resolved delta SQL at `DEBUG1` |

---

### 0.23.0 → 0.24.0

**No schema changes.** Join correctness hardening: phantom-row detection
infrastructure, durability improvements for committed change buffers.

---

### 0.24.0 → 0.25.0

**No schema changes.** Scheduler scalability: worker pool, L1 template cache
with LRU eviction.

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.worker_pool_size` | `0` | Persistent worker pool size |
| `pg_trickle.template_cache_max_entries` | `0` | L1 delta SQL template cache cap |

---

### 0.25.0 → 0.26.0

**No schema changes.** Concurrency hardening: improved lock ordering, stress
test suite, fixed MERGE race under high concurrency.

---

### 0.26.0 → 0.27.0

**New catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|---------|
| `last_full_ms` | `FLOAT8` | `NULL` | Duration of last FULL refresh (ms) |
| `auto_threshold` | `FLOAT8` | `NULL` | Adaptive FULL/DIFF cost-ratio threshold |

**New catalog table:** `pgtrickle.pgt_template_cache` for L2 cross-backend
delta SQL storage.

**New SQL functions:**

| Function | Purpose |
|----------|---------|
| `pgtrickle.snapshot_stream_table(name, dest)` | Consistent snapshot copy |
| `pgtrickle.restore_from_snapshot(name, source)` | Restore from snapshot |
| `pgtrickle.list_snapshots(name)` | List available snapshots |
| `pgtrickle.recommend_schedule(name)` | SLA-based scheduling recommendation |
| `pgtrickle.schedule_recommendations()` | Multi-table scheduling report |
| `pgtrickle.cluster_worker_summary()` | Cross-database scheduler health |
| `pgtrickle.metrics_summary()` | Prometheus-compatible extension metrics |

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.metrics_port` | `9187` | Prometheus metrics port |
| `pg_trickle.metrics_request_timeout_ms` | `5000` | Metrics endpoint timeout |
| `pg_trickle.frontier_holdback_mode` | `warn` | Holdback action on stale frontier |
| `pg_trickle.frontier_holdback_warn_seconds` | `300` | Frontier holdback warning threshold |
| `pg_trickle.publication_lag_warn_bytes` | `104857600` | WAL lag warning threshold |
| `pg_trickle.schedule_recommendation_min_samples` | `20` | Min samples for schedule recommendation |
| `pg_trickle.schedule_alert_cooldown_seconds` | `300` | Min interval between schedule alerts |
| `pg_trickle.change_buffer_durability` | `logged` | Change buffer WAL level (`logged`, `sync`, or `unlogged`) |

No breaking changes.

---

### 0.27.0 → 0.28.0

**New catalog tables:** `pgtrickle.outbox_events`, `pgtrickle.inbox_messages`,
`pgtrickle.inbox_dead_letters` for transactional outbox and inbox patterns.

**Historical SQL functions:** this release introduced pg_trickle-managed
outbox/inbox functions such as `enable_outbox()` and `enable_inbox()`. Those
APIs were later extracted to [`pg_tide`](https://github.com/trickle-labs/pg-tide)
in v0.46.0; current pg_trickle keeps only the integration hooks
`attach_outbox()` and `detach_outbox()`.

No breaking changes.

---

### 0.28.0 → 0.29.0

Added relay catalog tables and SQL functions (`set_relay_outbox`, `set_relay_inbox`,
`enable_relay`, `disable_relay`, `delete_relay`, `get_relay_config`,
`list_relay_configs`) and the standalone `pgtrickle-relay` binary. These were
later extracted to [`pg_tide`](https://github.com/trickle-labs/pg-tide) in v0.46.0.

No breaking changes.

---

### 0.29.0 → 0.30.0

**No schema changes.** All improvements are confined to the Rust extension
binary. The migration file (`sql/pg_trickle--0.29.0--0.30.0.sql`) is empty
other than documentation comments.

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.use_sqlstate_classification` | `false` | Locale-safe SQLSTATE-based retry classification |
| `pg_trickle.template_cache_max_age_hours` | `168` | Max age for L2 template-cache entries (hours) |
| `pg_trickle.max_parse_nodes` | `100000` | Parser node-count guard (always enabled; hard maximum 1000000) |

**Behavioral changes:**

- `restore_from_snapshot()` now returns a typed error
  (`SnapshotSchemaVersionMismatch`) when the snapshot has no
  `__pgt_snapshot_version` column (pre-v0.27 snapshots).  Previously it
  silently treated the missing column as compatible.
- `snapshot_stream_table()` and `restore_from_snapshot()` now wrap critical
  operations in PostgreSQL subtransactions.  A failed catalog INSERT rolls
  back the snapshot table creation, preventing orphan tables.
- Cross-cycle phantom rows are now cleaned up unconditionally after every
  differential refresh of a join query.

No breaking changes.

---

### 0.30.0 → 0.31.0

**No schema changes.** All improvements are confined to the Rust extension binary and scheduler logic.

**New GUC variables:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.cost_model_miss_penalty` | `2.0` | Weight applied to the estimated cost when the planner's row count estimate is inaccurate |
| `pg_trickle.scheduler_hot_tier_interval_ms` | `500` | Effective polling interval (ms) for Hot-tier stream tables |

**Behavioral changes:**

- Scheduler now uses a predictive cost model to decide DIFFERENTIAL vs. FULL refresh per cycle; the model activates after `pg_trickle.prediction_min_samples` samples.
- Event-driven wake now debounces duplicate NOTIFY payloads within a single tick to avoid redundant wakeups on bulk writes.

No breaking changes.

---

### 0.31.0 → 0.32.0

**No schema changes.** Citus stable naming infrastructure is added without altering the public catalog schema.

**Behavioral changes:**

- `pgtrickle.source_stable_name(rel_oid)` introduced as a deterministic, version-stable WAL slot name for Citus distributed sources.
- Per-source `last_frontier` column added to `pgtrickle.pgt_stream_tables` via `ADD COLUMN IF NOT EXISTS` — existing rows receive `NULL`.

No breaking changes.

---

### 0.32.0 → 0.33.0

**Schema additions** — new catalog tables for Citus distributed CDC:

| Object | Type | Purpose |
|--------|------|---------|
| `pgtrickle.pgt_worker_slots` | Table | Tracks per-worker WAL slot name and last-consumed frontier for each Citus worker / source combination |
| `pgtrickle.pgt_st_locks` | Table | Lightweight distributed mutex for cross-coordinator refresh serialisation |
| `pgtrickle.citus_status` | View | Per-(stream table, source, worker) CDC health view |

**New SQL functions:**

- `pgtrickle.ensure_worker_slot(st_name, worker_host, worker_port)` — creates the WAL slot on a Citus worker if it does not exist.
- `pgtrickle.poll_worker_slot_changes(st_name, worker_host, worker_port)` — drains pending WAL changes from a worker slot into the coordinator change buffer.
- `pgtrickle.handle_vp_promoted(payload TEXT)` — processes a `pg_ripple.vp_promoted` NOTIFY payload and signals the scheduler.
- `pgtrickle.check_citus_version_compat()` — verifies that all worker nodes run the same pg_trickle version.
- `pgtrickle.check_worker_wal_level()` — verifies that `wal_level = logical` on every worker.

**New `create_stream_table()` parameter:**

- `output_distribution_column TEXT` — when provided (and Citus is installed), converts the output storage table to a Citus distributed table on that column immediately after creation.

**New GUC:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.citus_st_lock_lease_ms` | `60000` | Duration (ms) of the `pgt_st_locks` lease for cross-node coordination |

No application-level breaking changes.  Existing stream tables on non-Citus deployments are completely unaffected.

---

### 0.33.0 → 0.34.0

**Schema additions** — the `pgtrickle.citus_status` view gains five new columns:

| Column | Type | Description |
|--------|------|-------------|
| `last_polled_at` | `timestamptz` | Timestamp of the last successful per-worker poll |
| `lease_holder` | `text` | Session holding the `pgt_st_locks` lease (NULL when unlocked) |
| `lease_acquired_at` | `timestamptz` | When the current lease was acquired |
| `lease_expires_at` | `timestamptz` | When the current lease expires |
| `lease_health` | `text` | `'unlocked'` / `'locked'` / `'expired'` |

**Behavioral changes:**

- The scheduler now drives the full per-worker slot lifecycle automatically for stream tables with `source_placement = 'distributed'`: `ensure_worker_slot()` on first tick (and after topology changes), `poll_worker_slot_changes()` on every tick, and `pgt_st_locks` lease acquire/extend/release.  Manual wiring via `LISTEN "pg_ripple.vp_promoted" + handle_vp_promoted()` is no longer required (though harmless if left in place).
- Shard rebalance auto-recovery: the scheduler detects `pg_dist_node` topology changes, prunes stale `pgt_worker_slots` rows, inserts new ones, and marks the stream table for a full refresh — no operator intervention required.
- Worker failure isolation: per-worker `poll_worker_slot_changes()` failures are caught, logged, and skipped for that tick; healthy workers continue uninterrupted.

**New GUC:**

| GUC | Default | Purpose |
|-----|---------|---------|
| `pg_trickle.citus_worker_retry_ticks` | `5` | Consecutive per-worker poll failures before emitting a WARNING and flagging in `citus_status`. Set to `0` to disable. |

**Migration note:**

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.34.0';
```

The migration script adds the five new columns to `citus_status` via `CREATE OR REPLACE VIEW`.  No data loss.

No breaking changes.  Non-Citus deployments are completely unaffected.

---

### 0.34.0 → 0.35.0

**New catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|---------|
| `in_shadow_build` | `BOOLEAN NOT NULL` | `FALSE` | Whether this stream table is currently undergoing zero-downtime schema evolution |
| `shadow_table_name` | `TEXT` | `NULL` | Name of the shadow table being built during schema evolution |

**New catalog table:**

| Table | Purpose |
|-------|---------|
| `pgtrickle.pgt_subscriptions` | Stores reactive subscription registrations (NOTIFY channel → stream table mappings) |

**New SQL functions:**

| Function | Purpose |
|----------|---------|
| `pgtrickle.subscribe(stream_table TEXT, channel TEXT)` | Register a NOTIFY channel to fire after each refresh cycle |
| `pgtrickle.unsubscribe(stream_table TEXT, channel TEXT)` | Remove a subscription |
| `pgtrickle.list_subscriptions()` | List all active subscriptions |
| `pgtrickle.sla_summary()` | Return p50/p99 latency, freshness lag, error rate, and budget over the SLA window |
| `pgtrickle.explain_stream_table(name TEXT)` | Human-readable DVM configuration and refresh mode explanation |
| `pgtrickle.view_evolution_status()` | Status of in-progress shadow table builds |

**Behavioral notes:**

- Zero-downtime schema evolution (`ALTER STREAM TABLE`) now builds a shadow table
  in the background and cuts over atomically. The `in_shadow_build` column tracks
  progress; check `pgtrickle.view_evolution_status()` to monitor.
- `pgtrickle.sla_summary()` queries `pgt_refresh_history` using the
  `pg_trickle.sla_window_hours` GUC (default 24 h).
- Reactive subscriptions emit `pg_notify(channel, '')` after each non-empty
  refresh cycle. Debounce interval is controlled by `pg_trickle.notify_coalesce_ms`.

**New GUCs:**

| GUC | Default | Description |
|-----|---------|-------------|
| `pg_trickle.cdc_paused` | `false` | Pause CDC processing; use `cdc_capture_mode` to choose discard or lossless hold |
| `pg_trickle.notify_coalesce_ms` | `250` | Debounce window (ms) for reactive subscription NOTIFY calls |
| `pg_trickle.sla_window_hours` | `24` | Reporting window (h) for `sla_summary()` |
| `pg_trickle.history_prune_interval_seconds` | `60` | Interval between `pgt_refresh_history` cleanup sweeps |

**Migration note:**

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.35.0';
```

No breaking changes. All v0.34.0 functions continue to work.

---

### 0.35.0 → 0.36.0

**New catalog columns** added to `pgtrickle.pgt_stream_tables`:

| Column | Type | Default | Purpose |
|--------|------|---------|---------|
| `temporal_mode` | `BOOLEAN NOT NULL` | `FALSE` | Enable temporal IVM (SCD Type 2) tracking |
| `storage_backend` | `TEXT NOT NULL` | `'heap'` | Storage backend: `'heap'` or `'citus'` |
| `column_lineage` | `JSONB` | `NULL` | Column-level lineage mapping output columns to source tables/columns |

**New SQL functions:**

| Function | Purpose |
|----------|---------|
| `pgtrickle.drain(timeout_s INT)` | Gracefully quiesce all in-flight refreshes |
| `pgtrickle.is_drained()` | Check whether the scheduler is fully drained |
| `pgtrickle.bulk_alter_stream_tables(names TEXT[], params JSONB)` | Alter multiple stream tables in one call |
| `pgtrickle.bulk_drop_stream_tables(names TEXT[])` | Drop multiple stream tables in one call |
| `pgtrickle.stream_table_lineage(name TEXT)` | Return column-level lineage for a stream table |
| `pgtrickle.exec_stream_ddl(cmd TEXT)` | Execute DDL in the stream-table DDL sandbox |

**Updated function signatures:**

- `pgtrickle.create_stream_table(...)` gains `temporal BOOLEAN DEFAULT FALSE` and `storage_backend TEXT DEFAULT 'heap'` parameters.

**Behavioral notes:**

- **Temporal IVM (CORR-1):** Stream tables created with `temporal := true` maintain SCD Type 2 history. Each row carries `__pgt_valid_from TIMESTAMPTZ` and `__pgt_valid_to TIMESTAMPTZ`. Existing tables are unaffected.
- **Alternative storage backends:** `storage_backend = 'citus'` creates the stream table storage as a Citus distributed table. Requires the Citus extension to be installed.
- **Drain mode (A35):** `pgtrickle.drain()` is a safety mechanism for maintenance windows. The scheduler completes all in-flight refreshes, then stops dispatching new ones until the drain is cancelled or the server restarts.
- **WAL slot backpressure (A12):** The `pg_trickle.enforce_backpressure` GUC is now wired — when slot lag exceeds `slot_lag_critical_threshold_mb`, CDC writes are suppressed. See `CONFIGURATION.md` for details and the discard semantics of `cdc_paused`.

**New GUCs:**

| GUC | Default | Description |
|-----|---------|-------------|
| `pg_trickle.enforce_backpressure` | `false` | Suppress CDC writes when WAL slot lag exceeds critical threshold |
| `pg_trickle.log_format` | `'text'` | Structured log format: `'text'` or `'json'` |
| `pg_trickle.temporal_stream_tables` | `false` | Master switch for temporal IVM support |

**TRUNCATE and CDC semantics in this release:** The default paused behavior
was discard mode. The current release also supports `cdc_capture_mode =
'hold'`, which keeps trigger capture active while refresh consumption pauses.
See the current CDC section below for the exact behavior of both modes.

**Migration note:**

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.36.0';
```

No breaking changes. The `column_lineage` column is additive. The
`temporal_mode` and `storage_backend` columns have safe defaults.

---

### 0.36.0 → 0.37.0

**Schema change:** All existing change buffer tables in
`pgtrickle_changes.*` gain a `__pgt_trace_context TEXT` column via dynamic
`ALTER TABLE`. This is applied automatically by the upgrade script.

**Behavioral notes:**

- **W3C Trace Context (F10):** When `pg_trickle.enable_trace_propagation = true`,
  CDC triggers capture the session `pg_trickle.trace_id` GUC into the
  `__pgt_trace_context` column. At refresh time, the stored trace context is
  propagated to any OTLP span exported to `pg_trickle.otel_endpoint`.
- **pgVectorMV (F4):** `avg(vector_col)` and `sum(vector_col)` in defining
  queries are now handled incrementally when `pg_trickle.enable_vector_agg =
  true`. Requires pgvector ≥ 0.7.0.

**New GUCs:**

| GUC | Default | Description |
|-----|---------|-------------|
| `pg_trickle.enable_vector_agg` | `false` | Enable incremental vector aggregate operators |
| `pg_trickle.enable_trace_propagation` | `false` | Enable W3C Trace Context propagation |
| `pg_trickle.otel_endpoint` | `''` | OTLP/gRPC endpoint for span export (empty = off) |
| `pg_trickle.trace_id` | `''` | Session-level W3C traceparent header |

**Migration note:**

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.37.0';
```

The upgrade script applies `ALTER TABLE ... ADD COLUMN IF NOT EXISTS
__pgt_trace_context TEXT` to each existing change buffer table. This is
idempotent and safe for large installations. Expect a brief metadata lock
on each buffer table during the upgrade.

No breaking changes. The `__pgt_trace_context` column is `NULL` unless
`enable_trace_propagation = true` and a session trace_id is set.

---

### 0.37.0 → 0.38.0

**No schema changes.** This is a correctness and diagnostic release.

**Behavioral notes:**

- **EC-01 correctness closeout:** Join phantom row elimination is complete.
  Property tests now prove convergence across join patterns including three-way
  joins with simultaneous multi-side deletes.
- **Fuzz regression fixes:** All known fuzz corpus failures are resolved.

**Migration note:**

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.38.0';
```

No breaking changes.

---

### 0.38.0 → 0.39.0

**New SQL function:**

| Function | Purpose |
|----------|---------|
| `pgtrickle.cdc_pause_status()` | Return the active CDC pause state: paused flag, capture mode, and operator guidance |

**Extended SQL function:**

- `pgtrickle.explain_stream_table(name TEXT)` — now includes CDC status, backpressure state, and explicit DIFF/FULL reasoning.

**New GUC:**

| GUC | Default | Description |
|-----|---------|-------------|
| `pg_trickle.cdc_capture_mode` | `'discard'` | CDC semantics when `cdc_paused=on`: `'discard'` (default, drops changes) or lossless `'hold'` |

**Behavioral notes:**

- **O39-6 SQLSTATE-first retry:** When `use_sqlstate_classification = true`
  (default), scheduler retry decisions use the bracketed SQLSTATE code from
  `PgTrickleError::SpiErrorCode` instead of English error message text,
  making retry behavior locale-independent.
- **O39-8 CDC capture mode:** `cdc_capture_mode = 'hold'` now keeps trigger
  capture active while refresh consumption is paused; existing trigger bodies
  are regenerated by the v0.108.0 migration.

**TRUNCATE/CDC semantics (explicit):**

When `pg_trickle.cdc_paused = on`:

- `cdc_capture_mode = 'discard'` (default): All DML against source tables
  passes through the CDC trigger, but the trigger returns `NULL` immediately
  without writing to the change buffer. **Changes are permanently lost.**
  After un-pausing, run a FULL refresh on any stream table that received DML
  during the pause:
  ```sql
  SELECT pgtrickle.reinitialize_stream_table('my_stream');
  ```
- `cdc_capture_mode = 'hold'`: Capture remains active and the scheduler/manual
  refresh path pauses. Changes remain durable in the logged buffer.

When `TRUNCATE` occurs on a source table:

- In trigger-based CDC mode, the TRUNCATE trigger calls `pgtrickle.pgt_ivm_handle_truncate()`
  which schedules a FULL refresh. If `cdc_paused = on`, the trigger returns
  `NULL` and the TRUNCATE is **not recorded**. After un-pausing, the stream
  table will not be aware that a TRUNCATE occurred — reinitialize explicitly.
- In WAL-based CDC mode, TRUNCATEs are detected during the next logical
  decoding poll and scheduled for FULL refresh.

**Migration note:**

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.39.0';
```

No catalog schema changes. The upgrade script is a no-op DDL-wise.

---

### 0.39.0 → 0.40.0

**No SQL schema changes.** This release contains internal improvements only.

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.40.0';
```

---

### 0.40.0 → 0.50.0

**No SQL schema changes.** This release contains internal improvements and new documentation only.

```sql
ALTER EXTENSION pg_trickle UPDATE TO '0.50.0';
```

---

### 0.50.0 → 0.51.0

**Breaking changes:**

- `pg_trickle.event_driven_wake` GUC has been **removed** (CQ-10-02). Remove
  any `ALTER SYSTEM SET pg_trickle.event_driven_wake ...` or
  `postgresql.conf` entries for this GUC before upgrading.
- `pg_trickle.wake_debounce_ms` GUC has been **removed** (CQ-10-02). Remove
  any references to this GUC from your configuration.

**No SQL schema changes.** Only code and documentation changes.

**Migration:**

```sql
-- Remove obsolete GUC settings before upgrading (run as superuser):
ALTER SYSTEM RESET pg_trickle.event_driven_wake;
ALTER SYSTEM RESET pg_trickle.wake_debounce_ms;
SELECT pg_reload_conf();

-- Then upgrade:
ALTER EXTENSION pg_trickle UPDATE TO '0.51.0';
```

---

## Supported Upgrade Paths

The following migration hops are available. PostgreSQL chains them
automatically when you run `ALTER EXTENSION pg_trickle UPDATE`.

| From | To | Script |
|------|----|--------|
| 0.1.3 | 0.2.0 | `pg_trickle--0.1.3--0.2.0.sql` |
| 0.2.0 | 0.2.1 | `pg_trickle--0.2.0--0.2.1.sql` |
| 0.2.1 | 0.2.2 | `pg_trickle--0.2.1--0.2.2.sql` |
| 0.2.2 | 0.2.3 | `pg_trickle--0.2.2--0.2.3.sql` |
| 0.2.3 | 0.3.0 | `pg_trickle--0.2.3--0.3.0.sql` |
| 0.3.0 | 0.4.0 | `pg_trickle--0.3.0--0.4.0.sql` |
| 0.4.0 | 0.5.0 | `pg_trickle--0.4.0--0.5.0.sql` |
| 0.5.0 | 0.6.0 | `pg_trickle--0.5.0--0.6.0.sql` |
| 0.6.0 | 0.7.0 | `pg_trickle--0.6.0--0.7.0.sql` |
| 0.7.0 | 0.8.0 | `pg_trickle--0.7.0--0.8.0.sql` |
| 0.8.0 | 0.9.0 | `pg_trickle--0.8.0--0.9.0.sql` |
| 0.9.0 | 0.10.0 | `pg_trickle--0.9.0--0.10.0.sql` |
| 0.10.0 | 0.11.0 | `pg_trickle--0.10.0--0.11.0.sql` |
| 0.11.0 | 0.12.0 | `pg_trickle--0.11.0--0.12.0.sql` |
| 0.12.0 | 0.13.0 | `pg_trickle--0.12.0--0.13.0.sql` |
| 0.13.0 | 0.14.0 | `pg_trickle--0.13.0--0.14.0.sql` |
| 0.14.0 | 0.15.0 | `pg_trickle--0.14.0--0.15.0.sql` |
| 0.15.0 | 0.16.0 | `pg_trickle--0.15.0--0.16.0.sql` |
| 0.16.0 | 0.17.0 | `pg_trickle--0.16.0--0.17.0.sql` |
| 0.17.0 | 0.18.0 | `pg_trickle--0.17.0--0.18.0.sql` |
| 0.18.0 | 0.19.0 | `pg_trickle--0.18.0--0.19.0.sql` |
| 0.19.0 | 0.20.0 | `pg_trickle--0.19.0--0.20.0.sql` |
| 0.20.0 | 0.21.0 | `pg_trickle--0.20.0--0.21.0.sql` |
| 0.21.0 | 0.22.0 | `pg_trickle--0.21.0--0.22.0.sql` |
| 0.22.0 | 0.23.0 | `pg_trickle--0.22.0--0.23.0.sql` |
| 0.23.0 | 0.24.0 | `pg_trickle--0.23.0--0.24.0.sql` |
| 0.24.0 | 0.25.0 | `pg_trickle--0.24.0--0.25.0.sql` |
| 0.25.0 | 0.26.0 | `pg_trickle--0.25.0--0.26.0.sql` |
| 0.26.0 | 0.27.0 | `pg_trickle--0.26.0--0.27.0.sql` |
| 0.27.0 | 0.28.0 | `pg_trickle--0.27.0--0.28.0.sql` |
| 0.28.0 | 0.29.0 | `pg_trickle--0.28.0--0.29.0.sql` |
| 0.29.0 | 0.30.0 | `pg_trickle--0.29.0--0.30.0.sql` |
| 0.30.0 | 0.31.0 | `pg_trickle--0.30.0--0.31.0.sql` |
| 0.31.0 | 0.32.0 | `pg_trickle--0.31.0--0.32.0.sql` |
| 0.32.0 | 0.33.0 | `pg_trickle--0.32.0--0.33.0.sql` |
| 0.33.0 | 0.34.0 | `pg_trickle--0.33.0--0.34.0.sql` |
| 0.34.0 | 0.35.0 | `pg_trickle--0.34.0--0.35.0.sql` |
| 0.35.0 | 0.36.0 | `pg_trickle--0.35.0--0.36.0.sql` |
| 0.36.0 | 0.37.0 | `pg_trickle--0.36.0--0.37.0.sql` |
| 0.37.0 | 0.38.0 | `pg_trickle--0.37.0--0.38.0.sql` |
| 0.38.0 | 0.39.0 | `pg_trickle--0.38.0--0.39.0.sql` |
| 0.39.0 | 0.40.0 | `pg_trickle--0.39.0--0.40.0.sql` |
| 0.40.0 | 0.50.0 | `pg_trickle--0.40.0--0.50.0.sql` |
| 0.50.0 | 0.51.0 | `pg_trickle--0.50.0--0.51.0.sql` |

Any installation from 0.1.3 onward can be upgraded to 0.51.0 in a single
`ALTER EXTENSION pg_trickle UPDATE` — PostgreSQL chains the hops automatically
after the new binaries are installed and the server has been restarted.

---

## Rollback / Downgrade

PostgreSQL does not support automatic extension downgrades. To roll back:

1. **Export stream table definitions** (if you want to recreate them later):
  ```bash
  cargo run --bin pg_trickle_dump -- --output backup.sql
  ```
  Or, if the binary is already installed in your PATH:
  ```bash
  pg_trickle_dump --output backup.sql
  ```
  Use `--dsn '<connection string>'` or standard `PG*` / `DATABASE_URL`
  environment variables when the default local connection parameters are not
  sufficient.

2. **Drop the extension** (destroys all stream tables):
   ```sql
   DROP EXTENSION pg_trickle CASCADE;
   ```

3. **Install the old version** and restart PostgreSQL.

4. **Recreate the extension** at the old version:
   ```sql
   CREATE EXTENSION pg_trickle VERSION '0.1.3';
   ```

5. **Recreate stream tables** from your backup.

---

## Troubleshooting

### "function pgtrickle.xxx does not exist" after upgrade

This means the upgrade script is missing a function. Workaround:

```sql
-- Check what version PostgreSQL thinks is installed
SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle';

-- If the version looks correct but functions are missing,
-- the upgrade script may be incomplete. Try a clean reinstall:
DROP EXTENSION pg_trickle CASCADE;
CREATE EXTENSION pg_trickle CASCADE;
-- Warning: this destroys all stream tables!
```

Report this as a bug — upgrade scripts should never silently drop functions.

### "could not access file pg_trickle" after restart

The new shared library file was not installed correctly. Verify:

```bash
ls -la $(pg_config --pkglibdir)/pg_trickle*
```

### ALTER EXTENSION UPDATE says "already at version X"

The binary files are already the new version but the SQL catalog wasn't
upgraded. This usually means the `.control` file's `default_version`
matches your current version. Check:

```bash
cat $(pg_config --sharedir)/extension/pg_trickle.control
```

---

## Multi-Database Environments

`ALTER EXTENSION UPDATE` must be run in **each database** where pg_trickle
is installed. A common pattern:

```bash
for db in $(psql -t -c "SELECT datname FROM pg_database WHERE datname NOT IN ('template0', 'template1')"); do
  psql -d "$db" -c "ALTER EXTENSION pg_trickle UPDATE;" 2>/dev/null || true
done
```

---

## CloudNativePG (CNPG)

For CNPG deployments, see [cnpg/README.md](https://github.com/trickle-labs/pg-trickle/blob/main/cnpg/) for upgrade
instructions specific to the Kubernetes operator.

---

## Upgrading to v0.23.0

### New GUCs

| GUC | Default | Description |
|-----|---------|-------------|
| `pg_trickle.log_delta_sql` | `off` | Log generated delta SQL at DEBUG1 level for diagnosis |
| `pg_trickle.delta_work_mem` | `0` (inherit) | work_mem override (MB) for delta SQL execution |
| `pg_trickle.delta_enable_nestloop` | `on` | Allow nested-loop joins during delta execution |
| `pg_trickle.analyze_before_delta` | `on` | Run ANALYZE on change buffers before delta SQL |
| `pg_trickle.max_change_buffer_alert_rows` | `0` (disabled) | Alert threshold for change buffer overflow |
| `pg_trickle.diff_output_format` | `split` | DIFF output format: `split` or `merged` |

### Behavioral Changes

**DI-2 aggregate UPDATE-split:** The DIFF output row format for aggregate
stream tables changes from UPDATE rows to DELETE+INSERT pairs. This is the
algebraically correct form that enables O(Δ) performance for multi-join
queries.

**Impact:** Application code that reads the change buffer or outbox and
checks `op = 'UPDATE'` will silently produce incorrect results.

**Migration path:**
1. Set `pg_trickle.diff_output_format = 'merged'` before upgrading
2. Migrate application code to handle DELETE+INSERT pairs
3. Switch to `pg_trickle.diff_output_format = 'split'` (default)

### Rollback Strategy

The DI-2/DI-6 code paths are gated by detecting UPDATE rows in the change
buffer. Downgrading to v0.22.0 is safe if no writes have occurred to
upgraded stream tables.

### Pre-Upgrade Validation

```bash
# Verify version files are in sync
just check-version-sync
```

### New SQL Functions

- `pgtrickle.explain_diff_sql(name TEXT)` — Returns the delta SQL template
  for a stream table (for inspection/EXPLAIN)
- `pgtrickle.pgtrickle_refresh_stats()` — Per-stream-table timing stats
  with avg/p95/p99 percentiles

---

## Upgrading to v0.109.0 (Pre-Release Development Repair)

Databases upgraded to `0.109.0` from `0.108.3` or `0.108.4` using an
unreleased development build prior to the catalog-parity fix (GitHub issue
`#1614`, commit `a3b807d8`) already record `extversion = '0.109.0'` in
`pg_extension`, so PostgreSQL will not re-run `0.108.3--0.109.0` or
`0.108.4--0.109.0` on subsequent restarts.

To repair an existing `0.109.0` development database in place without dropping
the extension or dependent views:

```bash
psql -v ON_ERROR_STOP=1 -f scripts/repair_v01090_upgrade.sql <database>
```

The repair script runs inside a single transaction, is idempotent, preserves
dependent views on `pgtrickle.stream_tables_info`, exposes the five new
`v0.109.0` columns in `pgtrickle.stream_tables_info`, restores the shadow FULL
API (`start_shadow_full_refresh`, `shadow_build_status`,
`refresh_stream_table_concurrent`, and `cancel_shadow_refresh` operator grants),
and aligns `_centroid_*` parameter names and `STRICT` attributes with the
canonical `v0.109.0` release catalog.
