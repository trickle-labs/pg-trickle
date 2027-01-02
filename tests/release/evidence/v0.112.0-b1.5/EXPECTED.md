# B1.5 Frozen Witness Ledger — Privileges, Negative Admission, and Security Qualification

## Scope and contract

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **draft**)
- **Target milestone**: `v0.112.0` (B1.5 only; **not** public TRIM activation, **not** completion of Stage B1)
- **Public hypertable retention**: **Disabled** (TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal all remain disabled)
- **#2071 coordination**: At freeze time, PR #2071 (`fix/transient-hypertable-chunk-ghost-row`, head `fe296e8b377f7dfdc84ea8255cbe6f0969d75533`) is **open and unmerged**. B1.5 preserves the existing Stage B1 `has_pending_removed_hypertable_capture()` helper from `58e9365a` without redesigning it. Final integrated Stage B1 qualification requires reconciling merged #2071, removing the duplicate helper, and replaying B1.0a–B1.5 on the finalized integrated package.

## Entry-point and execution-context inventory (P1)

| Entry point | Execution context | Authorization | Source identity | Retention gate | Side effects | Failure behavior |
|---|---|---|---|---|---|---|
| `pgtrickle.create_stream_table(...)` | `SECURITY DEFINER` (`search_path = pgtrickle, pg_catalog, pg_temp`) | `pgtrickle_admin` / superuser + source `SELECT` + schema `USAGE`/`CREATE` | Parsed via `with_invoker_search_path`, resolved via `pg_class` OID | Automatic delete-with-source gated to `relkind = 'p'` (`src/api/retention.rs:286`); hypertables are `relkind = 'r'` | Registers stream table & CDC buffer | Permission denied / invalid argument; atomic rollback |
| `pgtrickle.create_stream_table_with_retention(text, text, text, text, text, text)` | `SECURITY DEFINER` (`REVOKE PUBLIC`, `GRANT pgtrickle_admin`) | `pgtrickle_admin` / superuser + owner checks | Calls `create_stream_table_impl` then `set_policy` in one txn | `src/dvm/retention.rs:2236` (`is_timescaledb_hypertable(source_oid)`) | None on rejection (txn aborts) | `hypertable retention is disabled` |
| `pgtrickle.set_stream_table_partition_retention(text, text, text, text)` | `SECURITY DEFINER` (`REVOKE PUBLIC`, `GRANT pgtrickle_admin`) | `pgtrickle_admin` / superuser + stream table owner (`resolve_owned_stream_table_with_caller`) | `retention::retention_source(&st)` + `pg_class` OID | `src/dvm/retention.rs:2236` (`is_timescaledb_hypertable`) | None on rejection | `hypertable retention is disabled` / permission denied |
| `pgtrickle.get_stream_table_partition_retention(text)` | `SECURITY DEFINER` (`REVOKE PUBLIC`, `GRANT pgtrickle_admin`) | `pgtrickle_admin` / superuser + stream table owner | `pgt_dependencies.source_relid` | Read-only; reports `{"enabled": false}` when absent | None | Permission denied for non-owner |
| `pgtrickle.alter_stream_table(...)` | `SECURITY DEFINER` (`REVOKE PUBLIC`, `GRANT pgtrickle_admin`) | Stream table owner / superuser | `with_invoker_search_path` + `lock_alter_target` | Preserves existing `partition_retention` prohibition for hypertables | Alters allowed options only | Permission denied for non-owner |
| `pgtrickle.refresh_stream_table(text)` | `SECURITY DEFINER` (`REVOKE PUBLIC`, `GRANT pgtrickle_operator`) | Owner / `pgtrickle_operator` + persisted `with_stream_owner` | Stored `pgt_dependencies.source_relid` | Protected TRIM only via internal baseline check; never activates public TRIM/RETAIN | Refreshes stream table | Fails closed on missing privs / invalid metadata |
| `pgtrickle.recover_capture_instance()` / `validate_recovery()` | Extension operator API | `pgtrickle_admin` / superuser | `pgt_capture_instance` singleton | Does not promote retention baseline | Invalidates cloned frontiers | Fails closed on mismatch |
| `pgtrickle._on_ddl_start` / `_on_ddl_end` / `_on_sql_drop` | Event trigger (`SECURITY DEFINER`, `REVOKE PUBLIC`) | Internal PostgreSQL DDL hook | Relation OID (`InvalidOid` guarded after `#1890`) | Checks pending retention & inheritance topology after auth | Suspends/marks discontinuity | No privileged side effects on unauthorized DDL |
| Scheduler / background worker | Persisted stream-table owner (`with_stream_owner`, `row_security = on`) | Stored `pgt_owner_oid` | Stored `source_relid` | Does not activate public TRIM/RETAIN | Autonomous refresh & recovery | Respects owner ACLs & RLS |
| `pgtrickle.hypertable_proof_test` | Invoker (`#[cfg(feature = "e2e-unsafe-test-hooks")]`) | Caller privileges; excluded from normal package | `TRUST_SQL` + `OBSERVE_SQL` + `FUNCTION_SQL` | Test-only read-only proof | None | Rejects untrusted metadata / unauthorized caller |
| `pgtrickle.hypertable_retention_candidate_test` | Invoker (`#[cfg(feature = "e2e-unsafe-test-hooks")]`) | Caller catalog `SELECT` + `with_stream_owner` | Stored query + `current_hypertable_chunk_oids` | Test-only candidate check | None | Permission denied / rejected |
| `pgtrickle.hypertable_trim_baseline_test` | Invoker (`#[cfg(feature = "e2e-unsafe-test-hooks")]`) | Caller catalog write + `with_stream_owner` | Authentic hypertable + `observe_current_protected` | Test-only internal baseline setup | Stores `hypertable_trim_baseline` | Permission denied / rejected |
| `pgtrickle.hypertable_trim_reconcile_test` | Invoker (`#[cfg(feature = "e2e-unsafe-test-hooks")]`) | Caller catalog + `lock_alter_target` | Protected refresh path | Test-only witness wrapper | Executes manual refresh | Permission denied / error |

## Fixed B1.5 witness inventory (`tests/e2e_timescaledb_security_tests.rs`)

Three feature-gated installed-extension tests (`#[cfg(feature = "e2e-unsafe-test-hooks")] #[ignore]`):

### 1. `test_timescaledb_b15_roles_and_negative_admission`

Covers **P01–P16**, disabled-feature matrix, and atomic rejection:
- **P01**: Authorized owner creates ordinary supported hypertable stream table.
- **P02**: Restricted role with documented minimum grants (`pgtrickle_admin` + `SELECT` on source + schema `USAGE`/`CREATE`) creates ordinary stream table.
- **P03**: Caller lacking source `SELECT` is rejected without partial registration or capture state.
- **P04**: Caller lacking schema `CREATE`/`USAGE` is rejected without partial state.
- **P05**: Unrelated role altering another owner's stream table is rejected.
- **P06**: Unrelated role calling `get_stream_table_partition_retention` / `set_stream_table_partition_retention` / `hypertable_trim_reconcile_test` is rejected.
- **P07**: Authorized owner performs ordinary `refresh_stream_table` with exact results.
- **P08**: Authorized owner requests public hypertable `TRIM` via `set_stream_table_partition_retention` -> rejected (`hypertable retention is disabled`).
- **P09**: Authorized owner requests public hypertable `RETAIN` via `set_stream_table_partition_retention` and `create_stream_table_with_retention` -> rejected atomically (no table/catalog row persisted).
- **P10**: Superuser requests disabled hypertable `TRIM` and `RETAIN` -> still rejected (`hypertable retention is disabled`).
- **P11**: Role membership inheriting `pgtrickle_admin` and source `SELECT` succeeds on ordinary creation; non-inheriting member without `SET ROLE` is rejected.
- **P12**: Revoking source `SELECT` before refresh causes safe authorization failure without advancing frontier or corrupting results.
- **P13**: Changing consumer ownership (`ALTER TABLE ... OWNER TO ...`) transfers owner authorization; previous owner is rejected.
- **P14**: Unauthorized source DDL (`ALTER TABLE ... ADD COLUMN` as unrelated role) fails with permission denied and causes no `pg_trickle` discontinuity or side effects.
- **P15**: Two consumers with different owners maintain independent authorized state and results.
- **P16**: Native PostgreSQL partitioned table retention (`TRIM`) remains unaffected and operational.
- **Atomic rejection**: Savepoint rollback and transaction rollback around rejected `create_stream_table_with_retention` and `set_stream_table_partition_retention` leave catalog, dependency metadata, baseline, frontier, `needs_reinit`, source rows, chunk membership, CDC triggers, and downstream results unchanged; subsequent ordinary refresh succeeds.

### 2. `test_timescaledb_b15_identity_rls_and_hooks`

Covers **P4 (trusted identity & metadata ACLs)**, **P5 (search-path & S01–S03 + representative unsupported SQL)**, **P6 (representative layouts & RLS)**, and **P7 (test-hook boundary)**:
- **Trusted hypertable classification**: Authentic hypertable accepted by gated proof; native plain table (`native_plain`) and native inheritance hierarchy (`inh_parent`, `inh_child`) rejected as unverified hypertables.
- **Metadata ACLs & tamper resistance**: Restricted role cannot `UPDATE` `pgtrickle.pgt_dependencies` (`permission denied`). Authorized fixture tampering of malformed JSON, missing `members`, stale `query_hash`, stale `dimension_id`, and unsupported version is covered in B1.4 (`test_timescaledb_b14_metadata_and_failures`).
- **Function identity (S01–S03)**: Authentic `timescaledb.time_bucket` accepted; user-created same-name `time_bucket` in shadow schema rejected by `FUNCTION_SQL` `pg_depend` check.
- **Unsupported retention SQL shapes**: `HAVING`, unsupported `time_bucket` origin, and `time_bucket_gapfill()` rejected conservatively by `hypertable_proof_test` (additional `first()`/`last()`/nonconstant-interval/timezone shapes remain covered by B1.3).
- **Unsupported layouts**: Integer time dimension (`ht_int`) and 2D hash dimension (`ht_2d`) rejected conservatively by `OBSERVE_SQL` (nullable/generated/unlogged cases remain covered by B1.3 / unit tests).
- **Row-level security (RLS)**: Verifies non-bypass owner creating a `DIFFERENTIAL` stream table on an RLS-enabled hypertable is rejected deterministically by the existing RLS guard.
- **Test-hook ACL boundary**: Verifies all 4 Stage B1 hook functions have `prosecdef = false` (not `SECURITY DEFINER`); restricted-role invocation of `hypertable_trim_reconcile_test` is verified rejected in test 1.

### 3. `test_timescaledb_b15_transactional_and_concurrency_security`

Covers **P8 (durable-state safety on security failures & concurrency)**:
- Tampered stale `hypertable_trim_baseline.source_oid` fails closed once chunk removal (`drop_chunks`) forces protected recovery, preserving peer consumer state.
- Baseline restoration allows `FULL` recovery followed by exact `DIFFERENTIAL` catch-up.
- Concurrent unauthorized DDL (`ALTER TABLE ... ADD COLUMN` as `b15t_intruder`) fails without disrupting active peer consumer refresh.

## Configuration matrix

| PostgreSQL / TimescaleDB | AMD64 | ARM64 |
|---|---|---|
| 18.7 / 2.31.2 | Required | Required |
| 18.7 / 2.32.1 | Required | Required |
| 18.7 / 2.32.3 | Required | Required |
| Native PostgreSQL 18.7 | Applicable controls | Applicable controls |

## Outstanding B1.4 upgrade gaps closed in this milestone

- AMD64 TimescaleDB upgrade edges: `2.31.2 → 2.32.1`, `2.32.1 → 2.32.3`, `2.31.2 → 2.32.3`, `2.31.2 → 2.32.1 → 2.32.3`
- Supported `pg_trickle` upgrade path (`0.110.0 → 0.111.0 dev candidate`) with TimescaleDB installed
- Both extension upgrade orderings (`TimescaleDB first → pg_trickle` and `pg_trickle first → TimescaleDB`)
- Operational failure/recovery witnesses across the above transitions
